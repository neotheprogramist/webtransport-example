mod config;
mod random_sender;
mod session;

use std::{collections::HashMap, fs, sync::Arc};

use clap::Parser;
use config::ServerConfig;
use random_sender::{random_data_sender, ClientRegistry};
use session::ClientSession;
use shared::certs::ensure_certs_exist;
use tokio::sync::{broadcast, RwLock};
use tracing::{error, info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Install default crypto provider for rustls
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install rustls crypto provider");

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "server=debug,shared=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let config = ServerConfig::parse();
    info!("Starting WebTransport server on {}", config.addr);

    let cert_path = config.cert_dir.join("cert.pem");
    let key_path = config.cert_dir.join("key.pem");

    ensure_certs_exist(&cert_path, &key_path)?;

    let cert_chain = rustls_pemfile::certs(&mut std::io::BufReader::new(
        fs::File::open(&cert_path)?
    ))
    .collect::<Result<Vec<_>, _>>()?;

    let key_der = rustls_pemfile::private_key(&mut std::io::BufReader::new(
        fs::File::open(&key_path)?
    ))?
    .ok_or("No private key found")?;

    let mut tls_config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(cert_chain, key_der)?;

    tls_config.max_early_data_size = u32::MAX;
    tls_config.alpn_protocols = vec![web_transport_quinn::ALPN.as_bytes().to_vec()];

    let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(tls_config)?
    ));

    let mut transport_config = quinn::TransportConfig::default();
    transport_config.max_concurrent_bidi_streams(100u32.into());
    transport_config.max_concurrent_uni_streams(100u32.into());
    server_config.transport_config(Arc::new(transport_config));

    let endpoint = quinn::Endpoint::server(server_config, config.addr.parse()?)?;
    let mut server = web_transport_quinn::Server::new(endpoint.clone());

    info!(
        "Server listening on {}",
        endpoint.local_addr()?
    );

    let (shutdown_tx, _) = broadcast::channel::<()>(16);
    let client_registry: ClientRegistry = Arc::new(RwLock::new(HashMap::new()));

    let random_sender_handle = {
        let registry = Arc::clone(&client_registry);
        let shutdown_rx = shutdown_tx.subscribe();
        tokio::spawn(async move {
            random_data_sender(registry, config.random_send_interval_ms, shutdown_rx).await;
        })
    };

    let mut next_client_id = 1u64;

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("Shutdown signal received, closing server");
                break;
            }

            result = server.accept() => {
                match result {
                    Some(incoming) => {
                        let client_id = next_client_id;
                        next_client_id += 1;

                        info!(client_id, "Accepting new connection");

                        let registry = Arc::clone(&client_registry);
                        let shutdown_rx = shutdown_tx.subscribe();

                        tokio::spawn(async move {
                            let session = match incoming.ok().await {
                                Ok(sess) => sess,
                                Err(e) => {
                                    warn!(client_id, error = %e, "Failed to accept connection");
                                    return;
                                }
                            };

                            info!(client_id, "Connection established");

                            let client_session = ClientSession::new(client_id, session);

                            {
                                let mut clients = registry.write().await;
                                clients.insert(client_id, Arc::clone(&client_session.session));
                                info!(
                                    client_id,
                                    total_clients = clients.len(),
                                    "Client registered"
                                );
                            }

                            if let Err(e) = client_session.handle(shutdown_rx).await {
                                error!(client_id, error = %e, "Session handling error");
                            }

                            {
                                let mut clients = registry.write().await;
                                clients.remove(&client_id);
                                info!(
                                    client_id,
                                    remaining_clients = clients.len(),
                                    "Client unregistered"
                                );
                            }
                        });
                    }
                    None => {
                        info!("Server stopped accepting connections");
                        break;
                    }
                }
            }
        }
    }

    info!("Shutting down server");
    let _ = shutdown_tx.send(());

    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        random_sender_handle,
    )
    .await;

    endpoint.close(0u32.into(), b"server shutdown");

    info!("Server shutdown complete");
    Ok(())
}
