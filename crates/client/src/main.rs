mod config;
mod stream;

use std::sync::Arc;

use clap::Parser;
use config::ClientConfig;
use stream::{handle_client_initiated_stream, handle_server_initiated_streams};
use tokio::sync::broadcast;
use tracing::{error, info};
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
                .unwrap_or_else(|_| "client=debug,shared=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let config = ClientConfig::parse();
    info!("Connecting to WebTransport server at {}", config.server);

    let mut tls_config = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(InsecureCertVerifier { insecure: config.insecure }))
        .with_no_client_auth();

    tls_config.alpn_protocols = vec![web_transport_quinn::ALPN.as_bytes().to_vec()];

    let mut client_config = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls_config)?
    ));

    let mut transport_config = quinn::TransportConfig::default();
    transport_config.max_concurrent_bidi_streams(100u32.into());
    transport_config.max_concurrent_uni_streams(100u32.into());
    client_config.transport_config(Arc::new(transport_config));

    let mut endpoint = quinn::Endpoint::client("0.0.0.0:0".parse()?)?;
    endpoint.set_default_client_config(client_config);

    let url = config.server.parse::<url::Url>()?;
    let host = url.host_str().ok_or("No host in URL")?;
    let port = url.port().unwrap_or(4433);

    let addr = format!("{}:{}", host, port);
    info!("Resolving address: {}", addr);

    let conn = endpoint.connect(addr.parse()?, host)?
        .await
        .map_err(|e| format!("QUIC connection failed: {}", e))?;

    let session = web_transport_quinn::Session::connect(conn, url)
        .await
        .map_err(|e| format!("WebTransport session failed: {}", e))?;

    info!("WebTransport session established");

    let session = Arc::new(session);
    let (shutdown_tx, _) = broadcast::channel::<()>(16);

    let mut handles = Vec::new();

    for i in 0..config.streams {
        let session_clone = Arc::clone(&session);
        let shutdown_rx = shutdown_tx.subscribe();
        let ping_interval = config.ping_interval_ms;

        let handle = tokio::spawn(async move {
            if let Err(e) = handle_client_initiated_stream(i, session_clone, ping_interval, shutdown_rx).await {
                error!(stream_id = i, error = %e, "Client stream error");
            }
        });
        handles.push(handle);
    }

    let server_stream_handle = {
        let session_clone = Arc::clone(&session);
        let shutdown_rx = shutdown_tx.subscribe();

        tokio::spawn(async move {
            if let Err(e) = handle_server_initiated_streams(session_clone, shutdown_rx).await {
                error!(error = %e, "Server stream acceptor error");
            }
        })
    };
    handles.push(server_stream_handle);

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("Shutdown signal received");
        }
    }

    info!("Shutting down client");
    let _ = shutdown_tx.send(());

    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        futures::future::join_all(handles),
    )
    .await;

    session.close(0u32.into(), b"client shutdown");

    info!("Client shutdown complete");
    Ok(())
}

#[derive(Debug)]
struct InsecureCertVerifier {
    insecure: bool,
}

impl rustls::client::danger::ServerCertVerifier for InsecureCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        if self.insecure {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::General(
                "Certificate verification not implemented for secure mode".to_string(),
            ))
        }
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        if self.insecure {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        } else {
            Err(rustls::Error::General(
                "Signature verification not implemented".to_string(),
            ))
        }
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        if self.insecure {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        } else {
            Err(rustls::Error::General(
                "Signature verification not implemented".to_string(),
            ))
        }
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ED25519,
        ]
    }
}
