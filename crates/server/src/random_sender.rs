use std::{collections::HashMap, sync::Arc, time::Duration};

use shared::protocol::Message;
use tokio::sync::{broadcast, RwLock};
use tracing::{debug, error, info, warn};
use web_transport_quinn::Session;

pub type ClientRegistry = Arc<RwLock<HashMap<u64, Arc<Session>>>>;

pub async fn random_data_sender(
    registry: ClientRegistry,
    interval_ms: u64,
    mut shutdown_rx: broadcast::Receiver<()>,
) {
    info!(interval_ms, "Starting random data sender task");
    let mut interval = tokio::time::interval(Duration::from_millis(interval_ms));

    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => {
                info!("Random sender received shutdown signal");
                break;
            }
            _ = interval.tick() => {
                let clients = registry.read().await;
                let client_count = clients.len();

                if client_count == 0 {
                    debug!("No clients connected, skipping random send");
                    continue;
                }

                debug!(client_count, "Sending random data to all clients");

                for (client_id, session) in clients.iter() {
                    let client_id = *client_id;
                    let session = Arc::clone(session);

                    tokio::spawn(async move {
                        if let Err(e) = send_random_data(client_id, session).await {
                            warn!(client_id, error = %e, "Failed to send random data");
                        }
                    });
                }
            }
        }
    }

    info!("Random data sender task terminated");
}

async fn send_random_data(
    client_id: u64,
    session: Arc<Session>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    match session.open_bi().await {
        Ok((mut send, _recv)) => {
            let random_size = (rand::random::<u8>() % 100) as usize + 1;
            let payload: Vec<u8> = (0..random_size).map(|_| rand::random::<u8>()).collect();

            let message = Message::Data {
                payload: payload.clone(),
            };

            message.send(&mut send).await?;
            debug!(
                client_id,
                payload_size = payload.len(),
                "Sent random data to client"
            );

            send.finish()?;
            Ok(())
        }
        Err(e) => {
            error!(client_id, error = %e, "Failed to open bidirectional stream");
            Err(Box::new(e))
        }
    }
}
