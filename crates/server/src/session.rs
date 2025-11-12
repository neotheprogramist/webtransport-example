use std::sync::Arc;

use shared::protocol::Message;
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};
use web_transport_quinn::Session;

pub struct ClientSession {
    pub id: u64,
    pub session: Arc<Session>,
}

impl ClientSession {
    pub fn new(id: u64, session: Session) -> Self {
        Self {
            id,
            session: Arc::new(session),
        }
    }

    pub async fn handle(
        &self,
        mut shutdown_rx: broadcast::Receiver<()>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        info!(client_id = self.id, "Starting client session handler");

        loop {
            tokio::select! {
                _ = shutdown_rx.recv() => {
                    info!(client_id = self.id, "Shutdown signal received");
                    break;
                }

                result = self.session.accept_bi() => {
                    match result {
                        Ok((mut send, mut recv)) => {
                            let client_id = self.id;
                            debug!(client_id, "Accepted bidirectional stream");

                            tokio::spawn(async move {
                                if let Err(e) = handle_stream(client_id, &mut send, &mut recv).await {
                                    warn!(client_id, error = %e, "Stream handling error");
                                }
                            });
                        }
                        Err(e) => {
                            error!(client_id = self.id, error = %e, "Failed to accept stream");
                            break;
                        }
                    }
                }
            }
        }

        info!(client_id = self.id, "Client session handler terminated");
        Ok(())
    }
}

async fn handle_stream(
    client_id: u64,
    send: &mut web_transport_quinn::SendStream,
    recv: &mut web_transport_quinn::RecvStream,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    loop {
        match Message::receive(recv).await {
            Ok(message) => {
                debug!(
                    client_id,
                    message_type = ?message,
                    "Received message from client"
                );

                match message {
                    Message::Ping { timestamp } => {
                        let response = Message::Pong { timestamp };
                        response.send(send).await?;
                        debug!(client_id, timestamp, "Sent pong response");
                    }
                    Message::Data { payload } => {
                        info!(
                            client_id,
                            payload_size = payload.len(),
                            "Received data from client"
                        );

                        let echo_response = Message::Data { payload };
                        echo_response.send(send).await?;
                        debug!(client_id, "Echoed data back to client");
                    }
                    Message::Shutdown => {
                        info!(client_id, "Client requested shutdown");
                        break;
                    }
                    Message::Pong { .. } => {
                        debug!(client_id, "Received pong from client");
                    }
                }
            }
            Err(e) => {
                if e.to_string().contains("UnexpectedEof")
                    || e.to_string().contains("connection closed")
                {
                    debug!(client_id, "Client disconnected");
                } else {
                    warn!(client_id, error = %e, "Error receiving message");
                }
                break;
            }
        }
    }

    Ok(())
}
