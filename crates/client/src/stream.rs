use std::sync::Arc;

use shared::protocol::Message;
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};
use web_transport_quinn::Session;

pub async fn handle_client_initiated_stream(
    stream_id: usize,
    session: Arc<Session>,
    ping_interval_ms: u64,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!(stream_id, "Opening client-initiated bidirectional stream");

    let (mut send, mut recv) = session.open_bi().await?;
    debug!(stream_id, "Bidirectional stream opened");

    let mut interval = tokio::time::interval(std::time::Duration::from_millis(ping_interval_ms));

    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => {
                info!(stream_id, "Shutdown signal received");
                let shutdown_msg = Message::Shutdown;
                if let Err(e) = shutdown_msg.send(&mut send).await {
                    warn!(stream_id, error = %e, "Failed to send shutdown message");
                }
                break;
            }

            _ = interval.tick() => {
                let timestamp = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0);

                let ping = Message::Ping { timestamp };
                if let Err(e) = ping.send(&mut send).await {
                    warn!(stream_id, error = %e, "Failed to send ping");
                    break;
                }
                debug!(stream_id, timestamp, "Sent ping");
            }

            result = Message::receive(&mut recv) => {
                match result {
                    Ok(message) => {
                        match message {
                            Message::Pong { timestamp } => {
                                let now = std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .map(|d| d.as_millis() as u64)
                                    .unwrap_or(0);
                                let rtt = now.saturating_sub(timestamp);
                                info!(stream_id, rtt_ms = rtt, "Received pong");
                            }
                            Message::Data { payload } => {
                                info!(
                                    stream_id,
                                    payload_size = payload.len(),
                                    "Received data from server"
                                );
                            }
                            Message::Shutdown => {
                                info!(stream_id, "Server requested shutdown");
                                break;
                            }
                            Message::Ping { .. } => {
                                debug!(stream_id, "Received unexpected ping from server");
                            }
                        }
                    }
                    Err(e) => {
                        if e.to_string().contains("UnexpectedEof")
                            || e.to_string().contains("connection closed")
                        {
                            debug!(stream_id, "Stream closed by server");
                        } else {
                            warn!(stream_id, error = %e, "Error receiving message");
                        }
                        break;
                    }
                }
            }
        }
    }

    if let Err(e) = send.finish() {
        debug!(stream_id, error = %e, "Error finishing send stream");
    }

    info!(stream_id, "Client-initiated stream handler terminated");
    Ok(())
}

pub async fn handle_server_initiated_streams(
    session: Arc<Session>,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("Starting server-initiated stream acceptor");

    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => {
                info!("Server stream acceptor received shutdown signal");
                break;
            }

            result = session.accept_bi() => {
                match result {
                    Ok((mut send, mut recv)) => {
                        debug!("Accepted server-initiated bidirectional stream");

                        tokio::spawn(async move {
                            if let Err(e) = handle_server_stream(&mut send, &mut recv).await {
                                warn!(error = %e, "Server stream handling error");
                            }
                        });
                    }
                    Err(e) => {
                        error!(error = %e, "Failed to accept server-initiated stream");
                        break;
                    }
                }
            }
        }
    }

    info!("Server-initiated stream acceptor terminated");
    Ok(())
}

async fn handle_server_stream(
    send: &mut web_transport_quinn::SendStream,
    recv: &mut web_transport_quinn::RecvStream,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    loop {
        match Message::receive(recv).await {
            Ok(message) => {
                match message {
                    Message::Data { payload } => {
                        info!(
                            payload_size = payload.len(),
                            "Received random data from server on server-initiated stream"
                        );

                        let ack = Message::Data {
                            payload: b"ACK".to_vec(),
                        };
                        ack.send(send).await?;
                        debug!("Sent acknowledgment");
                        break;
                    }
                    Message::Ping { timestamp } => {
                        let pong = Message::Pong { timestamp };
                        pong.send(send).await?;
                        debug!(timestamp, "Responded to ping with pong");
                    }
                    Message::Shutdown => {
                        info!("Server requested shutdown on server-initiated stream");
                        break;
                    }
                    _ => {
                        debug!("Received unexpected message type on server-initiated stream");
                    }
                }
            }
            Err(e) => {
                if e.to_string().contains("UnexpectedEof")
                    || e.to_string().contains("connection closed")
                {
                    debug!("Server-initiated stream closed");
                } else {
                    warn!(error = %e, "Error receiving on server-initiated stream");
                }
                break;
            }
        }
    }

    Ok(())
}
