use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::debug;

use crate::error::TransportError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Message {
    Ping { timestamp: u64 },
    Pong { timestamp: u64 },
    Data { payload: Vec<u8> },
    Shutdown,
}

impl Message {
    pub fn encode(&self) -> Result<Vec<u8>, TransportError> {
        let serialized = bincode::serialize(self)?;
        let len = serialized.len() as u32;

        let mut encoded = Vec::with_capacity(4 + serialized.len());
        encoded.extend_from_slice(&len.to_be_bytes());
        encoded.extend_from_slice(&serialized);

        debug!(
            "Encoded message: type={:?}, size={} bytes",
            self.message_type(),
            encoded.len()
        );

        Ok(encoded)
    }

    pub async fn send<W: AsyncWriteExt + Unpin>(
        &self,
        writer: &mut W,
    ) -> Result<(), TransportError> {
        let encoded = self.encode()?;
        writer.write_all(&encoded).await.map_err(|e| {
            TransportError::Io(e)
        })?;
        writer.flush().await.map_err(|e| {
            TransportError::Io(e)
        })?;
        Ok(())
    }

    pub async fn receive<R: AsyncReadExt + Unpin>(
        reader: &mut R,
    ) -> Result<Self, TransportError> {
        let mut len_bytes = [0u8; 4];
        reader.read_exact(&mut len_bytes).await.map_err(|e| {
            TransportError::Io(e)
        })?;
        let len = u32::from_be_bytes(len_bytes) as usize;

        if len > 10 * 1024 * 1024 {
            return Err(TransportError::Protocol(format!(
                "Message too large: {} bytes",
                len
            )));
        }

        let mut data = vec![0u8; len];
        reader.read_exact(&mut data).await.map_err(|e| {
            TransportError::Io(e)
        })?;

        let message: Message = bincode::deserialize(&data)?;
        debug!(
            "Received message: type={:?}, size={} bytes",
            message.message_type(),
            len
        );

        Ok(message)
    }

    fn message_type(&self) -> &str {
        match self {
            Message::Ping { .. } => "Ping",
            Message::Pong { .. } => "Pong",
            Message::Data { .. } => "Data",
            Message::Shutdown => "Shutdown",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_encode_ping() {
        let msg = Message::Ping { timestamp: 12345 };
        let encoded = msg.encode().unwrap();

        assert!(encoded.len() > 4);
        let len = u32::from_be_bytes([encoded[0], encoded[1], encoded[2], encoded[3]]) as usize;
        assert_eq!(len + 4, encoded.len());
    }

    #[test]
    fn test_message_encode_data() {
        let msg = Message::Data {
            payload: vec![1, 2, 3, 4, 5],
        };
        let encoded = msg.encode().unwrap();

        assert!(encoded.len() > 4);
        let len = u32::from_be_bytes([encoded[0], encoded[1], encoded[2], encoded[3]]) as usize;
        assert_eq!(len + 4, encoded.len());
    }

    #[tokio::test]
    async fn test_message_roundtrip_ping() {
        let original = Message::Ping { timestamp: 67890 };
        let encoded = original.encode().unwrap();

        let mut cursor = std::io::Cursor::new(encoded);
        let decoded = Message::receive(&mut cursor).await.unwrap();

        match decoded {
            Message::Ping { timestamp } => assert_eq!(timestamp, 67890),
            _ => panic!("Wrong message type"),
        }
    }

    #[tokio::test]
    async fn test_message_roundtrip_data() {
        let payload = vec![10, 20, 30, 40, 50];
        let original = Message::Data {
            payload: payload.clone(),
        };
        let encoded = original.encode().unwrap();

        let mut cursor = std::io::Cursor::new(encoded);
        let decoded = Message::receive(&mut cursor).await.unwrap();

        match decoded {
            Message::Data { payload: recv_payload } => assert_eq!(recv_payload, payload),
            _ => panic!("Wrong message type"),
        }
    }

    #[tokio::test]
    async fn test_message_roundtrip_shutdown() {
        let original = Message::Shutdown;
        let encoded = original.encode().unwrap();

        let mut cursor = std::io::Cursor::new(encoded);
        let decoded = Message::receive(&mut cursor).await.unwrap();

        match decoded {
            Message::Shutdown => (),
            _ => panic!("Wrong message type"),
        }
    }
}
