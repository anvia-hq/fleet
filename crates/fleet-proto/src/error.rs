use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProtoError {
    #[error("invalid identifier for {kind}: {reason}")]
    InvalidId {
        kind: &'static str,
        reason: &'static str,
    },

    #[error("frame size {size} exceeds maximum allowed {max} bytes")]
    FrameTooLarge { size: usize, max: usize },

    #[error("unexpected end of stream while reading frame")]
    UnexpectedEof,

    #[error("unsupported protocol version {received} (expected {expected})")]
    UnsupportedProtocolVersion { received: u16, expected: u16 },

    #[error("frame serialization error: {0}")]
    Codec(#[from] serde_json::Error),

    #[error("transport I/O error: {0}")]
    Io(#[from] std::io::Error),
}
