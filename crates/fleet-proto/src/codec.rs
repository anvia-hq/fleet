use std::io::{Read, Write};

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{MAX_FRAME_BYTES, ProtoError};

const LENGTH_PREFIX_BYTES: usize = 4;

/// Encodes a serializable message as a length-prefixed JSON frame.
pub fn encode_frame<T: Serialize>(message: &T) -> Result<Vec<u8>, ProtoError> {
    let payload = serde_json::to_vec(message)?;
    if payload.len() > MAX_FRAME_BYTES {
        return Err(ProtoError::FrameTooLarge {
            size: payload.len(),
            max: MAX_FRAME_BYTES,
        });
    }
    let len = u32::try_from(payload.len()).map_err(|_| ProtoError::FrameTooLarge {
        size: payload.len(),
        max: MAX_FRAME_BYTES,
    })?;
    let mut frame = Vec::with_capacity(LENGTH_PREFIX_BYTES + payload.len());
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

/// Writes a length-prefixed frame synchronously.
pub fn write_frame_sync<W: Write, T: Serialize>(
    writer: &mut W,
    message: &T,
) -> Result<(), ProtoError> {
    let frame = encode_frame(message)?;
    writer.write_all(&frame)?;
    writer.flush()?;
    Ok(())
}

/// Reads a single length-prefixed frame synchronously.
/// Returns `Ok(None)` on clean EOF before the length header.
pub fn read_frame_sync<R: Read, T: DeserializeOwned>(
    reader: &mut R,
) -> Result<Option<T>, ProtoError> {
    let mut header = [0u8; LENGTH_PREFIX_BYTES];
    let mut read = 0;
    while read < LENGTH_PREFIX_BYTES {
        match reader.read(&mut header[read..]) {
            Ok(0) => {
                if read == 0 {
                    return Ok(None);
                }
                return Err(ProtoError::UnexpectedEof);
            }
            Ok(n) => read += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(ProtoError::Io(err)),
        }
    }
    let len = u32::from_be_bytes(header) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(ProtoError::FrameTooLarge {
            size: len,
            max: MAX_FRAME_BYTES,
        });
    }
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).map_err(|err| {
        if err.kind() == std::io::ErrorKind::UnexpectedEof {
            ProtoError::UnexpectedEof
        } else {
            ProtoError::Io(err)
        }
    })?;
    Ok(Some(serde_json::from_slice(&payload)?))
}

#[cfg(feature = "tokio")]
pub async fn write_frame<W, T>(writer: &mut W, message: &T) -> Result<(), ProtoError>
where
    W: tokio::io::AsyncWrite + Unpin,
    T: Serialize,
{
    use tokio::io::AsyncWriteExt;

    let frame = encode_frame(message)?;
    writer.write_all(&frame).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(feature = "tokio")]
pub async fn read_frame<R, T>(reader: &mut R) -> Result<Option<T>, ProtoError>
where
    R: tokio::io::AsyncRead + Unpin,
    T: DeserializeOwned,
{
    use tokio::io::AsyncReadExt;

    let mut header = [0u8; LENGTH_PREFIX_BYTES];
    let mut read = 0;
    while read < LENGTH_PREFIX_BYTES {
        let n = reader.read(&mut header[read..]).await?;
        if n == 0 {
            if read == 0 {
                return Ok(None);
            }
            return Err(ProtoError::UnexpectedEof);
        }
        read += n;
    }

    let len = u32::from_be_bytes(header) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(ProtoError::FrameTooLarge {
            size: len,
            max: MAX_FRAME_BYTES,
        });
    }
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await.map_err(|err| {
        if err.kind() == std::io::ErrorKind::UnexpectedEof {
            ProtoError::UnexpectedEof
        } else {
            ProtoError::Io(err)
        }
    })?;
    Ok(Some(serde_json::from_slice(&payload)?))
}

/// Cancellation-safe length-prefixed JSON frame reader for full-duplex `tokio::select!` loops.
/// Retains partial header/payload progress across dropped futures so no bytes are ever lost.
#[cfg(feature = "tokio")]
pub struct FrameReader<R> {
    reader: R,
    header: [u8; LENGTH_PREFIX_BYTES],
    header_read: usize,
    payload: Vec<u8>,
    payload_len: Option<usize>,
    payload_read: usize,
}

#[cfg(feature = "tokio")]
impl<R> FrameReader<R>
where
    R: tokio::io::AsyncRead + Unpin,
{
    #[must_use]
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            header: [0u8; LENGTH_PREFIX_BYTES],
            header_read: 0,
            payload: Vec::new(),
            payload_len: None,
            payload_read: 0,
        }
    }

    pub fn into_inner(self) -> R {
        self.reader
    }

    /// Reads the next complete frame. Safe to cancel and re-poll inside `tokio::select!`.
    pub async fn read_frame<T: DeserializeOwned>(&mut self) -> Result<Option<T>, ProtoError> {
        use tokio::io::AsyncReadExt;

        loop {
            if let Some(len) = self.payload_len {
                if self.payload_read < len {
                    let n = self
                        .reader
                        .read(&mut self.payload[self.payload_read..len])
                        .await?;
                    if n == 0 {
                        return Err(ProtoError::UnexpectedEof);
                    }
                    self.payload_read += n;
                    continue;
                }

                let res = serde_json::from_slice(&self.payload[..len]);
                self.header_read = 0;
                self.payload_len = None;
                self.payload_read = 0;
                self.payload.clear();
                return Ok(Some(res?));
            }

            if self.header_read < LENGTH_PREFIX_BYTES {
                let n = self
                    .reader
                    .read(&mut self.header[self.header_read..])
                    .await?;
                if n == 0 {
                    if self.header_read == 0 {
                        return Ok(None);
                    }
                    return Err(ProtoError::UnexpectedEof);
                }
                self.header_read += n;
                continue;
            }

            let len = u32::from_be_bytes(self.header) as usize;
            if len > MAX_FRAME_BYTES {
                self.header_read = 0;
                return Err(ProtoError::FrameTooLarge {
                    size: len,
                    max: MAX_FRAME_BYTES,
                });
            }
            self.payload.resize(len, 0);
            self.payload_len = Some(len);
            self.payload_read = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;
    use crate::{AgentRequest, ExecRequest, PROTOCOL_VERSION};

    #[test]
    fn sync_roundtrip_multiple_frames() -> Result<(), ProtoError> {
        let mut buf = Vec::new();
        let req1 = AgentRequest::Hello {
            protocol_version: PROTOCOL_VERSION,
        };
        let req2 = AgentRequest::Exec(ExecRequest::new(vec!["echo".into(), "hi".into()]));
        write_frame_sync(&mut buf, &req1)?;
        write_frame_sync(&mut buf, &req2)?;

        let mut cursor = Cursor::new(buf);
        assert_eq!(read_frame_sync::<_, AgentRequest>(&mut cursor)?, Some(req1));
        assert_eq!(read_frame_sync::<_, AgentRequest>(&mut cursor)?, Some(req2));
        assert_eq!(read_frame_sync::<_, AgentRequest>(&mut cursor)?, None);
        Ok(())
    }

    #[test]
    fn rejects_oversized_frame_header() {
        let oversized = (MAX_FRAME_BYTES as u32) + 1;
        let mut cursor = Cursor::new(oversized.to_be_bytes().to_vec());
        let err = read_frame_sync::<_, AgentRequest>(&mut cursor);
        assert!(matches!(err, Err(ProtoError::FrameTooLarge { .. })));
    }

    #[cfg(feature = "tokio")]
    #[tokio::test]
    async fn frame_reader_is_cancellation_safe_across_trickle_writes()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio::io::AsyncWriteExt;

        let msg1 = AgentRequest::PtyInput {
            data: vec![b'a'; 1024],
        };
        let msg2 = AgentRequest::PtyResize {
            cols: 120,
            rows: 40,
        };
        let mut wire = encode_frame(&msg1)?;
        wire.extend_from_slice(&encode_frame(&msg2)?);

        let (mut tx, rx) = tokio::io::duplex(64);
        let mut reader = FrameReader::new(rx);
        let (tick_tx, mut tick_rx) = tokio::sync::mpsc::channel::<()>(16);

        let writer = tokio::spawn(async move {
            for chunk in wire.chunks(7) {
                let _ = tx.write_all(chunk).await;
                let _ = tick_tx.send(()).await;
                tokio::task::yield_now().await;
            }
        });

        let mut decoded = Vec::new();
        loop {
            tokio::select! {
                Some(()) = tick_rx.recv() => {
                    // Intentionally cancels in-progress `reader.read_frame()` repeatedly.
                }
                res = reader.read_frame::<AgentRequest>() => {
                    match res? {
                        Some(frame) => decoded.push(frame),
                        None => break,
                    }
                }
            }
        }
        writer.await?;
        assert_eq!(decoded, vec![msg1, msg2]);
        Ok(())
    }
}
