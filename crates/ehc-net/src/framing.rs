use crate::NetError;
use ehc_core::wire::{decode_payload, encode_framed, MAX_WIRE_FRAME_LEN};
use quinn::{RecvStream, SendStream};
use serde::{de::DeserializeOwned, Serialize};

/// Write a length-prefixed `postcard` frame to a QUIC send stream.
pub async fn write_frame<T: Serialize>(send: &mut SendStream, msg: &T) -> Result<(), NetError> {
    let bytes = encode_framed(msg)?;
    send.write_all(&bytes).await?;
    Ok(())
}

/// Read a length-prefixed `postcard` frame from a QUIC receive stream.
/// Returns `Ok(None)` on clean EOF.
pub async fn read_frame<T: DeserializeOwned>(recv: &mut RecvStream) -> Result<Option<T>, NetError> {
    let mut len_buf = [0u8; 4];
    match recv.read_exact(&mut len_buf).await {
        Ok(()) => {}
        Err(quinn::ReadExactError::FinishedEarly(0)) => return Ok(None),
        Err(e) => return Err(NetError::ReadExact(e)),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > MAX_WIRE_FRAME_LEN {
        return Err(NetError::Protocol(format!(
            "frame length {} exceeds max {}",
            len, MAX_WIRE_FRAME_LEN
        )));
    }
    let mut payload = vec![0u8; len];
    recv.read_exact(&mut payload).await?;
    let msg = decode_payload(&payload)?;
    Ok(Some(msg))
}
