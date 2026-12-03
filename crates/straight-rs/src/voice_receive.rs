//! NodeLink voice-receive (experimental binary WebSocket).

use crate::{Error, NodeConfig, Result};
use bytes::Bytes;
use futures_util::StreamExt;
use straight_rs_model::{GuildId, UserId};
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;

/// Audio format advertised in a voice-receive frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum VoiceReceiveFormat {
    Opus = 0,
    Pcm = 2,
}

impl VoiceReceiveFormat {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Opus),
            2 => Some(Self::Pcm),
            _ => None,
        }
    }
}

/// Opcode of a voice-receive frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum VoiceReceiveOp {
    Start = 1,
    Stop = 2,
    Data = 3,
}

impl VoiceReceiveOp {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Start),
            2 => Some(Self::Stop),
            3 => Some(Self::Data),
            _ => None,
        }
    }
}

/// One decoded NodeLink voice-receive frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VoiceReceiveFrame {
    pub op: VoiceReceiveOp,
    pub format: VoiceReceiveFormat,
    pub guild_id: GuildId,
    pub user_id: UserId,
    pub ssrc: u32,
    pub timestamp: u32,
    pub payload: Bytes,
}

/// Live NodeLink voice-receive connection for one guild.
///
/// Dropping this handle aborts the reader task and closes the socket.
pub struct VoiceReceive {
    rx: mpsc::UnboundedReceiver<Result<VoiceReceiveFrame>>,
    _task: tokio::task::JoinHandle<()>,
}

impl VoiceReceive {
    pub(crate) async fn connect(
        cfg: &NodeConfig,
        guild: GuildId,
        user_id: UserId,
        client_name: &str,
    ) -> Result<Self> {
        let scheme = if cfg.secure { "wss" } else { "ws" };
        let mut req =
            format!("{scheme}://{}/v4/websocket/voice/{guild}", cfg.host).into_client_request()?;
        let h = req.headers_mut();
        h.insert(
            "Authorization",
            HeaderValue::from_str(&cfg.password)
                .map_err(|e| Error::Config(format!("invalid header value: {e}")))?,
        );
        h.insert(
            "User-Id",
            HeaderValue::from_str(&user_id.to_string())
                .map_err(|e| Error::Config(format!("invalid header value: {e}")))?,
        );
        h.insert(
            "Client-Name",
            HeaderValue::from_str(client_name)
                .map_err(|e| Error::Config(format!("invalid header value: {e}")))?,
        );
        let (mut ws, _) = tokio::time::timeout(cfg.request_timeout, connect_async(req))
            .await
            .map_err(|_| Error::Timeout)??;
        let (tx, rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            while let Some(frame) = ws.next().await {
                match frame {
                    Ok(Message::Binary(bin)) => match parse_frame(&bin) {
                        Ok(f) => {
                            if tx.send(Ok(f)).is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = tx.send(Err(e));
                            break;
                        }
                    },
                    Ok(Message::Close(_)) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });
        Ok(Self { rx, _task: task })
    }

    /// Receive the next frame, or `None` when the socket closed.
    pub async fn recv(&mut self) -> Option<Result<VoiceReceiveFrame>> {
        self.rx.recv().await
    }
}

/// Parse a NodeLink voice-receive binary frame.
pub fn parse_frame(data: &[u8]) -> Result<VoiceReceiveFrame> {
    if data.len() < 2 {
        return Err(Error::Config("voice-receive frame too short".into()));
    }
    let op = VoiceReceiveOp::from_u8(data[0])
        .ok_or_else(|| Error::Config(format!("unknown voice-receive opcode {}", data[0])))?;
    let format = VoiceReceiveFormat::from_u8(data[1])
        .ok_or_else(|| Error::Config(format!("unknown voice-receive format {}", data[1])))?;
    let mut offset = 2;
    let guild_raw = read_len_str(data, &mut offset)?;
    let user_raw = read_len_str(data, &mut offset)?;
    if data.len() < offset + 8 {
        return Err(Error::Config(
            "voice-receive frame missing ssrc/timestamp".into(),
        ));
    }
    let ssrc = u32::from_be_bytes(data[offset..offset + 4].try_into().unwrap());
    offset += 4;
    let timestamp = u32::from_be_bytes(data[offset..offset + 4].try_into().unwrap());
    offset += 4;
    let payload = Bytes::copy_from_slice(&data[offset..]);
    let guild_id = guild_raw
        .parse::<u64>()
        .map(GuildId)
        .map_err(|_| Error::Config(format!("invalid guild id in voice-receive: {guild_raw}")))?;
    let user_id = user_raw
        .parse::<u64>()
        .map(UserId)
        .map_err(|_| Error::Config(format!("invalid user id in voice-receive: {user_raw}")))?;
    Ok(VoiceReceiveFrame {
        op,
        format,
        guild_id,
        user_id,
        ssrc,
        timestamp,
        payload,
    })
}

fn read_len_str<'a>(data: &'a [u8], offset: &mut usize) -> Result<&'a str> {
    if *offset >= data.len() {
        return Err(Error::Config(
            "voice-receive frame truncated at length prefix".into(),
        ));
    }
    let len = data[*offset] as usize;
    *offset += 1;
    if data.len() < *offset + len {
        return Err(Error::Config(
            "voice-receive frame truncated at string".into(),
        ));
    }
    let s = std::str::from_utf8(&data[*offset..*offset + len])
        .map_err(|e| Error::Config(format!("invalid utf-8 in voice-receive: {e}")))?;
    *offset += len;
    Ok(s)
}

/// Build a binary voice-receive frame (tests and fixtures).
pub fn encode_frame(
    op: VoiceReceiveOp,
    format: VoiceReceiveFormat,
    guild: &str,
    user: &str,
    ssrc: u32,
    timestamp: u32,
    payload: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + 2 + guild.len() + user.len() + 8 + payload.len());
    out.push(op as u8);
    out.push(format as u8);
    out.push(guild.len() as u8);
    out.extend_from_slice(guild.as_bytes());
    out.push(user.len() as u8);
    out.extend_from_slice(user.as_bytes());
    out.extend_from_slice(&ssrc.to_be_bytes());
    out.extend_from_slice(&timestamp.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_data_frame() {
        let raw = encode_frame(
            VoiceReceiveOp::Data,
            VoiceReceiveFormat::Opus,
            "7",
            "9",
            0xAABB_CCDD,
            42,
            b"opus",
        );
        let f = parse_frame(&raw).unwrap();
        assert_eq!(f.op, VoiceReceiveOp::Data);
        assert_eq!(f.format, VoiceReceiveFormat::Opus);
        assert_eq!(f.guild_id, GuildId(7));
        assert_eq!(f.user_id, UserId(9));
        assert_eq!(f.ssrc, 0xAABB_CCDD);
        assert_eq!(f.timestamp, 42);
        assert_eq!(&f.payload[..], b"opus");
    }
}
