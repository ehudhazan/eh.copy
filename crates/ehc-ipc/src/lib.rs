//! Local IPC server and client for `ehcopy attach` / detach
//! (Unix domain socket on Linux/Unix, Named Pipe on Windows) using `ehc_core::types::ControlMessage`.

use ehc_core::types::{ControlMessage, TelemetrySnapshot};
use ehc_core::wire::{decode_payload, encode_framed, MAX_WIRE_FRAME_LEN};
use std::path::{Path, PathBuf};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, watch};

#[derive(Debug, Error)]
pub enum IpcError {
    #[error("core error: {0}")]
    Core(#[from] ehc_core::CoreError),
    #[error("IPC frame exceeds max length: {0}")]
    FrameTooLarge(usize),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

pub fn ipc_socket_path(state_dir: &Path) -> PathBuf {
    state_dir.join("ehcopy.sock")
}

#[cfg(windows)]
pub fn ipc_pipe_name(state_dir: &Path) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in state_dir.to_string_lossy().as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!(r"\\.\pipe\ehcopy-{:016x}", hash)
}

async fn write_ipc_msg<W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg: &ControlMessage,
) -> Result<(), IpcError> {
    let bytes = encode_framed(msg)?;
    writer.write_all(&bytes).await?;
    writer.flush().await?;
    Ok(())
}

async fn read_ipc_msg<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<ControlMessage>, IpcError> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(IpcError::Io(e)),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > MAX_WIRE_FRAME_LEN {
        return Err(IpcError::FrameTooLarge(len));
    }
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await?;
    Ok(Some(decode_payload(&payload)?))
}

async fn serve_stream<S>(
    stream: S,
    mut telemetry_rx: watch::Receiver<TelemetrySnapshot>,
    cmd_tx: mpsc::Sender<ControlMessage>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);

    // Send initial snapshot immediately upon attach
    let initial = telemetry_rx.borrow().clone();
    if write_ipc_msg(&mut writer, &ControlMessage::Telemetry(Box::new(initial)))
        .await
        .is_err()
    {
        return;
    }

    let writer_task = tokio::spawn(async move {
        while telemetry_rx.changed().await.is_ok() {
            let snap = telemetry_rx.borrow().clone();
            if write_ipc_msg(&mut writer, &ControlMessage::Telemetry(Box::new(snap)))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    while let Ok(Some(msg)) = read_ipc_msg(&mut reader).await {
        if cmd_tx.send(msg).await.is_err() {
            break;
        }
    }

    writer_task.abort();
}

pub struct IpcServerHandle {
    socket_path: PathBuf,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for IpcServerHandle {
    fn drop(&mut self) {
        self.task.abort();
        #[cfg(unix)]
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

pub struct IpcServer;

impl IpcServer {
    #[cfg(unix)]
    pub fn start(
        state_dir: &Path,
        telemetry_rx: watch::Receiver<TelemetrySnapshot>,
        cmd_tx: mpsc::Sender<ControlMessage>,
    ) -> Result<IpcServerHandle, IpcError> {
        std::fs::create_dir_all(state_dir)?;
        let sock_path = ipc_socket_path(state_dir);
        if sock_path.exists() {
            let _ = std::fs::remove_file(&sock_path);
        }
        let listener = tokio::net::UnixListener::bind(&sock_path)?;
        let path_clone = sock_path.clone();

        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let rx = telemetry_rx.clone();
                let tx = cmd_tx.clone();
                tokio::spawn(serve_stream(stream, rx, tx));
            }
        });

        Ok(IpcServerHandle {
            socket_path: path_clone,
            task,
        })
    }

    #[cfg(windows)]
    pub fn start(
        state_dir: &Path,
        telemetry_rx: watch::Receiver<TelemetrySnapshot>,
        cmd_tx: mpsc::Sender<ControlMessage>,
    ) -> Result<IpcServerHandle, IpcError> {
        use tokio::net::windows::named_pipe::ServerOptions;
        std::fs::create_dir_all(state_dir)?;
        let pipe_name = ipc_pipe_name(state_dir);
        let first_server = ServerOptions::new()
            .first_pipe_instance(true)
            .create(&pipe_name)?;

        let task = tokio::spawn(async move {
            let mut server = first_server;
            loop {
                if server.connect().await.is_err() {
                    break;
                }
                let connected = server;
                let rx = telemetry_rx.clone();
                let tx = cmd_tx.clone();
                tokio::spawn(serve_stream(connected, rx, tx));

                match ServerOptions::new().create(&pipe_name) {
                    Ok(next) => server = next,
                    Err(_) => break,
                }
            }
        });

        Ok(IpcServerHandle {
            socket_path: ipc_socket_path(state_dir),
            task,
        })
    }
}

pub struct IpcClient {
    reader: Box<dyn AsyncRead + Unpin + Send>,
    writer: Box<dyn AsyncWrite + Unpin + Send>,
}

impl IpcClient {
    #[cfg(unix)]
    pub async fn connect(state_dir: &Path) -> Result<Self, IpcError> {
        let sock_path = ipc_socket_path(state_dir);
        let stream = tokio::net::UnixStream::connect(&sock_path).await?;
        let (r, w) = tokio::io::split(stream);
        Ok(Self {
            reader: Box::new(r),
            writer: Box::new(w),
        })
    }

    #[cfg(windows)]
    pub async fn connect(state_dir: &Path) -> Result<Self, IpcError> {
        use tokio::net::windows::named_pipe::ClientOptions;
        let pipe_name = ipc_pipe_name(state_dir);
        let client = ClientOptions::new().open(&pipe_name)?;
        let (r, w) = tokio::io::split(client);
        Ok(Self {
            reader: Box::new(r),
            writer: Box::new(w),
        })
    }

    pub async fn send(&mut self, msg: &ControlMessage) -> Result<(), IpcError> {
        write_ipc_msg(&mut self.writer, msg).await
    }

    pub async fn recv(&mut self) -> Result<Option<ControlMessage>, IpcError> {
        read_ipc_msg(&mut self.reader).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ehc_core::types::ResourceLimits;

    #[tokio::test]
    async fn test_ipc_attach_detach_and_commands() {
        let dir = tempfile::tempdir().unwrap();
        let (tel_tx, tel_rx) = watch::channel(TelemetrySnapshot {
            total_files: 42,
            ..TelemetrySnapshot::default()
        });
        let (cmd_tx, mut cmd_rx) = mpsc::channel(16);

        let _server = IpcServer::start(dir.path(), tel_rx, cmd_tx).unwrap();

        // First attach
        let mut client = IpcClient::connect(dir.path()).await.unwrap();
        let first = client.recv().await.unwrap().expect("initial snapshot");
        match first {
            ControlMessage::Telemetry(snap) => assert_eq!(snap.total_files, 42),
            other => panic!("unexpected msg: {:?}", other),
        }

        // Push telemetry update
        let _ = tel_tx.send(TelemetrySnapshot {
            total_files: 42,
            completed_files: 10,
            ..TelemetrySnapshot::default()
        });
        let second = client.recv().await.unwrap().expect("updated snapshot");
        match second {
            ControlMessage::Telemetry(snap) => assert_eq!(snap.completed_files, 10),
            other => panic!("unexpected msg: {:?}", other),
        }

        // Send live limit update & pause
        client
            .send(&ControlMessage::SetLimits(ResourceLimits {
                max_speed_bps: Some(50 * 1024 * 1024),
                max_ram_bytes: 128 * 1024 * 1024,
                max_cpu_percent: 60,
            }))
            .await
            .unwrap();
        client.send(&ControlMessage::Pause).await.unwrap();

        assert!(matches!(
            cmd_rx.recv().await,
            Some(ControlMessage::SetLimits(_))
        ));
        assert!(matches!(cmd_rx.recv().await, Some(ControlMessage::Pause)));

        // Detach and re-attach cleanly
        drop(client);
        let mut client2 = IpcClient::connect(dir.path()).await.unwrap();
        let reattached = client2.recv().await.unwrap().expect("reattach snapshot");
        assert!(matches!(reattached, ControlMessage::Telemetry(_)));
    }
}
