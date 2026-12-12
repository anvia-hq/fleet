use std::path::Path;
use std::time::Duration;

use fleet_proto::codec::{FrameReader, write_frame};
use fleet_proto::{
    AgentRequest, AgentResponse, MAX_PTY_CHUNK_BYTES, MAX_PTY_DIMENSION, ProtoError,
    ProtoErrorCode, PtyOpenRequest,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;

const PTY_READ_CHUNK_BYTES: usize = 8192;
const PTY_CHANNEL_CAPACITY: usize = 32;
const PTY_CLOSE_GRACE: Duration = Duration::from_millis(500);

/// Managed proxy/CA env keys that a PTY request must never overwrite inside the guest.
const RESERVED_NET_ENV: &[&str] = &[
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "FTP_PROXY",
    "NO_PROXY",
    "SSL_CERT_FILE",
    "NODE_EXTRA_CA_CERTS",
    "CARGO_HTTP_CAINFO",
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
];

/// Runs a full-duplex interactive PTY session over an already-negotiated `fleet-proto` stream.
#[cfg(unix)]
pub async fn handle_pty<S>(
    stream: &mut S,
    req: PtyOpenRequest,
    default_cwd: Option<&Path>,
) -> Result<(), ProtoError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let req = req.normalized();
    let (program, args) = (&req.command[0], &req.command[1..]);

    let (master_fd, slave_fd) = match unix_pty::open_pty_pair(req.cols, req.rows) {
        Ok(pair) => pair,
        Err(err) => {
            write_frame(
                stream,
                &AgentResponse::Error {
                    code: ProtoErrorCode::ExecFailed,
                    message: format!("failed allocating PTY: {err}"),
                },
            )
            .await?;
            return Ok(());
        }
    };

    // Clone master FDs BEFORE spawning the child or advertising `PtyOpened` so `EMFILE`
    // fails cleanly before the client thinks a PTY session is active.
    let (master_for_reader, master_for_writer) =
        match (master_fd.try_clone(), master_fd.try_clone()) {
            (Ok(r), Ok(w)) => (r, w),
            (Err(err), _) | (_, Err(err)) => {
                write_frame(
                    stream,
                    &AgentResponse::Error {
                        code: ProtoErrorCode::Internal,
                        message: format!("failed cloning PTY master fd: {err}"),
                    },
                )
                .await?;
                return Ok(());
            }
        };

    let mut child = match unix_pty::spawn_pty_child(program, args, &req, default_cwd, slave_fd) {
        Ok(child) => child,
        Err(err) => {
            write_frame(
                stream,
                &AgentResponse::Error {
                    code: ProtoErrorCode::ExecFailed,
                    message: format!("failed spawning PTY process '{program}': {err}"),
                },
            )
            .await?;
            return Ok(());
        }
    };
    let child_pid = child.id();
    let _pid_guard = child_pid.map(crate::init::OwnedPidGuard::track);

    write_frame(stream, &AgentResponse::PtyOpened).await?;

    let (out_tx, mut out_rx) = mpsc::channel::<Vec<u8>>(PTY_CHANNEL_CAPACITY);
    let reader_task = tokio::task::spawn_blocking(move || {
        use std::io::Read;
        let mut file = std::fs::File::from(master_for_reader);
        let mut buf = vec![0u8; PTY_READ_CHUNK_BYTES];
        loop {
            match file.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    if out_tx.blocking_send(buf[..n].to_vec()).is_err() {
                        break;
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                // On Linux, closing the slave side causes EIO on master read; treat as clean EOF.
                Err(_) => break,
            }
        }
    });

    let (in_tx, mut in_rx) = mpsc::channel::<Vec<u8>>(PTY_CHANNEL_CAPACITY);
    let writer_task = tokio::task::spawn_blocking(move || {
        use std::io::Write;
        let mut file = std::fs::File::from(master_for_writer);
        while let Some(chunk) = in_rx.blocking_recv() {
            if file.write_all(&chunk).is_err() {
                break;
            }
        }
    });

    let (stream_rd, mut stream_wr) = tokio::io::split(stream);
    let mut frame_reader = FrameReader::new(stream_rd);
    let mut client_closed = false;
    let mut pty_in_closed = false;
    let mut write_err: Option<ProtoError> = None;

    loop {
        tokio::select! {
            maybe_out = out_rx.recv() => {
                match maybe_out {
                    Some(data) => {
                        if let Err(err) = write_frame(&mut stream_wr, &AgentResponse::PtyOutput { data }).await {
                            client_closed = true;
                            write_err = Some(err);
                            break;
                        }
                    }
                    None => break,
                }
            }
            frame_res = frame_reader.read_frame::<AgentRequest>(), if !pty_in_closed => {
                match frame_res {
                    Ok(Some(AgentRequest::PtyInput { data })) => {
                        if data.len() > MAX_PTY_CHUNK_BYTES {
                            let _ = write_frame(
                                &mut stream_wr,
                                &AgentResponse::Error {
                                    code: ProtoErrorCode::InvalidRequest,
                                    message: format!(
                                        "pty input chunk ({} bytes) exceeds maximum ({MAX_PTY_CHUNK_BYTES})",
                                        data.len()
                                    ),
                                },
                            )
                            .await;
                            client_closed = true;
                            break;
                        }
                        if !data.is_empty() && in_tx.send(data).await.is_err() {
                            // Writer exited because child closed slave side; keep draining `out_rx`
                            // so trailing output and `PtyExit` are never lost.
                            pty_in_closed = true;
                        }
                    }
                    Ok(Some(AgentRequest::PtyResize { cols, rows })) => {
                        let c = cols.clamp(1, MAX_PTY_DIMENSION);
                        let r = rows.clamp(1, MAX_PTY_DIMENSION);
                        let _ = unix_pty::set_pty_winsize(&master_fd, c, r);
                    }
                    Ok(Some(AgentRequest::PtyClose)) | Ok(None) | Err(_) => {
                        client_closed = true;
                        break;
                    }
                    Ok(Some(_other)) => {
                        let _ = write_frame(
                            &mut stream_wr,
                            &AgentResponse::Error {
                                code: ProtoErrorCode::InvalidRequest,
                                message: "unexpected request during active PTY session".into(),
                            },
                        )
                        .await;
                        client_closed = true;
                        break;
                    }
                }
            }
        }
    }

    drop(in_tx);
    drop(out_rx);

    let exit_code = if client_closed {
        terminate_pty_child(&mut child, child_pid).await;
        0
    } else {
        match child.wait().await {
            Ok(status) => unix_pty::exit_code_from_status(status),
            Err(_) => -1,
        }
    };

    drop(master_fd);
    let _ = tokio::time::timeout(Duration::from_secs(1), reader_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(1), writer_task).await;

    if let Some(err) = write_err {
        return Err(err);
    }
    if !client_closed {
        write_frame(&mut stream_wr, &AgentResponse::PtyExit { exit_code }).await?;
    }
    Ok(())
}

#[cfg(unix)]
async fn terminate_pty_child(child: &mut tokio::process::Child, pid: Option<u32>) {
    if let Some(raw_pid) = pid {
        unix_pty::kill_process_group(raw_pid, libc::SIGHUP);
    }
    if matches!(
        tokio::time::timeout(PTY_CLOSE_GRACE, child.wait()).await,
        Ok(Ok(_))
    ) {
        return;
    }
    if let Some(raw_pid) = pid {
        unix_pty::kill_process_group(raw_pid, libc::SIGKILL);
    }
    let _ = child.kill().await;
    let _ = tokio::time::timeout(PTY_CLOSE_GRACE, child.wait()).await;
}

#[cfg(not(unix))]
pub async fn handle_pty<S>(
    stream: &mut S,
    _req: PtyOpenRequest,
    _default_cwd: Option<&Path>,
) -> Result<(), ProtoError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    write_frame(
        stream,
        &AgentResponse::Error {
            code: ProtoErrorCode::ExecFailed,
            message: "PTY is only supported on Unix guests".into(),
        },
    )
    .await?;
    Ok(())
}

#[cfg(unix)]
#[allow(unsafe_code)]
mod unix_pty {
    use std::ffi::CString;
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::process::ExitStatusExt;
    use std::path::Path;
    use std::process::{ExitStatus, Stdio};

    use fleet_proto::PtyOpenRequest;
    use tokio::process::{Child, Command};

    use super::RESERVED_NET_ENV;

    pub(super) fn open_pty_pair(cols: u16, rows: u16) -> io::Result<(OwnedFd, OwnedFd)> {
        // Open `/dev/ptmx` directly with `O_CLOEXEC` so concurrent spawns in the multi-threaded
        // Tokio runtime can never inherit this PTY master fd during a non-atomic `fcntl` window.
        // SAFETY: `c"/dev/ptmx"` is a static NUL-terminated path; `open` returns a new fd or -1.
        let master_raw = unsafe {
            libc::open(
                c"/dev/ptmx".as_ptr(),
                libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC,
            )
        };
        if master_raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `master_raw` is a newly created valid fd owned exclusively here.
        let master_fd = unsafe { OwnedFd::from_raw_fd(master_raw) };

        // SAFETY: `master_fd` is a valid open PTY master fd.
        if unsafe { libc::grantpt(master_fd.as_raw_fd()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `master_fd` is a valid open PTY master fd.
        if unsafe { libc::unlockpt(master_fd.as_raw_fd()) } != 0 {
            return Err(io::Error::last_os_error());
        }

        let slave_path = slave_pty_path(master_fd.as_raw_fd())?;
        // SAFETY: `slave_path` is a NUL-terminated CString; `open` returns a new fd or -1.
        let slave_raw = unsafe {
            libc::open(
                slave_path.as_ptr(),
                libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC,
            )
        };
        if slave_raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `slave_raw` is a newly created valid fd owned exclusively here.
        let slave_fd = unsafe { OwnedFd::from_raw_fd(slave_raw) };

        set_pty_winsize(&master_fd, cols, rows)?;
        Ok((master_fd, slave_fd))
    }

    pub(super) fn set_pty_winsize(master_fd: &OwnedFd, cols: u16, rows: u16) -> io::Result<()> {
        let ws = libc::winsize {
            ws_row: rows,
            ws_col: cols,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        // SAFETY: `master_fd` is a valid PTY master fd and `&ws` points to a valid `winsize`.
        let rc = unsafe { libc::ioctl(master_fd.as_raw_fd(), libc::TIOCSWINSZ as _, &ws) };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub(super) fn spawn_pty_child(
        program: &str,
        args: &[String],
        req: &PtyOpenRequest,
        default_cwd: Option<&Path>,
        slave_fd: OwnedFd,
    ) -> io::Result<Child> {
        let stdin_fd = slave_fd.try_clone()?;
        let stdout_fd = slave_fd.try_clone()?;
        let stderr_fd = slave_fd;

        let mut cmd = Command::new(program);
        cmd.args(args)
            .stdin(Stdio::from(stdin_fd))
            .stdout(Stdio::from(stdout_fd))
            .stderr(Stdio::from(stderr_fd))
            .kill_on_drop(true);

        if let Some(cwd) = &req.cwd {
            cmd.current_dir(cwd);
        } else if let Some(default_dir) = default_cwd {
            if default_dir.is_dir() {
                cmd.current_dir(default_dir);
            }
        }

        if std::env::var_os("PATH").is_none() && !req.env.contains_key("PATH") {
            cmd.env("PATH", crate::init::DEFAULT_GUEST_PATH);
        }
        if let Some(term) = &req.term {
            if !req.env.contains_key("TERM") {
                cmd.env("TERM", term);
            }
        }
        for (k, v) in &req.env {
            // Defense-in-depth: never allow a PTY request to overwrite host-managed proxy/CA env.
            if RESERVED_NET_ENV
                .iter()
                .any(|reserved| k.eq_ignore_ascii_case(reserved))
            {
                continue;
            }
            cmd.env(k, v);
        }

        // SAFETY: `pre_exec` runs between `fork` and `exec` using only async-signal-safe
        // `setsid()` and `ioctl(0, TIOCSCTTY, 0)` to attach the slave PTY as controlling TTY.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() < 0 {
                    return Err(io::Error::last_os_error());
                }
                if libc::ioctl(0, libc::TIOCSCTTY as _, 0 as libc::c_int) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }

        cmd.spawn()
    }

    pub(super) fn kill_process_group(pid: u32, sig: libc::c_int) {
        if let Ok(pgid) = i32::try_from(pid) {
            if pgid > 0 {
                // SAFETY: The PTY child is a session leader (`setsid()`), so `-pgid` targets only its group.
                let _ = unsafe { libc::kill(-pgid, sig) };
            }
        }
    }

    pub(super) fn exit_code_from_status(status: ExitStatus) -> i32 {
        if let Some(code) = status.code() {
            return code;
        }
        if let Some(sig) = status.signal() {
            return 128 + sig;
        }
        -1
    }

    #[cfg(target_os = "linux")]
    fn slave_pty_path(master_fd: libc::c_int) -> io::Result<CString> {
        let mut pty_num: libc::c_uint = 0;
        // SAFETY: `TIOCGPTN` writes a `c_uint` PTY index on a valid Linux PTY master fd.
        let rc = unsafe { libc::ioctl(master_fd, libc::TIOCGPTN as _, &mut pty_num) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        CString::new(format!("/dev/pts/{pty_num}"))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid pts path"))
    }

    #[cfg(target_os = "macos")]
    fn slave_pty_path(master_fd: libc::c_int) -> io::Result<CString> {
        let mut buf = [0u8; 128];
        // SAFETY: `TIOCPTYGNAME` writes a NUL-terminated slave path of <=128 bytes into `buf`.
        let rc = unsafe { libc::ioctl(master_fd, libc::TIOCPTYGNAME as _, buf.as_mut_ptr()) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        let nul = buf
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "unterminated pty name"))?;
        CString::new(&buf[..nul])
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid pty name"))
    }

    #[cfg(all(unix, not(target_os = "linux"), not(target_os = "macos")))]
    fn slave_pty_path(master_fd: libc::c_int) -> io::Result<CString> {
        let mut buf = [0u8; 128];
        // SAFETY: `ptsname_r` writes a NUL-terminated slave path into `buf`.
        let rc = unsafe {
            libc::ptsname_r(
                master_fd,
                buf.as_mut_ptr().cast::<libc::c_char>(),
                buf.len(),
            )
        };
        if rc != 0 {
            return Err(io::Error::from_raw_os_error(rc));
        }
        let nul = buf
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "unterminated pty name"))?;
        CString::new(&buf[..nul])
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid pty name"))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::sync::Arc;

    use fleet_proto::codec::{read_frame, write_frame};
    use fleet_proto::{AgentRequest, AgentResponse, PROTOCOL_VERSION, PtyOpenRequest};

    use crate::{AgentState, serve_stream};

    #[tokio::test]
    async fn pty_session_runs_interactive_shell_supports_resize_and_returns_exit_code()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut client, server) = tokio::io::duplex(32 * 1024);
        let state = Arc::new(AgentState::new());
        let server_task = tokio::spawn(serve_stream(server, state));

        write_frame(
            &mut client,
            &AgentRequest::Hello {
                protocol_version: PROTOCOL_VERSION,
            },
        )
        .await?;
        let ack = read_frame::<_, AgentResponse>(&mut client).await?;
        assert!(matches!(ack, Some(AgentResponse::HelloAck { .. })));

        let req = PtyOpenRequest::new_shell(90, 30);
        write_frame(&mut client, &AgentRequest::PtyOpen(req)).await?;
        let opened = read_frame::<_, AgentResponse>(&mut client).await?;
        assert!(matches!(opened, Some(AgentResponse::PtyOpened)));

        write_frame(
            &mut client,
            &AgentRequest::PtyResize {
                cols: 123,
                rows: 45,
            },
        )
        .await?;
        write_frame(
            &mut client,
            &AgentRequest::PtyInput {
                data: b"stty size; echo PTY_OK_42; exit 7\n".to_vec(),
            },
        )
        .await?;

        let mut output = Vec::new();
        let exit_code = loop {
            match read_frame::<_, AgentResponse>(&mut client).await? {
                Some(AgentResponse::PtyOutput { data }) => output.extend_from_slice(&data),
                Some(AgentResponse::PtyExit { exit_code }) => break exit_code,
                other => return Err(format!("unexpected PTY response: {other:?}").into()),
            }
        };

        let text = String::from_utf8_lossy(&output);
        assert_eq!(exit_code, 7);
        assert!(
            text.contains("PTY_OK_42"),
            "expected PTY_OK_42 in output: {text:?}"
        );
        assert!(
            text.contains("45 123"),
            "expected resized stty size '45 123' in output: {text:?}"
        );

        let _ = server_task.await??;
        Ok(())
    }
}
