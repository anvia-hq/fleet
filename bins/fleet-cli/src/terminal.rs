use std::io;
use std::thread::JoinHandle;

#[cfg(unix)]
pub fn is_stdin_tty() -> bool {
    unix_tty::is_stdin_tty()
}

#[cfg(not(unix))]
pub fn is_stdin_tty() -> bool {
    false
}

#[cfg(unix)]
pub fn detect_terminal_size() -> Option<(u16, u16)> {
    unix_tty::detect_terminal_size()
}

#[cfg(not(unix))]
pub fn detect_terminal_size() -> Option<(u16, u16)> {
    None
}

/// RAII guard switching local stdin into raw terminal mode when attached to an interactive TTY,
/// restoring the original `termios` configuration unconditionally on drop.
pub struct RawTerminalGuard {
    #[cfg(unix)]
    original: Option<libc::termios>,
}

impl RawTerminalGuard {
    pub fn enter_if_tty() -> io::Result<Self> {
        #[cfg(unix)]
        {
            let original = unix_tty::enter_raw_mode_if_tty()?;
            Ok(Self { original })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {})
        }
    }
}

impl Drop for RawTerminalGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(orig) = self.original.take() {
            unix_tty::restore_termios(&orig);
        }
    }
}

/// Interruptible non-Tokio stdin reader backed by `libc::poll` + a wakeup pipe so interactive
/// `fleet shell` sessions exit immediately when the guest shell terminates without hanging
/// Tokio's blocking thread pool on an uninterruptible `read(0)`.
pub struct StdinPoller {
    #[cfg(unix)]
    wake_tx: Option<std::os::fd::OwnedFd>,
    thread: Option<JoinHandle<()>>,
}

impl StdinPoller {
    pub fn spawn() -> io::Result<(Self, tokio::sync::mpsc::Receiver<Vec<u8>>)> {
        let (tx, rx) = tokio::sync::mpsc::channel::<Vec<u8>>(32);
        #[cfg(unix)]
        {
            let (wake_rx, wake_tx) = unix_tty::create_wakeup_pipe()?;
            let thread = std::thread::Builder::new()
                .name("fleet-stdin-poller".into())
                .spawn(move || {
                    unix_tty::poll_stdin_loop(wake_rx, tx);
                })?;
            Ok((
                Self {
                    wake_tx: Some(wake_tx),
                    thread: Some(thread),
                },
                rx,
            ))
        }
        #[cfg(not(unix))]
        {
            let thread = std::thread::Builder::new()
                .name("fleet-stdin-poller".into())
                .spawn(move || {
                    use std::io::Read;
                    let mut stdin = std::io::stdin().lock();
                    let mut buf = [0u8; 4096];
                    loop {
                        match stdin.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if tx.blocking_send(buf[..n].to_vec()).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                })?;
            Ok((
                Self {
                    thread: Some(thread),
                },
                rx,
            ))
        }
    }

    pub fn stop(&mut self) {
        #[cfg(unix)]
        if let Some(wake_tx) = self.wake_tx.take() {
            unix_tty::signal_wakeup(&wake_tx);
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for StdinPoller {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(unix)]
#[allow(unsafe_code)]
mod unix_tty {
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    use tokio::sync::mpsc;

    pub(super) fn is_stdin_tty() -> bool {
        // SAFETY: `isatty` safely queries whether `STDIN_FILENO` refers to a terminal.
        unsafe { libc::isatty(libc::STDIN_FILENO) == 1 }
    }

    pub(super) fn detect_terminal_size() -> Option<(u16, u16)> {
        let mut ws: libc::winsize = libc::winsize {
            ws_row: 0,
            ws_col: 0,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        for fd in [libc::STDIN_FILENO, libc::STDOUT_FILENO] {
            // SAFETY: `TIOCGWINSZ` writes terminal geometry into `&mut ws` for a valid fd.
            if unsafe { libc::ioctl(fd, libc::TIOCGWINSZ as _, &mut ws) } == 0
                && ws.ws_col > 0
                && ws.ws_row > 0
            {
                return Some((ws.ws_col, ws.ws_row));
            }
        }
        None
    }

    pub(super) fn enter_raw_mode_if_tty() -> io::Result<Option<libc::termios>> {
        if !is_stdin_tty() {
            return Ok(None);
        }
        // SAFETY: `termios` is a plain C struct safely initialized via `tcgetattr`.
        let mut orig: libc::termios = unsafe { std::mem::zeroed() };
        // SAFETY: `STDIN_FILENO` is a verified TTY and `&mut orig` is valid.
        if unsafe { libc::tcgetattr(libc::STDIN_FILENO, &mut orig) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let mut raw = orig;
        // SAFETY: `cfmakeraw` mutates only the local `termios` copy.
        unsafe { libc::cfmakeraw(&mut raw) };
        // SAFETY: Applies raw mode to `STDIN_FILENO` after flushing pending output.
        if unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSADRAIN, &raw) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Some(orig))
    }

    pub(super) fn restore_termios(orig: &libc::termios) {
        // SAFETY: Restores previously captured valid `termios` settings on `STDIN_FILENO`.
        let _ = unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSADRAIN, orig) };
    }

    pub(super) fn create_wakeup_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
        let mut fds = [0 as libc::c_int; 2];
        // SAFETY: `fds` is a valid 2-element array for `libc::pipe`.
        if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: Both pipe fds are newly created valid descriptors owned exclusively here.
        let rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
        let wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };
        set_cloexec(rd.as_raw_fd())?;
        set_cloexec(wr.as_raw_fd())?;
        Ok((rd, wr))
    }

    pub(super) fn signal_wakeup(wake_tx: &OwnedFd) {
        let byte: u8 = 1;
        // SAFETY: Writing 1 byte to our owned wakeup pipe fd unblocks `poll()`.
        let _ = unsafe { libc::write(wake_tx.as_raw_fd(), (&byte as *const u8).cast(), 1) };
    }

    pub(super) fn poll_stdin_loop(wake_rx: OwnedFd, tx: mpsc::Sender<Vec<u8>>) {
        let mut buf = [0u8; 4096];
        loop {
            let mut pfds = [
                libc::pollfd {
                    fd: libc::STDIN_FILENO,
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: wake_rx.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            // SAFETY: `pfds` is a valid 2-entry `pollfd` slice for `libc::poll`.
            let rc = unsafe { libc::poll(pfds.as_mut_ptr(), 2, -1) };
            if rc < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            if pfds[1].revents != 0 {
                // Wakeup pipe signalled or closed -> exit promptly.
                break;
            }
            if (pfds[0].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
                // SAFETY: `buf` is valid writable memory of length `buf.len()`.
                let n =
                    unsafe { libc::read(libc::STDIN_FILENO, buf.as_mut_ptr().cast(), buf.len()) };
                if n < 0 {
                    if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    break;
                }
                if n == 0 {
                    break;
                }
                let count = usize::try_from(n).unwrap_or(0);
                if count > 0 && tx.blocking_send(buf[..count].to_vec()).is_err() {
                    break;
                }
            }
        }
    }

    fn set_cloexec(fd: libc::c_int) -> io::Result<()> {
        // SAFETY: `fd` is an open owned pipe file descriptor.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: Setting `FD_CLOEXEC` prevents pipe fds from leaking into child processes.
        if unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}
