use tracing::info;

/// Performs minimal guest bootstrap checks when running as PID 1 inside Linux microVMs.
pub fn bootstrap_pid1() {
    #[cfg(target_os = "linux")]
    {
        if std::process::id() == 1 {
            info!("fleet-agent initialized as guest PID 1");
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        info!("fleet-agent running in non-Linux host/dev mode");
    }
}
