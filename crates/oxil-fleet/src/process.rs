//! `oxil-server` child process construction, logging, and shutdown.

use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::config::SeatConfig;
use crate::error::{FleetError, io_error};

/// Options for running the fleet supervisor.
#[derive(Debug, Clone)]
pub struct RunOptions {
    /// Path to the `oxil-server` binary spawned for each seat.
    pub server_bin: PathBuf,
    /// Host interface for the supervisor's public seat listeners.
    pub bind_host: String,
    /// Extra environment variables injected into every seat child.
    pub child_env: Vec<(String, OsString)>,
}

/// Builds the `oxil-server` argument list for a seat on an internal port.
///
/// The declared `ctx` is scheduler metadata: `oxil-server` derives its context
/// window from the checkpoint and has no override flag, so it is validated
/// and reported but not passed on the command line.
#[must_use]
pub fn build_server_args(seat: &SeatConfig, port: u16) -> Vec<String> {
    let mut args = vec![
        "--model-dir".to_owned(),
        seat.model_dir.to_string_lossy().into_owned(),
        "--host".to_owned(),
        "127.0.0.1".to_owned(),
        "--port".to_owned(),
        port.to_string(),
        "--kv-quant".to_owned(),
        seat.kv_tier.as_arg().to_owned(),
    ];
    if let Some(draft) = &seat.draft_dir {
        args.push("--dflash-dir".to_owned());
        args.push(draft.to_string_lossy().into_owned());
    }
    args.extend(seat.flags.iter().cloned());
    args
}

/// Returns the directory that receives per-seat child logs.
pub(crate) fn log_dir() -> Result<PathBuf, FleetError> {
    if let Some(dir) = std::env::var_os("OXIL_FLEET_LOG_DIR")
        && !dir.is_empty()
    {
        let path = PathBuf::from(dir);
        fs::create_dir_all(&path)
            .map_err(|err| io_error(format!("cannot create {}", path.display()), err))?;
        return Ok(path);
    }
    let base = if let Some(home) = std::env::var_os("HOME") {
        PathBuf::from(home)
            .join(".cache")
            .join("oxil-hypic")
            .join("fleet")
    } else {
        PathBuf::from(".oxil-fleet")
    };
    fs::create_dir_all(&base)
        .map_err(|err| io_error(format!("cannot create {}", base.display()), err))?;
    Ok(base)
}

/// Spawns one `oxil-server` child for a seat, logging stdout and stderr.
pub(crate) fn spawn_child(
    seat_id: &str,
    seat: &SeatConfig,
    port: u16,
    options: &RunOptions,
    log_dir: &Path,
) -> Result<Child, FleetError> {
    let log_path = log_dir.join(format!("seat-{}.log", sanitize_id(seat_id)));
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .map_err(|err| io_error(format!("cannot open {}", log_path.display()), err))?;
    let log_err = log
        .try_clone()
        .map_err(|err| io_error("cannot clone log handle", err))?;

    let mut command = Command::new(&options.server_bin);
    for (key, value) in &options.child_env {
        command.env(key, value);
    }
    command
        .args(build_server_args(seat, port))
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log_err));
    command.spawn().map_err(|err| {
        io_error(
            format!(
                "cannot spawn {} for seat {seat_id}",
                options.server_bin.display()
            ),
            err,
        )
    })
}

/// Picks a free loopback port for a child process by binding port zero.
pub(crate) fn reserve_internal_port() -> Result<u16, FleetError> {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0))
        .map_err(|err| io_error("cannot reserve an internal port", err))?;
    let address = listener
        .local_addr()
        .map_err(|err| io_error("cannot read the reserved port", err))?;
    drop(listener);
    Ok(address.port())
}

/// Waits until the child's `/health` responds 200, or the child exits.
pub(crate) fn wait_healthy(
    child: &mut Child,
    seat_id: &str,
    port: u16,
    timeout: Duration,
) -> Result<(), FleetError> {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                return Err(FleetError::Message(format!(
                    "seat {seat_id} exited during startup ({status})"
                )));
            }
            Ok(None) => {}
            Err(err) => {
                return Err(io_error(format!("cannot poll seat {seat_id}"), err));
            }
        }
        if crate::http::health_ok(port) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(FleetError::Message(format!(
                "seat {seat_id} did not become healthy within {}s",
                timeout.as_secs()
            )));
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Sends `SIGINT` for a graceful exit, escalates to `SIGKILL` after 10s.
pub(crate) fn stop_child(mut child: Child) {
    let pid = child.id().to_string();
    let _ = Command::new("/bin/kill")
        .args(["-INT", &pid])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return,
            Ok(None) => {}
            Err(_) => break,
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn sanitize_id(id: &str) -> String {
    id.chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}
