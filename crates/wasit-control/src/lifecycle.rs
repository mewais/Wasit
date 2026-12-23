//! Starting and stopping a local daemon.
//!
//! The daemon contract: `serve` takes [`StartingLock::try_acquire`] on its endpoint path, then
//! [`bind_local_exclusive`]. When either is held by another process it exits with
//! [`EXIT_ANOTHER_INSTANCE`] and writes nothing on stdout. Otherwise, once it accepts
//! connections, it writes one [`Readiness`] line ([`write_readiness`]) and then drops the
//! starting lock. [`start_detached`] is the starter's half of that contract; [`stop_daemon`]
//! asks a running daemon to exit and waits until its instance lock is free.
//!
//! [`StartingLock::try_acquire`]: crate::StartingLock::try_acquire
//! [`bind_local_exclusive`]: crate::bind_local_exclusive

use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

use crate::client::{ClientOptions, ControlClient};
use crate::connection::RequestOpts;
use crate::error::ConnectError;
use crate::transport::{wait_until_started, Endpoint, InstanceLock};
use crate::wire::Hello;

/// A daemon's exit status when another instance holds its lock or is starting.
pub const EXIT_ANOTHER_INSTANCE: u8 = 3;

/// The one line a daemon writes on stdout once it accepts connections.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Readiness {
    pub ready: bool,
    pub pid: u32,
    pub endpoint: String,
    /// Whatever else the daemon reports (kept as written).
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

/// Write `r` as one JSON line on this process's stdout and flush it.
pub async fn write_readiness(r: &Readiness) -> io::Result<()> {
    let mut line = serde_json::to_vec(r).map_err(io::Error::other)?;
    line.push(b'\n');
    let mut out = tokio::io::stdout();
    out.write_all(&line).await?;
    out.flush().await
}

/// What to start: `exe args…`, its stderr appended to `log` (cut when larger than
/// `log_max_bytes`), serving the endpoint of `socket`.
#[derive(Debug, Clone)]
pub struct StartSpec {
    pub exe: PathBuf,
    pub args: Vec<OsString>,
    /// Environment set on the daemon on top of the starter's own (which it inherits).
    pub env: Vec<(OsString, OsString)>,
    pub log: PathBuf,
    pub log_max_bytes: u64,
    pub socket: PathBuf,
}

/// How a start ended well.
#[derive(Debug, Clone, PartialEq)]
pub enum Started {
    /// The started daemon is ready.
    Ready(Readiness),
    /// Another start won the lock and is now ready: dial the endpoint once.
    AnotherStarted,
}

/// Which step of a start failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartFailure {
    LogOpenFailed,
    SpawnFailed,
    NoStdout,
    ReadFailed,
    ExitedBeforeReady,
    BadReadiness,
}

/// A start that failed: the step, the daemon's exit code when it exited, and the cause.
#[derive(Debug, thiserror::Error)]
#[error("{reason:?}: {cause}")]
pub struct StartFailed {
    pub reason: StartFailure,
    pub exit: Option<i32>,
    #[source]
    pub cause: io::Error,
}

impl StartFailed {
    fn new(reason: StartFailure, cause: io::Error) -> Self {
        StartFailed {
            reason,
            exit: None,
            cause,
        }
    }
}

/// Open a daemon's stderr file: append, private to the owner (an older, wider file is
/// tightened), and cut to nothing first when it is larger than `max` bytes. Creates the parent
/// directory. Blocking.
pub fn open_log(path: &Path, max: u64) -> io::Result<File> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    if std::fs::metadata(path).is_ok_and(|m| m.len() > max) {
        // A handle of its own: an append-only one may not set the file's length (Windows).
        drop(wasit_diag::private::open(path, |o| {
            o.write(true).truncate(true);
        })?);
    }
    wasit_diag::private::open(path, |o| {
        o.append(true);
    })
}

/// Start `spec` detached and wait for its readiness line.
///
/// No deadline: a daemon may take long to become ready, and dropping the future cancels the
/// wait (not the daemon). A daemon that exits with [`EXIT_ANOTHER_INSTANCE`] without a line lost
/// to another start; then this waits until that start is ready ([`wait_until_started`]) and
/// returns [`Started::AnotherStarted`].
pub async fn start_detached(spec: StartSpec) -> Result<Started, StartFailed> {
    let (log_path, max) = (spec.log.clone(), spec.log_max_bytes);
    let log = tokio::task::spawn_blocking(move || open_log(&log_path, max))
        .await
        .map_err(io::Error::other)
        .and_then(|r| r)
        .map_err(|e| StartFailed::new(StartFailure::LogOpenFailed, e))?;
    let mut cmd = wasit_process::detached_command(&spec.exe);
    cmd.args(&spec.args)
        .envs(spec.env.iter().map(|(k, v)| (k, v)))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::from(log));
    let mut child = wasit_process::spawn_detached(&mut cmd)
        .map_err(|e| StartFailed::new(StartFailure::SpawnFailed, e))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| StartFailed::new(StartFailure::NoStdout, io::Error::other("no stdout")))?;
    let mut line = String::new();
    tokio::io::BufReader::new(stdout)
        .read_line(&mut line)
        .await
        .map_err(|e| StartFailed::new(StartFailure::ReadFailed, e))?;
    if !line.is_empty() {
        // The daemon outlives this handle: it is detached, and dropping does not kill it.
        drop(child);
        return match serde_json::from_str::<Readiness>(line.trim()) {
            Ok(r) if r.ready => Ok(Started::Ready(r)),
            Ok(_) => Err(StartFailed::new(
                StartFailure::BadReadiness,
                io::Error::other("the daemon reported it is not ready"),
            )),
            Err(e) => Err(StartFailed::new(
                StartFailure::BadReadiness,
                io::Error::new(io::ErrorKind::InvalidData, e),
            )),
        };
    }
    // EOF without a line: the daemon is on its way out; its exit status says why.
    let status = child
        .wait()
        .await
        .map_err(|e| StartFailed::new(StartFailure::ReadFailed, e))?;
    if status.code() == Some(i32::from(EXIT_ANOTHER_INSTANCE)) {
        wait_until_started(&spec.socket)
            .await
            .map_err(|e| StartFailed::new(StartFailure::ReadFailed, e))?;
        return Ok(Started::AnotherStarted);
    }
    Err(StartFailed {
        reason: StartFailure::ExitedBeforeReady,
        exit: status.code(),
        cause: io::Error::other(format!(
            "the daemon exited ({status}) before it was ready; see {}",
            spec.log.display()
        )),
    })
}

/// What to stop: the daemon at `endpoint` holding the instance lock `lock`, asked with
/// `method(params)` under `hello`.
#[derive(Debug, Clone)]
pub struct StopSpec {
    pub endpoint: Endpoint,
    pub lock: PathBuf,
    pub hello: Hello,
    pub method: &'static str,
    pub params: Value,
}

/// Progress of a stop, in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopStep {
    /// The daemon answered the request, or closed the connection instead.
    Acked,
    /// The daemon's connection closed.
    Closed,
    /// The instance lock is free: the daemon is gone.
    LockFree,
}

/// How a stop ended well.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stopped {
    Stopped,
    /// Nothing listened at the endpoint.
    NotRunning,
}

#[derive(Debug, thiserror::Error)]
pub enum StopError {
    /// Something answers at the endpoint but the connection failed (a refusal included).
    #[error("cannot reach the daemon: {0}")]
    Unreachable(ConnectError),
    /// Waiting for the instance lock failed.
    #[error("instance lock: {0}")]
    Lock(io::Error),
}

/// Ask the daemon of `spec` to exit and wait, with no deadline, until its instance lock is free;
/// `on_step` hears each [`StopStep`]. Dropping the future ends the wait; the daemon is not
/// affected by it.
pub async fn stop_daemon(
    spec: StopSpec,
    mut on_step: impl FnMut(StopStep),
) -> Result<Stopped, StopError> {
    let client =
        match ControlClient::connect_endpoint(&spec.endpoint, ClientOptions::new(spec.hello)).await
        {
            Ok(c) => c,
            Err(ConnectError::Io(_)) => return Ok(Stopped::NotRunning),
            Err(e) => return Err(StopError::Unreachable(e)),
        };
    // The daemon may close the connection before answering; both mean it is going down, and
    // what it answered does not matter.
    tokio::select! {
        _ = client.request_with::<Value>(spec.method, spec.params, RequestOpts::unbounded()) => {}
        _ = client.closed() => {}
    }
    on_step(StopStep::Acked);
    client.closed().await;
    on_step(StopStep::Closed);
    InstanceLock::wait_free(&spec.lock)
        .await
        .map_err(StopError::Lock)?;
    on_step(StopStep::LockFree);
    Ok(Stopped::Stopped)
}
