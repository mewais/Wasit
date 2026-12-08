//! A shell command the runtime runs on the host for a driver whose CLI cannot run one itself
//! (`RunShellMode::Runtime`).
//!
//! The process is started eagerly by [`HostShell::start`] (a fork/exec, which does not block),
//! and [`HostShell::finish`] is a future the actor polls in its select loop, so a long command
//! never stalls the actor.
//!
//! Output policy: stdout and stderr are merged into one buffer capped at
//! [`LocalShellRecord::OUTPUT_MAX`] bytes; bytes past the cap are read and discarded so the
//! command never blocks on a full pipe.
//!
//! Completion: when the shell exits (or the timeout passes) the whole process group is killed,
//! then whatever is already buffered in each pipe is taken, without waiting, and the pipes are
//! dropped. A background child (`cmd &`) shares the group, so the kill normally closes its
//! pipe ends too; a child that escaped the group (`setsid`) may still hold them, and that
//! cannot hold the command open because nothing is waited for. Output the shell wrote before
//! exiting is already in the pipe and is taken. The kill also runs when the future is dropped
//! (session shutdown, actor drop), so nothing is left behind.
//!
//! The post-kill take is a non-blocking read, not an async one: an async read reports
//! buffered bytes only after the reactor has seen the readiness, which the drain never waits
//! for. It is also bounded by [`DRAIN_LIMIT`], so a writer that outlives the kill and keeps
//! writing cannot keep it going. On Windows the take is one poll of the async read per chunk,
//! so bytes the reactor has not reported yet can be missed; this is not verified on Windows.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

#[cfg(not(unix))]
use tokio::io::ReadBuf;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Child;
use tokio::time::Instant;

use crate::wire::LocalShellRecord;

/// Bytes requested per read while draining.
const DRAIN_CHUNK: usize = 8192;

/// Most bytes taken from the pipes after the kill; past it the output is marked truncated.
const DRAIN_LIMIT: usize = LocalShellRecord::OUTPUT_MAX;

/// A running host shell command.
pub(crate) struct HostShell {
    line: String,
    cwd: PathBuf,
    child: Child,
    group: GroupKill,
}

impl HostShell {
    /// Start `line` in `cwd` (`sh -c` on Unix, `cmd /C` on Windows) in its own process group.
    /// A spawn failure is returned as the finished record, so the caller journals it like any
    /// other outcome.
    pub(crate) fn start(line: String, cwd: PathBuf) -> Result<Self, LocalShellRecord> {
        #[cfg(windows)]
        let mut cmd = {
            let mut c = wasit_process::command("cmd");
            c.arg("/C").arg(&line);
            c
        };
        #[cfg(not(windows))]
        let mut cmd = {
            let mut c = wasit_process::command("sh");
            c.arg("-c").arg(&line);
            wasit_process::new_session(&mut c);
            c
        };
        cmd.current_dir(&cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        match cmd.spawn() {
            Ok(child) => {
                let group = GroupKill(child.id());
                Ok(Self {
                    line,
                    cwd,
                    child,
                    group,
                })
            }
            Err(e) => Err(record(
                line,
                &cwd,
                None,
                format!("failed to start shell: {e}"),
                false,
            )),
        }
    }

    /// Wait for the command (killing its group after `timeout`, `None` = no limit) and build
    /// the record to journal.
    pub(crate) async fn finish(mut self, timeout: Option<Duration>) -> LocalShellRecord {
        let mut out = CappedOutput::default();
        let mut stdout = self.child.stdout.take();
        let mut stderr = self.child.stderr.take();
        let deadline = timeout.map(|t| Instant::now() + t);
        let mut timed_out = false;
        let mut status = None;
        let (mut out_buf, mut err_buf) = ([0u8; DRAIN_CHUNK], [0u8; DRAIN_CHUNK]);

        loop {
            tokio::select! {
                r = read_some(&mut stdout, &mut out_buf) => out.take(&mut stdout, &out_buf, r),
                r = read_some(&mut stderr, &mut err_buf) => out.take(&mut stderr, &err_buf, r),
                s = self.child.wait() => {
                    status = s.ok();
                    break;
                }
                _ = sleep_until(deadline) => {
                    timed_out = true;
                    break;
                }
            }
        }

        // The shell is done (or out of time): kill what it left running, then take what the
        // pipes already hold. Nothing is waited for after this point.
        self.group.kill();
        if status.is_none() {
            // Reaps the killed shell (its exit status is not used).
            status = self.child.wait().await.ok();
        }
        #[cfg(unix)]
        {
            drain_buffered(&mut stdout, &mut out);
            drain_buffered(&mut stderr, &mut out);
        }
        #[cfg(not(unix))]
        {
            drain_buffered(&mut stdout, &mut out).await;
            drain_buffered(&mut stderr, &mut out).await;
        }

        let (mut output, truncated) = out.finish();
        if timed_out {
            if !output.is_empty() && !output.ends_with('\n') {
                output.push('\n');
            }
            output.push_str("[killed by timeout]");
        }
        // A killed command has no meaningful exit code (Unix reports none for a signal).
        let exit_code = if timed_out {
            None
        } else {
            status.and_then(|s| s.code())
        };
        record(self.line, &self.cwd, exit_code, output, truncated)
    }
}

fn record(
    command: String,
    cwd: &std::path::Path,
    exit_code: Option<i32>,
    output: String,
    output_truncated: bool,
) -> LocalShellRecord {
    LocalShellRecord {
        command,
        cwd: Some(cwd.to_string_lossy().into_owned()),
        exit_code,
        output,
        output_truncated,
    }
    .capped()
}

/// Take what is already buffered in `pipe`, then drop it (see the module docs). A pipe that is
/// still open with nothing buffered is dropped too: the writer may live on, but nothing more is
/// waited for.
#[cfg(unix)]
fn drain_buffered<R: std::os::fd::AsRawFd>(pipe: &mut Option<R>, out: &mut CappedOutput) {
    if let Some(p) = pipe.as_ref() {
        let fd = p.as_raw_fd();
        let mut buf = [0u8; DRAIN_CHUNK];
        let mut taken = 0;
        loop {
            if taken >= DRAIN_LIMIT {
                out.truncated = true;
                break;
            }
            match wasit_process::read_nonblocking(fd, &mut buf) {
                wasit_process::PipeRead::Data(n) => {
                    out.push(&buf[..n]);
                    taken += n;
                }
                wasit_process::PipeRead::Eof | wasit_process::PipeRead::WouldBlock => break,
            }
        }
    }
    *pipe = None;
}

/// Take what is already buffered in `pipe`, then drop it (see the module docs). One poll of the
/// async read per chunk: a pending poll ends the take.
#[cfg(not(unix))]
async fn drain_buffered<R: AsyncRead + Unpin>(pipe: &mut Option<R>, out: &mut CappedOutput) {
    let mut taken = 0;
    while let Some(p) = pipe.as_mut() {
        if taken >= DRAIN_LIMIT {
            out.truncated = true;
            break;
        }
        let chunk = std::future::poll_fn(|cx| {
            let mut buf = [0u8; DRAIN_CHUNK];
            let mut rb = ReadBuf::new(&mut buf);
            match std::pin::Pin::new(&mut *p).poll_read(cx, &mut rb) {
                std::task::Poll::Ready(Ok(())) => std::task::Poll::Ready(rb.filled().to_vec()),
                std::task::Poll::Ready(Err(_)) => std::task::Poll::Ready(Vec::new()),
                std::task::Poll::Pending => std::task::Poll::Ready(Vec::new()),
            }
        })
        .await;
        if chunk.is_empty() {
            break;
        }
        out.push(&chunk);
        taken += chunk.len();
    }
    *pipe = None;
}

/// Read a chunk from a pipe that is still open into `buf`, returning its length; pends forever
/// once the pipe is closed (`None`), so a closed pipe drops out of the select.
async fn read_some<R: AsyncRead + Unpin>(
    pipe: &mut Option<R>,
    buf: &mut [u8],
) -> std::io::Result<usize> {
    match pipe {
        Some(p) => p.read(buf).await,
        None => std::future::pending().await,
    }
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(d) => tokio::time::sleep_until(d).await,
        None => std::future::pending().await,
    }
}

/// Merged stdout/stderr bytes, capped.
#[derive(Default)]
struct CappedOutput {
    bytes: Vec<u8>,
    truncated: bool,
}

impl CappedOutput {
    /// Record one read of `r` bytes into `buf` from `pipe`; EOF or a read error closes the pipe.
    fn take<R>(&mut self, pipe: &mut Option<R>, buf: &[u8], r: std::io::Result<usize>) {
        match r {
            Ok(n) if n > 0 => self.push(&buf[..n]),
            _ => *pipe = None,
        }
    }

    /// Append `chunk`, keeping only what fits under the cap.
    fn push(&mut self, chunk: &[u8]) {
        let room = LocalShellRecord::OUTPUT_MAX.saturating_sub(self.bytes.len());
        if chunk.len() > room {
            self.truncated = true;
        }
        self.bytes
            .extend_from_slice(&chunk[..chunk.len().min(room)]);
    }

    fn finish(self) -> (String, bool) {
        (
            wasit_process::decode_console_output(&self.bytes),
            self.truncated,
        )
    }
}

/// Kills the command's process group (Unix) or process tree (Windows) once: explicitly, or on
/// drop when the future is abandoned.
///
/// On Unix the group id is the shell's pid (`setsid`). It is killed as soon as the shell exits
/// (or times out); while any background member lives the id cannot be reused, and with none
/// left the kill only fails with `ESRCH`. On Windows `taskkill /T` walks the tree from the shell's pid,
/// so a background child whose `cmd` already exited is out of its reach.
struct GroupKill(Option<u32>);

impl GroupKill {
    fn kill(&mut self) {
        let Some(pid) = self.0.take() else { return };
        #[cfg(unix)]
        wasit_process::kill_process_group(pid);
        #[cfg(windows)]
        {
            // Fire and forget: this also runs from Drop, which cannot wait.
            let _ = wasit_process::std_command("taskkill")
                .args(["/T", "/F", "/PID", &pid.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn();
        }
    }
}

impl Drop for GroupKill {
    fn drop(&mut self) {
        self.kill();
    }
}
