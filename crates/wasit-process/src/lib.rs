//! The one place child processes are created (Wasit, Wasl and Marsad all go through it).
//!
//! **Rule:** no code outside this crate calls `std::process::Command::new` or
//! `tokio::process::Command::new`; it calls [`command`], [`std_command`] or
//! [`detached_command`] instead. Each repository enforces that with a source scan test built
//! on [`scan::raw_spawns`].
//!
//! Why: on Windows a console program started by a process that has no console of its own (the
//! GUI app, or a daemon started detached) gets a **new, visible console window** unless it is
//! created with `CREATE_NO_WINDOW`. Every discovery probe, `git` call, `ssh`/`wsl.exe`
//! transport and agent CLI would flash a window. With `CREATE_NO_WINDOW` the child gets a
//! console that has no window; its own children inherit that invisible console, so even
//! processes started by third-party code further down the tree (ssh's askpass, an npm
//! `.cmd` shim's `node`) stay invisible. Piped stdio works unchanged.
//!
//! Detached long-lived processes (the daemon, wasit-hostd, the wasl node) are started with
//! [`detached_command`] + [`spawn_detached`]: on Unix a new process group; on Windows a new
//! process group, `CREATE_NO_WINDOW` (an invisible console of their own, not the parent's: closing
//! the parent's console does not reach them, and everything they start inherits the invisible
//! console) and `CREATE_BREAKAWAY_FROM_JOB` when the parent's job allows it (an OpenSSH session
//! job would otherwise kill the daemon when the session ends). `DETACHED_PROCESS` is not used
//! for them: a process without any console makes every console child it starts allocate a
//! new, visible one, which is exactly the window flashing this crate prevents.

use std::ffi::OsStr;

pub mod pipe_security;
pub mod scan;
#[cfg(windows)]
pub mod winprobe;

/// Milliseconds since the machine booted (`GetTickCount64`). Here because the callers forbid
/// `unsafe`.
#[cfg(windows)]
pub fn uptime_ms() -> u64 {
    // SAFETY: GetTickCount64 takes no arguments, touches no memory of ours and cannot fail.
    unsafe { windows_sys::Win32::System::SystemInformation::GetTickCount64() }
}

/// Windows process-creation flags (values from the Windows SDK; usable on every platform so
/// callers need no `cfg` to name them).
pub mod flags {
    pub const DETACHED_PROCESS: u32 = 0x0000_0008;
    pub const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
    pub const CREATE_BREAKAWAY_FROM_JOB: u32 = 0x0100_0000;
    pub const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    /// What [`super::command`] / [`super::std_command`] set.
    pub const NO_WINDOW: u32 = CREATE_NO_WINDOW;
    /// What [`super::spawn_detached`] tries first.
    pub const DETACHED: u32 =
        CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP | CREATE_BREAKAWAY_FROM_JOB;
    /// Fallback when the parent's job forbids breakaway.
    pub const DETACHED_NO_BREAKAWAY: u32 = CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP;
}

/// A `std::process::Command` that never opens a console window on Windows, with the host's
/// base environment ([`set_base_env`]) when one is set.
pub fn std_command<S: AsRef<OsStr>>(program: S) -> std::process::Command {
    let mut cmd = std_command_inheriting(program);
    if let Some(base) = base_env() {
        cmd.env_clear();
        cmd.envs(base.iter().map(|(k, v)| (k, v)));
    }
    cmd
}

/// [`std_command`] that inherits this process's own environment even when a base
/// environment is set (used to capture the user's environment itself).
pub fn std_command_inheriting<S: AsRef<OsStr>>(program: S) -> std::process::Command {
    #[cfg_attr(not(windows), allow(unused_mut))]
    let mut cmd = std::process::Command::new(program);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(flags::NO_WINDOW);
    }
    cmd
}

/// A `tokio::process::Command` that never opens a console window on Windows.
#[cfg(feature = "tokio")]
pub fn command<S: AsRef<OsStr>>(program: S) -> tokio::process::Command {
    tokio::process::Command::from(std_command(program))
}

/// [`command`] without the base environment (see [`std_command_inheriting`]).
#[cfg(feature = "tokio")]
pub fn command_inheriting<S: AsRef<OsStr>>(program: S) -> tokio::process::Command {
    tokio::process::Command::from(std_command_inheriting(program))
}

// ── base environment ───────────────────────────────────────────────────────────────────────

type EnvList = std::sync::Arc<Vec<(std::ffi::OsString, std::ffi::OsString)>>;

static BASE_ENV: std::sync::RwLock<Option<EnvList>> = std::sync::RwLock::new(None);

/// Set (or clear) the environment every process created through this crate starts from,
/// instead of inheriting this process's own: the user's real environment as their login
/// shell sets it up (see `wasit_runtime::environment`). Variables a caller sets on a command
/// still apply on top. Affects processes created after the call.
pub fn set_base_env(vars: Option<Vec<(std::ffi::OsString, std::ffi::OsString)>>) {
    let mut g = BASE_ENV.write().unwrap_or_else(|e| e.into_inner());
    *g = vars.map(std::sync::Arc::new);
}

/// The current base environment, if one is set.
pub fn base_env() -> Option<EnvList> {
    BASE_ENV.read().unwrap_or_else(|e| e.into_inner()).clone()
}

/// A variable as children will see it: from the base environment when one is set, else from
/// this process (case-insensitive names on Windows).
pub fn child_var(name: &str) -> Option<std::ffi::OsString> {
    match base_env() {
        Some(b) => b
            .iter()
            .find(|(k, _)| {
                if cfg!(windows) {
                    k.to_string_lossy().eq_ignore_ascii_case(name)
                } else {
                    k == name
                }
            })
            .map(|(_, v)| v.clone()),
        None => std::env::var_os(name),
    }
}

/// Start `cmd` in a new session (Unix `setsid`): no controlling terminal, its own process
/// group (id = its pid). An interactive shell started this way cannot be stopped by job-control
/// signals (SIGTTOU/SIGTTIN) from a terminal its parent happens to have (`wsl.exe` gives one).
#[cfg(all(unix, feature = "tokio"))]
pub fn new_session(cmd: &mut tokio::process::Command) {
    // SAFETY: the closure runs between fork and exec and only calls the async-signal-safe
    // `setsid`.
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

/// Kill a whole process group (Unix; `pgid` = the leader's pid). Used to end a capture shell
/// together with everything its startup files started.
#[cfg(unix)]
pub fn kill_process_group(pgid: u32) {
    // SAFETY: kill has no memory-safety preconditions; a stale group id fails with ESRCH.
    unsafe {
        libc::kill(-(pgid as libc::pid_t), libc::SIGKILL);
    }
}

/// The result of one [`read_nonblocking`] call.
#[cfg(unix)]
#[derive(Debug, PartialEq, Eq)]
pub enum PipeRead {
    /// This many bytes were read into the buffer.
    Data(usize),
    /// The pipe has no writer left (or failed, which ends it the same way).
    Eof,
    /// Nothing is buffered right now; the pipe may still have writers.
    WouldBlock,
}

/// Read what is already buffered in `fd` without waiting. Unlike an async read, this does not
/// depend on the reactor having seen readiness yet, so buffered bytes are returned at once.
/// `fd` must be non-blocking (a tokio child pipe is); on a blocking pipe this call blocks.
#[cfg(unix)]
pub fn read_nonblocking(fd: std::os::fd::RawFd, buf: &mut [u8]) -> PipeRead {
    loop {
        // SAFETY: `buf` is valid for writes of `buf.len()` bytes; the kernel writes at most that.
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
        if n > 0 {
            return PipeRead::Data(n as usize);
        }
        if n == 0 {
            return PipeRead::Eof;
        }
        let err = std::io::Error::last_os_error();
        match err.kind() {
            std::io::ErrorKind::Interrupted => continue,
            std::io::ErrorKind::WouldBlock => return PipeRead::WouldBlock,
            _ => return PipeRead::Eof,
        }
    }
}

/// A command for a long-lived detached process; start it with [`spawn_detached`].
/// On Unix it runs in its own process group (callers that need a new session add it).
#[cfg(feature = "tokio")]
pub fn detached_command<S: AsRef<OsStr>>(program: S) -> tokio::process::Command {
    let mut cmd = command(program);
    cmd.kill_on_drop(false);
    #[cfg(unix)]
    cmd.process_group(0);
    #[cfg(windows)]
    cmd.creation_flags(flags::DETACHED);
    cmd
}

/// Spawn a command built by [`detached_command`]. On Windows, retries without
/// `CREATE_BREAKAWAY_FROM_JOB` when the parent's job does not allow breaking away.
#[cfg(feature = "tokio")]
pub fn spawn_detached(cmd: &mut tokio::process::Command) -> std::io::Result<tokio::process::Child> {
    #[cfg(windows)]
    {
        const ERROR_ACCESS_DENIED: i32 = 5;
        match cmd.spawn() {
            Err(e) if e.raw_os_error() == Some(ERROR_ACCESS_DENIED) => {
                cmd.creation_flags(flags::DETACHED_NO_BREAKAWAY);
                cmd.spawn()
            }
            r => r,
        }
    }
    #[cfg(not(windows))]
    cmd.spawn()
}

/// A path as child processes and people should see it: on Windows without the `\\?\`
/// verbatim prefix (which many tools reject and which reads as noise in messages) whenever the
/// path can be written without it. Unchanged elsewhere.
pub fn plain_path(p: &std::path::Path) -> std::path::PathBuf {
    let Some(s) = p.to_str() else {
        return p.to_path_buf();
    };
    if let Some(rest) = s.strip_prefix(r"\\?\UNC\") {
        return std::path::PathBuf::from(format!(r"\\{rest}"));
    }
    if let Some(rest) = s.strip_prefix(r"\\?\") {
        let b = rest.as_bytes();
        // `X:\…` only; other verbatim forms (`\\?\Volume{…}`) have no plain spelling.
        if b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && b[2] == b'\\' {
            return std::path::PathBuf::from(rest);
        }
    }
    p.to_path_buf()
}

/// Decode what a console program wrote. Windows tools such as `wsl.exe` write UTF-16LE (with
/// or without a BOM) even to a pipe; everything else is taken as UTF-8 (lossy). The result has
/// no BOM, no NULs and `\n` line ends.
pub fn decode_console_output(bytes: &[u8]) -> String {
    let s = if let Some(off) = utf16le_offset(bytes) {
        let units: Vec<u16> = bytes[off..]
            .chunks(2)
            .map(|c| u16::from_le_bytes([c[0], *c.get(1).unwrap_or(&0)]))
            .collect();
        String::from_utf16_lossy(&units)
    } else {
        String::from_utf8_lossy(bytes).into_owned()
    };
    s.replace("\r\n", "\n")
        .chars()
        .filter(|&c| c != '\0' && c != '\u{feff}' && c != '\r')
        .collect()
}

/// UTF-16LE: a BOM, or mostly-ASCII text whose every other byte is NUL. Returns where the
/// first whole code unit starts.
fn utf16le_offset(b: &[u8]) -> Option<usize> {
    if b.starts_with(&[0xFF, 0xFE]) {
        return Some(0);
    }
    // A UTF-16LE fragment may start on an odd byte (e.g. a line split mid-unit): look at both
    // alignments.
    let pairs = b.len() / 2;
    if pairs == 0 {
        return None;
    }
    let zeros_at = |off: usize| {
        b.iter()
            .skip(off)
            .step_by(2)
            .take(pairs)
            .filter(|&&x| x == 0)
            .count()
    };
    let (even, odd) = (zeros_at(0), zeros_at(1));
    let (hi, lo, off) = if odd >= even {
        (odd, even, 0)
    } else {
        (even, odd, 1)
    };
    (hi * 10 >= pairs * 6 && lo * 10 <= pairs).then_some(off)
}

/// The effective user id of this process.
#[cfg(unix)]
pub fn effective_uid() -> u32 {
    // SAFETY: geteuid has no preconditions and cannot fail.
    unsafe { libc::geteuid() }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utf16(s: &str, bom: bool) -> Vec<u8> {
        let mut v = if bom { vec![0xFF, 0xFE] } else { vec![] };
        v.extend(s.encode_utf16().flat_map(|u| u.to_le_bytes()));
        v
    }

    #[test]
    fn decodes_wsl_utf16_output() {
        let msg = "There is no distribution with the supplied name.\r\n";
        assert_eq!(
            decode_console_output(&utf16(msg, false)),
            "There is no distribution with the supplied name.\n"
        );
        assert_eq!(
            decode_console_output(&utf16("Ubuntu-24.04\r\nDebian\r\n", true)),
            "Ubuntu-24.04\nDebian\n"
        );
        // The exact bytes of the owner's report (one line, read up to `\n`, odd byte left over).
        let mut raw = utf16("There is no distribution with the supplied name.\r", false);
        raw.push(b'\n');
        assert_eq!(
            decode_console_output(&raw),
            "There is no distribution with the supplied name.\n"
        );
        // Starting on the high byte of a unit.
        let off = &utf16("Ubuntu\r\n", false)[1..];
        assert!(decode_console_output(off).contains("buntu"));
    }

    #[test]
    fn plain_paths() {
        use std::path::{Path, PathBuf};
        assert_eq!(
            plain_path(Path::new(
                r"\\?\C:\Users\Ünïcode user\AppData\Local\Marsad\agents"
            )),
            PathBuf::from(r"C:\Users\Ünïcode user\AppData\Local\Marsad\agents")
        );
        assert_eq!(
            plain_path(Path::new(r"\\?\UNC\srv\share\x")),
            PathBuf::from(r"\\srv\share\x")
        );
        assert_eq!(
            plain_path(Path::new(r"\\?\Volume{1}\x")),
            PathBuf::from(r"\\?\Volume{1}\x")
        );
        assert_eq!(plain_path(Path::new("/home/u")), PathBuf::from("/home/u"));
    }

    #[test]
    fn leaves_utf8_alone() {
        assert_eq!(
            decode_console_output(b"MARSAD-BOOT Linux x86_64 none\n"),
            "MARSAD-BOOT Linux x86_64 none\n"
        );
        assert_eq!(
            decode_console_output("héllo wörld\r\n".as_bytes()),
            "héllo wörld\n"
        );
        assert_eq!(decode_console_output(b""), "");
    }

    #[cfg(feature = "tokio")]
    #[tokio::test]
    async fn piped_stdio_works_through_the_helper() {
        let (prog, args): (&str, &[&str]) = if cfg!(windows) {
            ("cmd", &["/C", "echo hi"])
        } else {
            ("sh", &["-c", "echo hi"])
        };
        let out = command(prog)
            .args(args)
            .stdout(std::process::Stdio::piped())
            .output()
            .await
            .unwrap();
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "hi");
    }
}
