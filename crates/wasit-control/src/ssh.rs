//! The argv of the `ssh` commands a link is carried over (pure: builds strings, runs nothing).
//!
//! Every command carries options that keep a user's `~/.ssh/config` from changing what it does:
//! `RemoteCommand=none` and `RequestTTY=no` (the command given is the only one, no terminal),
//! `ClearAllForwardings`, `ForwardX11=no`, `ForwardAgent=no` (no configured forwarding can fail
//! the connection or hand the host the user's agent). Each is valid for `ssh -O` too.

use std::path::{Path, PathBuf};

/// Where and as whom an ssh command connects.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SshTarget {
    /// Host name, address or `~/.ssh/config` alias (may itself be `user@host`).
    pub address: String,
    /// Prepended as `user@address` when set.
    pub user: Option<String>,
    pub port: Option<u16>,
    /// `-J` hops, joined with `,`; empty for none.
    pub jump: Vec<String>,
    pub identity_file: Option<String>,
    pub known_hosts_file: Option<String>,
    /// Extra `-o` options, appended after everything else.
    pub options: Vec<String>,
}

/// How a command relates to a shared ("master") connection at a control socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SshMode<'a> {
    /// No shared connection; `ControlPath=none` keeps the user's config from adding one.
    Isolated,
    /// Authenticate and become the detached master on `control` (`-M -N -n`, `ControlPersist`);
    /// its messages go to [`master_log`] because the detached master keeps writing there.
    SignIn { control: &'a Path },
    /// [`SshMode::SignIn`] run by a user on their terminal (`wasl connect`): `-f` instead of `-n`
    /// so ssh keeps the terminal for its prompts and only backgrounds itself once authenticated;
    /// `-n` would detach stdin before the prompts could be answered.
    SignInTty { control: &'a Path },
    /// Ride the master on `control`; `BatchMode=yes` so it can never prompt.
    Ride { control: &'a Path },
}

/// Who the command is for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SshProfile {
    /// A user's host: their configuration and prompts (via askpass) apply.
    Interactive,
    /// A daemon-to-daemon link: never prompts, uses only the given key, and checks the host key
    /// strictly under `host_key_alias` so a peer's key is pinned independently of its address.
    PeerLink { host_key_alias: String },
}

/// What `ssh -O <what>` asks the master.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MasterCommand {
    /// Is a master listening (status 0)?
    Check,
    /// End the master (and every command riding it).
    Exit,
}

/// The log of the shared connection whose socket is `control`: `<control>.log`.
pub fn master_log(control: &Path) -> PathBuf {
    let mut os = control.as_os_str().to_owned();
    os.push(".log");
    PathBuf::from(os)
}

const BASE: [&str; 3] = [
    "ServerAliveInterval=15",
    "ServerAliveCountMax=3",
    "ConnectTimeout=15",
];

const ISOLATION: [&str; 5] = [
    "RemoteCommand=none",
    "RequestTTY=no",
    "ClearAllForwardings=yes",
    "ForwardX11=no",
    "ForwardAgent=no",
];

fn push_o(argv: &mut Vec<String>, opt: impl Into<String>) {
    argv.push("-o".into());
    argv.push(opt.into());
}

/// `%` is ssh's own escape in `ControlPath`.
fn control_option(control: &Path) -> String {
    format!(
        "ControlPath={}",
        control.display().to_string().replace('%', "%%")
    )
}

fn destination(target: &SshTarget) -> String {
    match &target.user {
        Some(u) => format!("{u}@{}", target.address),
        None => target.address.clone(),
    }
}

/// `-p`, `-i` (+ `IdentitiesOnly` for interactive), `UserKnownHostsFile` (interactive; a peer
/// link sets it in its security block), then the extra options.
fn push_host_options(argv: &mut Vec<String>, target: &SshTarget, interactive: bool) {
    if let Some(p) = target.port {
        argv.extend(["-p".into(), p.to_string()]);
    }
    if let Some(i) = &target.identity_file {
        argv.extend(["-i".into(), i.clone()]);
        if interactive {
            push_o(argv, "IdentitiesOnly=yes");
        }
    }
    if interactive {
        if let Some(f) = &target.known_hosts_file {
            push_o(argv, format!("UserKnownHostsFile={f}"));
        }
    }
    for o in &target.options {
        push_o(argv, o.clone());
    }
}

/// The argv of the ssh command for `target` in `mode`, up to and including the destination
/// (the remote command, if any, is appended by the caller).
pub fn ssh_argv(target: &SshTarget, mode: SshMode<'_>, profile: &SshProfile) -> Vec<String> {
    let mut argv = vec!["ssh".to_string()];
    if !matches!(mode, SshMode::SignIn { .. } | SshMode::SignInTty { .. }) {
        argv.push("-T".into());
    }
    for o in BASE.iter().chain(ISOLATION.iter()) {
        push_o(&mut argv, *o);
    }
    match mode {
        SshMode::Isolated => {
            push_o(&mut argv, "ControlMaster=no");
            push_o(&mut argv, "ControlPath=none");
        }
        SshMode::Ride { control } => {
            push_o(&mut argv, "ControlMaster=no");
            push_o(&mut argv, control_option(control));
            push_o(&mut argv, "BatchMode=yes");
        }
        SshMode::SignIn { control } | SshMode::SignInTty { control } => {
            let detach = if matches!(mode, SshMode::SignInTty { .. }) {
                "-f"
            } else {
                "-n"
            };
            argv.extend(["-M".into(), "-N".into(), detach.into()]);
            push_o(&mut argv, "ControlMaster=yes");
            push_o(&mut argv, control_option(control));
            push_o(&mut argv, "ControlPersist=yes");
            argv.extend(["-E".into(), master_log(control).display().to_string()]);
        }
    }
    let interactive = match profile {
        SshProfile::Interactive => true,
        SshProfile::PeerLink { host_key_alias } => {
            // Ride already set BatchMode.
            if !matches!(mode, SshMode::Ride { .. }) {
                push_o(&mut argv, "BatchMode=yes");
            }
            push_o(&mut argv, "IdentitiesOnly=yes");
            push_o(&mut argv, "StrictHostKeyChecking=yes");
            if let Some(f) = &target.known_hosts_file {
                push_o(&mut argv, format!("UserKnownHostsFile={f}"));
            }
            push_o(&mut argv, format!("HostKeyAlias={host_key_alias}"));
            false
        }
    };
    // `-J` before the host's options: ssh refuses a `-J` that follows a `-o ProxyJump=`
    // ("Only a single -J option is permitted"), and it replaces a `-o ProxyCommand=`.
    if !target.jump.is_empty() {
        argv.extend(["-J".into(), target.jump.join(",")]);
    }
    push_host_options(&mut argv, target, interactive);
    argv.push("--".into());
    argv.push(destination(target));
    argv
}

/// The argv of `ssh -O check|exit` for the master of `target` at `control`. It talks to the
/// local socket only, so no jump; the host options are kept so `Match` blocks evaluate as they
/// did for the master itself.
pub fn master_argv(target: &SshTarget, control: &Path, what: MasterCommand) -> Vec<String> {
    let mut argv = vec![
        "ssh".to_string(),
        "-O".into(),
        match what {
            MasterCommand::Check => "check",
            MasterCommand::Exit => "exit",
        }
        .into(),
    ];
    push_o(&mut argv, control_option(control));
    for o in ISOLATION {
        push_o(&mut argv, o);
    }
    push_host_options(&mut argv, target, true);
    argv.push("--".into());
    argv.push(destination(target));
    argv
}
