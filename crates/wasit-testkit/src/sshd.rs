//! A real sshd on a free localhost port, with a throwaway host key and client keys, for tests
//! that need an ssh host. Everything it writes lives under the directory it is given; it is
//! stopped when dropped.
//!
//! The default login is a "remote machine": the harness key logs in with its own `HOME`, a
//! `PATH` whose `claude`-style programs are the ones the test exposes, a login shell that runs
//! the command without any profile, and a `WASL_RUNTIME_DIR` inside the test's directory. Each of
//! those can be changed on the [`SshdBuilder`]; keys added later ([`Sshd::add_key`]) take any
//! authorized_keys options, such as a forced command.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// The sshd binary, first found in these places.
const SSHD_PATHS: [&str; 2] = ["/usr/sbin/sshd", "/usr/local/sbin/sshd"];

/// The directories after the test's own `bin` on the login `PATH`.
const SYSTEM_PATH: &str = "/usr/local/bin:/usr/bin:/bin";

/// The listener's readiness wait: connects with a doubling delay until sshd accepts.
const READY_ATTEMPTS: u32 = 12;

/// A running sshd. See the module docs.
pub struct Sshd {
    /// The sshd's own directory: its config, keys, `authorized_keys`, `bin` and `run`.
    pub dir: PathBuf,
    pub port: u16,
    /// The second listening port, when [`SshdBuilder::second_port`] asked for one: the
    /// `Match LocalPort` lines given there do not apply to it.
    pub port2: Option<u16>,
    /// The local user the harness logs in as.
    pub user: String,
    /// The key the authorized keys admit for the harness login.
    pub key: PathBuf,
    /// A key that no authorized keys line admits.
    pub wrong_key: PathBuf,
    /// The known_hosts file that trusts this sshd's host key (and only it), on each of its ports.
    pub known_hosts: PathBuf,
    /// The `HOME` of the harness login.
    pub remote_home: PathBuf,
    /// The authorized_keys options the harness key's line starts with (the login environment as
    /// `environment="NAME=value"` options, comma-separated), or empty.
    login_options: String,
    /// The authorized_keys file sshd reads (`AuthorizedKeysFile`).
    authorized_keys: PathBuf,
    /// The host key's private half (its public half is next to it with `.pub`).
    host_key: PathBuf,
    sshd_bin: PathBuf,
    /// The listener; `None` while [`Sshd::stop`] has it down.
    child: Option<Child>,
}

/// What a [`Sshd`] is started with. Built by [`Sshd::builder`].
pub struct SshdBuilder {
    base: PathBuf,
    name: String,
    sshd_config: String,
    programs: Vec<(String, PathBuf)>,
    home: Option<PathBuf>,
    login_defaults: bool,
    login_env: Vec<(String, String)>,
    server_env: Vec<(String, String)>,
    authorized_keys: Option<PathBuf>,
    second_port: Option<String>,
}

impl Sshd {
    /// A builder whose sshd lives in `<dir>/<name>` (name `ssh` unless [`SshdBuilder::name`]).
    pub fn builder(dir: &Path) -> SshdBuilder {
        SshdBuilder {
            base: dir.to_path_buf(),
            name: "ssh".into(),
            sshd_config: String::new(),
            programs: Vec::new(),
            home: None,
            login_defaults: true,
            login_env: Vec::new(),
            server_env: Vec::new(),
            authorized_keys: None,
            second_port: None,
        }
    }

    /// The pid of the listener (it must be running).
    pub fn pid(&self) -> u32 {
        self.child.as_ref().expect("sshd is running").id()
    }

    /// The directory the harness login's `WASL_RUNTIME_DIR` points at (the default login
    /// environment's runtime directory): inside this sshd's own directory.
    pub fn runtime_dir(&self) -> PathBuf {
        self.dir.join("run")
    }

    /// The public half of this sshd's host key (`<type> <base64> <comment>`).
    pub fn host_key_pub(&self) -> PathBuf {
        self.host_key.with_extension("pub")
    }

    /// The authorized_keys file this sshd reads: `<dir>/authorized_keys` unless
    /// [`SshdBuilder::authorized_keys`] named another.
    pub fn authorized_keys_path(&self) -> PathBuf {
        self.authorized_keys.clone()
    }

    /// The authorized_keys options of the harness key's line (see the field of that name).
    pub fn login_options(&self) -> &str {
        &self.login_options
    }

    /// Every process that serves a connection of this sshd (its descendants: the privileged
    /// monitor and the process of the user, one pair per connection), found by the parent of
    /// each. Only processes of this test's sshd are reported.
    pub fn connection_pids(&self) -> Vec<u32> {
        let mut all: Vec<(u32, u32)> = Vec::new();
        for e in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
            let Some(pid) = e.file_name().to_str().and_then(|n| n.parse::<u32>().ok()) else {
                continue;
            };
            let Ok(stat) = std::fs::read_to_string(e.path().join("stat")) else {
                continue;
            };
            // `pid (comm) state ppid …`; the name may hold anything, so after the last ')'.
            let ppid = stat
                .rsplit_once(')')
                .and_then(|(_, rest)| rest.split_whitespace().nth(1))
                .and_then(|p| p.parse::<u32>().ok());
            if let Some(ppid) = ppid {
                all.push((pid, ppid));
            }
        }
        let mut found = vec![self.pid()];
        let mut i = 0;
        while i < found.len() {
            let parent = found[i];
            found.extend(all.iter().filter(|(_, pp)| *pp == parent).map(|(p, _)| *p));
            i += 1;
        }
        found.remove(0);
        found
    }

    /// Takes the listener down (this sshd's own child process): nothing listens on the port
    /// until [`Sshd::start_again`]. Sessions it already has are their own children's.
    pub fn stop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    /// Brings the listener back on the same port with the same keys.
    pub fn start_again(&mut self) {
        assert!(self.child.is_none(), "sshd is running");
        self.child = Some(spawn(&self.sshd_bin, &self.dir));
        await_listening(self.port, &self.dir);
        if let Some(p2) = self.port2 {
            await_listening(p2, &self.dir);
        }
    }

    /// A `ssh` command to this sshd as the harness login, authenticating with `key`: its port,
    /// its known_hosts (host key checking on), no config file, no agent, no prompts. The caller
    /// adds the remote command.
    pub fn ssh_command(&self, key: &Path) -> Command {
        let mut c = Command::new("ssh");
        c.args(["-F", "/dev/null", "-p", &self.port.to_string(), "-i"])
            .arg(key)
            .args(["-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes"])
            .args([
                "-o",
                "IdentityAgent=none",
                "-o",
                "StrictHostKeyChecking=yes",
            ])
            .arg("-o")
            .arg(format!("UserKnownHostsFile={}", self.known_hosts.display()))
            .args(["-o", "GlobalKnownHostsFile=/dev/null"])
            .arg(format!("{}@127.0.0.1", self.user));
        c
    }

    /// A new client key, protected by `passphrase` (empty for none), whose authorized_keys line
    /// starts with `options` (ssh's syntax, e.g. `command="echo hi",no-pty`; empty for none).
    /// Returns the private key's path. Option values must not contain `"`.
    pub fn add_key(&self, options: &str, passphrase: &str) -> PathBuf {
        static N: AtomicU64 = AtomicU64::new(0);
        let key = self
            .dir
            .join(format!("id-added-{}", N.fetch_add(1, Ordering::Relaxed)));
        keygen(&key, passphrase);
        let pubkey = std::fs::read_to_string(key.with_extension("pub")).unwrap();
        let line = if options.is_empty() {
            pubkey
        } else {
            format!("{options} {pubkey}")
        };
        let path = &self.authorized_keys;
        let mut lines = std::fs::read_to_string(path).unwrap();
        lines.push_str(&line);
        std::fs::write(path, lines).unwrap();
        key
    }

    /// A new key protected by `passphrase` that logs in as the harness login (it carries the same
    /// login environment as [`Sshd::key`]). A host that uses it must ask for the passphrase at
    /// every sign-in: the host's ssh options should keep ssh from using or filling an agent.
    pub fn passphrase_key(&self, passphrase: &str) -> PathBuf {
        self.add_key(&self.login_options, passphrase)
    }
}

impl SshdBuilder {
    /// The sshd lives in `<dir>/<name>` (and the default `HOME` in `<dir>/rh-<name>`).
    pub fn name(mut self, name: &str) -> Self {
        self.name = name.into();
        self
    }

    /// Extra `sshd_config` lines. They come before the harness's own, and sshd takes the first
    /// value of a keyword, so these take precedence.
    pub fn sshd_config(mut self, lines: &str) -> Self {
        self.sshd_config = lines.into();
        self
    }

    /// Exposes `target` on the login `PATH` as `name` (a symlink in the sshd's `bin` directory).
    pub fn program(mut self, name: &str, target: &Path) -> Self {
        self.programs.push((name.into(), target.to_path_buf()));
        self
    }

    /// The `HOME` of the harness login (its `remote_home`). Default: `<dir>/rh-<name>`.
    pub fn home(mut self, home: &Path) -> Self {
        self.home = Some(home.to_path_buf());
        self
    }

    /// Sets `name` to `value` in the harness login's environment. Replaces a default of the same
    /// name (`HOME`, `PATH`, `SHELL`, `WASL_RUNTIME_DIR`).
    pub fn login_env(mut self, name: &str, value: &str) -> Self {
        self.login_env.push((name.into(), value.into()));
        self
    }

    /// Drops the default login environment: the harness key's line carries only what
    /// [`SshdBuilder::login_env`] adds.
    pub fn without_login_defaults(mut self) -> Self {
        self.login_defaults = false;
        self
    }

    /// Sets `name` to `value` in every session's environment from sshd's side (`SetEnv`, which
    /// needs OpenSSH 7.8 or later): unlike [`SshdBuilder::login_env`] it does not ride on a key's
    /// authorized_keys line, so it also reaches logins by keys added by others (a forced
    /// command's key, for one). Values must not contain `"`.
    pub fn server_env(mut self, name: &str, value: &str) -> Self {
        self.server_env.push((name.into(), value.into()));
        self
    }

    /// The authorized_keys file sshd reads, instead of `<dir>/authorized_keys`. Several sshds
    /// may share one: each adds its harness key's line to what the file already holds.
    pub fn authorized_keys(mut self, path: &Path) -> Self {
        self.authorized_keys = Some(path.to_path_buf());
        self
    }

    /// Listens on a second port too ([`Sshd::port2`]) and applies `lines` (sshd_config lines)
    /// only to connections on the first port, in a `Match LocalPort` block: the same host then
    /// offers two different policies, e.g. one port that refuses a key the other accepts.
    pub fn second_port(mut self, lines: &str) -> Self {
        self.second_port = Some(lines.into());
        self
    }

    /// Starts the sshd and waits until it accepts connections.
    pub fn start(self) -> Sshd {
        let sshd = SSHD_PATHS
            .iter()
            .map(PathBuf::from)
            .find(|p| p.is_file())
            .expect("the sshd tests need sshd (apt-get install openssh-server)");
        let dir = self.base.join(&self.name);
        std::fs::create_dir_all(&dir).unwrap();
        let remote_home = match &self.home {
            Some(h) => h.clone(),
            None => {
                let h = self.base.join(format!("rh-{}", self.name));
                std::fs::create_dir_all(&h).unwrap();
                h
            }
        };
        let bin = dir.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        for (name, target) in &self.programs {
            std::os::unix::fs::symlink(target, bin.join(name)).unwrap();
        }
        write_login_shell(&bin.join("loginsh"));

        let (hostkey, key, wrong) = (dir.join("hostkey"), dir.join("id"), dir.join("wrong"));
        keygen(&hostkey, "");
        keygen(&key, "");
        keygen(&wrong, "");

        let path = format!("{}:{SYSTEM_PATH}", bin.display());
        let mut env: Vec<(String, String)> = Vec::new();
        if self.login_defaults {
            env.push(("HOME".into(), remote_home.display().to_string()));
            env.push(("PATH".into(), path));
            env.push(("SHELL".into(), bin.join("loginsh").display().to_string()));
            env.push((
                "WASL_RUNTIME_DIR".into(),
                dir.join("run").display().to_string(),
            ));
        }
        for (name, value) in &self.login_env {
            match env.iter_mut().find(|(n, _)| n == name) {
                Some(slot) => slot.1 = value.clone(),
                None => env.push((name.clone(), value.clone())),
            }
        }
        let login_options = env
            .iter()
            .map(|(n, v)| format!("environment=\"{n}={v}\""))
            .collect::<Vec<_>>()
            .join(",");

        let pubkey = std::fs::read_to_string(key.with_extension("pub")).unwrap();
        let line = if login_options.is_empty() {
            pubkey
        } else {
            format!("{login_options} {pubkey}")
        };
        let authorized_keys = match &self.authorized_keys {
            // A shared file keeps what other sshds put there.
            Some(shared) => {
                let mut lines = std::fs::read_to_string(shared).unwrap_or_default();
                if !lines.is_empty() && !lines.ends_with('\n') {
                    lines.push('\n');
                }
                lines.push_str(&line);
                std::fs::write(shared, lines).unwrap();
                shared.clone()
            }
            None => {
                let own = dir.join("authorized_keys");
                std::fs::write(&own, line).unwrap();
                own
            }
        };

        let port = free_port();
        // Both ports are chosen before either is bound by sshd, so they differ.
        let port2 = self.second_port.as_ref().map(|_| loop {
            let p = free_port();
            if p != port {
                break p;
            }
        });
        let mut config = format!("{}\nPort {port}\n", self.sshd_config);
        if let Some(p2) = port2 {
            config.push_str(&format!("Port {p2}\n"));
        }
        if !self.server_env.is_empty() {
            // sshd keeps only the first `SetEnv` line, so every variable goes on one.
            let vars = self
                .server_env
                .iter()
                .map(|(n, v)| format!("\"{n}={v}\""))
                .collect::<Vec<_>>()
                .join(" ");
            config.push_str(&format!("SetEnv {vars}\n"));
        }
        config.push_str(&format!(
            "ListenAddress 127.0.0.1\nHostKey {}\nAuthorizedKeysFile {}\n\
             PermitUserEnvironment yes\nStrictModes no\nPasswordAuthentication no\n\
             KbdInteractiveAuthentication no\nUsePAM no\nPidFile {}\nLogLevel ERROR\n",
            hostkey.display(),
            authorized_keys.display(),
            dir.join("sshd.pid").display()
        ));
        // A `Match` block runs to the end of the file, so it comes last.
        if let Some(lines) = &self.second_port {
            config.push_str(&format!("Match LocalPort {port}\n{lines}\n"));
        }
        std::fs::write(dir.join("sshd_config"), config).unwrap();
        let child = spawn(&sshd, &dir);
        let hostpub = std::fs::read_to_string(hostkey.with_extension("pub")).unwrap();
        let mut parts = hostpub.split_whitespace();
        let known_hosts = dir.join("known_hosts");
        let (kind, b64) = (parts.next().unwrap(), parts.next().unwrap());
        // Both ports serve the same host key, so the file trusts it on each.
        let known = std::iter::once(port)
            .chain(port2)
            .map(|p| format!("[127.0.0.1]:{p} {kind} {b64}\n"))
            .collect::<String>();
        std::fs::write(&known_hosts, known).unwrap();
        await_listening(port, &dir);
        if let Some(p2) = port2 {
            await_listening(p2, &dir);
        }
        let user = String::from_utf8(Command::new("id").arg("-un").output().unwrap().stdout)
            .unwrap()
            .trim()
            .to_string();
        Sshd {
            dir,
            port,
            port2,
            user,
            key,
            wrong_key: wrong,
            known_hosts,
            remote_home,
            login_options,
            authorized_keys,
            host_key: hostkey,
            sshd_bin: sshd,
            child: Some(child),
        }
    }
}

impl Drop for Sshd {
    fn drop(&mut self) {
        self.stop();
    }
}

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

fn keygen(path: &Path, passphrase: &str) {
    let st = Command::new("ssh-keygen")
        .args(["-q", "-t", "ed25519", "-N", passphrase, "-f"])
        .arg(path)
        .status()
        .expect("ssh-keygen (install openssh-client)");
    assert!(st.success(), "ssh-keygen failed");
}

/// The login shell of the harness login: runs `-c <command>` with `/bin/sh` and no profile, so
/// the login environment's `PATH` is the one the test set.
fn write_login_shell(path: &Path) {
    std::fs::write(
        path,
        "#!/bin/sh\nwhile [ $# -gt 1 ]; do shift; done\nexec /bin/sh -c \"$1\"\n",
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn spawn(sshd: &Path, dir: &Path) -> Child {
    let _ = std::fs::create_dir_all("/run/sshd");
    Command::new(sshd)
        .args(["-D", "-e", "-f"])
        .arg(dir.join("sshd_config"))
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(dir.join("sshd.log")).unwrap())
        .spawn()
        .unwrap()
}

/// Waits (with a doubling delay) until something accepts connections on `port`.
fn await_listening(port: u16, dir: &Path) {
    let mut delay = Duration::from_millis(5);
    for _ in 0..READY_ATTEMPTS {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return;
        }
        std::thread::sleep(delay);
        delay *= 2;
    }
    panic!(
        "sshd did not start: {}",
        std::fs::read_to_string(dir.join("sshd.log")).unwrap_or_default()
    );
}
