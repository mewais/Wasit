//! Re-homing: adopting the data directory this machine had under an earlier machine key.
//!
//! A machine's data directory is `<root>/machines/<key>`, and the key can change under a machine
//! that is still the same one to its user (a reinstall gives it a new machine id). Its old
//! directory then sits next to the new one and its sessions list as foreign (`crate::foreign`),
//! "running" on a machine that no longer exists. A sibling directory whose recorded host name
//! (its `node.json`, else a session's `owner.json`) equals this node's kernel host name is taken
//! to be this machine's: WSL distributions and machines with separate homes never share a
//! `machines/` directory, so a matching name in a shared home names this machine. Empty and
//! `localhost*` names say nothing and never match.
//!
//! [`adopt_same_host`] runs at daemon start, under the daemon's instance lock, before the
//! sessions are adopted:
//!
//! 1. each session directory of such a sibling whose id is not already local is renamed into this
//!    machine's `sessions/` (journal, derived log, `claims/` and `owner.json` move intact); a
//!    failed rename is reported and leaves the session where it was (it stays listed as foreign);
//! 2. the generation of each moved session is ended durably (`exited {lost: "machine changed"}`),
//!    since its process ran under the old installation — unless a live shim on this machine
//!    holds its lock (`wasit_shim::end_lost_generation`, the same guard as after a reboot);
//! 3. the sibling's `wasl/` and `store/` move here when this machine has none yet.
//!
//! A session is moved only when no live owner holds its locks. The owner of a session, while it
//! runs (the old key's daemon, or a shim it started), holds the derived log's `writer.lock`
//! exclusively and the shim's `shim.lock` exclusively; a new daemon that found the log's
//! `writer.lock` held would block in `flock` on it forever. So before the rename each of those
//! two locks is taken with a non-blocking try: if either is held, the session is skipped and
//! stays foreign (see [`Report::left`]). The taken locks are kept across the rename, so an owner
//! racing the move cannot take them mid-move; the shim lock is given back before the generation
//! is ended (which takes it itself), the writer lock after that. Nothing here waits on a lock.
//!
//! Wasit knows no lock file of the sibling's `wasl/` or `store/` directories (those belong to
//! Marsad's layout, which this crate does not reference), so their move is not guarded by
//! locks; it is still skipped when the destination exists.
//!
//! The old directory and its `node.json` are left; nothing is copied. A second run finds nothing
//! left to move.

use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};

use crate::wire::SessionId;

const MACHINES_DIR: &str = "machines";
const SESSIONS_DIR: &str = "sessions";

/// What [`adopt_same_host`] did (for logs and tests).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Report {
    /// Sessions moved into this machine's directory.
    pub adopted: Vec<SessionId>,
    /// Moved sessions whose generation was ended here.
    pub ended: Vec<SessionId>,
    /// Sessions of a matching sibling left where they were (id already local, or the move
    /// failed), with the reason.
    pub left: Vec<(SessionId, String)>,
    /// Node-level directories (`wasl`, `store`) moved, as `<old key>/<name>`.
    pub moved: Vec<String>,
    /// Matching siblings' keys.
    pub siblings: Vec<String>,
}

/// Whether `recorded` names the host `current` (see the module doc).
fn same_host(recorded: &str, current: &str) -> bool {
    let (r, c) = (recorded.trim(), current.trim());
    !c.is_empty() && !c.to_ascii_lowercase().starts_with("localhost") && r.eq_ignore_ascii_case(c)
}

/// The host name recorded for the machine directory `dir`: its `node.json`, else the first
/// readable `owner.json` of its sessions.
fn recorded_host(dir: &Path) -> Option<String> {
    if let Some(n) = crate::foreign::read_node_record(dir) {
        return Some(n.hostname);
    }
    std::fs::read_dir(dir.join(SESSIONS_DIR))
        .ok()?
        .filter_map(Result::ok)
        .find_map(|e| crate::owner::read(&e.path()).map(|o| o.hostname))
}

/// Sibling machine directories of `root/machines/<current_key>` that belong to `hostname`.
fn matching_siblings(root: &Path, current_key: &str, hostname: &str) -> Vec<(String, PathBuf)> {
    let Ok(rd) = std::fs::read_dir(root.join(MACHINES_DIR)) else {
        return Vec::new();
    };
    let mut out: Vec<_> = rd
        .filter_map(Result::ok)
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter_map(|e| Some((e.file_name().to_str()?.to_string(), e.path())))
        .filter(|(k, _)| k != current_key)
        .filter(|(_, p)| recorded_host(p).is_some_and(|h| same_host(&h, hostname)))
        .collect();
    out.sort();
    out
}

/// Move this machine's sessions (and node directories) out of the siblings under `root` that
/// were this machine under another key, and end their generations. `run_dir` is this daemon's
/// runtime directory (a session's shim lock is in `<run_dir>/sessions/<id>`), where the guard
/// against a live shim looks. See the module doc.
pub async fn adopt_same_host(
    root: &Path,
    current_key: &str,
    hostname: &str,
    run_dir: &Path,
) -> Report {
    let mut report = Report::default();
    let (root, key, host) = (
        root.to_path_buf(),
        current_key.to_string(),
        hostname.to_string(),
    );
    let siblings = tokio::task::spawn_blocking(move || {
        let s = matching_siblings(&root, &key, &host);
        (root, key, s)
    })
    .await;
    let Ok((root, key, siblings)) = siblings else {
        return report;
    };
    if siblings.is_empty() {
        return report;
    }
    let data = root.join(MACHINES_DIR).join(&key);
    let target = data.join(SESSIONS_DIR);
    if let Err(e) = tokio::fs::create_dir_all(&target).await {
        crate::diag::rehome_failed(&e);
        return report;
    }
    for (old_key, old) in siblings {
        report.siblings.push(old_key.clone());
        move_sessions(&old.join(SESSIONS_DIR), &target, run_dir, &mut report).await;
        for d in ["wasl", "store"] {
            let (from, to) = (old.join(d), data.join(d));
            if from.is_dir() && !to.exists() {
                match tokio::fs::rename(&from, &to).await {
                    Ok(()) => report.moved.push(format!("{old_key}/{d}")),
                    Err(e) => crate::diag::rehome_failed(&e),
                }
            }
        }
    }
    report
}

async fn move_sessions(from: &Path, target: &Path, run_dir: &Path, report: &mut Report) {
    let Ok(mut rd) = tokio::fs::read_dir(from).await else {
        return;
    };
    while let Ok(Some(entry)) = rd.next_entry().await {
        let Some(id) = entry.file_name().to_str().and_then(SessionId::parse) else {
            continue;
        };
        if !entry.file_type().await.is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let (src, to) = (entry.path(), target.join(id.as_str()));
        if tokio::fs::symlink_metadata(&to).await.is_ok() {
            report.left.push((id, "the id is already local".into()));
            continue;
        }
        let mut locks = match SessionLocks::take(&src, run_dir, &id) {
            Ok(l) => l,
            Err(Refused::Owned(what)) => {
                report
                    .left
                    .push((id, format!("{what} is held by a live owner")));
                continue;
            }
            Err(Refused::Io(e)) => {
                crate::diag::rehome_failed(&e);
                report.left.push((id, e.to_string()));
                continue;
            }
        };
        if let Err(e) = tokio::fs::rename(&src, &to).await {
            crate::diag::rehome_failed(&e);
            report.left.push((id, e.to_string()));
            continue;
        }
        report.adopted.push(id.clone());
        // `end_lost_generation` takes the shim lock itself, so it must be given back first; the
        // writer lock stays held until the generation is ended.
        locks.shim.release();
        let run = lock_dir(run_dir, &to, &id);
        match wasit_shim::end_lost_generation(
            &to,
            &run,
            serde_json::json!({ "lost": crate::owner::MACHINE_CHANGED }),
        )
        .await
        {
            Ok(true) => report.ended.push(id),
            Ok(false) => {}
            Err(e) => crate::diag::adopt_failed(
                &id,
                &format!("end the generation of an earlier installation: {e}"),
            ),
        }
    }
}

/// Why a session's locks could not all be taken.
enum Refused {
    /// A live owner holds this lock file (named for the report).
    Owned(&'static str),
    /// A lock file could not be opened or probed.
    Io(io::Error),
}

/// The locks a live owner of a session holds while it runs, taken by [`SessionLocks::take`].
struct SessionLocks {
    /// Held (given back on drop) until the caller's end of the session's move.
    _writer: Hold,
    shim: Hold,
}

impl SessionLocks {
    /// Takes the derived log's `writer.lock` (in `dir`) and the shim lock (see [`lock_dir`]) with
    /// non-blocking exclusive tries. Either held by an owner refuses the whole session.
    fn take(dir: &Path, run_dir: &Path, id: &SessionId) -> Result<Self, Refused> {
        let writer = match Hold::try_take(&crate::eventlog::Paths::new(dir).dir.join(WRITER_LOCK)) {
            Ok(Taken::Free(h)) => h,
            Ok(Taken::Owned) => return Err(Refused::Owned(WRITER_LOCK)),
            Err(e) => return Err(Refused::Io(e)),
        };
        let shim_path = lock_dir(run_dir, dir, id).join(wasit_shim::LOCK_FILE);
        let shim = match Hold::try_take(&shim_path) {
            Ok(Taken::Free(h)) => h,
            Ok(Taken::Owned) => return Err(Refused::Owned(wasit_shim::LOCK_FILE)),
            Err(e) => return Err(Refused::Io(e)),
        };
        Ok(Self {
            _writer: writer,
            shim,
        })
    }
}

/// Outcome of a non-blocking try on a lock file.
enum Taken {
    /// No live owner: held by this process now (`Hold(None)` when the file does not exist).
    Free(Hold),
    /// Held by a live owner.
    Owned,
}

/// An exclusive lock taken by this process, given back explicitly by [`Hold::release`] (or on
/// drop), not by closing the descriptor: see `wasit_shim::probe` on forked copies of a
/// descriptor keeping a `flock` alive.
struct Hold(Option<File>);

impl Hold {
    fn try_take(path: &Path) -> io::Result<Taken> {
        match OpenOptions::new().read(true).write(true).open(path) {
            Ok(f) => match f.try_lock() {
                Ok(()) => Ok(Taken::Free(Hold(Some(f)))),
                Err(TryLockError::WouldBlock) => Ok(Taken::Owned),
                Err(TryLockError::Error(e)) => Err(e),
            },
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Taken::Free(Hold(None))),
            Err(e) => Err(e),
        }
    }

    fn release(&mut self) {
        if let Some(f) = self.0.take() {
            // Nothing to do with a failed unlock: the descriptor is closed right after.
            let _ = f.unlock();
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.release();
    }
}

/// The derived log's writer lock file name (`eventlog`'s `LOCK_FILE`, which is private to it).
const WRITER_LOCK: &str = "writer.lock";

/// Where the shim lock of the session directory `dir` is: its runtime directory, else (a shim of
/// a build that kept it in the data directory) the data directory, as `RuntimeConfig` resolves
/// it. Called before the move and after it, which resolve the same file.
fn lock_dir(run_dir: &Path, dir: &Path, id: &SessionId) -> PathBuf {
    let run = run_dir.join(SESSIONS_DIR).join(id.as_str());
    if !run.join(wasit_shim::LOCK_FILE).exists() && dir.join(wasit_shim::LOCK_FILE).exists() {
        return dir.to_path_buf();
    }
    run
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOST: &str = "box7";
    /// Only a failure guard: a correct rehome returns at once, never waiting on a lock.
    const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);
    const SPAWNED: &str = "{\"seq\":1,\"t\":1,\"kind\":\"spawned\",\"data\":{}}\n";

    struct Home {
        _t: tempfile::TempDir,
        root: PathBuf,
        run: PathBuf,
    }

    fn home() -> Home {
        let t = tempfile::tempdir().unwrap();
        let root = t.path().join("home");
        let run = t.path().join("run");
        std::fs::create_dir_all(root.join("machines/cur/sessions")).unwrap();
        std::fs::create_dir_all(&run).unwrap();
        Home { _t: t, root, run }
    }

    impl Home {
        fn machine(&self, key: &str) -> PathBuf {
            self.root.join(MACHINES_DIR).join(key)
        }
        fn node(&self, key: &str, host: &str) {
            let d = self.machine(key);
            std::fs::create_dir_all(&d).unwrap();
            let rec = serde_json::json!({"key": key, "hostname": host, "last_seen_ms": 1});
            std::fs::write(d.join("node.json"), rec.to_string()).unwrap();
        }
        /// A running (no exit record) session under `key`, with an owner record when `owner`.
        fn session(&self, key: &str, owner: Option<&str>) -> SessionId {
            let id = SessionId::random();
            let d = self.machine(key).join(SESSIONS_DIR).join(id.as_str());
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("journal.ndjson"), SPAWNED).unwrap();
            if let Some(h) = owner {
                let o = serde_json::json!({"key": key, "hostname": h, "boot_id": "b"});
                std::fs::write(d.join("owner.json"), o.to_string()).unwrap();
            }
            id
        }
        fn local(&self, id: &SessionId) -> PathBuf {
            self.machine("cur").join(SESSIONS_DIR).join(id.as_str())
        }
        async fn run(&self, host: &str) -> Report {
            adopt_same_host(&self.root, "cur", host, &self.run).await
        }
    }

    fn journal(dir: &Path) -> String {
        std::fs::read_to_string(dir.join("journal.ndjson")).unwrap()
    }

    #[tokio::test]
    async fn same_hostname_sibling_is_adopted_and_ended() {
        let h = home();
        h.node("old", "BOX7 ");
        let id = h.session("old", Some("box7"));
        std::fs::create_dir_all(h.machine("old").join("wasl")).unwrap();
        std::fs::create_dir_all(h.machine("old").join("store")).unwrap();
        let r = h.run(HOST).await;
        assert_eq!(r.adopted, vec![id.clone()]);
        assert_eq!(r.ended, vec![id.clone()]);
        assert!(!h
            .machine("old")
            .join(SESSIONS_DIR)
            .join(id.as_str())
            .exists());
        let j = journal(&h.local(&id));
        let last: serde_json::Value = serde_json::from_str(j.lines().last().unwrap()).unwrap();
        assert_eq!(last["kind"], "exited");
        assert_eq!(last["data"]["lost"], crate::owner::MACHINE_CHANGED);
        assert!(h.machine("cur/wasl").is_dir() && h.machine("cur/store").is_dir());
        // The old directory and its node record are left.
        assert!(h.machine("old/node.json").is_file());
    }

    #[tokio::test]
    async fn a_live_shim_lock_skips_the_session() {
        let h = home();
        h.node("old", HOST);
        let id = h.session("old", None);
        let run = h.run.join(SESSIONS_DIR).join(id.as_str());
        std::fs::create_dir_all(&run).unwrap();
        let lock = std::fs::File::create(run.join(wasit_shim::LOCK_FILE)).unwrap();
        lock.try_lock().unwrap();
        let r = tokio::time::timeout(TIMEOUT, h.run(HOST))
            .await
            .expect("rehome must not wait on a held lock");
        assert!(r.adopted.is_empty() && r.ended.is_empty());
        assert_eq!(r.left.len(), 1);
        assert!(!h.local(&id).exists());
        let old = h.machine("old").join(SESSIONS_DIR).join(id.as_str());
        assert_eq!(journal(&old), SPAWNED);
    }

    #[tokio::test]
    async fn locked_writer_lock_skips_the_session() {
        let h = home();
        h.node("old", HOST);
        let id = h.session("old", None);
        let old = h.machine("old").join(SESSIONS_DIR).join(id.as_str());
        std::fs::create_dir_all(old.join("derived")).unwrap();
        let owner = std::fs::File::create(old.join("derived").join("writer.lock")).unwrap();
        owner.try_lock().unwrap();
        let r = tokio::time::timeout(TIMEOUT, h.run(HOST))
            .await
            .expect("rehome must not wait on a held lock");
        assert!(r.adopted.is_empty() && r.ended.is_empty());
        assert_eq!(r.left.len(), 1);
        assert!(r.left[0].1.contains(WRITER_LOCK));
        assert!(!h.local(&id).exists());
        assert_eq!(journal(&old), SPAWNED);
        // The owner's lock is still its own: nothing was taken or released on its behalf.
        let probe = OpenOptions::new()
            .read(true)
            .write(true)
            .open(old.join("derived").join(WRITER_LOCK))
            .unwrap();
        assert!(matches!(probe.try_lock(), Err(TryLockError::WouldBlock)));
        drop(owner);
    }

    #[tokio::test]
    async fn unlocked_moves_as_before() {
        let h = home();
        h.node("old", HOST);
        let id = h.session("old", None);
        let old = h.machine("old").join(SESSIONS_DIR).join(id.as_str());
        std::fs::create_dir_all(old.join("derived")).unwrap();
        std::fs::File::create(old.join("derived").join(WRITER_LOCK)).unwrap();
        let run = h.run.join(SESSIONS_DIR).join(id.as_str());
        std::fs::create_dir_all(&run).unwrap();
        std::fs::File::create(run.join(wasit_shim::LOCK_FILE)).unwrap();
        let r = tokio::time::timeout(TIMEOUT, h.run(HOST))
            .await
            .expect("rehome must not wait on a lock");
        assert_eq!(r.adopted, vec![id.clone()]);
        assert_eq!(r.ended, vec![id.clone()]);
        assert!(r.left.is_empty());
        // The locks were given back: the moved writer lock is free for its next owner.
        let moved = h.local(&id).join("derived").join(WRITER_LOCK);
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(moved)
            .unwrap();
        f.try_lock().expect("writer lock released after the move");
    }

    #[tokio::test]
    async fn other_hostname_left_foreign() {
        let h = home();
        h.node("old", "elsewhere");
        let id = h.session("old", Some(HOST));
        let r = h.run(HOST).await;
        assert_eq!(r, Report::default());
        assert!(!h.local(&id).exists());
    }

    #[tokio::test]
    async fn owner_record_names_the_machine_without_a_node_record() {
        let h = home();
        let id = h.session("old", Some(HOST));
        assert_eq!(h.run(HOST).await.adopted, vec![id]);
    }

    #[tokio::test]
    async fn no_record_left_foreign() {
        let h = home();
        let id = h.session("old", None);
        assert_eq!(h.run(HOST).await, Report::default());
        assert!(!h.local(&id).exists());
    }

    #[tokio::test]
    async fn localhost_never_matches() {
        for name in ["localhost", "LocalHost.localdomain", "", "  "] {
            let h = home();
            h.node("old", name);
            h.session("old", Some(name));
            assert_eq!(h.run(name).await, Report::default(), "{name:?}");
        }
    }

    #[tokio::test]
    async fn id_collision_left_alone() {
        let h = home();
        h.node("old", HOST);
        let id = h.session("old", None);
        std::fs::create_dir_all(h.local(&id)).unwrap();
        std::fs::write(h.local(&id).join("journal.ndjson"), "mine\n").unwrap();
        let r = h.run(HOST).await;
        assert!(r.adopted.is_empty());
        assert_eq!(r.left.len(), 1);
        assert_eq!(journal(&h.local(&id)), "mine\n");
        let old = h.machine("old").join(SESSIONS_DIR).join(id.as_str());
        assert_eq!(journal(&old), SPAWNED);
    }

    #[tokio::test]
    async fn claims_and_sealed_log_survive_the_move() {
        let h = home();
        h.node("old", HOST);
        let id = h.session("old", Some(HOST));
        let d = h.machine("old").join(SESSIONS_DIR).join(id.as_str());
        std::fs::create_dir_all(d.join("claims")).unwrap();
        std::fs::write(d.join("claims/c1.json"), "{\"c\":1}").unwrap();
        std::fs::write(d.join("events.log"), "sealed").unwrap();
        h.run(HOST).await;
        let n = h.local(&id);
        assert_eq!(
            std::fs::read_to_string(n.join("claims/c1.json")).unwrap(),
            "{\"c\":1}"
        );
        assert_eq!(
            std::fs::read_to_string(n.join("events.log")).unwrap(),
            "sealed"
        );
        assert_eq!(crate::owner::read(&n).unwrap().key, "old");
    }

    #[tokio::test]
    async fn second_run_is_noop() {
        let h = home();
        h.node("old", HOST);
        let id = h.session("old", None);
        std::fs::create_dir_all(h.machine("old/wasl")).unwrap();
        let first = h.run(HOST).await;
        assert_eq!(first.adopted, vec![id.clone()]);
        let j = journal(&h.local(&id));
        let second = h.run(HOST).await;
        assert!(second.adopted.is_empty() && second.ended.is_empty() && second.moved.is_empty());
        assert!(second.left.is_empty());
        assert_eq!(journal(&h.local(&id)), j);
    }
}
