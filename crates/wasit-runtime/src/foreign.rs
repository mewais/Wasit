//! Foreign sessions: the sessions of the other nodes sharing this home directory.
//!
//! A daemon's data directory is `<home>/.marsad/machines/<key>`; its siblings
//! (`machines/<other>/sessions/*`) belong to other nodes. They are listed so a user sees every
//! session wherever it runs, but strictly read-only: nothing is ever created, written, locked or
//! probed there (a sibling's `shim.lock` lives in that node's runtime directory, and an `flock`
//! across NFS would say nothing true anyway). What a foreign session is comes from its durable
//! files alone:
//!
//! * its journal ends with an `exited` record → it stopped there ([`Placement::StoppedElsewhere`]);
//! * otherwise, when its `owner.json` names the node that started it → as far as this node can
//!   tell, it runs there ([`Placement::Elsewhere`]). A node that went down leaves its sessions
//!   so until its daemon starts again (design: errs toward "still running there");
//! * otherwise (no owner record: written before owner records existed) → its state is unknown
//!   ([`Placement::UnknownElsewhere`]). A journal without an exit record is all such a session
//!   has, and an unclean death leaves exactly that, so it is never called running.
//!
//! Each daemon records its node in its own directory at start (`machines/<key>/node.json`,
//! [`write_node_record`]), so a session without an owner record can still name its machine.
//!
//! Siblings are scanned on demand (a session list, a host-feed subscription, a request naming a
//! session this daemon does not own), never by a timer. A directory watch would not help: inotify
//! does not report another NFS client's writes.

use std::collections::BTreeMap;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::config::RuntimeConfig;
use crate::core::blank_snapshot;
use crate::wire::{
    terminating_signal, MovedTo, NodeIdentity, Phase, Placement, SessionId, SessionNode,
    SessionSnapshot,
};

/// `machines/<key>/node.json`: which machine a data directory belongs to, written by that
/// machine's daemon at its start. Siblings read it only to name the machine.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct NodeRecord {
    pub key: String,
    pub hostname: String,
    #[serde(default)]
    pub boot_id: Option<String>,
    /// When the daemon that wrote it started (ms since the Unix epoch).
    pub last_seen_ms: u64,
}

/// Record `node` in this daemon's own data directory (temporary file renamed into place, so a
/// sibling reading over NFS sees a whole record). Never called on a sibling's directory.
///
/// `node.json` is shared with other owners (the Wasl daemon keeps its `host_id` there), so the
/// keys already in it are kept: only [`NodeRecord`]'s keys are replaced. A file that is missing,
/// unreadable, not JSON, or not a JSON object has no keys to keep, so it is overwritten whole,
/// as it always was.
pub(crate) fn write_node_record(data_dir: &Path, node: &NodeIdentity) -> io::Result<()> {
    use std::io::Write;
    let last_seen_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let rec = NodeRecord {
        key: node.key.clone(),
        hostname: node.hostname.clone(),
        boot_id: node.boot_id.clone(),
        last_seen_ms,
    };
    let mut merged = match std::fs::read(data_dir.join(NODE_FILE))
        .ok()
        .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
    {
        Some(serde_json::Value::Object(existing)) => existing,
        _ => serde_json::Map::new(),
    };
    let serde_json::Value::Object(own) = serde_json::to_value(&rec).map_err(io::Error::other)?
    else {
        unreachable!("a struct serializes to a JSON object");
    };
    merged.extend(own);
    let body = serde_json::to_vec(&serde_json::Value::Object(merged)).map_err(io::Error::other)?;
    let tmp = data_dir.join(format!(
        ".{NODE_FILE}.{}.{:08x}.tmp",
        std::process::id(),
        fastrand::u32(..)
    ));
    let written = (|| {
        let mut f = wasit_diag::private::open(&tmp, |o| {
            o.write(true).create_new(true);
        })?;
        f.write_all(&body)?;
        f.sync_all()?;
        std::fs::rename(&tmp, data_dir.join(NODE_FILE))
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written
}

/// The node record of the machine directory `machine_dir`, when it has a readable one.
pub(crate) fn read_node_record(machine_dir: &Path) -> Option<NodeRecord> {
    let bytes = std::fs::read(machine_dir.join(NODE_FILE)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// The directory that holds every node's data directory (`machines/<key>`).
const MACHINES_DIR: &str = "machines";
pub(crate) const JOURNAL: &str = "journal.ndjson";
/// A daemon's record of its own node, in its data directory ([`NodeRecord`]).
pub(crate) const NODE_FILE: &str = "node.json";
/// How much of a journal's end is read to find its last record: an `exited` record is far
/// smaller, so a last line longer than this is not one.
const TAIL: u64 = 64 * 1024;

/// A session of another node, as last scanned.
#[derive(Clone)]
pub(crate) struct Foreign {
    pub dir: PathBuf,
    pub snapshot: Arc<SessionSnapshot>,
    /// The journal length the snapshot was made at: an unchanged journal is not read again.
    journal_len: u64,
    /// The hand-over found at the scan (a claim, not a journal write, so checked on its own).
    moved: Option<MovedTo>,
}

impl Foreign {
    /// Why an operation other than reading cannot be applied to this session here.
    pub(crate) fn refusal(&self) -> String {
        if let Some(m) = &self.snapshot.moved_to {
            return crate::claim::moved_refusal(m);
        }
        let host = self
            .snapshot
            .node
            .as_ref()
            .and_then(|n| n.hostname.as_deref())
            .unwrap_or("another node");
        match self.snapshot.placement {
            Placement::UnknownElsewhere => {
                let from = self
                    .snapshot
                    .node
                    .as_ref()
                    .and_then(|n| n.hostname.as_deref())
                    .unwrap_or("another machine");
                format!("the session is from {from}, sharing this home; its state is unknown here — open it there")
            }
            Placement::StoppedElsewhere => {
                format!("the session stopped on {host} — switch to that node to continue it")
            }
            _ => format!("the session runs on {host} — switch to that node"),
        }
    }
}

/// The sessions directories of this node's siblings, with their machine keys. Empty unless the
/// data directory is laid out as `.../machines/<key>` (a standalone data directory has no
/// siblings, and its parent is never scanned).
fn sibling_roots(data_dir: &Path) -> Vec<(String, PathBuf)> {
    let (Some(parent), Some(own)) = (data_dir.parent(), data_dir.file_name()) else {
        return Vec::new();
    };
    if parent.file_name().and_then(|n| n.to_str()) != Some(MACHINES_DIR) {
        return Vec::new();
    }
    let Ok(rd) = std::fs::read_dir(parent) else {
        return Vec::new();
    };
    rd.filter_map(Result::ok)
        .filter(|e| e.file_name() != own && e.file_type().is_ok_and(|t| t.is_dir()))
        .filter_map(|e| {
            let key = e.file_name().to_str()?.to_string();
            Some((key, e.path().join("sessions")))
        })
        .collect()
}

/// What a scan learns of one session directory, from blocking reads.
struct Found {
    id: SessionId,
    key: String,
    dir: PathBuf,
    journal_len: u64,
    moved: Option<MovedTo>,
    /// The machine's own record (`node.json`), when it has one.
    machine: Option<NodeRecord>,
}

fn list_sessions(data_dir: &Path, is_local: &dyn Fn(&SessionId) -> bool) -> Vec<Found> {
    let mut out = Vec::new();
    for (key, sessions) in sibling_roots(data_dir) {
        let Ok(rd) = std::fs::read_dir(&sessions) else {
            continue;
        };
        let machine = sessions.parent().and_then(read_node_record);
        for e in rd.filter_map(Result::ok) {
            let Some(id) = e.file_name().to_str().and_then(SessionId::parse) else {
                continue;
            };
            // The same id under this node's own directory is this node's session.
            if is_local(&id) {
                continue;
            }
            let dir = e.path();
            let journal_len = std::fs::metadata(dir.join(JOURNAL)).map_or(0, |m| m.len());
            let moved = crate::claim::moved_to(&dir);
            out.push(Found {
                id,
                key: key.clone(),
                dir,
                journal_len,
                moved,
                machine: machine.clone(),
            });
        }
    }
    out
}

/// The `data` of the journal's last record when that record is `exited`, else `None` (a torn
/// last line is not a record).
pub(crate) fn exit_record(journal: &Path) -> io::Result<Option<serde_json::Value>> {
    let mut f = match std::fs::File::open(journal) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let len = f.metadata()?.len();
    let start = len.saturating_sub(TAIL);
    f.seek(SeekFrom::Start(start))?;
    let mut buf = Vec::new();
    f.take(TAIL).read_to_end(&mut buf)?;
    let Some(end) = buf.iter().rposition(|&b| b == b'\n') else {
        return Ok(None);
    };
    let body = &buf[..end];
    let line = match body.iter().rposition(|&b| b == b'\n') {
        Some(p) => &body[p + 1..],
        // The whole tail is one line: unless it starts the file it may be cut, and a line that
        // long is not an exit record anyway.
        None if start == 0 => body,
        None => return Ok(None),
    };
    let Ok(rec) = serde_json::from_slice::<serde_json::Value>(line) else {
        return Ok(None);
    };
    Ok((rec["kind"] == "exited").then(|| rec["data"].clone()))
}

/// The phase a stopped foreign session shows, from its exit record (as the adoption of a local
/// one reads it).
fn stopped_phase(data: &serde_json::Value) -> Phase {
    let code = data["code"].as_i64().map(|c| c as i32);
    let signal = data["signal"].as_i64().map(|s| s as i32);
    // A termination by signal is a stop, as the owner records it (`wire::terminating_signal`).
    if code == Some(0) || data.get("lost").is_some() || terminating_signal(code, signal).is_some() {
        return Phase::Exited { code };
    }
    Phase::Failed {
        reason: match (code, data["signal"].as_i64()) {
            (Some(c), _) => format!("the CLI exited with code {c}"),
            (None, Some(s)) => format!("the CLI was killed by signal {s}"),
            _ => "the CLI exited".into(),
        },
        stderr_tail: Vec::new(),
    }
}

/// The snapshot of one foreign session, or `None` when it cannot be shown (no readable
/// `session.json`, or a driver this runtime does not know).
async fn describe(cfg: &RuntimeConfig, f: &Found) -> Option<SessionSnapshot> {
    let file = crate::store::read(&f.dir).await.ok()?;
    if file.id != f.id {
        return None;
    }
    let desc = cfg.registry.get(&file.driver).ok()?;
    let (exit, owner) = {
        let dir = f.dir.clone();
        tokio::task::spawn_blocking(move || {
            (
                exit_record(&dir.join(JOURNAL)).ok().flatten(),
                crate::owner::read(&dir),
            )
        })
        .await
        .ok()?
    };
    let meta = file.meta();
    let (mut snap, placement) = match exit {
        Some(data) => {
            // A log the owner sealed at this journal length holds the session's full snapshot,
            // with the owner's verdict on whether it can be continued (a continue here hands it
            // over, see `crate::claim`). Without one, nothing here can tell.
            let snap = match crate::eventlog::sealed_snapshot(&f.dir, f.journal_len).await {
                Some(s) => s,
                None => {
                    let mut s = blank_snapshot(&meta, desc.as_ref(), stopped_phase(&data), true);
                    // No verdict either way (a blank snapshot's guess is not the owner's): the
                    // user may still force a resume at their own risk (see `continue_elsewhere`).
                    s.continuable = false;
                    s.not_continuable = None;
                    s
                }
            };
            (snap, Placement::StoppedElsewhere)
        }
        // Its live state is known only to its node: the phase is a placeholder.
        None if owner.is_some() => (
            blank_snapshot(&meta, desc.as_ref(), Phase::Idle, true),
            Placement::Elsewhere,
        ),
        // No owner record: nothing durable says it runs (see the module doc).
        None => (
            blank_snapshot(&meta, desc.as_ref(), Phase::Idle, true),
            Placement::UnknownElsewhere,
        ),
    };
    snap.placement = placement;
    snap.moved_to = f.moved.clone();
    // The host name comes from a record that names it, or is unknown: the machine key is never
    // put in its place (Marsad shows the key only as a detail, from `key`).
    let hostname = owner
        .map(|o| o.hostname)
        .or_else(|| f.machine.as_ref().map(|m| m.hostname.clone()))
        .filter(|h| !h.trim().is_empty());
    snap.node = Some(SessionNode {
        key: f.key.clone(),
        hostname,
    });
    // Nothing that acts on the session applies here but a continue of a stopped one.
    snap.pid = None;
    snap.continuable &= snap.placement == Placement::StoppedElsewhere && f.moved.is_none();
    snap.can_interrupt = false;
    snap.pending_gates.clear();
    Some(snap)
}

/// Scan the siblings: the foreign sessions now, reusing `prev`'s entries whose journal did not
/// change. `is_local` names the ids this node owns (never listed as foreign).
pub(crate) async fn scan(
    cfg: &Arc<RuntimeConfig>,
    prev: &BTreeMap<SessionId, Foreign>,
    is_local: impl Fn(&SessionId) -> bool + Send + 'static,
) -> BTreeMap<SessionId, Foreign> {
    let data_dir = cfg.data_dir.clone();
    let found = tokio::task::spawn_blocking(move || list_sessions(&data_dir, &is_local))
        .await
        .unwrap_or_default();
    let mut out = BTreeMap::new();
    for f in found {
        if let Some(p) = prev.get(&f.id) {
            if p.dir == f.dir && p.journal_len == f.journal_len && p.moved == f.moved {
                out.insert(f.id.clone(), p.clone());
                continue;
            }
        }
        if let Some(snap) = describe(cfg, &f).await {
            out.insert(
                f.id.clone(),
                Foreign {
                    dir: f.dir,
                    snapshot: Arc::new(snap),
                    journal_len: f.journal_len,
                    moved: f.moved,
                },
            );
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_complete_last_exited_record_ends_the_session() {
        let d = tempfile::tempdir().unwrap();
        let j = d.path().join(JOURNAL);
        assert_eq!(exit_record(&j).unwrap(), None);
        std::fs::write(&j, "{\"seq\":1,\"kind\":\"spawned\",\"data\":{}}\n").unwrap();
        assert_eq!(exit_record(&j).unwrap(), None);
        std::fs::write(
            &j,
            "{\"seq\":1,\"kind\":\"spawned\",\"data\":{}}\n{\"seq\":2,\"kind\":\"exited\",\"data\":{\"code\":0}}\n",
        )
        .unwrap();
        assert_eq!(
            exit_record(&j).unwrap(),
            Some(serde_json::json!({"code": 0}))
        );
        // Torn: the exit record is not complete yet.
        std::fs::write(
            &j,
            "{\"seq\":1,\"kind\":\"spawned\",\"data\":{}}\n{\"seq\":2,\"kind\":\"exited\"",
        )
        .unwrap();
        assert_eq!(exit_record(&j).unwrap(), None);
    }

    #[test]
    fn node_record_keeps_foreign_keys_and_overwrites_invalid_files() {
        let node = NodeIdentity {
            key: "k".into(),
            hostname: "h".into(),
            boot_id: None,
        };
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join(NODE_FILE);
        // Not JSON, and JSON that is not an object: nothing to keep, so the file is replaced.
        for bad in ["{not json", "[1,2]", "\"str\""] {
            std::fs::write(&p, bad).unwrap();
            write_node_record(d.path(), &node).unwrap();
            let v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
            assert_eq!(v["key"], "k", "{bad}");
            assert_eq!(v.as_object().unwrap().len(), 4, "{bad}: {v}");
        }
        // A valid object keeps its foreign keys; a later write still replaces Wasit's own.
        std::fs::write(&p, r#"{"host_id":"x","key":"old"}"#).unwrap();
        write_node_record(d.path(), &node).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        assert_eq!(v["host_id"], "x");
        assert_eq!(v["key"], "k");
        assert!(v["boot_id"].is_null());
        assert_eq!(read_node_record(d.path()).unwrap().hostname, "h");
    }

    #[test]
    fn siblings_only_under_a_machines_directory() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("a/sessions")).unwrap();
        std::fs::create_dir_all(d.path().join("b/sessions")).unwrap();
        assert!(sibling_roots(&d.path().join("a")).is_empty());
        let m = d.path().join(MACHINES_DIR);
        std::fs::create_dir_all(m.join("a/sessions")).unwrap();
        std::fs::create_dir_all(m.join("b/sessions")).unwrap();
        let roots = sibling_roots(&m.join("a"));
        assert_eq!(roots, vec![("b".to_string(), m.join("b/sessions"))]);
    }
}
