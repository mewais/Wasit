//! The session's owner record: `owner.json` in its data directory names the node (machine key,
//! kernel host name, boot id) that started the session's current process generation.
//!
//! It is rewritten at every generation start, before the shim is spawned, so a crash right after
//! the spawn still leaves the right owner. On a shared filesystem it is written to a temporary
//! file and renamed into place, so a reader on another node sees the old record or the new one,
//! never half of one.
//!
//! Its one use here: when this node's daemon adopts a session whose record carries this node's
//! key but another boot id, the node rebooted since that generation ran, so its process is gone
//! for certain; the generation is ended durably ([`end_if_rebooted`]) and the session reads as
//! stopped, not as a shim that died. A session without the record (written by an older build)
//! keeps the plain lock probe until its next generation start writes one.

use std::io::{self, Write};
use std::path::Path;

use crate::wire::NodeIdentity;

/// The owner record's file name, in the session's data directory.
pub(crate) const OWNER_FILE: &str = "owner.json";

/// The reason recorded in the `exited` record that ends a generation of a rebooted node.
pub(crate) const REBOOTED: &str = "node rebooted";

/// The reason recorded in the `exited` record that ends a generation this machine ran under an
/// earlier machine key (`crate::rehome`).
pub(crate) const MACHINE_CHANGED: &str = "machine changed";

/// Record `node` as the owner of the session in `dir` (atomically, see the module doc).
pub(crate) fn write(dir: &Path, node: &NodeIdentity) -> io::Result<()> {
    let body = serde_json::to_vec(node).map_err(io::Error::other)?;
    let tmp = dir.join(format!(
        ".{OWNER_FILE}.{}.{:08x}.tmp",
        std::process::id(),
        fastrand::u32(..)
    ));
    let written = (|| {
        let mut f = wasit_diag::private::open(&tmp, |o| {
            o.write(true).create_new(true);
        })?;
        f.write_all(&body)?;
        f.sync_all()?;
        std::fs::rename(&tmp, dir.join(OWNER_FILE))
    })();
    if written.is_err() {
        // Best effort: the temporary file is useless once the rename did not happen.
        let _ = std::fs::remove_file(&tmp);
    }
    written
}

/// At a generation start, before its shim is spawned: record `node` (if the runtime has one) as
/// the owner of session `id` in `dir`. A failure is reported, not returned: it leaves the previous
/// record (or none), and adoption then falls back to the plain lock probe, which stays correct.
pub(crate) async fn record_start(
    id: &crate::wire::SessionId,
    dir: &Path,
    node: Option<&NodeIdentity>,
) {
    let Some(node) = node.cloned() else { return };
    let dir = dir.to_path_buf();
    let written = tokio::task::spawn_blocking(move || write(&dir, &node))
        .await
        .map_err(io::Error::other)
        .and_then(|r| r);
    if let Err(e) = written {
        crate::diag::persist_failed(id, &e);
    }
}

/// The owner record of the session in `dir`; `None` when there is none or it cannot be read.
pub(crate) fn read(dir: &Path) -> Option<NodeIdentity> {
    let bytes = std::fs::read(dir.join(OWNER_FILE)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Whether the generation `recorded` started ran on node `current` in an earlier boot: same key,
/// both boot ids known, and different.
pub(crate) fn rebooted_since(recorded: &NodeIdentity, current: &NodeIdentity) -> bool {
    recorded.key == current.key
        && matches!(
            (&recorded.boot_id, &current.boot_id),
            (Some(then), Some(now)) if then != now
        )
}

/// If the session in `dir` (runtime directory `run`) was last started by `current` before a
/// reboot, end its generation durably (see `wasit_shim::end_lost_generation`). Returns whether a
/// record was appended.
pub(crate) async fn end_if_rebooted(
    dir: &Path,
    run: &Path,
    current: &NodeIdentity,
) -> Result<bool, wasit_shim::Error> {
    let recorded = {
        let dir = dir.to_path_buf();
        tokio::task::spawn_blocking(move || read(&dir)).await?
    };
    match recorded {
        Some(r) if rebooted_since(&r, current) => {
            wasit_shim::end_lost_generation(dir, run, serde_json::json!({ "lost": REBOOTED })).await
        }
        _ => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(key: &str, boot: Option<&str>) -> NodeIdentity {
        NodeIdentity {
            key: key.into(),
            hostname: "h".into(),
            boot_id: boot.map(str::to_string),
        }
    }

    #[test]
    fn only_another_boot_of_the_same_node_counts_as_a_reboot() {
        let now = node("k", Some("b2"));
        assert!(rebooted_since(&node("k", Some("b1")), &now));
        assert!(!rebooted_since(&node("k", Some("b2")), &now));
        assert!(!rebooted_since(&node("other", Some("b1")), &now));
        assert!(!rebooted_since(&node("k", None), &now));
        assert!(!rebooted_since(&node("k", Some("b1")), &node("k", None)));
    }

    #[test]
    fn the_record_round_trips_and_leaves_no_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read(dir.path()), None);
        write(dir.path(), &node("k", Some("b1"))).unwrap();
        write(dir.path(), &node("k", Some("b2"))).unwrap();
        assert_eq!(read(dir.path()), Some(node("k", Some("b2"))));
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from(OWNER_FILE)]);
    }
}
