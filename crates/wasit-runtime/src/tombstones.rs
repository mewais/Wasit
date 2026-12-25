//! The ids of deleted sessions (`<data>/sessions/.deleted`, one id per line), so a retried
//! delete whose first try removed the session is answered `already` instead of
//! `session_not_found`.
//!
//! The id is appended and synced *before* the session's directory is removed: a crash between
//! the two leaves a tombstoned directory, which adoption finishes removing instead of reviving
//! a session the user deleted.

use std::collections::VecDeque;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::wire::SessionId;

/// How many deleted ids are kept. A retry comes within seconds of its first try; this bounds the
/// file (rewritten to this size when a manager starts) and the memory.
pub(crate) const TOMBSTONE_MEMORY: usize = 1024;

const FILE: &str = ".deleted";

pub(crate) struct Tombstones {
    path: PathBuf,
    ids: Mutex<VecDeque<SessionId>>,
    /// Serialises appends, so two deletes never interleave their lines.
    append: tokio::sync::Mutex<()>,
}

impl Tombstones {
    /// Read the tombstones of `sessions_dir`, keeping the last [`TOMBSTONE_MEMORY`]; a file that
    /// held more (or unreadable lines) is rewritten with just those, by a temporary file renamed
    /// over it so a crash never leaves it half written.
    pub(crate) async fn load(sessions_dir: &Path) -> io::Result<Tombstones> {
        let path = sessions_dir.join(FILE);
        let text = match tokio::fs::read_to_string(&path).await {
            Ok(t) => t,
            Err(e) if e.kind() == io::ErrorKind::NotFound => String::new(),
            Err(e) => return Err(e),
        };
        let lines = text.lines().count();
        let mut ids: VecDeque<SessionId> = text.lines().filter_map(SessionId::parse).collect();
        while ids.len() > TOMBSTONE_MEMORY {
            ids.pop_front();
        }
        if ids.len() != lines {
            let tmp = sessions_dir.join(format!("{FILE}.tmp"));
            let body: String = ids.iter().map(|id| format!("{id}\n")).collect();
            write_synced(&tmp, body.into_bytes(), false).await?;
            tokio::fs::rename(&tmp, &path).await?;
        }
        Ok(Tombstones {
            path,
            ids: Mutex::new(ids),
            append: tokio::sync::Mutex::new(()),
        })
    }

    pub(crate) fn contains(&self, id: &SessionId) -> bool {
        self.ids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(id)
    }

    /// Append `id` and sync it to disk.
    pub(crate) async fn record(&self, id: &SessionId) -> io::Result<()> {
        let _serial = self.append.lock().await;
        write_synced(&self.path, format!("{id}\n").into_bytes(), true).await?;
        let mut ids = self.ids.lock().unwrap_or_else(|e| e.into_inner());
        ids.retain(|i| i != id);
        ids.push_back(id.clone());
        while ids.len() > TOMBSTONE_MEMORY {
            ids.pop_front();
        }
        Ok(())
    }
}

async fn write_synced(path: &Path, bytes: Vec<u8>, append: bool) -> io::Result<()> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .append(append)
            .truncate(!append)
            .open(&path)?;
        f.write_all(&bytes)?;
        f.sync_all()
    })
    .await
    .map_err(io::Error::other)?
}
