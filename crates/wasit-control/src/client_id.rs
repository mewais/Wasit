//! [`ClientId`]: the stable identity of one client installation (a GUI, a CLI profile), and
//! its persistence ([`load_or_create`]).
//!
//! A client announces its id in its [`crate::Hello`]; a router stamps it on the frames it
//! forwards, so the serving daemon knows *who* asked (e.g. to de-duplicate a retried command per
//! client). The id names an installation, never a person or a secret, so every hop may log it.

use std::fmt;
use std::fs;
use std::io::{self, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};

/// `[A-Za-z0-9._-]{1,64}`. Validated on construction and on deserialization: a frame or hello
/// carrying anything else is malformed.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(transparent)]
pub struct ClientId(String);

/// A text that is not a [`ClientId`]. The text itself is not kept: it came from outside.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidClientId;

impl fmt::Display for InvalidClientId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a client id is 1 to 64 characters of letters, digits, '.', '_' and '-'")
    }
}

impl std::error::Error for InvalidClientId {}

/// RFC 4648 base32 alphabet, lower-cased (ids are compared byte-wise; one case avoids two
/// spellings of the same id).
const BASE32: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";

impl ClientId {
    pub const MAX: usize = 64;

    pub fn new(s: &str) -> Result<ClientId, InvalidClientId> {
        let ok = (1..=Self::MAX).contains(&s.len())
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if ok {
            Ok(ClientId(s.to_owned()))
        } else {
            Err(InvalidClientId)
        }
    }

    /// A fresh id: `c-` and 26 base32 characters (130 random bits, so two installations never
    /// collide in practice).
    pub fn generate() -> ClientId {
        let mut s = String::with_capacity(28);
        s.push_str("c-");
        for _ in 0..26 {
            s.push(BASE32[fastrand::usize(..32)] as char);
        }
        ClientId(s)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ClientId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::str::FromStr for ClientId {
    type Err = InvalidClientId;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        ClientId::new(s)
    }
}

impl<'de> Deserialize<'de> for ClientId {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<ClientId, D::Error> {
        let s = String::deserialize(d)?;
        ClientId::new(&s).map_err(serde::de::Error::custom)
    }
}

/// The id stored at `path`, creating it (with a fresh [`ClientId::generate`]) when the file does
/// not exist.
///
/// Creation is atomic across processes: the id is written and synced to a private temporary
/// file, then hard-linked to `path`. A link fails with `AlreadyExists` when another process won
/// the race, and the winner's id is read and returned, so every racer agrees on one id and no
/// reader ever sees a partly written file.
///
/// A file whose content is not a valid id is an [`io::ErrorKind::InvalidData`] error and is left
/// as it is: regenerating would silently change this installation's identity.
pub fn load_or_create(path: &Path) -> io::Result<ClientId> {
    match read(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        other => return other,
    }
    let id = ClientId::generate();
    let dir = path.parent().filter(|p| !p.as_os_str().is_empty());
    let dir = dir.unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(dir)?;
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "client_id".into());
    let tmp = dir.join(format!(".{name}.{}.tmp", id.as_str()));
    let linked = (|| {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        writeln!(f, "{}", id.as_str())?;
        f.sync_all()?;
        drop(f);
        fs::hard_link(&tmp, path)
    })();
    // The temporary file has served its purpose either way.
    let _ = fs::remove_file(&tmp);
    match linked {
        Ok(()) => Ok(id),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => read(path),
        Err(e) => Err(e),
    }
}

fn read(path: &Path) -> io::Result<ClientId> {
    let text = fs::read_to_string(path)?;
    ClientId::new(text.trim()).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}
