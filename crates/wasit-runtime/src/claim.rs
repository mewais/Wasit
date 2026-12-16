//! Generation claims: who may start a session's next process generation.
//!
//! Every generation start — the first one when the session is created, every continue after
//! that, and a continue from another node — first claims the generation by creating
//! `claims/<gen>` in the session's data directory. The file is written under a temporary name and
//! hard-linked into place: a hard link to an existing name fails on every filesystem (NFS and
//! Lustre included, where `O_EXCL` creation is not reliable), so of any number of racing starters
//! exactly one creates it. The content names the claimer (its node identity and a fresh nonce),
//! so a claimer that gets `EEXIST` back — as an NFS client does when the server's reply to its own
//! retransmitted link was lost — reads the file and still knows the generation is its own.
//!
//! A claim may also hand the session over: a node continuing another node's stopped session
//! claims that session's next generation with `moved_to` naming the new session it starts in its
//! own directory. That single file is the only write ever made in another node's directory, and
//! it closes the session for good: every later start (its owner's included) finds the move and
//! is refused, naming the successor.
//!
//! A takeover (`sessions.continue` with `takeover: true`, owner-approved P4) makes the same
//! hand-over claim of a session another node may still be running, marked `takeover`. The owner
//! daemon stops its own copy when it next looks at its sessions' claims (any foreign refresh:
//! a session list, a host-feed subscription, an adopt). Accepted risk: until then two agents run
//! on one conversation. No timer shortens that window — the claim is the only signal, and the
//! owner reads it on demand only.
//!
//! A hand-over whose new session then fails to launch is revoked: the node that made it at once
//! claims the following generation with `revoked` set. The highest claim decides: a hand-over is
//! in force only while it is the highest; after a revocation (or any other start) the session is
//! continuable again, from any node, under the normal rules.
//!
//! A hand-over is claimed before its new session exists, never after: the successor must not
//! run (and resume the conversation) unless the claim was won. So a daemon that dies between the
//! claim and the successor's `session.json` leaves a hand-over to nothing. The node that made it
//! repairs it ([`revoke_if_still_moved`]), on its daemon's start and on each scan of the other
//! nodes' sessions: a hand-over to this node's key whose successor has no `session.json` and is
//! not being launched right now is revoked like a failed launch. Only the claiming node may do
//! this: another node cannot tell a dead launch from one still under way.
//!
//! Writes in another node's directory are kept to the claim itself: the temporary file is
//! created inside `claims/` (never next to the session's own files) and removed right after the
//! link; `claims/` itself is created only for a session of a build without claims.
//!
//! Generations are numbered by the claims alone (the highest existing claim plus one), so a
//! session from a build without claims simply starts at 1.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::wire::{MovedTo, NodeIdentity};

/// The claims directory, in the session's data directory.
pub(crate) const CLAIMS_DIR: &str = "claims";

/// The content of one claim file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Claim {
    /// The claiming node (`None`: the runtime was configured without a node identity).
    #[serde(default)]
    pub node: Option<NodeIdentity>,
    /// Unique to this one claim attempt: what tells the claimer its own file from another's.
    pub nonce: String,
    /// Set when the claim hands the session over to a session on another node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moved_to: Option<MovedTo>,
    /// Set when the claim revokes the hand-over just before it: why its launch failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked: Option<String>,
    /// Set on a hand-over forced over a session its owner may still be running: the owner stops
    /// its copy when it finds this claim (see the module doc).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub takeover: bool,
}

impl Claim {
    /// A fresh claim by `node` (a new nonce every call).
    pub(crate) fn new(node: Option<NodeIdentity>, moved_to: Option<MovedTo>) -> Self {
        Claim {
            node,
            nonce: format!("{:032x}", fastrand::u128(..)),
            moved_to,
            revoked: None,
            takeover: false,
        }
    }

    /// A fresh claim by `node` revoking the hand-over before it, for `reason`.
    pub(crate) fn revoking(node: Option<NodeIdentity>, reason: String) -> Self {
        Claim {
            revoked: Some(reason),
            ..Claim::new(node, None)
        }
    }

    /// Why a start that found this claim in its way is refused.
    fn refusal(&self) -> String {
        match &self.moved_to {
            Some(m) => moved_refusal(m),
            None => format!(
                "the session's next generation was started on {}",
                self.node
                    .as_ref()
                    .map_or("another node", |n| n.hostname.as_str())
            ),
        }
    }
}

/// Why anything that would start a session handed over to `m` is refused.
pub(crate) fn moved_refusal(m: &MovedTo) -> String {
    format!(
        "the session was continued on {} (as session {})",
        m.hostname, m.id
    )
}

/// Why a generation start was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub reason: String,
    /// The session the refused one was handed over to, when that is why.
    pub moved_to: Option<MovedTo>,
}

impl Refusal {
    fn by(c: &Claim) -> Self {
        Refusal {
            reason: c.refusal(),
            moved_to: c.moved_to.clone(),
        }
    }
}

/// How an attempt to claim one generation ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Won,
    /// Another claimer created the file first; its content.
    Lost(Claim),
}

fn claim_path(dir: &Path, gen: u64) -> PathBuf {
    dir.join(CLAIMS_DIR).join(gen.to_string())
}

fn read_claim(path: &Path) -> io::Result<Claim> {
    let bytes = std::fs::read(path)?;
    serde_json::from_slice(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Claim generation `gen` of the session in `dir` for `claim` (see the module doc).
pub(crate) fn claim(dir: &Path, gen: u64, claim: &Claim) -> io::Result<Outcome> {
    let claims = dir.join(CLAIMS_DIR);
    // A session from a build without claims has no directory yet.
    std::fs::create_dir_all(&claims)?;
    let body = serde_json::to_vec(claim).map_err(io::Error::other)?;
    let tmp = claims.join(format!(".{gen}.{}.tmp", claim.nonce));
    let target = claim_path(dir, gen);
    let linked = (|| {
        let mut f = wasit_diag::private::open(&tmp, |o| {
            o.write(true).create_new(true);
        })?;
        f.write_all(&body)?;
        // Durable before it is visible under its real name: a reader never sees a torn claim.
        f.sync_all()?;
        drop(f);
        std::fs::hard_link(&tmp, &target)
    })();
    // Best effort: the temporary name is useless either way.
    let _ = std::fs::remove_file(&tmp);
    match linked {
        Ok(()) => Ok(Outcome::Won),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            let found = read_claim(&target)?;
            if found.nonce == claim.nonce {
                Ok(Outcome::Won)
            } else {
                Ok(Outcome::Lost(found))
            }
        }
        Err(e) => Err(e),
    }
}

/// The highest claimed generation of the session in `dir` and its claim; `None` when nothing
/// was ever claimed.
pub(crate) fn latest(dir: &Path) -> io::Result<Option<(u64, Claim)>> {
    let rd = match std::fs::read_dir(dir.join(CLAIMS_DIR)) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let top = rd
        .filter_map(Result::ok)
        .filter_map(|e| e.file_name().to_str()?.parse::<u64>().ok())
        .max();
    match top {
        Some(gen) => Ok(Some((gen, read_claim(&claim_path(dir, gen))?))),
        None => Ok(None),
    }
}

/// The session the session in `dir` was taken over by (a hand-over claim marked `takeover` is
/// its highest claim), with the host that took it.
pub(crate) fn taken_over(dir: &Path) -> Option<(MovedTo, String)> {
    let (_, c) = latest(dir).ok().flatten()?;
    let to = c.moved_to.filter(|_| c.takeover)?;
    let by = c.node.map_or_else(|| to.hostname.clone(), |n| n.hostname);
    Some((to, by))
}

/// The session the session in `dir` was handed over to, if it was.
pub(crate) fn moved_to(dir: &Path) -> Option<MovedTo> {
    latest(dir).ok().flatten().and_then(|(_, c)| c.moved_to)
}

/// Claim the next generation of the session in `dir` for `claim`. `Ok(Err(reason))`: the start
/// is refused — the session was handed over, or another start won the generation.
pub(crate) fn claim_next(dir: &Path, claim: &Claim) -> io::Result<Result<u64, Refusal>> {
    let gen = match latest(dir)? {
        Some((_, c)) if c.moved_to.is_some() => return Ok(Err(Refusal::by(&c))),
        Some((gen, _)) => gen + 1,
        None => 1,
    };
    Ok(match self::claim(dir, gen, claim)? {
        Outcome::Won => Ok(gen),
        Outcome::Lost(other) => Err(Refusal::by(&other)),
    })
}

/// Revoke the hand-over made as generation `moved` of the session in `dir` (its launch failed):
/// claim generation `moved + 1` with `revoked` set (see the module doc). Off the async runtime.
pub(crate) async fn revoke(
    dir: &Path,
    moved: u64,
    node: Option<NodeIdentity>,
    reason: String,
) -> io::Result<Outcome> {
    let dir = dir.to_path_buf();
    let c = Claim::revoking(node, reason);
    tokio::task::spawn_blocking(move || claim(&dir, moved + 1, &c))
        .await
        .map_err(io::Error::other)?
}

/// Revoke the hand-over to `to` if it is still the session's highest claim (blocking); returns
/// whether this call revoked it.
pub(crate) fn revoke_if_still_moved(
    dir: &Path,
    to: &MovedTo,
    node: Option<NodeIdentity>,
    reason: String,
) -> io::Result<bool> {
    match latest(dir)? {
        Some((gen, c)) if c.moved_to.as_ref() == Some(to) => {
            Ok(claim(dir, gen + 1, &Claim::revoking(node, reason))? == Outcome::Won)
        }
        _ => Ok(false),
    }
}

/// The start guard: a session whose `owner.json` names another host name and whose journal does
/// not end with an `exited` record may still be running on that host (another node sharing this
/// home under a different key, or the same key before the host name split it). Starting it here
/// would run two agents on one journal, so only an explicit takeover may. `None`: no objection.
fn foreign_unfinished_start(
    dir: &Path,
    node: Option<&NodeIdentity>,
) -> io::Result<Option<Refusal>> {
    let (Some(node), Some(recorded)) = (node, crate::owner::read(dir)) else {
        return Ok(None);
    };
    if recorded.hostname.eq_ignore_ascii_case(&node.hostname) {
        return Ok(None);
    }
    if crate::foreign::exit_record(&dir.join(crate::foreign::JOURNAL))?.is_some() {
        return Ok(None);
    }
    Ok(Some(Refusal {
        reason: format!(
            "the session was last started on {}, with no exit record",
            recorded.hostname
        ),
        moved_to: None,
    }))
}

/// [`claim_next`] off the async runtime, for a start by `node`, after the start guard
/// ([`foreign_unfinished_start`]; a takeover skips it). Any failure refuses the start:
/// without the claim nothing says this start is the only one.
pub(crate) async fn claim_next_start(
    dir: &Path,
    node: Option<NodeIdentity>,
    moved_to: Option<MovedTo>,
    takeover: bool,
) -> Result<u64, Refusal> {
    let dir = dir.to_path_buf();
    let claim = Claim {
        takeover,
        ..Claim::new(node, moved_to)
    };
    let res = tokio::task::spawn_blocking(move || {
        if !claim.takeover {
            if let Some(r) = foreign_unfinished_start(&dir, claim.node.as_ref())? {
                return Ok(Err(r));
            }
        }
        claim_next(&dir, &claim)
    })
    .await
    .map_err(io::Error::other)
    .and_then(|r| r);
    match res {
        Ok(r) => r,
        Err(e) => Err(Refusal {
            reason: format!("cannot claim the session's next generation: {e}"),
            moved_to: None,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::NodeIdentity;
    use crate::wire::SessionId;

    fn node(key: &str) -> Option<NodeIdentity> {
        Some(NodeIdentity {
            key: key.into(),
            hostname: format!("host-{key}"),
            boot_id: None,
        })
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(dir.join(CLAIMS_DIR))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        v.sort();
        v
    }

    #[test]
    fn two_concurrent_claimers_exactly_one_wins() {
        for _ in 0..50 {
            let d = tempfile::tempdir().unwrap();
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let handles: Vec<_> = ["a", "b"]
                .into_iter()
                .map(|k| {
                    let dir = d.path().to_path_buf();
                    let barrier = barrier.clone();
                    let c = Claim::new(node(k), None);
                    std::thread::spawn(move || {
                        barrier.wait();
                        claim(&dir, 1, &c).unwrap()
                    })
                })
                .collect();
            let outcomes: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
            let won = outcomes.iter().filter(|o| **o == Outcome::Won).count();
            assert_eq!(won, 1, "{outcomes:?}");
            // The loser saw the winner's claim, and no temporary file is left.
            let winner = read_claim(&claim_path(d.path(), 1)).unwrap();
            assert!(outcomes.contains(&Outcome::Lost(winner)));
            assert_eq!(names(d.path()), vec!["1"]);
        }
    }

    #[test]
    fn own_nonce_eexist_counts_as_won() {
        let d = tempfile::tempdir().unwrap();
        let mine = Claim::new(node("a"), None);
        assert_eq!(claim(d.path(), 1, &mine).unwrap(), Outcome::Won);
        // The same claim again (a retransmitted link whose first reply was lost).
        assert_eq!(claim(d.path(), 1, &mine).unwrap(), Outcome::Won);
        let other = Claim::new(node("a"), None);
        assert_eq!(
            claim(d.path(), 1, &other).unwrap(),
            Outcome::Lost(mine.clone())
        );
        assert_eq!(names(d.path()), vec!["1"]);
    }

    #[test]
    fn generations_follow_the_claims_and_a_move_closes_the_session() {
        let d = tempfile::tempdir().unwrap();
        assert_eq!(latest(d.path()).unwrap(), None);
        assert_eq!(
            claim_next(d.path(), &Claim::new(node("a"), None)).unwrap(),
            Ok(1)
        );
        assert_eq!(
            claim_next(d.path(), &Claim::new(node("a"), None)).unwrap(),
            Ok(2)
        );
        let to = MovedTo {
            key: "b".into(),
            id: SessionId::random(),
            hostname: "host-b".into(),
        };
        let mv = Claim::new(node("b"), Some(to.clone()));
        assert_eq!(claim_next(d.path(), &mv).unwrap(), Ok(3));
        assert_eq!(moved_to(d.path()), Some(to.clone()));
        let refused = claim_next(d.path(), &Claim::new(node("a"), None))
            .unwrap()
            .unwrap_err();
        assert_eq!(refused.moved_to.as_ref(), Some(&to));
        let refused = refused.reason;
        assert!(refused.contains("continued on host-b"), "{refused}");
        assert!(refused.contains(to.id.as_str()), "{refused}");
        assert_eq!(names(d.path()), vec!["1", "2", "3"]);
        // Revoked: the hand-over no longer holds, and the next start goes ahead.
        assert_eq!(
            claim(d.path(), 4, &Claim::revoking(node("b"), "failed".into())).unwrap(),
            Outcome::Won
        );
        assert_eq!(moved_to(d.path()), None);
        assert_eq!(
            claim_next(d.path(), &Claim::new(node("a"), None)).unwrap(),
            Ok(5)
        );
    }

    #[test]
    fn a_lost_start_names_the_winner() {
        let d = tempfile::tempdir().unwrap();
        claim(d.path(), 1, &Claim::new(node("b"), None)).unwrap();
        match claim(d.path(), 1, &Claim::new(node("a"), None)).unwrap() {
            Outcome::Lost(c) => assert!(c.refusal().contains("started on host-b")),
            o => panic!("{o:?}"),
        }
    }

    #[tokio::test]
    async fn start_guard_refuses_foreign_hostname_without_takeover() {
        // Required API: claim_next_start must refuse when owner.json names another hostname and
        // the journal's last record is not `exited`, with a reason containing "last started on <host>".
        let d = tempfile::tempdir().unwrap();
        let session_dir = d.path();
        let recorded = NodeIdentity {
            key: "k".into(),
            hostname: "host-a".into(),
            boot_id: Some("b1".into()),
        };
        crate::owner::write(session_dir, &recorded).unwrap();
        std::fs::write(session_dir.join("journal.ndjson"), "{\"kind\":\"start\"}\n").unwrap();

        let current = NodeIdentity {
            key: "k".into(),
            hostname: "host-b".into(),
            boot_id: Some("b2".into()),
        };

        let err = claim_next_start(session_dir, Some(current.clone()), None, false)
            .await
            .unwrap_err();
        assert!(
            err.reason.contains("last started on host-a"),
            "{}",
            err.reason
        );
        assert!(
            !session_dir.join(CLAIMS_DIR).exists(),
            "guard must run before claiming"
        );

        // Takeover bypasses the guard.
        let gen = claim_next_start(session_dir, Some(current), None, true)
            .await
            .expect("takeover allowed");
        assert_eq!(gen, 1);
    }

    #[tokio::test]
    async fn start_guard_allows_when_last_record_is_exited() {
        let d = tempfile::tempdir().unwrap();
        let session_dir = d.path();
        let recorded = NodeIdentity {
            key: "k".into(),
            hostname: "host-a".into(),
            boot_id: None,
        };
        crate::owner::write(session_dir, &recorded).unwrap();
        std::fs::write(
            session_dir.join("journal.ndjson"),
            "{\"kind\":\"exited\",\"data\":{}}\n",
        )
        .unwrap();

        let current = NodeIdentity {
            key: "k".into(),
            hostname: "host-b".into(),
            boot_id: Some("b2".into()),
        };
        let gen = claim_next_start(session_dir, Some(current), None, false)
            .await
            .expect("exit record permits start");
        assert_eq!(gen, 1);
    }
}
