//! The agent's own record of a conversation, as the runtime reads it: [`ConversationSource`].
//!
//! The harness (the agent CLI) is the authority on what a conversation holds: work done in the
//! CLI itself, or by another process driving the same conversation, never passes through the
//! runtime's journal. A driver that can read the harness's record implements this trait; the
//! runtime then derives a session's transcript from that record (whenever its [`Revision`]
//! changes) and keeps only what the harness cannot know (gates and their answers, local shell
//! records, delivery marks) as its own overlay, by native id. A driver that provides a
//! [`ConversationSource`] MUST emit native ids on the live events it reports (the same ids it
//! stores in the source) so reads deduplicate against live activity.
//!
//! The trait is the seam only: reading files, calling the CLI's server, or watching storage is
//! the driver's business (and its I/O lives in the driver crate, never here).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::{AgentEvent, SlashCommandInfo, Usage};

/// A boxed, sendable future (the trait is object safe without an async-trait dependency).
pub type SourceFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The version of a conversation as the harness stores it: opaque and driver-defined (a file
/// length and mtime, a server's update counter, a hash), compared only for equality. Two reads
/// that return equal revisions hold the same items.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Revision(pub String);

impl Revision {
    pub fn new(r: impl Into<String>) -> Self {
        Revision(r.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// One item of the conversation, in the harness's order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConversationItem {
    /// The harness's stable id of the item. Contract: it is the same id the driver's live
    /// events carry for the same thing (a tool call's `call_id`, a message's `message_id`, a
    /// turn's `native_turn_id`), so facts the runtime recorded live are placed next to it. A
    /// scoped item (`AgentEvent::Scoped { scope, .. }`) is keyed by `(scope.call_id, native_id)`
    /// so sub-agent items never shadow ids of the main conversation.
    pub native_id: String,
    /// When the harness says it happened (ms since the Unix epoch), if it records that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at_ms: Option<u64>,
    /// What the item is, as the event the driver's live protocol would have reported (never an
    /// [`AgentEvent::History`]: the runtime marks every source item as replayed itself).
    pub event: AgentEvent,
}

/// Facts about the conversation only the harness knows (each `None` when it does not say).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HarnessFacts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Cumulative usage of the whole conversation, whoever drove it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slash_commands: Option<Vec<SlashCommandInfo>>,
}

/// A conversation as the harness stores it at one revision.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Conversation {
    pub revision: Revision,
    pub items: Vec<ConversationItem>,
    #[serde(default)]
    pub facts: HarnessFacts,
}

/// The harness's record of a conversation changed (it may have changed more than once; read it
/// again to learn what it holds now).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceChange {
    pub native_id: String,
    pub revision: Revision,
}

/// Why a read failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SourceError {
    /// The harness holds no conversation with this id (not yet, or not any more).
    #[error("the agent has no conversation {0}")]
    NotFound(String),
    /// The record could not be read or understood.
    #[error("{0}")]
    Failed(String),
}

/// The change notifications of a source: `next` resolves with the next change, `None` once
/// the source will report no more (the runtime then stops listening; it never polls).
pub trait ChangeStream: Send {
    fn next(&mut self) -> SourceFuture<'_, Option<SourceChange>>;
}

/// The harness's record of conversations, for one driver. See the module docs.
pub trait ConversationSource: Send + Sync {
    /// The conversation `native_id` as the harness stores it now.
    fn read(&self, native_id: &str) -> SourceFuture<'_, Result<Conversation, SourceError>>;

    /// Changes to the conversation `native_id`, from now on (a change that happens after this
    /// returns is reported; one before it is seen by the next `read`).
    fn changes(&self, native_id: &str) -> Box<dyn ChangeStream>;
}

/// A source shared by the descriptor and the sessions that use it.
pub type SharedSource = Arc<dyn ConversationSource>;
