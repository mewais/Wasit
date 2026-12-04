//! Override layers: what a user (or a product on top of Wasit) changes about an agent's
//! configuration, per scope. Serialized shapes are the stored format; they must not change.

use serde::{Deserialize, Serialize};

use crate::config::{ConfigItemKind, McpTransport};
use crate::descriptor::DriverId;

/// Identifies a machine that hosts sessions. Serializes as the bare string, like the
/// `HostId` the control plane uses, so `LayerScope` JSON is unchanged by the move.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(transparent)]
pub struct HostId(pub String);

impl HostId {
    pub fn new(s: impl Into<String>) -> Self {
        HostId(s.into())
    }
}

/// A session id (bare string on the wire, like the runtime's `SessionId`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(transparent)]
pub struct SessionId(pub String);

/// Where an override layer applies.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(tag = "scope", rename_all = "snake_case")]
pub enum LayerScope {
    Global,
    Host { host: HostId },
    WorkstreamNode { workstream: String, node: String },
    Session { host: HostId, session: SessionId },
}

/// A value for an item an override sets (changes an inherited one, or adds one).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ItemValue {
    McpServer {
        server: McpTransport,
    },
    /// A skill directory `<root>/<name>/SKILL.md`.
    Skill {
        root: String,
    },
    /// A plugin the CLI can load from a local path.
    Plugin {
        path: String,
    },
}

impl ItemValue {
    pub fn kind(&self) -> ConfigItemKind {
        match self {
            ItemValue::McpServer { .. } => ConfigItemKind::McpServer,
            ItemValue::Skill { .. } => ConfigItemKind::Skill,
            ItemValue::Plugin { .. } => ConfigItemKind::Plugin,
        }
    }
}

/// What an override does to one item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum OverrideAction {
    /// Switch the item off for launches in this scope.
    Disable,
    /// Change the inherited item, or add it if the CLI has none by that name.
    Set { value: ItemValue },
    /// Undo what earlier (broader) layers did to the item.
    Reset,
}

/// One override of one item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct ItemOverride {
    pub kind: ConfigItemKind,
    pub name: String,
    /// Only for this driver (`None` = every driver).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<DriverId>,
    #[serde(flatten)]
    pub action: OverrideAction,
}

/// One layer of overrides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct OverrideLayer {
    #[serde(default)]
    pub items: Vec<ItemOverride>,
    /// Appended to the agent's instructions (layers concatenate, broadest first).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_instructions: Option<String>,
    /// Environment for the agent process (later layers win per key).
    #[serde(default)]
    pub env: Vec<(String, String)>,
    /// Tools the agent must not use (union over layers).
    #[serde(default)]
    pub disallowed_tools: Vec<String>,
}

impl OverrideLayer {
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
            && self.extra_instructions.is_none()
            && self.env.is_empty()
            && self.disallowed_tools.is_empty()
    }
}

/// An item the product itself injects into every launch (e.g. the orchestration MCP server).
/// It is applied after all layers and cannot be overridden.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct AutomaticItem {
    /// Who adds it (shown to the user).
    pub provider: String,
    pub name: String,
    pub value: ItemValue,
}
