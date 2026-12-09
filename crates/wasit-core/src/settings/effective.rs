//! The merged result of one launch's settings, with provenance per item.

use serde::{Deserialize, Serialize};

use crate::config::{
    AgentConfig, ConfigItem, ConfigItemKind, ConfigItemRef, ConfigSource, DisabledItem,
    McpServerConfig, PluginRef, SkillRef, Unsupported,
};
use crate::descriptor::DriverId;

use super::layer::{ItemValue, LayerScope};

/// Where an item (or the last change to it) comes from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(tag = "from", rename_all = "snake_case")]
pub enum Provenance {
    /// The CLI's own configuration.
    Agent { source: ConfigSource },
    /// An override layer.
    Layer { scope: LayerScope },
    /// Injected by the product itself.
    Automatic { provider: String },
}

/// The item's effective state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case")]
pub enum ItemState {
    /// As the CLI has it (not rendered; the CLI loads it itself).
    Inherited,
    /// Inherited, but an override replaced its definition.
    Changed,
    /// Not in the CLI's config; added by an override.
    Added,
    /// Switched off by an override.
    Disabled,
    /// Injected by the product (locked).
    Automatic,
}

/// One item of the effective config.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct EffectiveItem {
    pub kind: ConfigItemKind,
    pub name: String,
    pub state: ItemState,
    /// The launched session will have the item (the CLI's own `enabled` for inherited items).
    pub active: bool,
    /// Where it comes from originally.
    pub origin: Provenance,
    /// The layer that last changed it, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_by: Option<Provenance>,
    /// The CLI's own definition, if it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<ConfigItem>,
    /// The definition rendered at launch (changed / added / automatic items).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<ItemValue>,
    /// Users cannot override it.
    pub locked: bool,
    /// Why the driver cannot honour what this item asks for (the launch does not fail).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unsupported: Option<String>,
}

/// An override that had no effect, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct IgnoredOverride {
    pub scope: LayerScope,
    pub item: ConfigItemRef,
    pub reason: String,
}

/// A non-item setting with the layers that contributed to it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct Contribution<T> {
    pub value: T,
    pub scopes: Vec<LayerScope>,
}

/// The merged configuration for one launch, with provenance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct EffectiveConfig {
    pub driver: DriverId,
    /// Sorted by kind, then name.
    pub items: Vec<EffectiveItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_instructions: Option<Contribution<String>>,
    /// Final environment, each variable with the layer that set it.
    #[serde(default)]
    pub env: Vec<(String, String, LayerScope)>,
    #[serde(default)]
    pub disallowed_tools: Vec<String>,
    #[serde(default)]
    pub ignored: Vec<IgnoredOverride>,
    /// Unsupported settings that are not items (e.g. `tool_policy`, `extra_instructions`).
    #[serde(default)]
    pub unsupported: Vec<Unsupported>,
}

impl EffectiveConfig {
    /// The launch-time config handed to the renderer: only what differs from what the CLI
    /// loads itself.
    pub fn agent_config(&self) -> AgentConfig {
        let mut cfg = AgentConfig::default();
        for it in &self.items {
            match (it.state, &it.value) {
                (ItemState::Changed | ItemState::Added | ItemState::Automatic, Some(v)) => {
                    match v {
                        ItemValue::McpServer {
                            server,
                            waits_for_user,
                        } => cfg.mcp_servers.push(McpServerConfig {
                            name: it.name.clone(),
                            transport: server.clone(),
                            // Only the product's own automatic servers do their own gating.
                            trusted: it.state == ItemState::Automatic,
                            waits_for_user: *waits_for_user,
                        }),
                        ItemValue::Skill { root } => cfg.skills.push(SkillRef {
                            name: it.name.clone(),
                            root: root.clone(),
                        }),
                        ItemValue::Plugin { path } => cfg.plugins.push(PluginRef {
                            name: it.name.clone(),
                            path: path.clone(),
                        }),
                    }
                }
                (ItemState::Disabled, _) if it.base.is_some() => cfg.disabled.push(DisabledItem {
                    kind: it.kind,
                    name: it.name.clone(),
                    path: it.base.as_ref().and_then(|b| b.path.clone()),
                }),
                _ => {}
            }
        }
        cfg.extra_instructions = self.extra_instructions.as_ref().map(|c| c.value.clone());
        cfg.env = self
            .env
            .iter()
            .map(|(k, v, _)| (k.clone(), v.clone()))
            .collect();
        cfg.tool_policy.disallowed_tools = self.disallowed_tools.clone();
        cfg
    }

    pub fn item(&self, kind: ConfigItemKind, name: &str) -> Option<&EffectiveItem> {
        self.items.iter().find(|i| i.kind == kind && i.name == name)
    }
}
