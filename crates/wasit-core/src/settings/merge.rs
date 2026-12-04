//! The merge: base items (what the CLI has) + ordered override layers + automatic items →
//! [`EffectiveConfig`] with provenance. Pure: no I/O.

use std::collections::BTreeMap;

use crate::config::{ConfigItem, ConfigItemKind, ConfigItemRef, ConfigRenderer};
use crate::descriptor::DriverId;
use crate::spec::SpawnSpec;

use super::effective::{
    Contribution, EffectiveConfig, EffectiveItem, IgnoredOverride, ItemState, Provenance,
};
use super::layer::{AutomaticItem, LayerScope, OverrideAction, OverrideLayer};

/// `session_dir` given to the renderer while merging. Renderers only reference it in generated
/// paths, and the merge only asks which items a driver cannot honour, so the value is a
/// placeholder. Kept as-is so renderer output is unchanged by the move.
const PLACEHOLDER_SESSION_DIR: &str = "/marsad/session";

/// Merge `base` (what the CLI has), `layers` (broadest first; the unsaved overrides of a
/// launch come last) and `automatic` items into the effective config for `driver`, then ask
/// `renderer` (the driver's) which items it cannot honour.
pub fn merge(
    driver: &DriverId,
    base: &[ConfigItem],
    layers: &[(LayerScope, OverrideLayer)],
    automatic: &[AutomaticItem],
    renderer: &dyn ConfigRenderer,
) -> EffectiveConfig {
    let mut items: BTreeMap<(ConfigItemKind, String), EffectiveItem> = BTreeMap::new();
    let inherited = |b: &ConfigItem| EffectiveItem {
        kind: b.kind,
        name: b.name.clone(),
        state: ItemState::Inherited,
        active: b.enabled,
        origin: Provenance::Agent {
            source: b.source.clone(),
        },
        changed_by: None,
        base: Some(b.clone()),
        value: None,
        locked: false,
        unsupported: None,
    };
    for b in base {
        // A CLI may list a name twice (e.g. user and project scope); the first one wins, as
        // the probes list the narrower scopes last only where the CLI does the same.
        items
            .entry((b.kind, b.name.clone()))
            .or_insert_with(|| inherited(b));
    }
    let mut ignored = Vec::new();
    let mut instructions: Option<Contribution<String>> = None;
    let mut env: Vec<(String, String, LayerScope)> = Vec::new();
    let mut tools: Vec<String> = Vec::new();

    for (scope, layer) in layers {
        let by = Provenance::Layer {
            scope: scope.clone(),
        };
        for ov in &layer.items {
            if ov.driver.as_ref().is_some_and(|d| d != driver) {
                continue;
            }
            let key = (ov.kind, ov.name.clone());
            let ignore = |reason: &str| IgnoredOverride {
                scope: scope.clone(),
                item: ConfigItemRef::new(ov.kind, ov.name.clone()),
                reason: reason.to_string(),
            };
            match &ov.action {
                OverrideAction::Disable => match items.get_mut(&key) {
                    Some(it) => {
                        it.state = ItemState::Disabled;
                        it.active = false;
                        it.changed_by = Some(by.clone());
                    }
                    None => ignored.push(ignore("there is no such item to disable")),
                },
                OverrideAction::Reset => {
                    match base.iter().find(|b| b.kind == ov.kind && b.name == ov.name) {
                        Some(b) => {
                            items.insert(key, inherited(b));
                        }
                        None => {
                            items.remove(&key);
                        }
                    }
                }
                OverrideAction::Set { value } => {
                    if value.kind() != ov.kind {
                        ignored.push(ignore("the value is for a different kind of item"));
                        continue;
                    }
                    let b = base.iter().find(|b| b.kind == ov.kind && b.name == ov.name);
                    items.insert(
                        key,
                        EffectiveItem {
                            kind: ov.kind,
                            name: ov.name.clone(),
                            state: if b.is_some() {
                                ItemState::Changed
                            } else {
                                ItemState::Added
                            },
                            active: true,
                            origin: match b {
                                Some(b) => Provenance::Agent {
                                    source: b.source.clone(),
                                },
                                None => by.clone(),
                            },
                            changed_by: Some(by.clone()),
                            base: b.cloned(),
                            value: Some(value.clone()),
                            locked: false,
                            unsupported: None,
                        },
                    );
                }
            }
        }
        if let Some(text) = layer
            .extra_instructions
            .as_deref()
            .filter(|t| !t.is_empty())
        {
            let c = instructions.get_or_insert_with(|| Contribution {
                value: String::new(),
                scopes: Vec::new(),
            });
            if !c.value.is_empty() {
                c.value.push_str("\n\n");
            }
            c.value.push_str(text);
            c.scopes.push(scope.clone());
        }
        for (k, v) in &layer.env {
            env.retain(|(ek, _, _)| ek != k);
            env.push((k.clone(), v.clone(), scope.clone()));
        }
        for t in &layer.disallowed_tools {
            if !tools.contains(t) {
                tools.push(t.clone());
            }
        }
    }

    for a in automatic {
        let kind = a.value.kind();
        let b = base.iter().find(|b| b.kind == kind && b.name == a.name);
        items.insert(
            (kind, a.name.clone()),
            EffectiveItem {
                kind,
                name: a.name.clone(),
                state: ItemState::Automatic,
                active: true,
                origin: Provenance::Automatic {
                    provider: a.provider.clone(),
                },
                changed_by: None,
                base: b.cloned(),
                value: Some(a.value.clone()),
                locked: true,
                unsupported: None,
            },
        );
    }

    let mut eff = EffectiveConfig {
        driver: driver.clone(),
        items: items.into_values().collect(),
        extra_instructions: instructions,
        env,
        disallowed_tools: tools,
        ignored,
        unsupported: Vec::new(),
    };
    // Ask the driver what it cannot honour; the launch itself never fails on this.
    let mut spec = SpawnSpec {
        session_dir: Some(PLACEHOLDER_SESSION_DIR.into()),
        ..SpawnSpec::default()
    };
    for u in renderer.render_config(&eff.agent_config(), &mut spec) {
        match eff
            .items
            .iter_mut()
            .find(|i| ConfigItemRef::new(i.kind, i.name.clone()).key() == u.item)
        {
            Some(it) => it.unsupported = Some(u.reason),
            None => eff.unsupported.push(u),
        }
    }
    eff
}
