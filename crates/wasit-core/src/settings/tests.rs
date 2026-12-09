//! Merge table tests ported from Marsad's `marsad-proto` `agentconfig` tests, with the same
//! assertions. The merge itself is renderer-agnostic, so these use renderers that report
//! nothing, except where a test asserts on what a driver cannot honour: there
//! [`CodexToolPolicy`] stands in for codex's renderer. The real per-driver outputs are
//! checked against the captured Marsad fixture in `fixture_tests`.

use serde_json::json;

use super::*;
use crate::config::{
    AgentConfig, ConfigItem, ConfigItemKind, ConfigRenderer, ConfigSource, McpTransport,
    Unsupported,
};
use crate::descriptor::DriverId;
use crate::spec::SpawnSpec;

/// A renderer that honours everything.
struct NoRender;

impl ConfigRenderer for NoRender {
    fn render_config(&self, _: &AgentConfig, _: &mut SpawnSpec) -> Vec<Unsupported> {
        Vec::new()
    }
}

/// Stand-in for codex: it cannot deny tools, reported as the non-item `tool_policy`.
struct CodexToolPolicy;

impl ConfigRenderer for CodexToolPolicy {
    fn render_config(&self, c: &AgentConfig, _: &mut SpawnSpec) -> Vec<Unsupported> {
        if c.tool_policy.disallowed_tools.is_empty() {
            Vec::new()
        } else {
            vec![Unsupported::new("tool_policy", "codex cannot deny tools")]
        }
    }
}

fn base_item(kind: ConfigItemKind, name: &str, scope: &str) -> ConfigItem {
    ConfigItem {
        kind,
        name: name.into(),
        source: ConfigSource {
            scope: scope.into(),
            path: Some(format!("/cfg/{name}")),
        },
        description: String::new(),
        enabled: true,
        mcp: (kind == ConfigItemKind::McpServer).then(|| McpTransport::Stdio {
            command: "orig".into(),
            args: vec![],
            env: Default::default(),
        }),
        path: Some(format!("/cfg/{name}/SKILL.md")),
    }
}

fn base() -> Vec<ConfigItem> {
    vec![
        base_item(ConfigItemKind::McpServer, "github", "user"),
        base_item(ConfigItemKind::Skill, "review", "user"),
        base_item(ConfigItemKind::Agent, "helper", "project"),
        base_item(ConfigItemKind::Plugin, "demo@m", "user"),
    ]
}

fn ov(kind: ConfigItemKind, name: &str, action: OverrideAction) -> ItemOverride {
    ItemOverride {
        kind,
        name: name.into(),
        driver: None,
        action,
    }
}

fn mcp(cmd: &str) -> ItemValue {
    ItemValue::McpServer {
        server: McpTransport::Stdio {
            command: cmd.into(),
            args: vec![],
            env: Default::default(),
        },
        waits_for_user: false,
    }
}

fn layer(items: Vec<ItemOverride>) -> OverrideLayer {
    OverrideLayer {
        items,
        ..OverrideLayer::default()
    }
}

fn host() -> LayerScope {
    LayerScope::Host {
        host: HostId::new("box"),
    }
}

fn session() -> LayerScope {
    LayerScope::Session {
        host: HostId::new("box"),
        session: SessionId("abcdefghijkl".into()),
    }
}

fn eff(driver: &str, layers: &[(LayerScope, OverrideLayer)]) -> EffectiveConfig {
    merge(&DriverId::new(driver), &base(), layers, &[], &NoRender)
}

/// (case, layers, expected (kind, name, state, active) for the items under test)
#[test]
fn merge_table() {
    use ConfigItemKind as K;
    use ItemState as S;
    type Case = (
        &'static str,
        Vec<(LayerScope, OverrideLayer)>,
        Vec<(K, &'static str, S, bool)>,
    );
    let cases: Vec<Case> = vec![
        (
            "no layers: everything inherited",
            vec![],
            vec![
                (K::McpServer, "github", S::Inherited, true),
                (K::Skill, "review", S::Inherited, true),
            ],
        ),
        (
            "global disables, host changes another",
            vec![
                (
                    LayerScope::Global,
                    layer(vec![ov(K::Skill, "review", OverrideAction::Disable)]),
                ),
                (
                    host(),
                    layer(vec![ov(
                        K::McpServer,
                        "github",
                        OverrideAction::Set { value: mcp("new") },
                    )]),
                ),
            ],
            vec![
                (K::Skill, "review", S::Disabled, false),
                (K::McpServer, "github", S::Changed, true),
            ],
        ),
        (
            "session resets what global disabled",
            vec![
                (
                    LayerScope::Global,
                    layer(vec![ov(K::Skill, "review", OverrideAction::Disable)]),
                ),
                (
                    session(),
                    layer(vec![ov(K::Skill, "review", OverrideAction::Reset)]),
                ),
            ],
            vec![(K::Skill, "review", S::Inherited, true)],
        ),
        (
            "add, then a narrower layer disables the added item",
            vec![
                (
                    host(),
                    layer(vec![ov(
                        K::McpServer,
                        "extra",
                        OverrideAction::Set { value: mcp("x") },
                    )]),
                ),
                (
                    session(),
                    layer(vec![ov(K::McpServer, "extra", OverrideAction::Disable)]),
                ),
            ],
            vec![(K::McpServer, "extra", S::Disabled, false)],
        ),
        (
            "re-enable a disabled inherited item by setting it",
            vec![
                (
                    LayerScope::Global,
                    layer(vec![ov(K::McpServer, "github", OverrideAction::Disable)]),
                ),
                (
                    session(),
                    layer(vec![ov(
                        K::McpServer,
                        "github",
                        OverrideAction::Set { value: mcp("y") },
                    )]),
                ),
            ],
            vec![(K::McpServer, "github", S::Changed, true)],
        ),
        (
            "reset of an added item removes it",
            vec![
                (
                    host(),
                    layer(vec![ov(
                        K::McpServer,
                        "extra",
                        OverrideAction::Set { value: mcp("x") },
                    )]),
                ),
                (
                    session(),
                    layer(vec![ov(K::McpServer, "extra", OverrideAction::Reset)]),
                ),
            ],
            vec![],
        ),
    ];
    for (name, layers, want) in cases {
        let e = eff("claude", &layers);
        for (kind, item, state, active) in &want {
            let it = e
                .item(*kind, item)
                .unwrap_or_else(|| panic!("{name}: {item} missing"));
            assert_eq!((it.state, it.active), (*state, *active), "{name}: {item}");
        }
        if want.is_empty() {
            assert!(e.item(K::McpServer, "extra").is_none(), "{name}");
        }
    }
}

#[test]
fn provenance_and_rendered_config() {
    use ConfigItemKind as K;
    let layers = vec![
        (
            LayerScope::Global,
            OverrideLayer {
                items: vec![ov(K::Skill, "review", OverrideAction::Disable)],
                extra_instructions: Some("be brief".into()),
                env: vec![("A".into(), "1".into()), ("B".into(), "1".into())],
                disallowed_tools: vec!["WebFetch".into()],
            },
        ),
        (
            host(),
            OverrideLayer {
                items: vec![
                    ov(
                        K::McpServer,
                        "github",
                        OverrideAction::Set { value: mcp("new") },
                    ),
                    ov(
                        K::McpServer,
                        "local",
                        OverrideAction::Set { value: mcp("l") },
                    ),
                ],
                extra_instructions: Some("use tabs".into()),
                env: vec![("A".into(), "2".into())],
                disallowed_tools: vec!["WebFetch".into(), "Bash".into()],
            },
        ),
    ];
    let e = merge(
        &DriverId::new("codex"),
        &base(),
        &layers,
        &[],
        &CodexToolPolicy,
    );
    let gh = e.item(K::McpServer, "github").unwrap();
    assert!(matches!(&gh.origin, Provenance::Agent { source } if source.scope == "user"));
    assert_eq!(gh.changed_by, Some(Provenance::Layer { scope: host() }));
    let local = e.item(K::McpServer, "local").unwrap();
    assert_eq!(local.origin, Provenance::Layer { scope: host() });
    assert_eq!(
        e.extra_instructions.as_ref().unwrap().value,
        "be brief\n\nuse tabs"
    );
    let env: Vec<(&str, &str)> = e
        .env
        .iter()
        .map(|(k, v, _)| (k.as_str(), v.as_str()))
        .collect();
    assert_eq!(env, [("B", "1"), ("A", "2")]);
    assert_eq!(e.disallowed_tools, ["WebFetch", "Bash"]);

    let cfg = e.agent_config();
    let names: Vec<&str> = cfg.mcp_servers.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(
        names,
        ["github", "local"],
        "inherited items are never re-rendered"
    );
    assert_eq!(cfg.disabled.len(), 1);
    assert_eq!(
        cfg.disabled[0].path.as_deref(),
        Some("/cfg/review/SKILL.md")
    );
    // codex cannot deny tools: reported as a non-item unsupported setting.
    assert!(e.unsupported.iter().any(|u| u.item == "tool_policy"));
}

#[test]
fn driver_scoped_overrides_ignored_items_and_automatic_items() {
    use ConfigItemKind as K;
    let mut only_codex = ov(K::Skill, "review", OverrideAction::Disable);
    only_codex.driver = Some(DriverId::new("codex"));
    let layers = vec![(
        LayerScope::Global,
        layer(vec![
            only_codex,
            ov(K::Skill, "ghost", OverrideAction::Disable),
            ov(
                K::Skill,
                "review2",
                OverrideAction::Set {
                    value: mcp("wrong kind"),
                },
            ),
            ov(K::McpServer, "wasl", OverrideAction::Disable),
        ]),
    )];
    let automatic = vec![AutomaticItem {
        provider: "orchestration".into(),
        name: "wasl".into(),
        value: mcp("marsad-agent"),
    }];
    let e = merge(
        &DriverId::new("claude"),
        &base(),
        &layers,
        &automatic,
        &NoRender,
    );
    assert_eq!(
        e.item(K::Skill, "review").unwrap().state,
        ItemState::Inherited
    );
    let reasons: Vec<&str> = e.ignored.iter().map(|i| i.item.name.as_str()).collect();
    assert_eq!(reasons, ["ghost", "review2", "wasl"]);
    let w = e.item(K::McpServer, "wasl").unwrap();
    assert_eq!(w.state, ItemState::Automatic);
    assert!(w.locked && w.active);
    assert_eq!(
        w.origin,
        Provenance::Automatic {
            provider: "orchestration".into()
        }
    );
    assert!(e
        .agent_config()
        .mcp_servers
        .iter()
        .any(|s| s.name == "wasl"));
}

// ── additional coverage of the merge rules ─────────────────────────────────

#[test]
fn disable_then_set_in_one_layer_ends_changed_and_set_then_disable_ends_disabled() {
    use ConfigItemKind as K;
    let e = eff(
        "claude",
        &[(
            host(),
            layer(vec![
                ov(
                    K::McpServer,
                    "extra",
                    OverrideAction::Set { value: mcp("x") },
                ),
                ov(K::McpServer, "extra", OverrideAction::Disable),
                ov(K::McpServer, "github", OverrideAction::Disable),
                ov(
                    K::McpServer,
                    "github",
                    OverrideAction::Set { value: mcp("back") },
                ),
            ]),
        )],
    );
    assert_eq!(
        e.item(K::McpServer, "extra").unwrap().state,
        ItemState::Disabled
    );
    assert_eq!(
        e.item(K::McpServer, "github").unwrap().state,
        ItemState::Changed
    );
}

#[test]
fn reset_restores_base_definition_and_reset_of_nothing_is_a_no_op() {
    use ConfigItemKind as K;
    let e = eff(
        "claude",
        &[
            (
                host(),
                layer(vec![ov(
                    K::McpServer,
                    "github",
                    OverrideAction::Set { value: mcp("c") },
                )]),
            ),
            (
                session(),
                layer(vec![
                    ov(K::McpServer, "github", OverrideAction::Reset),
                    ov(K::McpServer, "nothing", OverrideAction::Reset),
                ]),
            ),
        ],
    );
    let gh = e.item(K::McpServer, "github").unwrap();
    assert_eq!(gh.state, ItemState::Inherited);
    assert_eq!(gh.changed_by, None);
    assert!(e.item(K::McpServer, "nothing").is_none());
    assert!(e.ignored.is_empty());
}

#[test]
fn automatic_item_replaces_base_item_of_same_name_and_is_locked() {
    use ConfigItemKind as K;
    let automatic = vec![AutomaticItem {
        provider: "orchestration".into(),
        name: "github".into(),
        value: mcp("auto"),
    }];
    let e = merge(
        &DriverId::new("claude"),
        &base(),
        &[(
            host(),
            layer(vec![ov(K::Skill, "review", OverrideAction::Disable)]),
        )],
        &automatic,
        &NoRender,
    );
    let gh = e.item(K::McpServer, "github").unwrap();
    assert_eq!(gh.state, ItemState::Automatic);
    assert!(gh.locked && gh.active);
    assert!(
        gh.base.is_some(),
        "the CLI's own definition is kept for reference"
    );
    assert_eq!(
        e.item(K::Skill, "review").unwrap().state,
        ItemState::Disabled
    );
}

#[test]
fn duplicate_base_names_first_one_wins() {
    let mut dup = base();
    dup.push(ConfigItem {
        source: ConfigSource {
            scope: "project".into(),
            path: Some("/proj/github".into()),
        },
        ..base_item(ConfigItemKind::McpServer, "github", "project")
    });
    let e = merge(&DriverId::new("opencode"), &dup, &[], &[], &NoRender);
    let gh = e.item(ConfigItemKind::McpServer, "github").unwrap();
    assert_eq!(
        gh.origin,
        Provenance::Agent {
            source: ConfigSource {
                scope: "user".into(),
                path: Some("/cfg/github".into()),
            },
        }
    );
    assert_eq!(e.items.len(), dup.len() - 1);
}

#[test]
fn empty_instructions_are_ignored_and_layers_concatenate_broadest_first() {
    let e = merge(
        &DriverId::new("kilo"),
        &base(),
        &[
            (
                LayerScope::Global,
                OverrideLayer {
                    extra_instructions: Some(String::new()),
                    disallowed_tools: vec!["Bash".into(), "Bash".into()],
                    ..OverrideLayer::default()
                },
            ),
            (
                LayerScope::Global,
                OverrideLayer {
                    extra_instructions: Some("one".into()),
                    env: vec![("K".into(), "a".into()), ("K".into(), "b".into())],
                    ..OverrideLayer::default()
                },
            ),
            (
                host(),
                OverrideLayer {
                    extra_instructions: Some("two".into()),
                    disallowed_tools: vec!["Write".into(), "Bash".into()],
                    ..OverrideLayer::default()
                },
            ),
            (
                session(),
                OverrideLayer {
                    extra_instructions: Some("three".into()),
                    env: vec![("J".into(), "z".into())],
                    ..OverrideLayer::default()
                },
            ),
        ],
        &[],
        &NoRender,
    );
    let instr = e.extra_instructions.unwrap();
    assert_eq!(instr.value, "one\n\ntwo\n\nthree");
    assert_eq!(instr.scopes.len(), 3);
    assert_eq!(e.disallowed_tools, ["Bash", "Write"]);
    let env: Vec<(&str, &str)> = e
        .env
        .iter()
        .map(|(k, v, _)| (k.as_str(), v.as_str()))
        .collect();
    assert_eq!(env, [("K", "b"), ("J", "z")]);
}

#[test]
fn empty_base_and_empty_layers_give_an_empty_config() {
    let e = merge(&DriverId::new("codex"), &[], &[], &[], &NoRender);
    assert!(e.items.is_empty());
    assert!(e.extra_instructions.is_none());
    assert!(e.env.is_empty() && e.disallowed_tools.is_empty() && e.ignored.is_empty());
}

// ── serde shapes: the stored layer format must not change ──────────────────

#[test]
fn stored_layer_json_examples_round_trip_unchanged() {
    // Shapes Marsad stores in layers.json (the examples its UI fixtures use).
    let scope_examples = [
        json!({"scope": "global"}),
        json!({"scope": "host", "host": "x1"}),
        json!({"scope": "workstream_node", "workstream": "ws-invoice", "node": "orchestrator"}),
        json!({"scope": "session", "host": "x1", "session": "abcdefghijkl"}),
    ];
    for s in scope_examples {
        let parsed: LayerScope = serde_json::from_value(s.clone()).unwrap();
        assert_eq!(serde_json::to_value(&parsed).unwrap(), s);
    }

    let layer_example = json!({
        "items": [
            {"kind": "mcp_server", "name": "linear", "action": "set",
             "value": {"kind": "mcp_server", "server": {"transport": "http", "url": "https://mcp.linear.app/sse", "headers": {}}}},
            {"kind": "mcp_server", "name": "sentry", "action": "disable"},
            {"kind": "skill", "name": "review", "driver": "codex", "action": "disable"},
            {"kind": "skill", "name": "pdf-tools", "action": "set", "value": {"kind": "skill", "root": "~/.marsad/skills"}},
            {"kind": "plugin", "name": "demo@m", "action": "reset"}
        ],
        "extra_instructions": "Follow the conventions in AGENTS.md.",
        "env": [["PGHOST", "localhost"]],
        "disallowed_tools": ["WebFetch"]
    });
    let layer: OverrideLayer = serde_json::from_value(layer_example.clone()).unwrap();
    assert_eq!(layer.items.len(), 5);
    assert_eq!(layer.items[2].driver, Some(DriverId::new("codex")));
    assert_eq!(serde_json::to_value(&layer).unwrap(), layer_example);

    // Optional fields default when absent and are omitted when empty.
    let bare: OverrideLayer = serde_json::from_value(json!({})).unwrap();
    assert!(bare.is_empty());
    assert_eq!(
        serde_json::to_value(&bare).unwrap(),
        json!({"items": [], "env": [], "disallowed_tools": []})
    );
}

#[test]
fn effective_config_json_keeps_its_field_names() {
    use ConfigItemKind as K;
    let e = eff(
        "claude",
        &[(
            host(),
            layer(vec![ov(
                K::McpServer,
                "extra",
                OverrideAction::Set { value: mcp("x") },
            )]),
        )],
    );
    let v = serde_json::to_value(&e).unwrap();
    assert_eq!(v["driver"], "claude");
    let added = v["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["name"] == "extra")
        .unwrap();
    assert_eq!(added["state"], "added");
    assert_eq!(
        added["origin"],
        json!({"from": "layer", "scope": {"scope": "host", "host": "box"}})
    );
    assert!(
        added.get("base").is_none(),
        "absent optional fields are omitted"
    );
    assert_eq!(
        serde_json::from_value::<EffectiveConfig>(v).unwrap(),
        e,
        "EffectiveConfig round-trips"
    );
}
