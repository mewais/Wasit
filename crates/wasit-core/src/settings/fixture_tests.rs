//! Equivalence with Marsad's `effective_config`: `testdata/marsad_merge_fixture.json` holds 23
//! cases captured from Marsad's function running the real driver renderers. For each case the
//! inputs are deserialized, merged here, and the result must serialize to the exact same bytes.
//!
//! The renderer is a replay: it asserts that `merge` asked it to render the same
//! `AgentConfig` Marsad did (byte-for-byte JSON), then returns Marsad's recorded `Unsupported`
//! list, so the `unsupported` outputs are the real drivers' answers.

use serde::Deserialize;
use serde_json::Value;

use super::*;
use crate::config::{AgentConfig, ConfigItem, ConfigItemKind, ConfigRenderer, Unsupported};
use crate::descriptor::DriverId;
use crate::spec::SpawnSpec;

const FIXTURE: &str = include_str!("testdata/marsad_merge_fixture.json");

/// Replays the renderer answer captured for one case, and checks the config it was given.
struct Replay {
    case: String,
    expected_config: String,
    answer: Vec<Unsupported>,
}

impl ConfigRenderer for Replay {
    fn render_config(&self, config: &AgentConfig, _: &mut SpawnSpec) -> Vec<Unsupported> {
        assert_eq!(
            serde_json::to_string(config).unwrap(),
            self.expected_config,
            "{}: AgentConfig handed to the renderer differs from Marsad's",
            self.case
        );
        self.answer.clone()
    }
}

fn str_field<'a>(case: &'a Value, key: &str) -> &'a str {
    case[key].as_str().unwrap_or_else(|| panic!("field {key}"))
}

fn fixture() -> Vec<Value> {
    serde_json::from_str(FIXTURE).expect("fixture is a JSON array")
}

#[test]
fn fixture_is_complete() {
    assert_eq!(fixture().len(), 23);
}

#[test]
fn merge_output_is_byte_identical_to_marsad() {
    for case in fixture() {
        let name = str_field(&case, "name").to_string();
        let driver = DriverId::new(str_field(&case, "driver"));
        let base: Vec<ConfigItem> = serde_json::from_value(case["base"].clone()).unwrap();
        let layers: Vec<(LayerScope, OverrideLayer)> =
            serde_json::from_value(case["layers"].clone()).unwrap();
        let automatic: Vec<AutomaticItem> =
            serde_json::from_value(case["automatic"].clone()).unwrap();
        // The stored inputs must re-serialize to exactly what Marsad wrote.
        assert_eq!(
            serde_json::to_value(&layers).unwrap(),
            case["layers"],
            "{name}: layers"
        );
        assert_eq!(
            serde_json::to_value(&base).unwrap(),
            case["base"],
            "{name}: base"
        );
        assert_eq!(
            serde_json::to_value(&automatic).unwrap(),
            case["automatic"],
            "{name}: automatic"
        );

        let renderer = Replay {
            case: name.clone(),
            expected_config: str_field(&case, "agent_config").to_string(),
            answer: Vec::<Unsupported>::deserialize(case["renderer_unsupported"].clone()).unwrap(),
        };
        let merged = merge(&driver, &base, &layers, &automatic, &renderer);
        assert_eq!(
            serde_json::to_string(&merged).unwrap(),
            str_field(&case, "effective"),
            "{name}: merged config differs from Marsad's"
        );
    }
}

/// Runs one fixture case through the replay renderer and returns its merged config.
fn merged_case(wanted: &str, driver: &str) -> EffectiveConfig {
    let case = fixture()
        .into_iter()
        .find(|c| str_field(c, "name") == wanted && str_field(c, "driver") == driver)
        .unwrap_or_else(|| panic!("fixture case {wanted} / {driver}"));
    let base: Vec<ConfigItem> = serde_json::from_value(case["base"].clone()).unwrap();
    let layers: Vec<(LayerScope, OverrideLayer)> =
        serde_json::from_value(case["layers"].clone()).unwrap();
    let automatic: Vec<AutomaticItem> = serde_json::from_value(case["automatic"].clone()).unwrap();
    let renderer = Replay {
        case: wanted.to_string(),
        expected_config: str_field(&case, "agent_config").to_string(),
        answer: Vec::<Unsupported>::deserialize(case["renderer_unsupported"].clone()).unwrap(),
    };
    merge(
        &DriverId::new(driver),
        &base,
        &layers,
        &automatic,
        &renderer,
    )
}

/// The real drivers' answers for disabling an inherited agent and plugin (the claims the
/// per-driver test in Marsad made).
#[test]
fn per_driver_unsupported_reasons_come_from_the_renderer() {
    use ConfigItemKind as K;
    let name = "per-driver: disable agent and plugin";
    let reason = |driver: &str, kind, item: &str| {
        merged_case(name, driver)
            .item(kind, item)
            .unwrap()
            .unsupported
            .clone()
    };
    // claude: plugins can be switched off, agents cannot.
    assert!(reason("claude", K::Agent, "helper").is_some());
    assert!(reason("claude", K::Plugin, "demo@m").is_none());
    // opencode / kilo: agents can, plugins cannot.
    for d in ["opencode", "kilo"] {
        assert!(reason(d, K::Agent, "helper").is_none(), "{d}");
        assert!(reason(d, K::Plugin, "demo@m").is_some(), "{d}");
    }
    // codex: neither.
    assert!(reason("codex", K::Agent, "helper").is_some());
    assert!(reason("codex", K::Plugin, "demo@m").is_some());
}

/// Codex cannot deny tools: the non-item `tool_policy` setting is reported as unsupported.
#[test]
fn codex_provenance_case_reports_tool_policy_unsupported() {
    let e = merged_case("provenance: codex", "codex");
    assert!(e.unsupported.iter().any(|u| u.item == "tool_policy"));
}

/// Stored layers as Marsad persists them, merged for a driver, keep their scopes and the
/// driver-scoped item override only applies to its driver.
#[test]
fn stored_layer_examples_apply_their_driver_filter() {
    use ConfigItemKind as K;
    let claude = merged_case("stored-layer examples", "claude");
    let codex = merged_case("stored-layer examples", "codex");
    // The codex-only disable of skill `review` applies to codex, not claude.
    assert_eq!(
        claude.item(K::Skill, "review").unwrap().state,
        ItemState::Inherited
    );
    assert_eq!(
        codex.item(K::Skill, "review").unwrap().state,
        ItemState::Disabled
    );
    // Session layer disables the plugin.
    assert_eq!(
        claude.item(K::Plugin, "demo@m").unwrap().state,
        ItemState::Disabled
    );
    // Host layer disables the inherited sentry server; the host env var survives.
    assert_eq!(
        claude.item(K::McpServer, "sentry").unwrap().state,
        ItemState::Disabled
    );
    assert!(claude
        .env
        .iter()
        .any(|(k, v, _)| k == "PGHOST" && v == "localhost"));
}
