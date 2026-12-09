//! The Kilo question-tool env gate: `kilo acp` only offers its built-in `question`
//! tool when `KILO_ENABLE_QUESTION_TOOL` is true (see `AcpDescriptor::env`).

use wasit_core::SpawnSpec;

const KEY: &str = "KILO_ENABLE_QUESTION_TOOL";

fn value_of(env: &[(String, String)], key: &str) -> Vec<String> {
    env.iter()
        .filter(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
        .collect()
}

#[test]
fn kilo_launch_enables_the_question_tool() {
    let env = wasit_opencode::kilo().env(&SpawnSpec::default());
    assert_eq!(value_of(&env, KEY), vec!["true".to_string()]);
}

#[test]
fn opencode_launch_does_not() {
    let env = wasit_opencode::opencode().env(&SpawnSpec::default());
    assert!(value_of(&env, KEY).is_empty(), "{env:?}");
}

#[test]
fn caller_value_wins() {
    let spec = SpawnSpec {
        env: vec![(KEY.to_string(), "false".to_string())],
        ..SpawnSpec::default()
    };
    let env = wasit_opencode::kilo().env(&spec);
    // Exactly one entry, the caller's; the driver does not add a second one.
    assert_eq!(value_of(&env, KEY), vec!["false".to_string()]);
    // Last-wins semantics as documented on DriverDescriptor::env.
    assert_eq!(env.iter().rev().find(|(k, _)| k == KEY).unwrap().1, "false");
}
