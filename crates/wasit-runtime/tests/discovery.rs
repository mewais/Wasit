//! Discovery probes executed against the fake CLI (exec, throwaway handshake, file listing).

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::*;
use wasit_core::{
    DiscoveryContext, DiscoveryKind, DiscoveryProbe, DriverDescriptor, DriverId, DriverRegistry,
};
use wasit_fake_cli::scenario::{Scenario, SessionInfo};
use wasit_runtime::wire::InventoryReply;
use wasit_runtime::{default_registry, Discovery, DiscoveryConfig, DriverOverride};

async fn settled(disc: &Discovery, project: Option<&str>) -> InventoryReply {
    let mut changes = disc.changes();
    let r = tokio::time::timeout(T, async {
        loop {
            let inv = disc.inventory(project);
            let expected = inv.drivers.len();
            if expected > 0 && inv.drivers.iter().all(|d| !d.refreshing) {
                return inv;
            }
            changes.changed().await.unwrap();
        }
    })
    .await;
    r.expect("discovery settled")
}

#[tokio::test]
async fn inventory_from_the_fake_clis() {
    let d = TempDir::new();
    let sc = Scenario::builder()
        .version("9.9.9")
        .model("p/alpha", "Alpha")
        .model("p/beta", "Beta")
        .mode("build", "Build")
        .mode("plan", "Plan")
        .build();
    let path = d.path().join("sc.json");
    sc.write_to(&path).unwrap();
    let mut cfg = DiscoveryConfig::new(default_registry());
    cfg.handshake_timeout = Duration::from_secs(10);
    let mut overrides = BTreeMap::new();
    for drv in DRIVERS {
        overrides.insert(
            DriverId::new(drv),
            DriverOverride {
                binary: Some(fake().to_string_lossy().into_owned()),
                env: vec![
                    ("WASIT_FAKE_PERSONA".into(), drv.into()),
                    ("WASIT_FAKE_SCENARIO".into(), path.to_string_lossy().into()),
                    // Point session discovery at an empty place.
                    (
                        "CODEX_HOME".into(),
                        d.path().join("codex").to_string_lossy().into(),
                    ),
                    (
                        "CLAUDE_CONFIG_DIR".into(),
                        d.path().join("claude").to_string_lossy().into(),
                    ),
                ],
            },
        );
    }
    cfg.overrides = overrides;
    let disc = Discovery::new(cfg);
    let mut sub = disc.subscribe(None, None);
    let inv = settled(&disc, None).await;
    for e in &inv.drivers {
        assert!(e.installed, "{e:?}");
        assert_eq!(e.binary_path.as_deref(), Some(fake().to_str().unwrap()));
        let version = e
            .probes
            .iter()
            .find(|p| p.kind == DiscoveryKind::Version)
            .unwrap();
        assert!(version.ok, "{e:#?}");
        assert!(e.version.as_deref().unwrap().contains("9.9.9"), "{e:#?}");
        // Every probe ran and was reported, with a reason when it failed.
        assert!(!e.probes.is_empty());
        for p in &e.probes {
            assert!(p.ok || p.error.is_some(), "{p:?}");
        }
        assert!(e.refreshed_at_ms > 0);
    }
    let by = |id: &str| {
        inv.drivers
            .iter()
            .find(|d| d.driver.as_str() == id)
            .unwrap()
    };
    // claude: models from the initialize handshake; codex: model/list in its handshake;
    // ACP: `models` command.
    for id in ["claude", "codex", "opencode", "kilo"] {
        let ids: Vec<&str> = by(id).models.iter().map(|m| m.id.as_str()).collect();
        assert!(!ids.is_empty(), "{id}: {:#?}", by(id));
    }
    assert!(by("opencode").models.iter().any(|m| m.id == "p/alpha"));
    assert!(
        by("codex").modes.iter().any(|m| m.id == "plan"),
        "{:#?}",
        by("codex")
    );
    // The subscription delivered the inventory (first event = current state).
    let (cursor, first) = tokio::time::timeout(T, sub.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(cursor.contains('.'));
    assert_eq!(first.drivers.len(), 4);

    // A refresh re-runs the probes without blocking the caller.
    disc.refresh(Some(&DriverId::new("kilo")), None).unwrap();
    assert!(disc.refresh(Some(&DriverId::new("nope")), None).is_err());
    settled(&disc, None).await;
}

#[tokio::test]
async fn missing_binary_is_reported_not_installed() {
    let mut cfg = DiscoveryConfig::new(default_registry());
    for drv in DRIVERS {
        cfg.overrides.insert(
            DriverId::new(drv),
            DriverOverride {
                binary: Some(format!("/nonexistent/{drv}")),
                env: vec![],
            },
        );
    }
    let disc = Discovery::new(cfg);
    let inv = settled(&disc, Some("/tmp")).await;
    for e in &inv.drivers {
        assert!(!e.installed);
        assert!(
            e.error.as_deref().unwrap().contains("/nonexistent/"),
            "{e:?}"
        );
        assert_eq!(e.project.as_deref(), Some("/tmp"));
    }
}

#[tokio::test]
async fn a_folder_that_does_not_exist_runs_no_probes() {
    let d = TempDir::new();
    let sc = Scenario::builder()
        .version("9.9.9")
        .model("p/alpha", "Alpha")
        .build();
    let path = d.path().join("sc.json");
    sc.write_to(&path).unwrap();
    let mut cfg = DiscoveryConfig::new(default_registry());
    for drv in DRIVERS {
        cfg.overrides.insert(
            DriverId::new(drv),
            DriverOverride {
                binary: Some(fake().to_string_lossy().into_owned()),
                env: vec![
                    ("WASIT_FAKE_PERSONA".into(), drv.into()),
                    ("WASIT_FAKE_SCENARIO".into(), path.to_string_lossy().into()),
                ],
            },
        );
    }
    let disc = Discovery::new(cfg);
    settled(&disc, None).await;
    // A half-typed path: answered at once, the host-wide models kept, nothing started.
    let gone = d.path().join("no-such-fold");
    let gone = gone.to_string_lossy();
    let inv = settled(&disc, Some(&gone)).await;
    for e in &inv.drivers {
        assert!(e.installed, "{e:?}");
        assert!(e.probes.is_empty(), "{e:?}");
        assert!(
            e.error.as_deref().unwrap().contains("does not exist"),
            "{e:?}"
        );
        assert!(e.models.iter().any(|m| m.id == "p/alpha"), "{e:?}");
    }
}

/// A descriptor whose only probe is a version probe that increments a counter each time it runs.
struct CountingDescriptor {
    id: DriverId,
    counter: Arc<AtomicU64>,
}

impl wasit_core::ConfigRenderer for CountingDescriptor {
    fn render_config(
        &self,
        _config: &wasit_core::AgentConfig,
        _spec: &mut wasit_core::SpawnSpec,
    ) -> Vec<wasit_core::Unsupported> {
        vec![]
    }
}

impl DriverDescriptor for CountingDescriptor {
    fn id(&self) -> DriverId {
        self.id.clone()
    }
    fn display_name(&self) -> &str {
        "counting"
    }
    fn default_binary(&self) -> &str {
        "counting"
    }
    fn argv(&self, spec: &wasit_core::SpawnSpec) -> Vec<String> {
        vec![spec.binary_or(self.default_binary()).to_string()]
    }
    fn env(&self, _spec: &wasit_core::SpawnSpec) -> Vec<(String, String)> {
        vec![]
    }
    fn capabilities(&self) -> wasit_core::DriverCapabilities {
        wasit_core::DriverCapabilities {
            interrupt: false,
            set_model: false,
            set_mode: false,
            slash_commands: false,
            permission_gates: false,
            questions: false,
            plan_gate: false,
            usage: false,
            cost: false,
            resume: false,
            continue_latest: false,
            streaming_output: false,
            prompt_while_busy: wasit_core::BusyPrompt::QueuedByProtocol,
            stop_task: false,
            earlier_history: wasit_core::HistoryDelivery::None,
            fork: false,
            compact: false,
            run_shell_mode: wasit_core::RunShellMode::Native,
            subagents: wasit_core::SubagentSupport::default(),
        }
    }
    fn new_protocol(&self) -> Box<dyn wasit_core::Protocol> {
        unimplemented!("not used for discovery")
    }
    fn discovery(&self, _ctx: &DiscoveryContext) -> Vec<DiscoveryProbe> {
        let counter = self.counter.clone();
        vec![DiscoveryProbe::new(
            DiscoveryKind::Version,
            wasit_core::ProbeAction::Exec {
                argv: vec!["/usr/bin/true".into()],
                env: vec![],
                cwd: None,
            },
            move |out| {
                counter.fetch_add(1, Ordering::SeqCst);
                match out {
                    wasit_core::ProbeOutput::Exec { stdout, .. } => {
                        Ok(wasit_core::Discovered::Version(stdout.clone()))
                    }
                    _ => Err("unexpected output".into()),
                }
            },
        )]
    }
}

fn counting_config(counter: Arc<AtomicU64>) -> DiscoveryConfig {
    let mut cfg = DiscoveryConfig::new(DriverRegistry::new());
    let mut reg = DriverRegistry::new();
    reg.register(Arc::new(CountingDescriptor {
        id: DriverId::new("counter"),
        counter: counter.clone(),
    }))
    .unwrap();
    cfg.registry = reg;
    cfg.overrides.insert(
        DriverId::new("counter"),
        DriverOverride {
            binary: Some("/usr/bin/true".into()),
            env: vec![],
        },
    );
    cfg
}

#[tokio::test]
async fn changing_project_does_not_reprobe_version() {
    let counter = Arc::new(AtomicU64::new(0));
    let cfg = counting_config(counter.clone());
    let disc = Discovery::new(cfg);

    let _ = settled(&disc, Some("/tmp/p1")).await;
    let after_first = counter.load(Ordering::SeqCst);
    assert_eq!(after_first, 1, "version should be probed once for the host");

    let _ = settled(&disc, Some("/tmp/p2")).await;
    let after_second = counter.load(Ordering::SeqCst);
    assert_eq!(
        after_second, after_first,
        "a new project must not re-run the host-wide version probe"
    );
}

#[tokio::test]
async fn new_project_still_lists_its_sessions() {
    let d = TempDir::new();
    let sc = Scenario::builder()
        .version("9.9.9")
        .model("p/alpha", "Alpha")
        .session(SessionInfo {
            id: "ses-in-p1".into(),
            title: Some("p1 session".into()),
            cwd: Some(d.path().join("p1").to_string_lossy().into_owned()),
            history: vec![],
        })
        .build();
    let path = d.path().join("sc.json");
    sc.write_to(&path).unwrap();

    let p1 = d.path().join("p1");
    std::fs::create_dir_all(&p1).unwrap();
    let p2 = d.path().join("p2");
    std::fs::create_dir_all(&p2).unwrap();

    let mut cfg = DiscoveryConfig::new(default_registry());
    for drv in ["opencode", "kilo"] {
        cfg.overrides.insert(
            DriverId::new(drv),
            DriverOverride {
                binary: Some(fake().to_string_lossy().into_owned()),
                env: vec![
                    ("WASIT_FAKE_PERSONA".into(), drv.into()),
                    ("WASIT_FAKE_SCENARIO".into(), path.to_string_lossy().into()),
                ],
            },
        );
    }
    let disc = Discovery::new(cfg);

    let inv1 = settled(&disc, Some(&p1.to_string_lossy())).await;
    for e in &inv1.drivers {
        if e.driver.as_str() == "opencode" || e.driver.as_str() == "kilo" {
            assert!(e.sessions.iter().any(|s| s.id == "ses-in-p1"), "{:#?}", e);
        }
    }

    let inv2 = settled(&disc, Some(&p2.to_string_lossy())).await;
    for e in &inv2.drivers {
        if e.driver.as_str() == "opencode" || e.driver.as_str() == "kilo" {
            assert!(
                !e.sessions.iter().any(|s| s.id == "ses-in-p1"),
                "p2 must not list p1's session: {:#?}",
                e
            );
        }
    }
}

#[tokio::test]
async fn explicit_refresh_reprobes_version() {
    let counter = Arc::new(AtomicU64::new(0));
    let cfg = counting_config(counter.clone());
    let disc = Discovery::new(cfg);

    let _ = settled(&disc, Some("/tmp/p")).await;
    let after_first = counter.load(Ordering::SeqCst);
    assert_eq!(after_first, 1);

    disc.refresh(None, None).unwrap();
    let _ = settled(&disc, Some("/tmp/p")).await;
    let after_refresh = counter.load(Ordering::SeqCst);
    assert_eq!(
        after_refresh,
        after_first + 1,
        "explicit refresh must re-run the host-wide version probe"
    );
}
