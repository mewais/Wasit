//! wasit-claude — the Claude Code driver (`claude --print` stream-json with
//! the control protocol).
//!
//! - [`descriptor()`] — the [`DriverDescriptor`] for id `"claude"`.
//! - [`ClaudeProtocol`] — the pure protocol state machine (see its module docs
//!   for the verified wire facts).
//!
//! Launch: `claude --print --input-format stream-json --output-format
//! stream-json --verbose [--model M] [--permission-mode MODE]
//! --permission-prompt-tool stdio [--continue | --resume ID | --session-id ID] [--name N]
//! <rendered args>`. The prompt is never on the command line; it goes through stdin.
//!
//! Conversation ids (verified with claude 2.1.293): `--session-id U` starts a fresh conversation
//! under a caller-chosen UUID; it is refused ("Session ID U is already in use.", exit 1) once a
//! transcript for U exists in the working directory's project, and a transcript exists only from
//! the first prompt on. `--resume U` fails ("No conversation found with session ID: U", exit 1)
//! before then. So the id is chosen at create, and a continue before the first prompt starts the
//! conversation again under the same id instead of resuming it.

#![forbid(unsafe_code)]

mod edit;
mod history;
mod protocol;

use std::sync::Arc;

use serde_json::{json, Value};
use wasit_core::{
    clip, config_listing, exec_stdout, limits, listed_files, markdown_items, models_from_handshake,
    parse_version_line, read_file, skills_from_listing, AgentConfig, BusyPrompt, ConfigItem,
    ConfigItemKind, ConfigRenderer, ConfigSource, Discovered, DiscoveryContext, DiscoveryKind,
    DiscoveryProbe, DriverCapabilities, DriverDescriptor, DriverId, FileInput, HistoryDelivery,
    HistoryLimits, HistoryParser, McpServerConfig, McpTransport, ProbeAction, ProbeOutput,
    PromptInput, Protocol, ResumableSession, ResumeMode, RunShellMode, SessionMode, SpawnSpec,
    SubagentSupport, Unsupported,
};

pub use history::ClaudeHistory;
pub use protocol::{
    encode_allow, encode_deny, encode_elicitation_accept, encode_elicitation_decline,
    encode_question_answer, encode_user_message, ClaudeProtocol,
};

/// The driver id.
pub const ID: &str = "claude";

/// The Claude Code descriptor.
#[derive(Debug, Clone, Copy, Default)]
pub struct ClaudeDescriptor;

/// The Claude Code descriptor, shareable.
pub fn descriptor() -> Arc<dyn DriverDescriptor> {
    Arc::new(ClaudeDescriptor)
}

impl DriverDescriptor for ClaudeDescriptor {
    fn id(&self) -> DriverId {
        DriverId::new(ID)
    }

    fn display_name(&self) -> &str {
        "Claude Code"
    }

    fn default_binary(&self) -> &str {
        "claude"
    }

    fn argv(&self, spec: &SpawnSpec) -> Vec<String> {
        let mut argv: Vec<String> = [
            spec.binary_or(self.default_binary()),
            "--print",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--verbose",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        if let Some(m) = spec.model.as_deref().filter(|m| !m.is_empty()) {
            argv.extend(["--model".to_string(), m.to_string()]);
        }
        if !spec.mode.is_empty() {
            argv.extend(["--permission-mode".to_string(), spec.mode.clone()]);
        }
        // Route permission prompts to us over the control protocol.
        argv.extend(["--permission-prompt-tool".to_string(), "stdio".to_string()]);
        match &spec.resume {
            ResumeMode::Fresh => {
                if let Some(id) = &spec.native_session_id {
                    argv.extend(["--session-id".to_string(), id.clone()]);
                }
            }
            ResumeMode::Continue => argv.push("--continue".to_string()),
            ResumeMode::Resume(id) => argv.extend(["--resume".to_string(), id.clone()]),
            // `--fork-session` makes the resumed conversation's copy the session: the CLI reports
            // the copy's new id in `system/init`, and the source is not written.
            ResumeMode::Fork(id) => argv.extend([
                "--resume".to_string(),
                id.clone(),
                "--fork-session".to_string(),
            ]),
        }
        // Writes the title into claude's own transcript (`custom-title`, `agent-name`; verified
        // with 2.1.293 in this mode).
        if let Some(name) = spec.name.as_deref().filter(|n| !n.is_empty()) {
            argv.extend(["--name".to_string(), name.to_string()]);
        }
        argv.extend(spec.extra_args.iter().cloned());
        argv
    }

    fn env(&self, spec: &SpawnSpec) -> Vec<(String, String)> {
        spec.env.clone()
    }

    fn capabilities(&self) -> DriverCapabilities {
        DriverCapabilities {
            interrupt: true,
            set_model: true,
            set_mode: true,
            slash_commands: true,
            permission_gates: true,
            questions: true,
            plan_gate: true,
            usage: true,
            cost: true,
            resume: true,
            continue_latest: true,
            streaming_output: false,
            prompt_while_busy: BusyPrompt::QueuedByProtocol,
            stop_task: true,
            earlier_history: HistoryDelivery::Storage,
            fork: true,
            // The ceiling: claude compacts only when its session lists `/compact`, which the
            // protocol checks per session (capabilities are static per descriptor). See
            // `ClaudeProtocol::encode` for `Command::Compact`.
            compact: true,
            run_shell_mode: RunShellMode::Runtime,
            // Claude reports each background task's progress and end live, and runs subagents and
            // shell commands in the background (its task support). It has no steering and no
            // per-task transcript or usage in this driver.
            subagents: SubagentSupport {
                live_state: true,
                background: true,
                ..SubagentSupport::default()
            },
        }
    }

    /// Verified with claude 2.1: `image` content blocks (png/jpeg/gif/webp, base64) in a
    /// stream-json user message are seen by the model; other files are named by path.
    fn prompt_input(&self) -> PromptInput {
        PromptInput::images_and(FileInput::PathReference, 5 * 1024 * 1024)
    }

    /// A version 4 UUID (what `--session-id` requires: "Invalid session ID. Must be a valid
    /// UUID.").
    fn chosen_session_id(&self, entropy: [u8; 16]) -> Option<String> {
        let mut b = entropy;
        b[6] = (b[6] & 0x0f) | 0x40;
        b[8] = (b[8] & 0x3f) | 0x80;
        let h: String = b.iter().map(|x| format!("{x:02x}")).collect();
        Some(format!(
            "{}-{}-{}-{}-{}",
            &h[0..8],
            &h[8..12],
            &h[12..16],
            &h[16..20],
            &h[20..32]
        ))
    }

    /// `claude --resume <id>` in the session's directory. Claude's own picker (`/resume`,
    /// `claude -c`) hides conversations that tools started (it filters on the entry point);
    /// resuming by id is not filtered.
    fn user_resume_argv(&self, native_session_id: &str) -> Option<Vec<String>> {
        Some(vec![
            self.default_binary().to_string(),
            "--resume".to_string(),
            native_session_id.to_string(),
        ])
    }

    fn new_protocol(&self) -> Box<dyn Protocol> {
        Box::new(ClaudeProtocol::new())
    }

    /// The conversation's transcript: where the listing of resumable sessions finds it.
    fn history_storage(&self, ctx: &DiscoveryContext, native_session_id: &str) -> Option<String> {
        // The id becomes a file name: a UUID, nothing that could leave the directory.
        if !is_uuid(native_session_id) {
            return None;
        }
        let project = ctx.project.as_deref()?;
        Some(format!(
            "{}/{native_session_id}.jsonl",
            project_dir(ctx, project)?
        ))
    }

    fn history_parser(
        &self,
        _path: &str,
        limits: &HistoryLimits,
    ) -> Option<Box<dyn HistoryParser>> {
        Some(Box::new(ClaudeHistory::new(*limits)))
    }

    fn discovery(&self, ctx: &DiscoveryContext) -> Vec<DiscoveryProbe> {
        let bin = ctx
            .binary
            .clone()
            .unwrap_or_else(|| self.default_binary().to_string());
        let bin_for_config = bin.clone();
        let mut probes = vec![
            DiscoveryProbe {
                kind: DiscoveryKind::Version,
                action: ProbeAction::Exec {
                    argv: vec![bin.clone(), "--version".into()],
                    env: vec![],
                    cwd: None,
                },
                parse: std::sync::Arc::new(parse_version_line),
            },
            // The `initialize` control response carries the model catalog.
            DiscoveryProbe {
                kind: DiscoveryKind::Models,
                action: ProbeAction::Handshake {
                    spec: Box::new(SpawnSpec {
                        bin: Some(bin.clone()),
                        cwd: ctx.project.clone(),
                        ..SpawnSpec::default()
                    }),
                    until: DiscoveryKind::Models,
                },
                parse: std::sync::Arc::new(models_from_handshake),
            },
            // Claude reports no mode list over the protocol; the only live
            // source is the `--permission-mode` choices in `--help`.
            DiscoveryProbe {
                kind: DiscoveryKind::Modes,
                action: ProbeAction::Exec {
                    argv: vec![bin, "--help".into()],
                    env: vec![],
                    cwd: None,
                },
                parse: std::sync::Arc::new(parse_permission_modes),
            },
        ];
        probes.extend(config_probes(ctx, &bin_for_config));
        if let Some(dir) = sessions_dir(ctx) {
            probes.push(DiscoveryProbe {
                kind: DiscoveryKind::Sessions,
                action: ProbeAction::ListFiles {
                    recursive: ctx.project.is_none(),
                    // `projects/<project>/<id>.jsonl`; deeper are a conversation's subagents'
                    // transcripts, which are not conversations (and would fill the listing).
                    max_depth: Some(1),
                    dir,
                    suffix: ".jsonl".into(),
                    max_files: 200,
                    head_lines: 30,
                    count_containing: MESSAGE_RECORDS.iter().map(|m| m.to_string()).collect(),
                },
                parse: std::sync::Arc::new(parse_sessions),
            });
        }
        probes
    }
}

impl ConfigRenderer for ClaudeDescriptor {
    fn render_config(&self, config: &AgentConfig, spec: &mut SpawnSpec) -> Vec<Unsupported> {
        let mut unsupported = Vec::new();
        if !config.mcp_servers.is_empty() {
            spec.extra_args.push("--mcp-config".into());
            spec.extra_args
                .push(mcp_config_json(&config.mcp_servers).to_string());
        }
        // Claude discovers skills only under `<dir>/.claude/skills/`;
        // `--add-dir <dir>` makes it load them (verified: the skill appears
        // in the `initialize` command list).
        let mut add_dirs: Vec<String> = Vec::new();
        for skill in &config.skills {
            let root = skill.root.trim_end_matches('/');
            match root.strip_suffix("/.claude/skills") {
                Some(base) if !base.is_empty() => {
                    if !add_dirs.iter().any(|d| d == base) {
                        add_dirs.push(base.to_string());
                    }
                }
                _ => unsupported.push(Unsupported::new(
                    format!("skill:{}", skill.name),
                    "claude only loads skills from a `<dir>/.claude/skills` root (via --add-dir)",
                )),
            }
        }
        for d in add_dirs {
            spec.extra_args.extend(["--add-dir".to_string(), d]);
        }
        for plugin in &config.plugins {
            spec.extra_args
                .extend(["--plugin-dir".to_string(), plugin.path.clone()]);
        }
        if let Some(text) = config
            .extra_instructions
            .as_deref()
            .filter(|t| !t.is_empty())
        {
            spec.extra_args
                .extend(["--append-system-prompt".to_string(), text.to_string()]);
        }
        // `mcp__<server>` allows every tool of that server without asking (claude
        // permission-rule syntax).
        let trusted: Vec<String> = config
            .mcp_servers
            .iter()
            .filter(|s| s.trusted)
            .map(|s| format!("mcp__{}", s.name))
            .collect();
        if !trusted.is_empty() {
            spec.extra_args.push("--allowedTools".into());
            spec.extra_args.push(trusted.join(","));
        }
        if !config.tool_policy.disallowed_tools.is_empty() {
            spec.extra_args.push("--disallowedTools".into());
            spec.extra_args
                .push(config.tool_policy.disallowed_tools.join(","));
        }
        render_disabled(config, spec, &mut unsupported);
        if config.mcp_servers.iter().any(|s| s.waits_for_user)
            && !spec.env.iter().any(|(k, _)| k == CLAUDE_IDLE_TIMEOUT_ENV)
        {
            spec.env
                .push((CLAUDE_IDLE_TIMEOUT_ENV.to_string(), "0".into()));
        }
        spec.env.extend(config.env.iter().cloned());
        unsupported
    }
}

/// Switch off inherited items through one `--settings` JSON (verified against claude 2.1:
/// `skillOverrides: {name: "off"}` removes a skill or command from the session,
/// `deniedMcpServers: [{serverName}]` drops an MCP server of any scope, `enabledPlugins:
/// {id: false}` unloads a plugin). Claude has no setting that removes a custom agent.
fn render_disabled(config: &AgentConfig, spec: &mut SpawnSpec, unsupported: &mut Vec<Unsupported>) {
    let mut skills = serde_json::Map::new();
    let mut denied = Vec::new();
    let mut plugins = serde_json::Map::new();
    for d in &config.disabled {
        match d.kind {
            ConfigItemKind::Skill | ConfigItemKind::Command => {
                skills.insert(d.name.clone(), json!("off"));
            }
            ConfigItemKind::McpServer => denied.push(json!({ "serverName": d.name })),
            ConfigItemKind::Plugin => {
                plugins.insert(d.name.clone(), json!(false));
            }
            ConfigItemKind::Agent => unsupported.push(Unsupported::new(
                d.item_ref().key(),
                "claude has no launch-time setting that removes a custom agent",
            )),
        }
    }
    let mut settings = serde_json::Map::new();
    if !skills.is_empty() {
        settings.insert("skillOverrides".into(), Value::Object(skills));
    }
    if !denied.is_empty() {
        settings.insert("deniedMcpServers".into(), Value::Array(denied));
    }
    if !plugins.is_empty() {
        settings.insert("enabledPlugins".into(), Value::Object(plugins));
    }
    if !settings.is_empty() {
        spec.extra_args.extend([
            "--settings".to_string(),
            Value::Object(settings).to_string(),
        ]);
    }
}

fn config_dir(ctx: &DiscoveryContext) -> Option<String> {
    match ctx.var("CLAUDE_CONFIG_DIR") {
        Some(d) => Some(d.trim_end_matches('/').to_string()),
        None => Some(format!(
            "{}/.claude",
            ctx.home.as_deref()?.trim_end_matches('/')
        )),
    }
}

/// The global state file holding user- and local-scope MCP servers.
fn state_file(ctx: &DiscoveryContext) -> Option<String> {
    match ctx.var("CLAUDE_CONFIG_DIR") {
        Some(d) => Some(format!("{}/.claude.json", d.trim_end_matches('/'))),
        None => Some(format!(
            "{}/.claude.json",
            ctx.home.as_deref()?.trim_end_matches('/')
        )),
    }
}

/// Probes for what claude itself has configured: MCP servers from its own JSON files
/// (`~/.claude.json` user + local scope, `<project>/.mcp.json` project scope — claude's
/// `mcp list` only renders text), plugins from `claude plugin list --json`, skills, commands
/// and agents from their directories (user and project).
fn config_probes(ctx: &DiscoveryContext, bin: &str) -> Vec<DiscoveryProbe> {
    let mut probes = Vec::new();
    let project = ctx.project.clone();
    if let Some(state) = state_file(ctx) {
        let p = project.clone();
        probes.push(DiscoveryProbe::new(
            DiscoveryKind::Config,
            ProbeAction::ReadFile {
                path: state,
                max_bytes: 64 * 1024 * 1024,
            },
            move |out| parse_state_mcp(out, p.as_deref()),
        ));
    }
    if let Some(proj) = &project {
        probes.push(DiscoveryProbe::new(
            DiscoveryKind::Config,
            ProbeAction::ReadFile {
                path: format!("{}/.mcp.json", proj.trim_end_matches('/')),
                max_bytes: 4 * 1024 * 1024,
            },
            parse_project_mcp,
        ));
    }
    probes.push(DiscoveryProbe::new(
        DiscoveryKind::Config,
        ProbeAction::Exec {
            argv: vec![
                bin.to_string(),
                "plugin".into(),
                "list".into(),
                "--json".into(),
            ],
            env: vec![],
            cwd: project.clone(),
        },
        parse_plugin_list,
    ));
    let mut roots: Vec<(String, &'static str)> = Vec::new();
    if let Some(dir) = config_dir(ctx) {
        roots.push((dir, "user"));
    }
    if let Some(proj) = &project {
        roots.push((format!("{}/.claude", proj.trim_end_matches('/')), "project"));
    }
    for (base, scope) in roots {
        let skills = format!("{base}/skills");
        let root = skills.clone();
        probes.push(DiscoveryProbe::new(
            DiscoveryKind::Config,
            config_listing(skills, "SKILL.md", true),
            move |out| {
                Ok(Discovered::Config(skills_from_listing(
                    listed_files(out)?,
                    &root,
                    |_| scope.to_string(),
                )))
            },
        ));
        for (sub, kind, recursive) in [
            ("agents", ConfigItemKind::Agent, false),
            ("commands", ConfigItemKind::Command, true),
        ] {
            probes.push(DiscoveryProbe::new(
                DiscoveryKind::Config,
                config_listing(format!("{base}/{sub}"), ".md", recursive),
                move |out| {
                    Ok(Discovered::Config(markdown_items(
                        listed_files(out)?,
                        kind,
                        scope,
                    )))
                },
            ));
        }
    }
    probes
}

/// An MCP server definition in claude's JSON (`{"type": "stdio"|"http"|"sse", …}`).
pub fn mcp_transport_from_json(v: &Value) -> Option<McpTransport> {
    let str_map = |key: &str| -> std::collections::BTreeMap<String, String> {
        v.get(key)
            .and_then(Value::as_object)
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_string())))
                    .collect()
            })
            .unwrap_or_default()
    };
    if let Some(url) = v.get("url").and_then(Value::as_str) {
        return Some(McpTransport::Http {
            url: url.to_string(),
            headers: str_map("headers"),
        });
    }
    let command = v.get("command").and_then(Value::as_str)?;
    Some(McpTransport::Stdio {
        command: command.to_string(),
        args: v
            .get("args")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
        env: str_map("env"),
    })
}

fn mcp_items(servers: Option<&Value>, scope: &str, path: &str) -> Vec<ConfigItem> {
    let Some(map) = servers.and_then(Value::as_object) else {
        return Vec::new();
    };
    map.iter()
        .map(|(name, def)| ConfigItem {
            kind: ConfigItemKind::McpServer,
            name: name.clone(),
            source: ConfigSource {
                scope: scope.to_string(),
                path: Some(path.to_string()),
            },
            description: String::new(),
            enabled: true,
            mcp: mcp_transport_from_json(def),
            path: None,
        })
        .collect()
}

fn file_path(out: &ProbeOutput) -> String {
    match out {
        ProbeOutput::File { path, .. } => path.clone(),
        _ => String::new(),
    }
}

/// User-scope (`mcpServers`) and local-scope (`projects[<project>].mcpServers`) servers from
/// `~/.claude.json`.
pub fn parse_state_mcp(out: &ProbeOutput, project: Option<&str>) -> Result<Discovered, String> {
    let Some(text) = read_file(out)? else {
        return Ok(Discovered::Config(Vec::new()));
    };
    let path = file_path(out);
    let v: Value = serde_json::from_str(text).map_err(|e| format!("{path}: {e}"))?;
    let mut items = mcp_items(v.get("mcpServers"), "user", &path);
    if let Some(p) = project {
        let local = v
            .get("projects")
            .and_then(|ps| ps.get(p).or_else(|| ps.get(p.trim_end_matches('/'))))
            .and_then(|e| e.get("mcpServers"));
        items.extend(mcp_items(local, "local", &path));
    }
    Ok(Discovered::Config(items))
}

/// Project-scope servers from `<project>/.mcp.json`.
pub fn parse_project_mcp(out: &ProbeOutput) -> Result<Discovered, String> {
    let Some(text) = read_file(out)? else {
        return Ok(Discovered::Config(Vec::new()));
    };
    let path = file_path(out);
    let v: Value = serde_json::from_str(text).map_err(|e| format!("{path}: {e}"))?;
    Ok(Discovered::Config(mcp_items(
        v.get("mcpServers"),
        "project",
        &path,
    )))
}

/// `claude plugin list --json`: `[{id, scope, enabled, installPath, …}]`.
pub fn parse_plugin_list(out: &ProbeOutput) -> Result<Discovered, String> {
    let text = exec_stdout(out)?;
    let v: Value = serde_json::from_str(text.trim())
        .map_err(|e| format!("`plugin list --json` output is not JSON: {e}"))?;
    let list = v
        .as_array()
        .ok_or("`plugin list --json` did not return an array")?;
    let items = list
        .iter()
        .filter_map(|p| {
            let id = p.get("id").and_then(Value::as_str)?;
            Some(ConfigItem {
                kind: ConfigItemKind::Plugin,
                name: id.to_string(),
                source: ConfigSource {
                    scope: p
                        .get("scope")
                        .and_then(Value::as_str)
                        .unwrap_or("user")
                        .to_string(),
                    path: p
                        .get("installPath")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                },
                description: String::new(),
                enabled: p.get("enabled").and_then(Value::as_bool).unwrap_or(true),
                mcp: None,
                path: p
                    .get("installPath")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            })
        })
        .collect();
    Ok(Discovered::Config(items))
}

/// Per-server tool-call wall-clock limit (ms) for servers that wait on a human.
///
/// Claude Code documents a per-server `timeout` field (milliseconds) on the MCP
/// server entry, which overrides `MCP_TOOL_TIMEOUT` for that server only; the
/// global default is 100000000 ms (about 28 hours), which a human-in-the-loop
/// wait can exceed. Sources: https://docs.claude.com/en/docs/claude-code/mcp
/// (per-server `timeout`, "Values below 1000 are ignored") and
/// https://docs.claude.com/en/docs/claude-code/env-vars (`MCP_TOOL_TIMEOUT`).
///
/// The value stays strictly below `i32::MAX` (2147483647). The docs state no
/// maximum. Claude Code is a JavaScript CLI (inference, not stated in the docs),
/// where JS timers above 2^31-1 ms fire immediately; the exact maximum leaves no
/// headroom for any internal addition. 2000000000 ms is about 23 days,
/// effectively unbounded for a human wait.
const WAIT_FOREVER_MS: i64 = 2_000_000_000;

/// Disables Claude Code's idle check for MCP tool calls. Documented: "set it to
/// `0` to disable the check" (https://docs.claude.com/en/docs/claude-code/env-vars,
/// `CLAUDE_CODE_MCP_TOOL_IDLE_TIMEOUT`). Without it, stdio servers abort a call
/// that sends no response or progress for 30 minutes, which a human wait exceeds.
const CLAUDE_IDLE_TIMEOUT_ENV: &str = "CLAUDE_CODE_MCP_TOOL_IDLE_TIMEOUT";

pub fn mcp_config_json(servers: &[McpServerConfig]) -> Value {
    let mut map = serde_json::Map::new();
    for s in servers {
        let mut v = match &s.transport {
            McpTransport::Stdio { command, args, env } => {
                json!({"type": "stdio", "command": command, "args": args, "env": env})
            }
            McpTransport::Http { url, headers } => {
                json!({"type": "http", "url": url, "headers": headers})
            }
        };
        if s.waits_for_user {
            v.as_object_mut()
                .expect("mcp entry must be an object")
                .insert("timeout".into(), WAIT_FOREVER_MS.into());
        }
        map.insert(s.name.clone(), v);
    }
    json!({ "mcpServers": map })
}

/// Claude's per-project transcript directory name: every non-alphanumeric
/// character of the absolute cwd becomes `-`.
pub fn encode_project_dir(cwd: &str) -> String {
    cwd.chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

/// The directory of `project`'s transcripts: `<config>/projects/<encoded project>`.
fn project_dir(ctx: &DiscoveryContext, project: &str) -> Option<String> {
    Some(format!(
        "{}/projects/{}",
        config_dir(ctx)?,
        encode_project_dir(project)
    ))
}

fn sessions_dir(ctx: &DiscoveryContext) -> Option<String> {
    match &ctx.project {
        Some(p) => project_dir(ctx, p),
        None => Some(format!("{}/projects", config_dir(ctx)?)),
    }
}

/// A canonical UUID (what claude names its conversations).
fn is_uuid(id: &str) -> bool {
    id.len() == 36
        && id.split('-').map(str::len).eq([8, 4, 4, 4, 12])
        && id.bytes().all(|b| b == b'-' || b.is_ascii_hexdigit())
}

/// Display words for claude's permission modes (`--help` lists bare ids).
fn mode_words(id: &str) -> (Option<&'static str>, &'static str) {
    match id {
        "default" | "manual" => (Some("Ask"), "Asks before edits and commands"),
        "acceptEdits" => (Some("Accept edits"), "Edits files without asking"),
        "plan" => (Some("Plan"), "Read-only: plans before changing anything"),
        "auto" => (Some("Auto"), "Decides on its own what needs asking"),
        "dontAsk" => (Some("Don't ask"), "Refuses what is not already allowed"),
        "bypassPermissions" => (Some("Bypass permissions"), "Never asks"),
        _ => (None, ""),
    }
}

/// Parse the `--permission-mode` choices out of `claude --help`.
pub fn parse_permission_modes(out: &ProbeOutput) -> Result<Discovered, String> {
    let help = exec_stdout(out)?;
    let start = help
        .find("--permission-mode")
        .ok_or_else(|| "`--permission-mode` not found in --help".to_string())?;
    let rest = &help[start..];
    let choices_at = rest
        .find("(choices:")
        .ok_or_else(|| "no choices listed for --permission-mode".to_string())?;
    let list = &rest[choices_at + "(choices:".len()..];
    let end = list
        .find(')')
        .ok_or_else(|| "unterminated choices list".to_string())?;
    let mut modes: Vec<SessionMode> = list[..end]
        .split(',')
        .map(|c| c.trim().trim_matches('"').to_string())
        .filter(|c| !c.is_empty())
        // `--help` says "manual" for the mode the session reports (and accepts) as "default".
        .map(|c| {
            if c == "manual" {
                "default".to_string()
            } else {
                c
            }
        })
        .map(|id| {
            let (label, description) = mode_words(&id);
            SessionMode {
                label: label.unwrap_or(&id).to_string(),
                description: description.to_string(),
                id,
            }
        })
        .collect();
    // The CLI's own default first: clients preselect the first mode.
    if let Some(i) = modes
        .iter()
        .position(|m| m.id == "default" || m.id == "manual")
    {
        let m = modes.remove(i);
        modes.insert(0, m);
    }
    if modes.is_empty() {
        return Err("empty --permission-mode choices".into());
    }
    Ok(Discovered::Modes(modes))
}

/// Transcript records that are conversation messages (user or assistant entries; claude writes
/// compact JSON). Their count is the session's message count.
pub const MESSAGE_RECORDS: &[&str] = &["\"type\":\"user\"", "\"type\":\"assistant\""];

/// Parse transcript files (`<uuid>.jsonl`) into resumable sessions.
pub fn parse_sessions(out: &ProbeOutput) -> Result<Discovered, String> {
    let files = listed_files(out)?;
    let mut sessions = Vec::new();
    for f in files {
        let name = wasit_core::content::base_name(&f.path);
        let Some(id) = name.strip_suffix(".jsonl") else {
            continue;
        };
        // Subagent transcripts live in nested directories; top-level
        // session files are named by a UUID.
        if id.len() != 36 || id.chars().filter(|c| *c == '-').count() != 4 {
            continue;
        }
        let mut project = None;
        let mut title = String::new();
        for line in &f.head {
            let Ok(v) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            if v.get("type").and_then(Value::as_str) != Some("user") {
                continue;
            }
            if project.is_none() {
                project = v
                    .get("cwd")
                    .and_then(Value::as_str)
                    .map(|p| clip(p, limits::PATH_CHARS));
            }
            if title.is_empty() {
                title = first_text(v.get("message").and_then(|m| m.get("content")));
            }
            if project.is_some() && !title.is_empty() {
                break;
            }
        }
        sessions.push(ResumableSession {
            id: id.to_string(),
            project,
            title,
            modified_ms: f.modified_ms,
            message_count: f.matching_lines,
        });
    }
    Ok(Discovered::Sessions(sessions))
}

/// The text of a user message (its first text block), as a title: at most
/// [`limits::TITLE_CHARS`], cut with a marker. A first prompt can be a pasted file.
fn first_text(content: Option<&Value>) -> String {
    let text = match content {
        Some(Value::String(s)) => s.as_str(),
        Some(Value::Array(blocks)) => blocks
            .iter()
            .find_map(|b| b.get("text").and_then(Value::as_str))
            .unwrap_or_default(),
        _ => "",
    };
    clip(text, limits::TITLE_CHARS)
}

#[cfg(test)]
mod history_tests;
#[cfg(test)]
mod tests;
