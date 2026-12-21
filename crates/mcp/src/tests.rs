use std::{borrow::Cow, collections::BTreeMap, sync::Arc};

use sandbox::{ExecutionPolicy, NetworkAccess, SandboxMode};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;
use tool::{Access, Tool, ToolContext};

use crate::{
    McpConnectionState, McpError, McpManager, McpScope, McpServerConfig, McpServerConfigInit,
    McpServerName, McpSource, McpTransport, McpUrl,
    config::McpConfigStore,
    pool::ConnectIntent,
    tools::{INLINE_TOOL_THRESHOLD, McpCallTool, format_tool_catalog},
    types::McpRemoteTool,
};

#[tokio::test]
async fn mcp_config_allows_cross_scope_overrides_and_rejects_invalid_entries() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let mgr = McpManager::new(data.path());

    assert!(matches!(
        McpServerName::parse("bad:name"),
        Err(McpError::InvalidName { .. })
    ));

    let mut bad_headers = BTreeMap::new();
    bad_headers.insert("Bad Header".to_owned(), "val".to_owned());
    assert!(matches!(
        McpServerConfig::new(McpServerConfigInit {
            name: McpServerName::parse("bad-hdr").unwrap(),
            enabled: true,
            transport: McpTransport::Http {
                url: McpUrl::parse("https://example.com/mcp").unwrap(),
                headers: bad_headers,
            },
            concurrency: None,
            auto_reconnect: true,
        }),
        Err(McpError::InvalidConfig { .. })
    ));

    let global_cfg = McpServerConfig::new(McpServerConfigInit {
        name: McpServerName::parse("docs").unwrap(),
        enabled: true,
        transport: McpTransport::Http {
            url: McpUrl::parse("https://example.com/mcp").unwrap(),
            headers: BTreeMap::new(),
        },
        concurrency: None,
        auto_reconnect: true,
    })
    .unwrap();
    mgr.create_server(&McpScope::Global, global_cfg)
        .await
        .unwrap();

    let project_cfg = McpServerConfig::new(McpServerConfigInit {
        name: McpServerName::parse("docs").unwrap(),
        enabled: true,
        transport: McpTransport::Http {
            url: McpUrl::parse("https://docs.example.org/mcp").unwrap(),
            headers: BTreeMap::new(),
        },
        concurrency: Some(5),
        auto_reconnect: true,
    })
    .unwrap();
    let ws_scope = McpScope::Workspace(ws.path().to_path_buf());
    mgr.create_server(&ws_scope, project_cfg).await.unwrap();

    let listed = mgr.list_servers(&ws_scope).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].source, McpSource::Project);
    assert!(listed[0].has_project_override);
    assert_eq!(listed[0].config.concurrency(), 5);
    assert_eq!(listed[0].connection, McpConnectionState::Idle);

    let name = McpServerName::parse("docs").unwrap();
    mgr.set_server_enabled(&ws_scope, &name, false)
        .await
        .unwrap();
    let toggled = mgr.list_servers(&ws_scope).unwrap();
    assert!(!toggled[0].config.enabled());
    assert_eq!(toggled[0].connection, McpConnectionState::Disabled);

    // 手写同层重名时，列表和连接都不能擅自选中其中一项。
    let duplicate = r#"{"servers":[
        {"name":"docs","url":"https://example.com/mcp"},
        {"name":" docs ","command":"local","enabled":false}
    ]}"#;
    tokio::fs::write(ws.path().join(".pagent").join("mcp.json"), duplicate)
        .await
        .unwrap();
    let policy = ExecutionPolicy::new(ws.path(), SandboxMode::ReadOnly, NetworkAccess::Disabled);
    let cancel = CancellationToken::new();
    let ctx = invocation(&policy, "s1", &cancel);
    assert!(matches!(
        mgr.prepare_connection(&name, &ctx, ConnectIntent::ImplicitCall)
            .await,
        Err(McpError::InvalidConfig { .. })
    ));
    let listed = tokio::task::spawn_blocking(move || mgr.list_servers(&ws_scope))
        .await
        .unwrap();
    assert!(matches!(listed, Err(McpError::InvalidConfig { .. })));
}

#[test]
fn overlapping_project_reads_global_and_cannot_write_it() {
    let home = tempdir().unwrap();
    let data = home.path().join(".pagent");
    let store = McpConfigStore::new(&data);
    let project = McpScope::Workspace(home.path().to_owned());
    let server = || make_stdio_test_server_cfg("docs", "stdio_mcp_global_responder", true);
    let name = McpServerName::parse("docs").unwrap();

    // 首次创建时连 .pagent 目录都不存在，仍需保留全局写入权。
    assert!(matches!(
        store.create_server(&project, server()),
        Err(McpError::InvalidConfig { .. })
    ));
    store.create_server(&McpScope::Global, server()).unwrap();
    let alias = data.join("..");
    let (_, source) = store.resolve_workspace_server(&alias, &name).unwrap();
    assert_eq!(source, McpSource::Global);
    let project = McpScope::Workspace(alias);
    let rows = store.resolve_effective_servers(&project).unwrap();
    assert_eq!(rows[0].source, McpSource::Global);
    assert!(!rows[0].has_project_override);

    let replacement = make_stdio_test_server_cfg("other", "stdio_mcp_project_responder", true);
    for result in [
        store.update_server(&project, &name, replacement),
        store.delete_server(&project, &name),
        store.set_server_enabled(&project, &name, false).map(|_| ()),
    ] {
        assert!(matches!(result, Err(McpError::InvalidConfig { .. })));
    }
    let rows = store.resolve_effective_servers(&McpScope::Global).unwrap();
    assert_eq!(rows[0].config, server());
}

#[test]
fn invalid_mcp_file_does_not_echo_rejected_values() {
    let data = tempdir().unwrap();
    std::fs::write(
        data.path().join("mcp.json"),
        r#"{"servers":[{"name":"docs","command":"local","env":"fake-secret-marker"}]}"#,
    )
    .unwrap();
    let manager = McpManager::new(data.path());
    let err = manager.list_servers(&McpScope::Global).unwrap_err();
    assert!(matches!(err, McpError::InvalidConfig { .. }));
    assert!(!err.to_string().contains("fake-secret-marker"));
}

fn invocation<'a>(
    policy: &'a ExecutionPolicy,
    session_id: &'a str,
    cancel: &'a CancellationToken,
) -> ToolContext<'a> {
    ToolContext::new(
        session_id,
        session_id,
        "call",
        Cow::Borrowed(policy),
        cancel,
    )
}

#[tokio::test]
async fn http_access_is_declared_before_ssrf_validation_and_never_bypasses_it() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let mgr = McpManager::new(data.path());
    let ws_scope = McpScope::Workspace(ws.path().to_path_buf());

    let loopback_name = McpServerName::parse("local-ssrf").unwrap();
    mgr.create_server(
        &ws_scope,
        McpServerConfig::new(McpServerConfigInit {
            name: loopback_name.clone(),
            enabled: true,
            transport: McpTransport::Http {
                url: McpUrl::parse("http://127.0.0.1:9/mcp").unwrap(),
                headers: BTreeMap::new(),
            },
            concurrency: Some(2),
            auto_reconnect: false,
        })
        .unwrap(),
    )
    .await
    .unwrap();

    let cancel = CancellationToken::new();
    let policy = ExecutionPolicy::new(ws.path(), SandboxMode::FullAccess, NetworkAccess::Enabled);
    let ctx = invocation(&policy, "s1", &cancel);
    for intent in [
        ConnectIntent::ExplicitConnect,
        ConnectIntent::ImplicitCall,
        ConnectIntent::ExplicitReconnect,
    ] {
        let pending = mgr
            .prepare_connection(&loopback_name, &ctx, intent)
            .await
            .unwrap();
        assert!(matches!(pending.access(), Access::Network));
        assert!(matches!(
            pending.connect(&ctx).await,
            Err(McpError::SsrfBlocked { .. })
        ));
    }
    assert!(!mgr.disconnect_server(ws.path(), &loopback_name).await);
}

#[test]
fn manage_mcp_catalog_inlines_up_to_15_and_degrades_above_15() {
    let server = McpServerName::parse("demo").unwrap();
    let make_tools = |count: usize| -> Vec<McpRemoteTool> {
        (0..count)
            .map(|i| McpRemoteTool {
                server: server.clone(),
                name: format!("tool_{i}"),
                description: format!("desc {i}"),
                input_schema_json: "{}".to_owned(),
                read_only_hint: i % 2 == 0,
            })
            .collect()
    };

    let inline = format_tool_catalog(&make_tools(INLINE_TOOL_THRESHOLD));
    assert!(inline.contains("schema: {}"));

    let degraded = format_tool_catalog(&make_tools(INLINE_TOOL_THRESHOLD + 1));
    assert!(degraded.contains("mcp_search"));
    assert!(!degraded.contains("schema: {}"));

    let mgr = Arc::new(McpManager::new(tempdir().unwrap().path()));
    let call_tool = McpCallTool::new(mgr);
    assert!(!call_tool.parallel_safe_for(
        std::path::Path::new("."),
        r#"{"server":"demo","tool":"tool_0"}"#
    ));
}

#[tokio::test]
async fn concurrent_create_server_calls_never_lose_either_configuration() {
    for round in 0..4usize {
        let data = tempdir().unwrap();
        let mgr = McpManager::new(data.path());
        let first = McpServerConfig::new(McpServerConfigInit {
            name: McpServerName::parse(&format!("alpha-{round}")).unwrap(),
            enabled: true,
            transport: McpTransport::Http {
                url: McpUrl::parse("https://example.com/alpha").unwrap(),
                headers: BTreeMap::new(),
            },
            concurrency: Some(1),
            auto_reconnect: true,
        })
        .unwrap();
        let second = McpServerConfig::new(McpServerConfigInit {
            name: McpServerName::parse(&format!("beta-{round}")).unwrap(),
            enabled: true,
            transport: McpTransport::Http {
                url: McpUrl::parse("https://example.com/beta").unwrap(),
                headers: BTreeMap::new(),
            },
            concurrency: Some(1),
            auto_reconnect: true,
        })
        .unwrap();

        let (r1, r2) = tokio::join!(
            mgr.create_server(&McpScope::Global, first),
            mgr.create_server(&McpScope::Global, second),
        );
        r1.unwrap();
        r2.unwrap();

        let names: Vec<String> = mgr
            .list_servers(&McpScope::Global)
            .unwrap()
            .into_iter()
            .map(|e| e.config.name().as_str().to_owned())
            .collect();
        assert_eq!(names.len(), 2);
        assert!(names.contains(&format!("alpha-{round}")));
        assert!(names.contains(&format!("beta-{round}")));
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ResponderSpec {
    exit_after_first_call: bool,
    counter_file: String,
    #[serde(default)]
    spawn_lingering_descendant_on_exit: bool,
    #[serde(default)]
    gate_role_initialize: Option<String>,
}

fn run_stdio_test_responder(role: &str) {
    use std::{
        fs::OpenOptions,
        io::{BufRead, Write},
    };

    let Ok(raw_cfg) = std::fs::read_to_string(".mcp_test_responder.json") else {
        return;
    };
    let spec: ResponderSpec = serde_json::from_str(&raw_cfg).unwrap();
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&spec.counter_file)
        .unwrap();
    writeln!(f, "{role}").unwrap();
    let instance_num = std::fs::read_to_string(&spec.counter_file)
        .unwrap()
        .lines()
        .filter(|l| *l == role)
        .count();

    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();
    for line_res in stdin.lock().lines() {
        let Ok(line) = line_res else { break };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(line.trim()) else {
            continue;
        };
        let Some(id) = val.get("id").and_then(serde_json::Value::as_u64) else {
            continue;
        };
        let method = val
            .get("method")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let resp = match method {
            "initialize" => {
                if spec.gate_role_initialize.as_deref() == Some(role) {
                    std::fs::write("mcp_role_init_entered.txt", role).unwrap();
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                    while !std::path::Path::new("mcp_role_init_release.txt").exists() {
                        if std::time::Instant::now() >= deadline {
                            break;
                        }
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                }
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": "2024-11-05",
                        "capabilities": {},
                        "serverInfo": { "name": role, "version": "1.0" }
                    }
                })
            }
            "tools/list" => serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": [{
                        "name": "ping",
                        "description": "echo instance",
                        "inputSchema": { "type": "object" },
                        "annotations": { "readOnlyHint": true }
                    }]
                }
            }),
            "tools/call" => serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [{ "type": "text", "text": format!("{role}-{instance_num}") }]
                }
            }),
            _ => continue,
        };
        writeln!(stdout, "{resp}").unwrap();
        stdout.flush().unwrap();
        if method == "tools/call" && spec.exit_after_first_call {
            if spec.spawn_lingering_descendant_on_exit {
                spawn_inherited_stdio_descendant_before_exit();
            }
            break;
        }
    }
}

fn spawn_inherited_stdio_descendant_before_exit() {
    use std::process::{Command, Stdio};

    #[cfg(windows)]
    let child = Command::new("cmd.exe")
        .args(["/C", "mcp_descendant.cmd"])
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    #[cfg(not(windows))]
    let child = Command::new("sh")
        .args(["./mcp_descendant.sh"])
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    std::mem::forget(child);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while !std::path::Path::new("mcp_descendant_started.txt").exists() {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    std::fs::write("mcp_leader_exited.txt", "exited").unwrap();
}

#[test]
fn stdio_mcp_global_responder() {
    run_stdio_test_responder("global");
}

#[test]
fn stdio_mcp_project_responder() {
    run_stdio_test_responder("project");
}

fn write_responder_spec(
    ws: &std::path::Path,
    exit_after_first_call: bool,
    counter_file: &std::path::Path,
) {
    let spec = ResponderSpec {
        exit_after_first_call,
        counter_file: counter_file.to_string_lossy().into_owned(),
        spawn_lingering_descendant_on_exit: false,
        gate_role_initialize: None,
    };
    std::fs::write(
        ws.join(".mcp_test_responder.json"),
        serde_json::to_vec(&spec).unwrap(),
    )
    .unwrap();
}

fn make_stdio_test_server_cfg(
    name: &str,
    entrypoint_test_fn: &str,
    auto_reconnect: bool,
) -> McpServerConfig {
    McpServerConfig::new(McpServerConfigInit {
        name: McpServerName::parse(name).unwrap(),
        enabled: true,
        transport: McpTransport::Stdio {
            command: std::env::current_exe()
                .unwrap()
                .to_string_lossy()
                .into_owned(),
            args: vec![
                "--exact".to_owned(),
                format!("tests::{entrypoint_test_fn}"),
                "--nocapture".to_owned(),
            ],
            env: BTreeMap::new(),
        },
        concurrency: Some(2),
        auto_reconnect,
    })
    .unwrap()
}

async fn call_ping_once(
    mgr: &McpManager,
    ws: &std::path::Path,
    server: &McpServerName,
) -> Result<String, McpError> {
    let grant = ExecutionPolicy::new(ws, SandboxMode::FullAccess, NetworkAccess::Enabled);
    let cancel = CancellationToken::new();
    let ctx = invocation(&grant, "s-mcp", &cancel);
    let live = mgr
        .prepare_connection(server, &ctx, ConnectIntent::ImplicitCall)
        .await?
        .connect(&ctx)
        .await?;
    live.invoke_tool(server, "ping", serde_json::json!({}), ctx.cancel())
        .await
}

#[tokio::test]
async fn stdio_reuse_requires_same_session_and_policy_and_preserves_dispatched_calls() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    write_responder_spec(ws.path(), false, &ws.path().join("runs"));
    let mgr = McpManager::new(data.path());
    let srv = McpServerName::parse("bound").unwrap();
    mgr.create_server(
        &McpScope::Workspace(ws.path().to_owned()),
        make_stdio_test_server_cfg("bound", "stdio_mcp_project_responder", true),
    )
    .await
    .unwrap();
    let cancel = CancellationToken::new();
    let full = ExecutionPolicy::new(ws.path(), SandboxMode::FullAccess, NetworkAccess::Enabled);
    let first = invocation(&full, "s-mcp", &cancel);
    let pending = mgr
        .prepare_connection(&srv, &first, ConnectIntent::ImplicitCall)
        .await
        .unwrap()
        .connect(&first)
        .await
        .unwrap();
    assert_eq!(
        call_ping_once(&mgr, ws.path(), &srv).await.unwrap(),
        "project-1"
    );
    let second = invocation(&full, "other", &cancel);
    let next = mgr
        .prepare_connection(&srv, &second, ConnectIntent::ImplicitCall)
        .await
        .unwrap()
        .connect(&second)
        .await
        .unwrap();
    assert_eq!(
        next.invoke_tool(&srv, "ping", serde_json::json!({}), second.cancel())
            .await
            .unwrap(),
        "project-2"
    );
    assert_eq!(
        pending
            .invoke_tool(&srv, "ping", serde_json::json!({}), first.cancel())
            .await
            .unwrap(),
        "project-1"
    );
    // 测试服务启动时写入实例计数。只读时无法启动写计数的新服务，也不得复用原进程。
    let restricted =
        ExecutionPolicy::new(ws.path(), SandboxMode::ReadOnly, NetworkAccess::Disabled);
    let read = invocation(&restricted, "other", &cancel);
    assert!(
        mgr.prepare_connection(&srv, &read, ConnectIntent::ImplicitCall)
            .await
            .unwrap()
            .connect(&read)
            .await
            .is_err()
    );
    assert_eq!(
        call_ping_once(&mgr, ws.path(), &srv).await.unwrap(),
        "project-3"
    );
    let awaiting_approval = mgr
        .prepare_connection(&srv, &first, ConnectIntent::ImplicitCall)
        .await
        .unwrap()
        .connect(&first)
        .await
        .unwrap();
    let _replacement = mgr
        .prepare_connection(&srv, &second, ConnectIntent::ImplicitCall)
        .await
        .unwrap()
        .connect(&second)
        .await
        .unwrap();
    mgr.set_server_enabled(&McpScope::Workspace(ws.path().to_owned()), &srv, false)
        .await
        .unwrap();
    assert!(matches!(
        awaiting_approval
            .invoke_tool(&srv, "ping", serde_json::json!({}), first.cancel())
            .await,
        Err(McpError::Cancelled)
    ));
    mgr.shutdown_all().await;
}

async fn wait_until_server_idle(mgr: &McpManager, scope: &McpScope) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let entries = mgr.list_servers(scope).unwrap();
        if entries
            .first()
            .is_some_and(|e| e.connection == McpConnectionState::Idle)
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "stdio MCP child did not transition to closed/Idle in time"
        );
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }
}

#[tokio::test]
async fn stdio_auto_reconnect_false_stays_disconnected_across_repeats_and_queries_until_explicit_reconnect()
 {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let counter = data.path().join("spawns.log");
    let mgr = McpManager::new(data.path());
    let ws_scope = McpScope::Workspace(ws.path().to_path_buf());
    let srv = McpServerName::parse("oneshot").unwrap();

    write_responder_spec(ws.path(), true, &counter);
    mgr.create_server(
        &ws_scope,
        make_stdio_test_server_cfg("oneshot", "stdio_mcp_project_responder", false),
    )
    .await
    .unwrap();

    // 首次连接并调用一次后子进程正常退出
    assert_eq!(
        call_ping_once(&mgr, ws.path(), &srv).await.unwrap(),
        "project-1"
    );
    wait_until_server_idle(&mgr, &ws_scope).await;

    // 只读查询（list_servers / list_connected_tools）及连续普通调用均严禁驱逐断连标记触发隐式重启
    assert_eq!(mgr.list_connected_tools(ws.path()).len(), 0);
    assert!(matches!(
        call_ping_once(&mgr, ws.path(), &srv).await,
        Err(McpError::Transport { .. })
    ));
    assert_eq!(
        mgr.list_servers(&ws_scope).unwrap()[0].connection,
        McpConnectionState::Idle
    );
    assert_eq!(mgr.list_connected_tools(ws.path()).len(), 0);
    assert!(matches!(
        call_ping_once(&mgr, ws.path(), &srv).await,
        Err(McpError::Transport { .. })
    ));
    assert_eq!(
        std::fs::read_to_string(&counter).unwrap().lines().count(),
        1
    );

    // 对已断连槽调用 disconnect 不得清除断连标记：后续隐式调用依旧必须拒绝自动重启
    assert!(!mgr.disconnect_server(ws.path(), &srv).await);
    assert!(matches!(
        call_ping_once(&mgr, ws.path(), &srv).await,
        Err(McpError::Transport { .. })
    ));

    // 显式 connect 允许从断连标记恢复拉起实例 2；随后显式 disconnect 存活连接也保留断连标记，直至显式 reconnect 拉起实例 3
    write_responder_spec(ws.path(), false, &counter);
    let grant = ExecutionPolicy::new(ws.path(), SandboxMode::FullAccess, NetworkAccess::Enabled);
    let cancel = CancellationToken::new();
    let ctx = invocation(&grant, "s-mcp", &cancel);
    mgr.prepare_connection(&srv, &ctx, ConnectIntent::ExplicitConnect)
        .await
        .unwrap()
        .connect(&ctx)
        .await
        .unwrap();
    assert_eq!(
        call_ping_once(&mgr, ws.path(), &srv).await.unwrap(),
        "project-2"
    );
    assert!(mgr.disconnect_server(ws.path(), &srv).await);
    assert!(matches!(
        call_ping_once(&mgr, ws.path(), &srv).await,
        Err(McpError::Transport { .. })
    ));

    write_responder_spec(ws.path(), true, &counter);
    mgr.prepare_connection(&srv, &ctx, ConnectIntent::ExplicitReconnect)
        .await
        .unwrap()
        .connect(&ctx)
        .await
        .unwrap();
    assert_eq!(
        call_ping_once(&mgr, ws.path(), &srv).await.unwrap(),
        "project-3"
    );
    wait_until_server_idle(&mgr, &ws_scope).await;
    verify_auto_reconnect_true_upgrade(&mgr, &ws_scope, ws.path(), &srv).await;
    mgr.shutdown_all().await;
}

async fn verify_auto_reconnect_true_upgrade(
    mgr: &McpManager,
    ws_scope: &McpScope,
    ws: &std::path::Path,
    srv: &McpServerName,
) {
    mgr.update_server(
        ws_scope,
        srv,
        make_stdio_test_server_cfg("oneshot", "stdio_mcp_project_responder", true),
    )
    .await
    .unwrap();
    assert_eq!(call_ping_once(mgr, ws, srv).await.unwrap(), "project-4");
    wait_until_server_idle(mgr, ws_scope).await;
    assert_eq!(call_ping_once(mgr, ws, srv).await.unwrap(), "project-5");
}

#[tokio::test]
async fn disabling_global_server_disconnects_inherited_workspace_but_preserves_project_override_connection()
 {
    let data = tempdir().unwrap();
    let ws_inherited = tempdir().unwrap();
    let ws_project = tempdir().unwrap();
    let counter = data.path().join("roles.log");
    write_responder_spec(ws_inherited.path(), false, &counter);
    write_responder_spec(ws_project.path(), false, &counter);
    let mgr = McpManager::new(data.path());
    let srv = McpServerName::parse("shared").unwrap();

    mgr.create_server(
        &McpScope::Global,
        make_stdio_test_server_cfg("shared", "stdio_mcp_global_responder", true),
    )
    .await
    .unwrap();
    let proj_scope = McpScope::Workspace(ws_project.path().to_path_buf());
    mgr.create_server(
        &proj_scope,
        make_stdio_test_server_cfg("shared", "stdio_mcp_project_responder", true),
    )
    .await
    .unwrap();

    assert_eq!(
        call_ping_once(&mgr, ws_inherited.path(), &srv)
            .await
            .unwrap(),
        "global-1"
    );
    assert_eq!(
        call_ping_once(&mgr, ws_project.path(), &srv).await.unwrap(),
        "project-1"
    );

    // 禁用全局同名项：继承全局的工作区立即断连禁用，而项目级覆盖工作区保持原 instance-1 不断连、不重启
    mgr.set_server_enabled(&McpScope::Global, &srv, false)
        .await
        .unwrap();
    let inh_entry = &mgr
        .list_servers(&McpScope::Workspace(ws_inherited.path().to_path_buf()))
        .unwrap()[0];
    assert_eq!(inh_entry.connection, McpConnectionState::Disabled);

    let prj_entry = &mgr.list_servers(&proj_scope).unwrap()[0];
    assert_eq!(prj_entry.source, McpSource::Project);
    assert_eq!(
        prj_entry.connection,
        McpConnectionState::Connected { tool_count: 1 }
    );
    assert_eq!(
        call_ping_once(&mgr, ws_project.path(), &srv).await.unwrap(),
        "project-1"
    );
    mgr.shutdown_all().await;
}

fn prepare_mcp_lingering_descendant_workspace(
    ws: &std::path::Path,
    counter_file: &std::path::Path,
) {
    #[cfg(windows)]
    std::fs::write(
        ws.join("mcp_descendant.cmd"),
        "@echo off\r\necho started>mcp_descendant_started.txt\r\nping -n 3 127.0.0.1 >NUL\r\necho survived>mcp_descendant_survived.txt\r\n",
    )
    .unwrap();
    #[cfg(not(windows))]
    std::fs::write(
        ws.join("mcp_descendant.sh"),
        "echo started > mcp_descendant_started.txt\nsleep 2 >/dev/null\necho survived > mcp_descendant_survived.txt\n",
    )
    .unwrap();

    let spec = ResponderSpec {
        exit_after_first_call: true,
        counter_file: counter_file.to_string_lossy().into_owned(),
        spawn_lingering_descendant_on_exit: true,
        gate_role_initialize: None,
    };
    std::fs::write(
        ws.join(".mcp_test_responder.json"),
        serde_json::to_vec(&spec).unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn disconnect_server_kills_lingering_descendant_holding_stdio_pipes_after_leader_exits() {
    let srv = McpServerName::parse("lingering").unwrap();

    // 对照基线：不断连时，父进程退出后持管道的后代会在宽限期内正常落盘晚标记并使连接收敛到 Idle
    let data_base = tempdir().unwrap();
    let ws_base = tempdir().unwrap();
    prepare_mcp_lingering_descendant_workspace(ws_base.path(), &data_base.path().join("base.log"));
    let mgr_base = McpManager::new(data_base.path());
    let base_scope = McpScope::Workspace(ws_base.path().to_path_buf());
    mgr_base
        .create_server(
            &base_scope,
            make_stdio_test_server_cfg("lingering", "stdio_mcp_project_responder", true),
        )
        .await
        .unwrap();
    assert_eq!(
        call_ping_once(&mgr_base, ws_base.path(), &srv)
            .await
            .unwrap(),
        "project-1"
    );
    wait_until_server_idle(&mgr_base, &base_scope).await;
    assert!(ws_base.path().join("mcp_leader_exited.txt").exists());
    assert!(ws_base.path().join("mcp_descendant_started.txt").exists());
    assert!(ws_base.path().join("mcp_descendant_survived.txt").exists());
    mgr_base.shutdown_all().await;

    // 断连验证：同一夹具在父已退出而后代仍持 stdout/stderr 期间调用 disconnect_server，必须杀掉后代并汇合读线程
    let data_kill = tempdir().unwrap();
    let ws_kill = tempdir().unwrap();
    prepare_mcp_lingering_descendant_workspace(ws_kill.path(), &data_kill.path().join("kill.log"));
    let mgr_kill = McpManager::new(data_kill.path());
    let kill_scope = McpScope::Workspace(ws_kill.path().to_path_buf());
    mgr_kill
        .create_server(
            &kill_scope,
            make_stdio_test_server_cfg("lingering", "stdio_mcp_project_responder", true),
        )
        .await
        .unwrap();
    assert_eq!(
        call_ping_once(&mgr_kill, ws_kill.path(), &srv)
            .await
            .unwrap(),
        "project-1"
    );
    let leader_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while !ws_kill.path().join("mcp_leader_exited.txt").exists() {
        assert!(tokio::time::Instant::now() < leader_deadline);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(ws_kill.path().join("mcp_descendant_started.txt").exists());

    assert!(mgr_kill.disconnect_server(ws_kill.path(), &srv).await);
    tokio::time::sleep(std::time::Duration::from_millis(2_300)).await;
    assert!(
        !ws_kill.path().join("mcp_descendant_survived.txt").exists(),
        "disconnect_server must kill lingering stdio descendant even after leader process exited"
    );
    mgr_kill.shutdown_all().await;
}

#[test]
fn dropped_update_or_disable_future_commits_pool_eviction_with_disk_write() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let data = tempdir().unwrap();
        let ws = tempdir().unwrap();
        let counter = data.path().join("dropped_mutate.log");
        write_responder_spec(ws.path(), false, &counter);

        let mgr = McpManager::new(data.path());
        let ws_scope = McpScope::Workspace(ws.path().to_path_buf());
        let srv = McpServerName::parse("dynamic").unwrap();

        mgr.create_server(
            &ws_scope,
            make_stdio_test_server_cfg("dynamic", "stdio_mcp_global_responder", true),
        )
        .await
        .unwrap();
        assert_eq!(
            call_ping_once(&mgr, ws.path(), &srv)
                .await
                .unwrap(),
            "global-1"
        );
        assert_eq!(mgr.list_connected_tools(ws.path()).len(), 1);

        let (lock1_tx, lock1_rx) = tokio::sync::oneshot::channel();
        let (rel1_tx, rel1_rx) = tokio::sync::oneshot::channel();
        let blocker1 = tokio::task::spawn_blocking(move || {
            lock1_tx.send(()).unwrap();
            rel1_rx.blocking_recv().unwrap();
        });
        lock1_rx.await.unwrap();

        let mut dropped_update = Box::pin(mgr.update_server(
            &ws_scope,
            &srv,
            make_stdio_test_server_cfg("dynamic", "stdio_mcp_project_responder", true),
        ));
        tokio::select! {
            biased;
            _ = &mut dropped_update => panic!("update_server must stay pending while blocking thread is held"),
            () = tokio::task::yield_now() => {}
        }
        drop(dropped_update);
        let barrier1 = tokio::task::spawn_blocking(|| {});
        rel1_tx.send(()).unwrap();
        blocker1.await.unwrap();
        barrier1.await.unwrap();

        assert_eq!(mgr.list_connected_tools(ws.path()).len(), 0);
        assert_eq!(
            call_ping_once(&mgr, ws.path(), &srv)
                .await
                .unwrap(),
            "project-1"
        );

        let (lock2_tx, lock2_rx) = tokio::sync::oneshot::channel();
        let (rel2_tx, rel2_rx) = tokio::sync::oneshot::channel();
        let blocker2 = tokio::task::spawn_blocking(move || {
            lock2_tx.send(()).unwrap();
            rel2_rx.blocking_recv().unwrap();
        });
        lock2_rx.await.unwrap();

        let mut dropped_disable = Box::pin(mgr.set_server_enabled(&ws_scope, &srv, false));
        tokio::select! {
            biased;
            _ = &mut dropped_disable => panic!("set_server_enabled must stay pending while blocking thread is held"),
            () = tokio::task::yield_now() => {}
        }
        drop(dropped_disable);
        let barrier2 = tokio::task::spawn_blocking(|| {});
        rel2_tx.send(()).unwrap();
        blocker2.await.unwrap();
        barrier2.await.unwrap();

        assert_eq!(
            mgr.list_servers(&ws_scope).unwrap()[0].connection,
            McpConnectionState::Disabled
        );
        assert_eq!(mgr.list_connected_tools(ws.path()).len(), 0);
        mgr.shutdown_all().await;
    });
}

#[tokio::test]
async fn manual_disk_config_edit_while_older_connect_inflight_never_replaces_newer_slot() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let counter = data.path().join("manual_edit.log");
    let gated_spec = ResponderSpec {
        exit_after_first_call: false,
        counter_file: counter.to_string_lossy().into_owned(),
        spawn_lingering_descendant_on_exit: false,
        gate_role_initialize: Some("global".to_owned()),
    };
    std::fs::write(
        ws.path().join(".mcp_test_responder.json"),
        serde_json::to_vec(&gated_spec).unwrap(),
    )
    .unwrap();

    let mgr = McpManager::new(data.path());
    let ws_scope = McpScope::Workspace(ws.path().to_path_buf());
    let srv = McpServerName::parse("dynamic").unwrap();

    mgr.create_server(
        &ws_scope,
        make_stdio_test_server_cfg("dynamic", "stdio_mcp_global_responder", true),
    )
    .await
    .unwrap();

    let mgr_old = mgr.clone();
    let ws_old = ws.path().to_path_buf();
    let srv_old = srv.clone();
    let old_call = tokio::spawn(async move { call_ping_once(&mgr_old, &ws_old, &srv_old).await });

    let enter_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    while !ws.path().join("mcp_role_init_entered.txt").exists() {
        assert!(tokio::time::Instant::now() < enter_deadline);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    // 旧请求已读配置 A 并在途握手时手工改磁盘为配置 B：新请求先连接 B 成功后，恢复旧请求绝不能把槽位换回 A
    let raw_path = ws.path().join(".pagent").join("mcp.json");
    let edited = std::fs::read_to_string(&raw_path)
        .unwrap()
        .replace("stdio_mcp_global_responder", "stdio_mcp_project_responder");
    std::fs::write(&raw_path, edited).unwrap();

    assert_eq!(
        call_ping_once(&mgr, ws.path(), &srv).await.unwrap(),
        "project-1"
    );
    std::fs::write(ws.path().join("mcp_role_init_release.txt"), "go").unwrap();
    assert!(matches!(old_call.await.unwrap(), Err(McpError::Cancelled)));

    assert_eq!(
        call_ping_once(&mgr, ws.path(), &srv).await.unwrap(),
        "project-1"
    );
    assert_eq!(
        std::fs::read_to_string(&counter).unwrap(),
        "global\nproject\n"
    );
    mgr.shutdown_all().await;
}
