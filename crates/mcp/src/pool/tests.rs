//! 已连接 HTTP 服务的权限变更与断连竞态，使用离线客户端避免外部请求。

use std::{borrow::Cow, sync::Arc};

use sandbox::{ExecutionPolicy, NetworkAccess, SandboxMode};
use tempfile::tempdir;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tool::{CallProgress, Tool, ToolContext};

use super::{ConnectIntent, HttpMcpClient, LiveServer, LiveTransport, McpManager};
use crate::{
    McpConnectionState, McpError, McpScope, McpServerConfig, McpServerConfigInit, McpServerName,
    McpTransport, McpUrl,
    tools::{ManageMcpTool, McpCallTool},
    types::McpRemoteTool,
};

#[tokio::test]
async fn warm_http_network_and_mutation_are_separate_and_invalidated_on_disable() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let manager = Arc::new(McpManager::new(data.path()));
    let scope = McpScope::Workspace(ws.path().to_owned());
    let name = McpServerName::parse("tools").unwrap();
    let url = McpUrl::parse("https://example.invalid/private-path?key=secret").unwrap();
    let config = McpServerConfig::new(McpServerConfigInit {
        name: name.clone(),
        enabled: true,
        transport: McpTransport::Http {
            url: url.clone(),
            headers: std::collections::BTreeMap::new(),
        },
        concurrency: None,
        auto_reconnect: true,
    })
    .unwrap();
    let debug = format!("{config:?}");
    assert!(!debug.contains("private-path") && !debug.contains("secret"));
    manager.create_server(&scope, config).await.unwrap();
    let policy = ExecutionPolicy::new(ws.path(), SandboxMode::ReadOnly, NetworkAccess::Disabled);
    let cancel = CancellationToken::new();
    let ctx = ToolContext::new("a", "a", "b", Cow::Borrowed(&policy), &cancel);
    let slot = manager
        .resolve_and_acquire_slot(&name, &ctx, ConnectIntent::ExplicitConnect)
        .await
        .unwrap();
    let client = HttpMcpClient::new(name.clone(), url, std::collections::BTreeMap::new()).unwrap();
    let live = Arc::new(LiveServer {
        transport: LiveTransport::Http(Arc::new(client)),
        tools: [("write", false), ("read", true)]
            .into_iter()
            .map(|(tool, read_only_hint)| McpRemoteTool {
                server: name.clone(),
                name: tool.to_owned(),
                description: String::new(),
                input_schema_json: "{}".to_owned(),
                read_only_hint,
            })
            .collect(),
        semaphore: Semaphore::new(1),
        slot_cancel: slot.slot_cancel.child_token(),
    });
    assert!(slot.cell.set(live).is_ok());

    let manage = ManageMcpTool::new(Arc::clone(&manager));
    let reconnect = manage
        .prepare(r#"{"action":"reconnect","server":"tools"}"#, &ctx)
        .await
        .unwrap();
    assert!(reconnect.facts(manage.spec()).network);
    drop(reconnect);
    assert!(matches!(
        manager.list_servers(&scope).unwrap()[0].connection,
        McpConnectionState::Connected { .. }
    ));

    let tool = McpCallTool::new(Arc::clone(&manager));
    let args = r#"{"server":"tools","tool":"write"}"#;
    let waiting = manager
        .prepare_connection(&name, &ctx, ConnectIntent::ImplicitCall)
        .await
        .unwrap();
    for (arguments, mutates) in [(r#"{"server":"tools","tool":"read"}"#, false), (args, true)] {
        let call = tool.prepare(arguments, &ctx).await.unwrap();
        let facts = call.facts(tool.spec());
        assert!(facts.network && !facts.mutates);
        let CallProgress::Next(next) = call.execute(ctx.clone()).await else {
            panic!("missing remote operation");
        };
        let facts = next.facts(tool.spec());
        assert_eq!(facts.mutates, mutates);
        assert!(!facts.network);
        if mutates {
            manager
                .set_server_enabled(&scope, &name, false)
                .await
                .unwrap();
            let CallProgress::Complete(result) = next.execute(ctx.clone()).await else {
                panic!("unexpected third stage");
            };
            assert!(result.is_error);
        }
    }
    assert!(matches!(
        waiting.connect(&ctx).await,
        Err(McpError::Cancelled)
    ));
}

#[tokio::test]
async fn pending_explicit_reconnect_does_not_reopen_implicit_access() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let manager = McpManager::new(data.path());
    let scope = McpScope::Workspace(ws.path().to_owned());
    let name = McpServerName::parse("manual").unwrap();
    let cfg = McpServerConfig::new(McpServerConfigInit {
        name: name.clone(),
        enabled: true,
        transport: McpTransport::Http {
            url: McpUrl::parse("http://127.0.0.1:9/mcp").unwrap(),
            headers: std::collections::BTreeMap::new(),
        },
        concurrency: None,
        auto_reconnect: false,
    })
    .unwrap();
    manager.create_server(&scope, cfg).await.unwrap();
    let policy = ExecutionPolicy::new(
        ws.path(),
        SandboxMode::WorkspaceWrite,
        NetworkAccess::Disabled,
    );
    let cancel = CancellationToken::new();
    let ctx = ToolContext::new("a", "a", "b", Cow::Borrowed(&policy), &cancel);
    manager
        .prepare_connection(&name, &ctx, ConnectIntent::ExplicitConnect)
        .await
        .unwrap();
    manager.disconnect_server(ws.path(), &name).await;
    let _pending = manager
        .prepare_connection(&name, &ctx, ConnectIntent::ExplicitReconnect)
        .await
        .unwrap();
    assert!(matches!(
        manager
            .prepare_connection(&name, &ctx, ConnectIntent::ImplicitCall)
            .await,
        Err(McpError::Transport { .. })
    ));
}
