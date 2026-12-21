use std::{fs, net::Ipv4Addr, path::Path, time::Duration};

use axum::{
    body::{Body, to_bytes},
    http::{HeaderMap, Method, Request, StatusCode, header},
    response::IntoResponse,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use pagent::{
    AssembledRuntime, assemble_runtime,
    checkpoints::{CheckpointError, RestoreError},
    load_app_config,
    sessions::{
        AgentError, CreateSessionInput, Frame, PermissionMode, SessionLocator, SubscriberKind,
        TurnId, WorkspacePath,
    },
};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::{io::AsyncWriteExt, net::TcpStream, sync::oneshot, time::timeout};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tower::ServiceExt;

use crate::{
    error::ApiError,
    lease::format_unix_secs_utc,
    middleware::RequestId,
    routes::{arm_create_session_worker_pause, build_router},
    server::{ServerError, arm_entered_drain_wait_notice, bind_loopback},
};

fn build_test_runtime(data_dir: &Path) -> AssembledRuntime {
    let cfg = load_app_config(Some(data_dir)).unwrap();
    assemble_runtime(&cfg).unwrap()
}

async fn send_oneshot(
    deps: &AssembledRuntime,
    shutdown: CancellationToken,
    req: Request<Body>,
) -> (StatusCode, HeaderMap, Value) {
    let res = build_router(deps.clone(), shutdown, TaskTracker::new())
        .oneshot(req)
        .await
        .unwrap();
    let status = res.status();
    let headers = res.headers().clone();
    let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, headers, body)
}

fn url_encode_simple(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push('%');
            let hi = char::from_digit(u32::from(byte >> 4), 16).unwrap_or('0');
            let lo = char::from_digit(u32::from(byte & 0x0F), 16).unwrap_or('0');
            out.push(hi.to_ascii_uppercase());
            out.push(lo.to_ascii_uppercase());
        }
    }
    out
}

#[test]
fn format_unix_secs_utc_handles_epoch_and_leap_day() {
    assert_eq!(format_unix_secs_utc(0), "1970-01-01T00:00:00Z");
    assert_eq!(format_unix_secs_utc(1_709_210_096), "2024-02-29T12:34:56Z");
}

#[tokio::test]
async fn health_request_id_404_and_405_work_via_router_oneshot() {
    let dir = tempdir().unwrap();
    let deps = build_test_runtime(dir.path());

    let (status, headers, body) = send_oneshot(
        &deps,
        CancellationToken::new(),
        Request::builder()
            .uri("/api/health")
            .header("x-request-id", "req-abc-123")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get("x-request-id").unwrap(), "req-abc-123");
    assert_eq!(body["status"], "ok");

    let (_, bad_headers, _) = send_oneshot(
        &deps,
        CancellationToken::new(),
        Request::builder()
            .uri("/api/health")
            .header("x-request-id", "bad id with spaces")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let generated = bad_headers.get("x-request-id").unwrap().to_str().unwrap();
    assert_ne!(generated, "bad id with spaces");
    assert!(uuid::Uuid::parse_str(generated).is_ok());

    let (nf_status, _, nf_body) = send_oneshot(
        &deps,
        CancellationToken::new(),
        Request::builder()
            .uri("/api/does-not-exist")
            .header("x-request-id", "req-404")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(nf_status, StatusCode::NOT_FOUND);
    assert_eq!(nf_body["error"]["code"], "not_found");
    assert_eq!(nf_body["error"]["requestId"], "req-404");

    let (ma_status, _, ma_body) = send_oneshot(
        &deps,
        CancellationToken::new(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/health")
            .header("x-request-id", "req-405")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(ma_status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(ma_body["error"]["code"], "method_not_allowed");
    deps.hub().shutdown_all().await;
}

#[tokio::test]
async fn cors_allows_preflight_and_exposes_the_request_id() {
    let dir = tempdir().unwrap();
    let deps = build_test_runtime(dir.path());

    let (cors_status, cors_headers, _) = send_oneshot(
        &deps,
        CancellationToken::new(),
        Request::builder()
            .method(Method::OPTIONS)
            .uri("/api/health")
            .header(header::ORIGIN, "http://localhost:5173")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
            .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "x-request-id")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(cors_status, StatusCode::OK);
    assert_eq!(
        cors_headers
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .unwrap(),
        "*"
    );

    let (_, expose_headers, _) = send_oneshot(
        &deps,
        CancellationToken::new(),
        Request::builder()
            .uri("/api/health")
            .header(header::ORIGIN, "http://localhost:5173")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert!(
        expose_headers
            .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
            .unwrap()
            .to_str()
            .unwrap()
            .to_ascii_lowercase()
            .contains("x-request-id")
    );

    deps.hub().shutdown_all().await;
}

#[tokio::test]
async fn settings_list_workspace_skills_via_oneshot() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let skill_dir = ws.path().join(".pagent").join("skills").join("lint");
    fs::create_dir_all(&skill_dir).unwrap();
    fs::write(
        skill_dir.join("SKILL.md"),
        "---\nname: lint\ndescription: Run workspace lints\n---\n# Lint",
    )
    .unwrap();

    let deps = build_test_runtime(data.path());
    let cwd_q = url_encode_simple(ws.path().to_str().unwrap());

    let (status, _, skills_body) = send_oneshot(
        &deps,
        CancellationToken::new(),
        Request::builder()
            .uri(format!("/api/settings/skills?cwd={cwd_q}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(skills_body[0]["name"], "lint");
    deps.hub().shutdown_all().await;
}

#[tokio::test]
async fn mcp_writes_select_workspace_only_by_query() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let deps = build_test_runtime(data.path());
    let router = build_router(deps.clone(), CancellationToken::new(), TaskTracker::new());
    let write = async |method: Method, uri: &str, body: &Value| {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        router.clone().oneshot(request).await.unwrap().status()
    };
    let servers = "/api/settings/mcp";
    let docs = "/api/settings/mcp/docs";
    let enabled = "/api/settings/mcp/docs/enabled";
    let transport = json!({ "type": "http", "url": "https://example.com/mcp" });
    let global = json!({ "name": "docs", "transport": transport });
    assert_eq!(write(Method::POST, servers, &global).await, StatusCode::OK);

    let misplaced = json!({ "name": "other", "transport": transport, "cwd": ws.path() });
    let toggle = json!({ "enabled": false, "cwd": ws.path() });
    let nested = json!({ "name": "other", "transport": {
        "type": "stdio", "command": "docs", "cwd": ws.path()
    } });
    for (method, uri, body) in [
        (Method::POST, servers, &misplaced),
        (Method::PUT, docs, &misplaced),
        (Method::POST, enabled, &toggle),
        (Method::POST, servers, &nested),
    ] {
        assert_eq!(
            write(method, uri, body).await,
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }
    let disable = json!({ "enabled": false });
    for query in ["cwd=%20", "cdw=project"] {
        let uri = format!("{enabled}?{query}");
        assert_eq!(
            write(Method::POST, &uri, &disable).await,
            StatusCode::BAD_REQUEST
        );
    }
    let body = json!({ "cwd": ws.path() });
    assert_eq!(
        write(Method::DELETE, docs, &body).await,
        StatusCode::PAYLOAD_TOO_LARGE
    );

    let cwd = url_encode_simple(ws.path().to_str().unwrap());
    let project_uri = format!("{servers}?cwd={cwd}");
    let project = json!({ "name": "docs", "transport": transport, "enabled": false });
    assert_eq!(
        write(Method::POST, &project_uri, &project).await,
        StatusCode::OK
    );
    for (uri, expected) in [(servers, true), (&project_uri, false)] {
        let request = Request::get(uri).body(Body::empty()).unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let [entry]: [Value; 1] = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(entry["name"], "docs");
        assert_eq!(entry["enabled"], expected);
    }
    deps.hub().shutdown_all().await;
}

#[tokio::test]
async fn automations_crud_via_oneshot() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let deps = build_test_runtime(data.path());

    let (status, _, created_auto) = send_oneshot(
        &deps,
        CancellationToken::new(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/automations")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "name": "nightly",
                    "cron": "0 2 * * *",
                    "cwd": ws.path().to_str().unwrap(),
                    "prompt": "run checks",
                    "permissionMode": "read_only",
                    "enabled": true
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(created_auto["permissionMode"], "read_only");
    let auto_id = created_auto["id"].as_str().unwrap().to_owned();

    let (status, _, _) = send_oneshot(
        &deps,
        CancellationToken::new(),
        Request::builder()
            .method(Method::DELETE)
            .uri(format!("/api/automations/{auto_id}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    deps.hub().shutdown_all().await;
}

#[tokio::test]
async fn audio_route_respects_driver_formats_cancellation_and_disabled_service() {
    let data = tempdir().unwrap();
    let config = data.path().join("config.yaml");
    fs::write(
        &config,
        "transcription:\n  driver: deepseek\n  model: \"\"\n  apiKeyEnv: PAGENT_TEST_UNUSED\n  baseUrl: http://127.0.0.1:1/v1/tools\n",
    )
    .unwrap();
    let deps = build_test_runtime(data.path());
    let request = |audio: &[u8]| {
        Request::builder()
            .method(Method::POST)
            .uri("/api/audio/transcribe")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({ "dataBase64": STANDARD.encode(audio) }).to_string(),
            ))
            .unwrap()
    };
    for audio in [b"plain text not audio".as_slice(), b"ID3"] {
        let (status, _, _) = send_oneshot(&deps, CancellationToken::new(), request(audio)).await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let (cancel_status, _, _) = send_oneshot(&deps, cancelled, request(b"OggS\x00\x02")).await;
    assert_eq!(cancel_status, StatusCode::CONFLICT);
    deps.hub().shutdown_all().await;

    fs::write(
        config,
        "transcription:\n  enabled: false\n  apiKeyEnv: PAGENT_TEST_UNUSED\n  baseUrl: http://127.0.0.1:1/v1\n",
    )
    .unwrap();
    let disabled = build_test_runtime(data.path());
    let (status, _, _) = send_oneshot(&disabled, CancellationToken::new(), request(b"OggS")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    disabled.hub().shutdown_all().await;
}

#[tokio::test]
async fn invalid_interaction_and_mcp_requests_hide_sensitive_values() {
    let dir = tempdir().unwrap();
    let deps = build_test_runtime(dir.path());
    let router = build_router(deps.clone(), CancellationToken::new(), TaskTracker::new());
    let marker = "fake-secret-marker";
    let answer = json!({
        "cwd": dir.path(),
        "answer": {
            "kind": "ask_user_answered",
            "answers": [{"questionId": "q1", "values": marker}]
        }
    });
    let server = json!({
        "name": "docs",
        "transport": { "type": "http", "url": "https://example.com/mcp", "headers": marker }
    });
    for (uri, input) in [
        ("/api/sessions/session-1/interactions/request-1", answer),
        ("/api/settings/mcp", server),
        ("/api/settings/mcp/docs/enabled", json!({"enabled": marker})),
    ] {
        let request = Request::post(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(input.to_string()))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/plain; charset=utf-8"
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert!(!std::str::from_utf8(&body).unwrap().contains(marker));
    }
    deps.hub().shutdown_all().await;
}

#[test]
fn agent_and_restore_errors_map_to_http_status() {
    let req_id = RequestId::parse_or_generate(Some("req-err-1"));
    let forbid = ApiError::from_agent(
        &AgentError::Forbidden {
            reason: "not ancestor".to_owned(),
        },
        req_id.clone(),
    )
    .into_response();
    assert_eq!(forbid.status(), StatusCode::FORBIDDEN);

    for (err, expected) in [
        (
            RestoreError::Prepare(AgentError::Cancelled),
            StatusCode::CONFLICT,
        ),
        (
            RestoreError::Checkpoint(CheckpointError::NotFound(TurnId::FIRST)),
            StatusCode::NOT_FOUND,
        ),
        (
            RestoreError::Commit(AgentError::Cancelled),
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
    ] {
        assert_eq!(
            ApiError::from_restore(&err, req_id.clone())
                .into_response()
                .status(),
            expected
        );
    }

    let cap = ApiError::from_agent(
        &AgentError::SubagentCapacityExceeded {
            parent_path: "lead".to_owned(),
            limit: 4,
        },
        req_id,
    )
    .into_response();
    assert_eq!(cap.status(), StatusCode::CONFLICT);
}

#[test]
fn abort_and_disconnect_hold_lock_until_blocking_worker_finishes_and_keep_sdk_subscription_live() {
    // 限制单异步线程 + 2 条阻塞线程（1 条被在途写 worker 占用，仅剩 1 条按严格 FIFO 串行排空），无需 sleep 即消除负对照竞态
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(2)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let (data, ws) = (tempdir().unwrap(), tempdir().unwrap());
        let retained_sdk = build_test_runtime(data.path());
        let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();

        let sdk_meta = retained_sdk
            .hub()
            .create_session(CreateSessionInput {
                cwd: cwd.clone(),
                title: "SdkOwned".to_owned(),
                model: retained_sdk.default_model().to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            })
            .unwrap();
        let sdk_locator = SessionLocator::root(cwd.clone(), sdk_meta.session_id);
        let mut sdk_sub = retained_sdk
            .hub()
            .subscribe_events(&sdk_locator, SubscriberKind::Interactive)
            .await
            .unwrap();
        assert!(matches!(sdk_sub.recv().await, Some(Frame::Snapshot { .. })));

        let running = bind_loopback(retained_sdk.clone())
            .await
            .unwrap();
        let port = running.port();
        let (_keep_tx, keep_rx) = oneshot::channel::<()>();
        let serve_task = tokio::spawn(running.serve_until(async move { drop(keep_rx.await) }));

        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (drain_wait_tx, drain_wait_rx) = oneshot::channel();
        arm_create_session_worker_pause(entered_tx, release_rx);
        arm_entered_drain_wait_notice(drain_wait_tx);

        let mut conn = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await.unwrap();
        let body = json!({
            "cwd": cwd.as_str(),
            "title": "HttpWorkerWrite",
            "model": retained_sdk.default_model()
        })
        .to_string();
        let raw_req = format!(
            "POST /api/sessions HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        conn.write_all(raw_req.as_bytes()).await.unwrap();
        timeout(Duration::from_secs(5), entered_rx).await.unwrap().unwrap();

        drop(conn);
        serve_task.abort();
        drop(serve_task.await);

        // 先确证监听已关闭且服务侧已进入排空等待，再通过剩余唯一阻塞线程的 FIFO 栅栏冲刷任何未受追踪的早释锁动作
        timeout(Duration::from_secs(5), drain_wait_rx).await.unwrap().unwrap();
        assert!(TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await.is_err());
        tokio::task::yield_now().await;
        tokio::task::spawn_blocking(|| {}).await.unwrap();

        let locked = bind_loopback(retained_sdk.clone())
            .await
            .unwrap_err();
        assert!(matches!(locked, ServerError::DataDirLocked { .. }));

        release_tx.send(()).unwrap();
        let rebound = timeout(Duration::from_secs(5), async {
            loop {
                match bind_loopback(retained_sdk.clone()).await {
                    Ok(srv) => break srv,
                    Err(ServerError::DataDirLocked { .. }) => tokio::task::yield_now().await,
                    Err(other) => panic!("unexpected rebind error: {other}"),
                }
            }
        })
        .await
        .unwrap();
        drop(rebound);

        let listed = retained_sdk.sessions().list(&cwd).unwrap();
        assert_eq!(listed.len(), 2);
        assert!(listed.iter().any(|s| s.title == "HttpWorkerWrite"));

        let next_perms = PermissionMode::Workspace;
        retained_sdk.hub().set_permission_mode(&sdk_locator, next_perms).await.unwrap();
        let pushed = timeout(Duration::from_secs(5), sdk_sub.recv()).await.unwrap();
        assert_eq!(pushed, Some(Frame::PermissionChanged { permission_mode: next_perms }));
        retained_sdk.hub().shutdown_all().await;
    });
}

#[test]
fn disconnected_manual_trigger_drains_reclaim_before_releasing_request() {
    use std::sync::Arc;

    use pagent::automations::{CreateAutomationInput, CronExpr};
    use tokio::sync::Notify;

    let idle = Arc::new(Notify::new());
    let parked = Arc::clone(&idle);
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .on_thread_park(move || parked.notify_one())
        .build()
        .unwrap();
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let deps = build_test_runtime(data.path());
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let task = deps
        .scheduler()
        .create_automation(CreateAutomationInput {
            name: "manual".to_owned(),
            cron: CronExpr::parse("0 9 * * 1").unwrap(),
            cwd: cwd.clone(),
            prompt: "check project".to_owned(),
            model: None,
            permission_mode: PermissionMode::ReadOnly,
            enabled: false,
        })
        .unwrap();
    let tracker = TaskTracker::new();
    let app = build_router(deps.clone(), CancellationToken::new(), tracker.clone());
    let request = Request::post(format!("/api/automations/{}/trigger", task.id))
        .body(Body::empty())
        .unwrap();
    let mut response = Box::pin(app.oneshot(request));

    // 占住唯一阻塞线程，驱动路由直至建会话任务已排队，随后暂停异步调度。
    let (create, hold) = oneshot::channel();
    let before_create = rt.spawn_blocking(move || drop(hold.blocking_recv()));
    rt.block_on(async {
        tokio::select! {
            _ = &mut response => panic!("trigger returned before session creation"),
            () = idle.notified() => {}
        }
    });

    // 让建会话落盘，在调度器恢复执行前断开请求，并继续占住回收所需的阻塞线程。
    let (created, ready) = std::sync::mpsc::channel();
    let (reclaim, hold) = oneshot::channel();
    let before_reclaim = rt.spawn_blocking(move || {
        created.send(()).unwrap();
        drop(hold.blocking_recv());
    });
    create.send(()).unwrap();
    ready.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(deps.sessions().list(&cwd).unwrap().len(), 1);
    drop(response);
    tracker.close();

    rt.block_on(async {
        before_create.await.unwrap();
        idle.notified().await;
        assert!(!tracker.is_empty());
        reclaim.send(()).unwrap();
        before_reclaim.await.unwrap();
        timeout(Duration::from_secs(5), tracker.wait())
            .await
            .unwrap();
    });
    assert_eq!(deps.sessions().list(&cwd).unwrap().len(), 0);
    let entry = &deps.scheduler().list_automations()[0];
    assert!(entry.last_run_at_ms.is_none());
    rt.block_on(deps.hub().shutdown_all());
}
