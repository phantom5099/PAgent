//! `pagent-app-server` 跨套接字/守护进程黑盒契约测试（仅覆盖必须走真实监听、SSE 流、守护锁与子进程握手的边界）。

use std::{fs, future::Future, net::Ipv4Addr, pin::Pin, process::Stdio, sync::Arc, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use pagent::{assemble_runtime, load_app_config};
use pagent_app_server::{ServerError, bind_loopback};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader as TokioBufReader},
    net::TcpStream,
    process::Command,
    sync::oneshot,
    time::timeout,
};

#[tokio::test]
async fn live_tcp_sse_streams_snapshot_permission_updates_and_closes_on_turn_end() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let cfg = load_app_config(Some(data.path())).unwrap();
    let runtime = assemble_runtime(&cfg).unwrap();

    let cwd = ws.path().to_str().unwrap();
    let running = bind_loopback(runtime).await.unwrap();
    let port = running.port();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve_join = tokio::spawn(running.serve_until(async move {
        drop(shutdown_rx.await);
    }));

    let model = offline_model_id(port).await.unwrap();
    let created = exchange_json(
        port,
        "POST /api/sessions",
        &json!({"cwd":cwd,"model":model}).to_string(),
        200,
    )
    .await
    .unwrap();
    assert_eq!(created["model"], model);
    assert_eq!(created["permissionMode"], "workspace");
    let id = created["sessionId"].as_str().unwrap();
    let cwd_q = encode_cwd(cwd);
    let mut reader = events(port, id, &cwd_q).await.unwrap();
    let snapshot = next_event(&mut reader).await.unwrap();
    assert_eq!(snapshot["type"], "snapshot");
    assert_eq!(snapshot["permissionMode"], "workspace");

    let changed = exchange_json(
        port,
        &format!("PUT /api/sessions/{id}/permissions"),
        &json!({"cwd":cwd,"permissionMode":"read_only"}).to_string(),
        200,
    )
    .await
    .unwrap();
    assert_eq!(changed["permissionMode"], "read_only");
    let event = next_event(&mut reader).await.unwrap();
    assert_eq!(event["type"], "permission_changed");
    assert_eq!(event["permissionMode"], "read_only");
    drop(reader);
    let snapshot = next_event(&mut events(port, id, &cwd_q).await.unwrap())
        .await
        .unwrap();
    assert_eq!(snapshot["type"], "snapshot");
    assert_eq!(snapshot["permissionMode"], "read_only");

    // POST /messages SSE 在目标回合 End 帧发出后自动收束连接，并将本轮用户消息写入转录
    let msg_body = json!({
        "cwd": cwd,
        "input": [{ "type": "text", "text": "ping" }],
        "delivery": { "kind": "auto" }
    })
    .to_string();
    let sse_raw = exchange(
        port,
        &format!("POST /api/sessions/{id}/messages"),
        &msg_body,
    )
    .await
    .unwrap();
    assert!(sse_raw.starts_with("HTTP/1.1 200"));
    assert!(sse_raw.contains("\"type\":\"start\""));
    assert!(sse_raw.contains("\"turnId\":1"));
    assert!(sse_raw.contains("\"type\":\"end\""));

    let history = exchange_json(
        port,
        &format!("GET /api/sessions/{id}/history?cwd={cwd_q}"),
        "",
        200,
    )
    .await
    .unwrap();
    assert_eq!(history.as_array().unwrap().len(), 1);
    assert_eq!(history[0]["turnId"], 1);
    assert_eq!(history[0]["items"][0]["type"], "user_message");
    assert_eq!(history[0]["items"][0]["parts"][0]["text"], "ping");

    shutdown_tx.send(()).unwrap();
    serve_join.await.unwrap().unwrap();
}

#[tokio::test]
async fn scheduled_and_steered_messages_have_distinct_acknowledgements_and_outcomes()
-> Result<(), Box<dyn std::error::Error>> {
    let data = tempdir()?;
    let ws = tempdir()?;
    // 在会话开场脚本中暂停，让三次请求确定地处于同一个回合。
    pause_session_start(data.path(), ws.path())?;
    let runtime = assemble_runtime(&load_app_config(Some(data.path()))?)?;
    let running = bind_loopback(runtime.clone()).await?;
    let port = running.port();
    let (stop, signal) = oneshot::channel();
    let server = tokio::spawn(running.serve_until(async move {
        drop(signal.await);
    }));
    let cwd = ws.path().to_str().unwrap();
    let model = offline_model_id(port).await?;
    let created = exchange_json(
        port,
        "POST /api/sessions",
        &json!({
            "cwd": cwd, "model": model, "permissionMode": "full_access",
        })
        .to_string(),
        200,
    )
    .await?;
    let id = created["sessionId"].as_str().unwrap();
    let route = format!("POST /api/sessions/{id}/messages");
    let request = |delivery: Value| {
        json!({
            "cwd": cwd, "input": [{"type":"text","text":"message"}], "delivery":delivery,
        })
    };
    let auto = request(json!({"kind":"auto", "detach":true}));
    let steer = request(json!({"kind":"steer", "expectedTurnId":1}));
    let follow = request(json!({"kind":"followUp"}));
    assert_invalid_delivery_rejected(port, &route, cwd, &follow["input"]).await?;
    let stale = exchange(port, &route, &steer.to_string()).await?;
    assert!(stale.starts_with("HTTP/1.1 409"), "{stale}");
    let started = exchange_json(port, &route, &auto.to_string(), 202).await?;
    assert_eq!(
        started,
        json!({"status":"started","sessionId":id,"turnId":1})
    );
    let queued = exchange_json(port, &route, &steer.to_string(), 202).await?;
    assert_eq!(queued["status"], "queued");
    assert_eq!(queued["turnId"], 1);
    let cwd_q = encode_cwd(cwd);
    let mut stream = events(port, id, &cwd_q).await?;
    assert_eq!(next_event(&mut stream).await?["scheduledIds"], json!([]));
    let scheduled = exchange_json(port, &route, &follow.to_string(), 202).await?;
    assert_eq!(scheduled["status"], "scheduled");
    assert!(scheduled.get("turnId").is_none());
    assert_ne!(scheduled["inputId"], queued["inputId"]);
    assert_eq!(
        next_event(&mut stream).await?,
        json!({"type":"input_scheduled","id":scheduled["inputId"]})
    );
    drop(stream);
    let mut stream = events(port, id, &cwd_q).await?;
    let snapshot = next_event(&mut stream).await?;
    assert_eq!(snapshot["scheduledIds"], json!([scheduled["inputId"]]));
    fs::write(ws.path().join("release"), "")?;
    // 首轮接收定向输入，随后离线模型报错，未开始的后续任务应被丢弃。
    let mut absorbed = None;
    let mut discarded = Vec::new();
    loop {
        let event = next_event(&mut stream).await?;
        if event["type"] == "user_input" {
            absorbed = Some(event["id"].clone());
        } else if event["type"] == "input_discarded" {
            discarded.extend_from_slice(event["ids"].as_array().unwrap());
        } else if event["type"] == "end" {
            assert_eq!(event["outcome"]["kind"], "error");
            break;
        }
    }
    assert_eq!(absorbed.as_ref(), queued.get("inputId"));
    assert_eq!(discarded, [scheduled["inputId"].clone()]);
    let mut direct = follow;
    direct["inputId"] = json!("new-task");
    let started = exchange_json(port, &route, &direct.to_string(), 202).await?;
    assert_eq!(
        started,
        json!({"status":"started","sessionId":id,"turnId":2})
    );
    assert_eq!(
        next_event(&mut stream).await?,
        json!({"type":"start","turnId":2,"inputId":"new-task"})
    );
    drop(stream);
    stop.send(()).unwrap();
    server.await??;
    runtime.hub().shutdown_all().await;
    Ok(())
}

#[tokio::test]
async fn bind_loopback_excludes_other_servers_and_releases_lock_on_lease_failure() {
    let dir = tempdir().unwrap();
    let cfg = load_app_config(Some(dir.path())).unwrap();

    let running = bind_loopback(assemble_runtime(&cfg).unwrap())
        .await
        .unwrap();
    let info_path = dir.path().join("server.json");
    let info: Value = serde_json::from_str(&fs::read_to_string(&info_path).unwrap()).unwrap();
    assert_eq!(info["port"].as_u64().unwrap(), u64::from(running.port()));
    assert_eq!(info["host"], "127.0.0.1");

    let locked_err = bind_loopback(assemble_runtime(&cfg).unwrap())
        .await
        .unwrap_err();
    assert!(matches!(locked_err, ServerError::DataDirLocked { .. }));
    let unchanged: Value = serde_json::from_str(&fs::read_to_string(&info_path).unwrap()).unwrap();
    assert_eq!(unchanged, info);

    drop(running);
    assert!(!info_path.exists());

    fs::create_dir_all(&info_path).unwrap();
    let persist_err = bind_loopback(assemble_runtime(&cfg).unwrap())
        .await
        .unwrap_err();
    assert!(matches!(
        persist_err,
        ServerError::LeasePersistFailed { .. }
    ));
    fs::remove_dir_all(&info_path).unwrap();

    let rebound = bind_loopback(assemble_runtime(&cfg).unwrap())
        .await
        .unwrap();
    drop(rebound);
}

struct FirstPollPendingShutdown {
    _marker: Arc<()>,
    first_polled: Option<oneshot::Sender<()>>,
    keep_pending: oneshot::Receiver<()>,
}

impl Future for FirstPollPendingShutdown {
    type Output = ();

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if let Some(tx) = this.first_polled.take() {
            let _sent = tx.send(());
        }
        Pin::new(&mut this.keep_pending).poll(cx).map(|_| ())
    }
}

#[tokio::test]
async fn serve_until_abort_releases_hub_and_lock_without_signal() {
    let dir = tempdir().unwrap();
    let app_cfg = load_app_config(Some(dir.path())).unwrap();
    let assembled = assemble_runtime(&app_cfg).unwrap();
    let weak_hub = assembled.hub().downgrade();

    let shutdown_marker = Arc::new(());
    let weak_shutdown = Arc::downgrade(&shutdown_marker);
    let (polled_tx, polled_rx) = oneshot::channel();
    let (_old_signal_tx, keep_pending) = oneshot::channel::<()>();
    let shutdown_fut = FirstPollPendingShutdown {
        _marker: shutdown_marker,
        first_polled: Some(polled_tx),
        keep_pending,
    };

    let running = bind_loopback(assembled).await.unwrap();
    let serve_task = tokio::spawn(running.serve_until(shutdown_fut));

    polled_rx.await.unwrap();
    assert!(weak_shutdown.upgrade().is_some());
    assert!(weak_hub.upgrade().is_some());

    serve_task.abort();
    drop(serve_task.await);

    let deadline = tokio::time::Instant::now() + Duration::from_millis(400);
    while weak_shutdown.upgrade().is_some() || weak_hub.upgrade().is_some() {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let rebound = timeout(Duration::from_secs(5), async {
        loop {
            match bind_loopback(assemble_runtime(&app_cfg).unwrap()).await {
                Ok(srv) => break srv,
                Err(ServerError::DataDirLocked { .. }) => tokio::task::yield_now().await,
                Err(other) => panic!("unexpected rebind error: {other}"),
            }
        }
    })
    .await
    .unwrap();
    drop(rebound);
}

#[tokio::test]
async fn daemon_binary_exits_78_handshake_works_and_isolated_ogg_returns_502() {
    let bin = env!("CARGO_BIN_EXE_pagent");

    let bad_home = tempdir().unwrap();
    fs::write(
        bad_home.path().join("config.yaml"),
        "defaultModel: nonexistent-model-xyz\n",
    )
    .unwrap();
    let status = Command::new(bin)
        .env("PAGENT_HOME", bad_home.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .unwrap();
    assert_eq!(status.code(), Some(78));

    // 隔离默认转写凭据，避免测试把音频发送到外部服务。
    let good_home = tempdir().unwrap();
    let mut child = Command::new(bin)
        .env("PAGENT_HOME", good_home.path())
        .env_remove("OPENAI_API_KEY")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let stdout = child.stdout.take().unwrap();
    let mut ready_line = String::new();
    timeout(Duration::from_secs(10), async {
        TokioBufReader::new(stdout)
            .read_line(&mut ready_line)
            .await
            .unwrap()
    })
    .await
    .unwrap();

    let port: u16 = ready_line
        .trim()
        .strip_prefix("PAGENT_SERVER_READY:")
        .unwrap()
        .parse()
        .unwrap();
    let lease: Value =
        serde_json::from_slice(&fs::read(good_home.path().join("server.json")).unwrap()).unwrap();
    assert_eq!(lease["port"], port);
    let health = exchange_json(port, "GET /api/health", "", 200)
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");

    let ogg_body = json!({ "dataBase64": STANDARD.encode(b"OggS\x00\x02") }).to_string();
    let ogg_raw = send_raw_http_close(
        port,
        format!(
            "POST /api/audio/transcribe HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{ogg_body}",
            ogg_body.len()
        ),
    )
    .await
    .unwrap();
    assert!(ogg_raw.starts_with("HTTP/1.1 502"));

    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

async fn assert_invalid_delivery_rejected(
    port: u16,
    route: &str,
    cwd: &str,
    input: &Value,
) -> Result<(), Box<dyn std::error::Error>> {
    let cwd = json!(cwd);
    let fields = format!(r#""cwd":{cwd},"input":{input}"#);
    let with_delivery = |delivery: &str| format!(r#"{{{fields},"delivery":{delivery}}}"#);
    for invalid in [
        format!(r#"[{cwd},{input},null,{{"kind":"followUp"}}]"#),
        format!(r#"{{{fields},"detach":true}}"#),
        format!(r#"{{{fields},"detach":true,"delivery":{{"kind":"auto"}}}}"#),
        format!(r#"{{{fields},"delivery":{{"kind":"auto"}},"delivery":{{"kind":"followUp"}}}}"#),
        with_delivery(r#"["followUp"]"#),
        with_delivery(r#"["steer",1]"#),
        with_delivery("{}"),
        with_delivery(r#"{"kind":"auto","kind":"followUp"}"#),
        with_delivery(r#"{"kind":"followUp","interactive":true}"#),
        with_delivery(r#"{"kind":"steer","expectedTurnId":0}"#),
    ] {
        let raw = exchange(port, route, &invalid).await?;
        assert!(raw.starts_with("HTTP/1.1 422"), "{raw}");
    }
    Ok(())
}

fn pause_session_start(data: &std::path::Path, ws: &std::path::Path) -> std::io::Result<()> {
    let (script, command) = if cfg!(windows) {
        (
            "@echo off\r\n:wait\r\nif not exist release goto wait\r\n",
            "pause.cmd",
        )
    } else {
        (
            "while [ ! -f release ]; do sleep 0.05; done\n",
            "sh pause.cmd",
        )
    };
    fs::write(ws.join("pause.cmd"), script)?;
    fs::write(
        data.join("hooks.yaml"),
        format!("hooks:\n  - event: session_start\n    command: {command}\n"),
    )
}

async fn events(port: u16, id: &str, cwd_q: &str) -> std::io::Result<TokioBufReader<TcpStream>> {
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
    let request = format!(
        "GET /api/sessions/{id}/events?cwd={cwd_q} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await?;
    Ok(TokioBufReader::new(stream))
}

fn encode_cwd(cwd: &str) -> String {
    cwd.bytes()
        .flat_map(|b| {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                vec![char::from(b)]
            } else {
                format!("%{b:02X}").chars().collect()
            }
        })
        .collect()
}

async fn offline_model_id(port: u16) -> Result<String, Box<dyn std::error::Error>> {
    // Gemini 暂不发送上游请求，可以离线验证从目录选模到回合结束的完整路径。
    let catalog = exchange_json(port, "GET /api/models", "", 200).await?;
    let models = catalog
        .get("models")
        .and_then(Value::as_array)
        .ok_or("missing model list")?;
    let id = models
        .iter()
        .find(|entry| entry.get("provider").and_then(Value::as_str) == Some("gemini"))
        .and_then(|entry| entry.get("id"))
        .and_then(Value::as_str)
        .ok_or("missing Gemini model ID")?;
    Ok(id.to_owned())
}

async fn next_event(
    reader: &mut TokioBufReader<TcpStream>,
) -> Result<Value, Box<dyn std::error::Error>> {
    timeout(Duration::from_secs(5), async {
        let mut line = String::new();
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).await?, 0);
            if let Some(payload) = line.strip_prefix("data:") {
                let envelope: Value = serde_json::from_str(payload)?;
                return Ok(envelope.get("body").ok_or("missing event body")?.clone());
            }
        }
    })
    .await?
}

async fn exchange_json(
    port: u16,
    route: &str,
    payload: &str,
    status: u16,
) -> Result<Value, Box<dyn std::error::Error>> {
    let raw = exchange(port, route, payload).await?;
    assert!(raw.starts_with(&format!("HTTP/1.1 {status} ")), "{raw}");
    let (_, response) = raw.split_once("\r\n\r\n").ok_or("missing HTTP body")?;
    Ok(serde_json::from_str(response)?)
}

async fn exchange(
    port: u16,
    route: &str,
    payload: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let request = format!(
        "{route} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{payload}",
        payload.len()
    );
    send_raw_http_close(port, request).await
}

async fn send_raw_http_close(
    port: u16,
    request_head_and_body: String,
) -> Result<String, Box<dyn std::error::Error>> {
    let text = timeout(Duration::from_secs(5), async move {
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
        stream.write_all(request_head_and_body.as_bytes()).await?;
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await?;
        Ok::<String, Box<dyn std::error::Error>>(String::from_utf8(buf)?)
    })
    .await??;
    Ok(text)
}
