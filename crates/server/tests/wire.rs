// Exercise the shipped binary. No cloud service, model or pre-existing store.
use anyhow::{Context, Result};
use reqwest::{Client, Response, StatusCode};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    time::Duration,
};
use uuid::Uuid;
struct Running {
    child: Child,
    url: String,
    token: String,
    reader: String,
}
impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Running {
    fn boot(path: &std::path::Path) -> Result<Self> {
        Self::with_pin(path, None)
    }
    fn with_pin(path: &std::path::Path, pin: Option<Uuid>) -> Result<Self> {
        Self::configured(path, pin, false)
    }
    fn configured(path: &std::path::Path, pin: Option<Uuid>, deferred: bool) -> Result<Self> {
        let token = Uuid::new_v4().to_string();
        let reader = Uuid::new_v4().to_string();
        let mut child = Command::new(env!("CARGO_BIN_EXE_linkedflow-server"))
            .env_clear()
            .env(
                "LF_EXPECTED_STORE_ID",
                pin.map(|id| id.to_string()).unwrap_or_default(),
            )
            .env("LF_LISTEN", "127.0.0.1:0")
            .env("LF_DEFER_TEXT_INDEX", deferred.to_string())
            .env("LF_TOKEN", &token)
            .env("LF_READ_TOKEN", &reader)
            .env("LF_DATA", path)
            .env("LF_EMBED_MODEL", "test-model")
            .stderr(Stdio::piped())
            .spawn()?;
        let mut msg = String::new();
        BufReader::new(child.stderr.take().unwrap()).read_line(&mut msg)?;
        let addr = msg
            .trim()
            .strip_prefix("LinkedFlow DB listening on ")
            .context(msg.clone())?;
        Ok(Self {
            token,
            reader,
            child,
            url: format!("http://{addr}"),
        })
    }
    fn req(&self, client: &Client, path: &str, body: Option<Value>) -> reqwest::RequestBuilder {
        let url = format!("{}{path}", self.url);
        match body {
            Some(v) => client.post(url).json(&v),
            None => client.get(url),
        }
        .bearer_auth(&self.token)
    }
}
#[tokio::test]
async fn pinned_stores_reject_misdirected_reads_writes_and_streams() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?;
    let boot = |name: &str| -> Result<_> {
        let path = tmp.path().join(name);
        let store = linkedflow::Engine::with_options(
            &path,
            linkedflow::Options {
                embedding_model: "test-model".into(),
                ..Default::default()
            },
        )?
        .store_id();
        Ok((Running::with_pin(&path, Some(store))?, store.to_string()))
    };
    let (east, a) = boot("east")?;
    let (west, b) = boot("west")?;
    const STORE: &str = "x-linkedflow-store";
    let create = |app: &Running| app.req(&client, "/sessions", Some(json!({"title":"routed"})));
    for request in [
        create(&east),
        create(&east).header(STORE, &b),
        create(&east).header(STORE, &a).header(STORE, &a),
        west.req(&client, "/changes/stream", None).header(STORE, &a),
        west.req(&client, "/stats", None).header(STORE, "invalid"),
    ] {
        assert_eq!(
            request.send().await?.status(),
            StatusCode::MISDIRECTED_REQUEST
        );
    }
    let (one, two) = tokio::try_join!(
        create(&east).header(STORE, &a).send(),
        create(&west).header(STORE, &b).send()
    )?;
    let one = one.error_for_status()?.json::<Value>().await?;
    let two = two.error_for_status()?.json::<Value>().await?;
    for (app, store, own, other) in [(&east, &a, &one, &two), (&west, &b, &two, &one)] {
        let stats = app
            .req(&client, "/stats", None)
            .header(STORE, store)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(stats["store"], json!(store));
        assert_eq!(stats["sessions"], 1);
        let mut stream = app
            .req(&client, "/changes/stream", None)
            .header(STORE, store)
            .send()
            .await?
            .error_for_status()?;
        let change = next(&mut stream, &mut String::new()).await?;
        assert_eq!(change["session_id"], own["id"]);
        assert_ne!(change["session_id"], other["id"]);
    }
    Ok(())
}
#[tokio::test]
async fn every_refusal_has_a_json_reason() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Client::builder().no_proxy().build()?;
    let app = Running::boot(root.path())?;
    let url = |path: &str| format!("{}{path}", app.url);
    let post = |body: &'static str| client.post(url("/sessions")).body(body);
    let json = "application/json";
    for (request, status, reason) in [
        (client.get(url("/unknown")), 404, "Not Found"),
        (client.delete(url("/sessions")), 405, "Method Not Allowed"),
        (client.get(url("/sessions?limit=x")), 400, "limit"),
        (client.get(url("/sessions/1")), 400, "UUID"),
        (
            client.get(url(&format!(
                "/sessions/{}/context?tokens=0",
                Uuid::new_v4()
            ))),
            400,
            "tokens",
        ),
        (post("{}"), 415, "application/json"),
        (post("{").header("content-type", json), 400, "JSON"),
        (
            post(r#"{"title":1}"#).header("content-type", json),
            422,
            "title",
        ),
        (
            post(r#"{"title":""}"#).header("content-type", json),
            400,
            "invalid title",
        ),
    ] {
        let response = request.bearer_auth(&app.token).send().await?;
        assert_eq!(response.status(), status);
        assert_eq!(response.headers()["content-type"], json);
        let body: Value = response.json().await?;
        let error = body["error"].as_str().context("missing reason")?;
        assert!(error.contains(reason), "{error}");
    }
    Ok(())
}

async fn next(stream: &mut Response, buffer: &mut String) -> Result<Value> {
    while !buffer.contains("\n\n") {
        buffer.push_str(std::str::from_utf8(
            &stream.chunk().await?.context("SSE ended")?,
        )?);
    }
    let n = buffer.find("\n\n").unwrap() + 2;
    let frame = buffer.drain(..n).collect::<String>();
    Ok(serde_json::from_str(
        frame
            .lines()
            .find_map(|s| s.strip_prefix("data: "))
            .context("invalid SSE")?,
    )?)
}
#[tokio::test]
async fn stream_live_and_replay_across_abrupt_exit() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()?;
    let app = Running::boot(tmp.path())?;
    assert_eq!(
        client
            .get(format!("{}/changes", app.url))
            .send()
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let missing = app
        .req(
            &client,
            "/search",
            Some(json!({"q":"test","mode":"semantic"})),
        )
        .send()
        .await?;
    assert_eq!(missing.status(), StatusCode::BAD_REQUEST);
    let s: Value = app
        .req(&client, "/sessions", Some(json!({"title":"test"})))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let sid = s["id"].as_str().unwrap();
    let live = format!("/sessions/{sid}/stream");
    let events = format!("/sessions/{sid}/entities");
    let mut stream = app
        .req(&client, &live, None)
        .send()
        .await?
        .error_for_status()?;
    let mut feed = app
        .req(&client, "/changes/stream?after=1", None)
        .send()
        .await?
        .error_for_status()?;
    let first = Uuid::new_v4();
    let last = Uuid::new_v4();
    let data = json!({"expectedHead":null,"entities":[
        {"id":first,"kind":"user","body":"a"},
        {"id":last,"kind":"assistant","body":"b","state":"waiting"}
    ]});
    let result = app
        .req(&client, &events, Some(data.clone()))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(result.json::<Value>().await?["head"], json!(last));
    let mut buffer = String::new();
    assert_eq!(next(&mut stream, &mut buffer).await?["id"], json!(first));
    let change = next(&mut feed, &mut String::new()).await?;
    assert_eq!(change["through"], 2);
    assert_eq!(change["cursor"], 3);
    drop(app);
    let app = Running::boot(tmp.path())?;
    let replay = app
        .req(&client, &events, Some(data))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(replay["replay"], true);
    let mut stream = app
        .req(&client, &live, None)
        .header("Last-Event-ID", "1")
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        next(&mut stream, &mut String::new()).await?["id"],
        json!(last)
    );
    let changes = app
        .req(&client, "/changes?after=3", None)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(changes.json::<Value>().await?, json!([]));
    Ok(())
}

#[tokio::test]
async fn concurrent_clients_observe_atomic_batches_and_resume_changes() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let app = Running::boot(tmp.path())?;
    let client = || {
        Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
    };
    let writers = [client()?, client()?];
    let readers = [client()?, client()?];
    let monitor = client()?;
    let request = async |req: reqwest::RequestBuilder| -> Result<Value> {
        Ok(req.send().await?.error_for_status()?.json().await?)
    };
    let create = async |i: usize| -> Result<Uuid> {
        let body = json!({"title":format!("client-{i}")});
        let session = request(app.req(&writers[i], "/sessions", Some(body))).await?;
        Ok(serde_json::from_value(session["id"].clone())?)
    };
    let (a, b) = tokio::try_join!(create(0), create(1))?;
    let paths = [a, b].map(|id| format!("/sessions/{id}/entities"));
    let ids: [[Uuid; 4]; 2] = std::array::from_fn(|_| std::array::from_fn(|_| Uuid::new_v4()));
    let append = async |i: usize, start: usize| -> Result<Value> {
        let head = start.checked_sub(1).map(|j| ids[i][j]);
        let body = json!({"expectedHead":head,"entities":[
            {"id":ids[i][start],"kind":"user","body":"concurrentsmoke"},
            {"id":ids[i][start+1],"kind":"assistant","body":"concurrentsmoke","meta":{"tokenCount":3}}
        ]});
        let result = request(app.req(&writers[i], &paths[i], Some(body))).await?;
        assert_eq!(result["head"], json!(ids[i][start + 1]));
        Ok(result)
    };
    let read = async |i: usize, start: usize| -> Result<()> {
        let req = readers[i]
            .get(format!("{}{}", app.url, paths[i]))
            .bearer_auth(&app.reader);
        let context = readers[i]
            .get(format!(
                "{}/sessions/{}/context?tokens=3",
                app.url,
                [a, b][i]
            ))
            .bearer_auth(&app.reader);
        let (page, window) = tokio::try_join!(request(req), request(context))?;
        let depth = window["depth"].as_u64().context("missing depth")? as usize;
        assert!(depth == start || depth == start + 2);
        if depth > 0 {
            assert_eq!(window["tokens"], 3);
            assert_eq!(window["head"], json!(ids[i][depth - 1]));
            assert_eq!(window["entities"][0]["id"], window["head"]);
            assert_eq!(window["entities"][0]["revision"], window["revision"]);
        }
        let rows = page.as_array().context("expected history")?;
        // Each racing read may see either complete snapshot, never a partial batch.
        assert!(rows.len() == start || rows.len() == start + 2);
        for (j, row) in rows.iter().enumerate() {
            assert_eq!(row["id"], json!(ids[i][j]));
            assert_eq!(row["depth"], j + 1);
            assert_eq!(row["revision"], rows[0]["revision"]);
        }
        Ok(())
    };
    let subscribe = async |cursor: u64| -> Result<Response> {
        Ok(monitor
            .get(format!("{}/changes/stream", app.url))
            .bearer_auth(&app.reader)
            .header("Last-Event-ID", cursor.to_string())
            .send()
            .await?
            .error_for_status()?)
    };
    let mut cursor = 2; // Both session creations have committed.
    let mut live = Some(subscribe(cursor).await?);
    for start in [0, 2] {
        let (left, right, (), ()) = tokio::try_join!(
            append(0, start),
            append(1, start),
            read(0, start),
            read(1, start)
        )?;
        // Disconnect between rounds and resume only after the second pair commits.
        let mut stream = match live.take() {
            Some(stream) => stream,
            None => subscribe(cursor).await?,
        };
        let mut buffer = String::new();
        let mut pending = std::collections::HashMap::from([(a, left), (b, right)]);
        for _ in 0..2 {
            let change = next(&mut stream, &mut buffer).await?;
            let id: Uuid = serde_json::from_value(change["session_id"].clone())?;
            let reply = pending
                .remove(&id)
                .context("unexpected or duplicate session")?;
            cursor += 2;
            assert_eq!(change["cursor"], cursor);
            assert_eq!(change["revision"], reply["revision"]);
            assert_eq!(change["kind"], "appended");
            assert_eq!(change["first"], start + 1);
            assert_eq!(change["through"], start + 2);
        }
    }
    let search = readers[0]
        .post(format!("{}/search", app.url))
        .bearer_auth(&app.reader)
        .json(&json!({"q":"concurrentsmoke","mode":"keyword"}));
    let page = request(search).await?;
    let hits = page["entities"]
        .as_array()
        .context("expected search hits")?;
    assert_eq!(hits.len(), 8);
    for id in ids.iter().flatten() {
        assert!(hits.iter().any(|hit| hit["id"] == json!(id)));
    }
    Ok(())
}

#[tokio::test]
async fn scoped_credentials_projections_and_bounded_uploads() -> Result<()> {
    use std::io::Write;
    let root = tempfile::tempdir()?;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()?;
    let app = Running::boot(root.path())?;
    let read = |path: &str| {
        client
            .get(format!("{}{path}", app.url))
            .bearer_auth(&app.reader)
    };
    let write = |path: &str| {
        client
            .post(format!("{}{path}", app.url))
            .bearer_auth(&app.reader)
    };
    let session: Value = app
        .req(&client, "/sessions", Some(json!({"title":"private"})))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let id = session["id"].as_str().unwrap();
    let entities = format!("/sessions/{id}/entities");
    for path in ["/sessions", "/embeddings", &entities] {
        assert_eq!(
            write(path).json(&json!({})).send().await?.status(),
            StatusCode::FORBIDDEN
        );
    }
    let compress = |body: &[u8]| -> Result<Vec<u8>> {
        let mut out = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
        out.write_all(body)?;
        Ok(out.finish()?)
    };
    let send = |data: Vec<u8>| {
        client
            .post(format!("{}{entities}", app.url))
            .bearer_auth(&app.token)
            .header("content-encoding", "gzip")
            .header("content-type", "application/json")
            .body(data)
    };
    assert_eq!(
        send(vec![1, 2, 3]).send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        send(compress(&vec![0; linkedflow::MAX_REQUEST + 1])?)
            .send()
            .await?
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    let e = Uuid::new_v4();
    let bytes = serde_json::to_vec(
        &json!({"expectedHead":null,"entities":[{"id":e,"kind":"message","body":"hello ".repeat(1000)}]}),
    )?;
    send(compress(&bytes)?).send().await?.error_for_status()?;
    // A reader can explicitly ask for the indexed snapshot. Inline writes
    // are the default, so this first search already sees the committed body.
    let indexed = write("/search?allowIndexLag=true")
        .json(&json!({"q":"hello"}))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(indexed["entities"][0]["id"], json!(e));
    assert_eq!(indexed["text_index"]["pending_batches"], 0);
    let hit = write("/search")
        .json(&json!({"q":"hello"}))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(hit["entities"][0]["id"], json!(e));
    assert!(hit.get("text_index").is_none());
    let data = read("/sessions?latest=0")
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(data[0]["latest"], json!([]));
    assert_eq!(data[0]["depth"], 1);
    let summary = read(&format!("{entities}?summary=true"))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(summary[0]["id"], json!(e));
    assert!(summary[0].get("body").is_none());
    let compressed = read(&entities)
        .header("accept-encoding", "gzip")
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(compressed.headers()["content-encoding"], "gzip");
    let mut stream = read(&format!("/sessions/{id}/stream?summary=true"))
        .header("accept-encoding", "gzip")
        .send()
        .await?
        .error_for_status()?;
    assert!(!stream.headers().contains_key("content-encoding"));
    assert_eq!(next(&mut stream, &mut String::new()).await?, summary[0]);
    Ok(())
}

#[tokio::test]
async fn correction_and_patch_replay_after_process_exit() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()?;
    let app = Running::configured(tmp.path(), None, true)?;
    let s = app
        .req(
            &client,
            "/sessions",
            Some(json!({"title":"test","ownerId":"a","orgId":"space"})),
        )
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    let sid = s["id"].as_str().unwrap();
    let [a, b, x] = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    let path = format!("/sessions/{sid}/entities");
    let payload = json!({"expectedHead":null,"entities":[{"id":a,"kind":"message","body":"a"},{"id":b,"kind":"message","body":"b"}]});
    app.req(&client, &path, Some(payload))
        .send()
        .await?
        .error_for_status()?;
    let op = json!({"operationId":"recovery","after":a,"before":b,"afterDepth":1,"expectedRevision":3,"entity":{"id":x,"kind":"tool_result","body":"recovered"}});
    let insert = format!("/sessions/{sid}/insert");
    app.req(&client, &insert, Some(op.clone()))
        .send()
        .await?
        .error_for_status()?;
    app.req(
        &client,
        &format!("/entities/{x}/metadata"),
        Some(json!({"expectedRevision":0,"meta":{"label":"corrected"}})),
    )
    .send()
    .await?
    .error_for_status()?;
    drop(app);
    let app = Running::boot(tmp.path())?;
    let reply = app
        .req(&client, &insert, Some(op))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(reply["replay"], true);
    let mut changes = app
        .req(&client, "/changes/stream?after=3", None)
        .send()
        .await?
        .error_for_status()?;
    let mut buffer = String::new();
    assert_eq!(next(&mut changes, &mut buffer).await?["kind"], "inserted");
    assert_eq!(next(&mut changes, &mut buffer).await?["kind"], "metadata");
    assert_eq!(
        app.req(&client, &format!("/sessions/{sid}/stream"), None)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let old = app
        .req(&client, &format!("{path}?revision=3&after=1"), None)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(old[0]["id"], json!(b));
    // The server restarted with deferral disabled. A worker must publish
    // the original bodies even if the process exited before its first pass.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = app
                .req(
                    &client,
                    "/search?allowIndexLag=true",
                    Some(json!({"q":"b"})),
                )
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            if page["text_index"]["pending_batches"] == 0 {
                assert_eq!(page["entities"][0]["id"], json!(b));
                assert_eq!(page["text_index"]["indexed_through"], 5);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    let hits=app.req(&client,"/search",Some(json!({"q":"recovered","userId":"a","orgId":"space","filters":{"label":"corrected"}}))).send().await?.error_for_status()?.json::<Value>().await?;
    assert_eq!(hits["entities"][0]["id"], json!(x));
    Ok(())
}

#[test]
fn missing_credentials_and_missing_mount_do_not_bootstrap_a_store() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("missing");
    for strict in [false, true] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_linkedflow-server"));
        cmd.env_clear()
            .env("LF_DATA", &path)
            .env("LF_LISTEN", "127.0.0.1:0");
        if strict {
            cmd.env("LF_TOKEN", Uuid::new_v4().to_string())
                .env("LF_REQUIRE_EXISTING", "true");
        }
        let output = cmd.output()?;
        assert!(!output.status.success());
        assert!(!path.exists());
    }
    Ok(())
}

#[test]
fn truncated_sealed_segment_prevents_readiness() -> Result<()> {
    use linkedflow::{Engine, Options, Start, Write};
    let root = tempfile::tempdir()?;
    let db = Engine::with_options(
        root.path(),
        Options {
            embedding_model: "test-model".into(),
            segment_bytes: 4096,
            ..Default::default()
        },
    )?;
    let session = db.write(Write::Start(Start {
        title: "sealed".into(),
        ..Default::default()
    }))?;
    let text = (0..256u32)
        .map(|i| format!("{} ", blake3::hash(&i.to_le_bytes())))
        .collect::<String>();
    db.write(Write::Append(
        serde_json::from_value(session["id"].clone())?,
        serde_json::from_value(json!({
            "expectedHead":null, "entities": [{"id":Uuid::new_v4(), "kind":"message", "body":text}]
        }))?,
    ))?;
    assert_eq!(db.stats()?["active_segment"], 2);
    drop(db);
    let sealed = std::fs::read_dir(root.path().join("segments"))?
        .map(|entry| entry.unwrap().path())
        .min()
        .unwrap();
    std::fs::write(sealed, [])?;
    let failure = Running::boot(root.path())
        .err()
        .context("served damaged store")?;
    assert!(failure.to_string().contains("sealed segment"));
    Ok(())
}

#[test]
fn invalid_server_settings_leave_the_store_untouched() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("fresh");
    let cold = tmp.path().join("archive");
    let reject = |key: &str, value: &std::ffi::OsStr, reason: &str| -> Result<()> {
        let output = Command::new(env!("CARGO_BIN_EXE_linkedflow-server"))
            .env_clear()
            .env("LF_TOKEN", Uuid::new_v4().to_string())
            .env("LF_DATA", &path)
            .env("LF_ARCHIVE_DIR", &cold)
            .env("LF_LISTEN", "invalid")
            .env(key, value)
            .output()?;
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains(reason));
        assert!(!path.exists() && !cold.exists());
        Ok(())
    };
    reject("LF_LISTEN", "invalid".as_ref(), "LF_LISTEN")?;
    reject("LF_HOT_HOURS", "many".as_ref(), "LF_HOT_HOURS")?;
    reject("LF_EMBED_URL", "http://encoder".as_ref(), "LF_EMBED_MODEL")?;
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let invalid = std::ffi::OsStr::from_bytes(&[0xff]);
        for key in ["LF_DATA", "LF_REQUIRE_EXISTING", "LF_READ_TOKEN"] {
            reject(key, invalid, key)?;
        }
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn readiness_and_sigterm_with_an_idle_subscriber() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()?;
    let mut app = Running::boot(tmp.path())?;
    let probe = Command::new(env!("CARGO_BIN_EXE_linkedflow-server"))
        .arg("ready")
        .env("LF_LISTEN", app.url.trim_start_matches("http://"))
        .status()?;
    assert!(probe.success());
    let mut stream = app
        .req(&client, "/changes/stream", None)
        .send()
        .await?
        .error_for_status()?;
    app.req(
        &client,
        "/sessions",
        Some(json!({"title":"survives shutdown"})),
    )
    .send()
    .await?
    .error_for_status()?;
    assert_eq!(
        next(&mut stream, &mut String::new()).await?["kind"],
        "created"
    );
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(app.child.id().to_string())
            .status()?
            .success()
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(status) = app.child.try_wait()? {
                assert!(status.success());
                return Ok::<(), std::io::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    let db = linkedflow::Engine::open_existing(tmp.path())?;
    assert_eq!(
        db.sessions(10, false, None)?[0]["title"],
        "survives shutdown"
    );
    Ok(())
}
