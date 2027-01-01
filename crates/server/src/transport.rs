//! Check outbound endpoints and authenticate clients before accepting data.
use super::*;
use axum::{
    body::{Body, Bytes},
    http::Method,
};
use hyper::body::Body as _;
use std::io::Read;

// Both archives and encoders receive transcript data. Keep the selected
// destination fixed, including when the system resolver handles localhost.
pub(super) fn private_client() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .resolve_to_addrs(
            "localhost",
            &[
                ([127, 0, 0, 1], 0).into(),
                (std::net::Ipv6Addr::LOCALHOST, 0).into(),
            ],
        )
}

pub(super) fn checked_endpoint(value: &str, http_hosts: &[&str]) -> Result<reqwest::Url> {
    let url = reqwest::Url::parse(value).context("invalid endpoint")?;
    let uri = value
        .parse::<axum::http::Uri>()
        .context("invalid endpoint")?;
    let authority = uri.authority().context("missing endpoint host")?;
    ensure!(
        !authority.as_str().contains('@')
            && !authority.as_str().ends_with(':')
            && !value.contains('\\')
            && url.port() != Some(0)
            && url.query().is_none()
            && url.fragment().is_none(),
        "invalid endpoint"
    );
    let host = url.host_str().context("missing endpoint host")?;
    // Require the literal host name as well as the parsed host. URL
    // parsers also accept shortened or encoded numeric address forms.
    ensure!(
        url.scheme() == "https"
            || (url.scheme() == "http"
                && http_hosts.contains(&host)
                && host.eq_ignore_ascii_case(authority.host())),
        "use HTTPS except for local endpoints"
    );
    Ok(url)
}

#[cfg_attr(test, derive(Default))]
pub struct Tokens {
    writer: [u8; 32],
    reader: Option<[u8; 32]>,
}
impl Tokens {
    pub fn load() -> Result<Self> {
        fn digest(secret: String) -> Result<[u8; 32]> {
            ensure!(
                (32..=512).contains(&secret.len()) && secret.bytes().all(|b| b.is_ascii_graphic()),
                "expected a random 32..512 byte token without whitespace"
            );
            Ok(*blake3::hash(format!("Bearer {secret}").as_bytes()).as_bytes())
        }
        let writer = setting("LF_TOKEN", "")?;
        ensure!(!writer.is_empty(), "set LF_TOKEN");
        let writer = digest(writer)?;
        let reader = setting("LF_READ_TOKEN", "")?;
        let reader = (!reader.is_empty()).then(|| digest(reader)).transpose()?;
        ensure!(reader != Some(writer), "read token must be distinct");
        Ok(Self { writer, reader })
    }
    fn check(&self, req: &Request) -> Result<bool, Error> {
        let mut headers = req.headers().get_all(header::AUTHORIZATION).iter();
        let unauth = || Error(StatusCode::UNAUTHORIZED, "unauthorized");
        let token = headers.next().ok_or_else(unauth)?;
        if headers.next().is_some() {
            return Err(unauth());
        }
        let hash = blake3::hash(token.as_bytes());
        let writer = hash.as_bytes().ct_eq(&self.writer);
        let reader = hash
            .as_bytes()
            .ct_eq(self.reader.as_ref().unwrap_or(&self.writer));
        if !bool::from(writer | reader) {
            return Err(unauth());
        }
        let read = matches!(*req.method(), Method::GET | Method::HEAD)
            || (*req.method() == Method::POST && req.uri().path() == "/search");
        if !read && !bool::from(writer) {
            return Err(Error(StatusCode::FORBIDDEN, "read-only credential"));
        }
        Ok(read)
    }
}
const LARGE: Error = Error(StatusCode::PAYLOAD_TOO_LARGE, "request too large");
fn decode(bytes: Bytes, gzip: bool) -> Result<Bytes, Error> {
    let bytes = if gzip {
        let mut decoder = flate2::bufread::GzDecoder::new(&bytes[..]);
        let mut output = Vec::new();
        decoder
            .by_ref()
            .take((MAX_REQUEST + 1) as u64)
            .read_to_end(&mut output)
            .map_err(|_| Error(StatusCode::BAD_REQUEST, "bad gzip"))?;
        if output.len() > MAX_REQUEST {
            return Err(LARGE);
        }
        if !decoder.into_inner().is_empty() {
            return Err(Error(StatusCode::BAD_REQUEST, "trailing gzip data"));
        }
        Bytes::from(output)
    } else {
        bytes
    };
    // Bound DOM expansion for dense arrays/maps before serde allocates them.
    // Quoted punctuation (e.g. a transcript of source code) doesn't count.
    if bytes.len() > 100_000 {
        let (mut string, mut escaped, mut nodes) = (false, false, 0usize);
        for &b in &bytes {
            if escaped {
                escaped = false
            } else if string && b == b'\\' {
                escaped = true
            } else if b == b'"' {
                string = !string
            } else if !string && matches!(b, b'[' | b'{' | b',' | b':') {
                nodes += 1;
                if nodes > 100_000 {
                    return Err(LARGE);
                }
            }
        }
    }
    Ok(bytes)
}

// The handler can finish long before a slow peer consumes its response.
// Tie the permit to the allocation itself, including slices held by Hyper.
struct Outgoing {
    data: Bytes,
    _permit: OwnedSemaphorePermit,
}
impl AsRef<[u8]> for Outgoing {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

fn account(data: Bytes, permit: OwnedSemaphorePermit) -> Bytes {
    Bytes::from_owner(Outgoing {
        data,
        _permit: permit,
    })
}

// SSE headers have already been sent. If a large frame cannot be admitted,
// end this stream before sending its ID. The client resumes from the last
// complete event. Waiting here would keep a full frame per slow subscriber.
pub(super) fn budget_stream(body: Body, budget: Arc<Semaphore>) -> Body {
    use tokio_stream::StreamExt;
    Body::from_stream(body.into_data_stream().map(move |result| {
        let data = result?;
        if data.len() <= 1024 {
            return Ok::<_, axum::Error>(data);
        }
        let len = u32::try_from(data.len()).map_err(axum::Error::new)?;
        let permit = budget
            .clone()
            .try_acquire_many_owned(len)
            .map_err(axum::Error::new)?;
        Ok(account(data, permit))
    }))
}

async fn budget_read(body: &mut Body, budget: Arc<Semaphore>) -> Result<(), Error> {
    // JSON is a single buffer. Small replies are bounded by the connection
    // limit. Live streams have no fixed size and have their own admission.
    let Some(len) = body.size_hint().exact().filter(|&len| len > 16 << 10) else {
        return Ok(());
    };
    let permit = budget
        .try_acquire_many_owned(len.try_into().map_err(|_| BUSY)?)
        .map_err(|_| BUSY)?;
    let data = to_bytes(std::mem::take(body), len as usize)
        .await
        .map_err(|_| INTERNAL)?;
    *body = Body::from(account(data, permit));
    Ok(())
}

pub async fn auth(State(app): State<App>, mut req: Request, next: Next) -> Result<Response, Error> {
    let read = app.tokens.check(&req)?;
    // Check every routed request before reading its body, even on a
    // keep-alive connection reused after a routing configuration change.
    let mut headers = req.headers().get_all("x-linkedflow-store").iter();
    let matches = match headers.next() {
        None => !app.require_store,
        Some(value) => {
            headers.next().is_none()
                && Uuid::try_parse_ascii(value.as_bytes()) == Ok(app.db.store_id())
        }
    };
    if !matches {
        return Err(Error(
            StatusCode::MISDIRECTED_REQUEST,
            "store route mismatch",
        ));
    }
    let _permit = app.requests.try_acquire().map_err(|_| BUSY)?;
    let _upload = if req.method() == Method::POST {
        // Wait before buffering the body, inside the hard request limit.
        let permit = admit(&app.uploads, Duration::from_millis(100)).await?;
        let (mut parts, body) = req.into_parts();
        if parts
            .headers
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .count()
            > 1
        {
            return Err(Error(StatusCode::BAD_REQUEST, "duplicate encoding"));
        }
        let encoding = parts.headers.remove(header::CONTENT_ENCODING);
        let gzip = match encoding.as_ref().map(|v| v.as_bytes()) {
            None | Some(b"identity") => false,
            Some(b"gzip") => true,
            _ => {
                return Err(Error(
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    "expected identity or gzip",
                ));
            }
        };
        let bytes = tokio::time::timeout(Duration::from_secs(20), to_bytes(body, MAX_REQUEST))
            .await
            .map_err(|_| Error(StatusCode::REQUEST_TIMEOUT, "body timeout"))?
            .map_err(|_| LARGE)?;
        let (decoded, permit) = if gzip || bytes.len() > 100_000 {
            // Cancellation cannot stop a running decoder. Keep its slot until it exits.
            spawn_blocking(move || decode(bytes, gzip).map(|bytes| (bytes, permit)))
                .await
                .map_err(|_| INTERNAL)??
        } else {
            (bytes, permit)
        };
        parts
            .headers
            .insert(header::CONTENT_LENGTH, decoded.len().into());
        parts.headers.remove(header::TRANSFER_ENCODING);
        req = Request::from_parts(parts, Body::from(decoded));
        Some(permit)
    } else {
        None
    };
    let mut res = next.run(req).await;
    // Never turn an acknowledged mutation into a retryable overload.
    if read {
        budget_read(res.body_mut(), app.response_bytes).await?;
    }
    res.headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    res.headers_mut()
        .insert(header::X_CONTENT_TYPE_OPTIONS, "nosniff".parse().unwrap());
    Ok(res)
}

#[tokio::test]
async fn slow_streams_release_frames_and_resume_after_overload() -> Result<()> {
    use tokio_stream::StreamExt;

    let tmp = tempfile::tempdir()?;
    let db = Arc::new(Engine::open(tmp.path())?);
    let start_session = serde_json::from_value(json!({"title":"live"}))?;
    let id = serde_json::from_value(db.write(Write::Start(start_session))?["id"].clone())?;
    let [first, second] = [Uuid::new_v4(), Uuid::new_v4()];
    let text = "multi-line\r\n🗨".repeat(600);
    let batch = serde_json::from_value(json!({"expectedHead":null, "entities":[
        {"id":first, "kind":"message", "body":text},
        {"id":second, "kind":"message", "body":text}
    ]}))?;
    db.write(Write::Append(id, batch))?;
    let (_drain, draining) = watch::channel(false);
    let (mut app, worker) = start(db, StoreMode::default(), Tokens::default(), None, draining);
    let size = 16 << 10;
    app.stream_bytes = Arc::new(Semaphore::new(size));
    let subscribe = async |headers| {
        stream(app.clone(), Some(id), headers, Page::default())
            .await
            .unwrap()
            .into_body()
            .into_data_stream()
    };
    let mut body = subscribe(HeaderMap::new()).await;
    let frame = body.next().await.unwrap()?;
    assert!(frame.starts_with(b"id: 1\n"));
    assert_eq!(app.stream_bytes.available_permits(), size - frame.len());
    assert!(body.next().await.unwrap().is_err());
    drop(body);
    assert_eq!(app.stream_bytes.available_permits(), size - frame.len());
    drop(frame);
    assert_eq!(app.stream_bytes.available_permits(), size);

    let mut headers = HeaderMap::new();
    headers.insert("last-event-id", "1".parse()?);
    let mut body = subscribe(headers).await;
    let frame = body.next().await.unwrap()?;
    let payload = std::str::from_utf8(&frame)?
        .strip_prefix("id: 2\nevent: entity\ndata: ")
        .context("missing resumed event")?;
    let row: Value = serde_json::from_str(payload)?;
    assert_eq!(row["id"], json!(second));
    assert_eq!(row["body"], text);
    drop(body);
    drop(app);
    worker.join().unwrap();
    Ok(())
}

#[tokio::test]
async fn slow_reads_hold_their_bytes_without_blocking_streams() -> Result<()> {
    use hyper::service::Service;
    use hyper_util::service::TowerToHyperService;
    let tmp = tempfile::tempdir()?;
    let db = Arc::new(Engine::open(tmp.path())?);
    let token = "Bearer output-test";
    let tokens = Tokens {
        writer: *blake3::hash(token.as_bytes()).as_bytes(),
        reader: None,
    };
    let (_drain, draining) = watch::channel(false);
    let (mut app, worker) = start(db, StoreMode::default(), tokens, None, draining);
    let bytes = 32 << 10;
    app.response_bytes = Arc::new(Semaphore::new(bytes));
    let router = Router::<()>::new()
        .route("/large", get(move || async move { vec![1u8; bytes] }))
        .route("/small", get(async || "ok"))
        .route(
            "/live",
            get(async || Sse::new(tokio_stream::empty::<Result<Event, std::io::Error>>())),
        )
        .layer(middleware::from_fn_with_state(app.clone(), auth))
        .layer(CompressionLayer::new().gzip(true));
    let router = TowerToHyperService::new(router);
    let request = |path: &'static str, encoding: &'static str| {
        Request::get(path)
            .header(header::AUTHORIZATION, token)
            .header(header::ACCEPT_ENCODING, encoding)
            .body(Body::empty())
            .unwrap()
    };

    let first = router.call(request("/large", "identity")).await?;
    let retained = to_bytes(first.into_body(), bytes).await?.slice(1..);
    assert_eq!(app.requests.available_permits(), 32);
    assert_eq!(app.response_bytes.available_permits(), 0);
    let busy = router.call(request("/large", "gzip")).await?;
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    for path in ["/small", "/live"] {
        assert_eq!(
            router.call(request(path, "identity")).await?.status(),
            StatusCode::OK
        );
    }
    drop(retained);
    let compressed = router.call(request("/large", "gzip")).await?;
    assert_eq!(compressed.headers()[header::CONTENT_ENCODING], "gzip");
    assert_eq!(app.response_bytes.available_permits(), 0);
    drop(compressed);
    assert_eq!(app.response_bytes.available_permits(), bytes);
    drop(router);
    drop(app);
    worker.join().unwrap();
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn overloaded_posts_wait_briefly_and_recover() -> Result<()> {
    use tokio::time::{Instant, sleep, timeout};
    const TOKEN: &str = "Bearer admission-test";
    async fn post_search(
        mut router: impl axum::ServiceExt<
            Request,
            Response = Response,
            Error = std::convert::Infallible,
        >,
    ) -> StatusCode {
        let req = Request::post("/search")
            .header(header::AUTHORIZATION, TOKEN)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"q":"test","mode":"keyword"}"#))
            .unwrap();
        router.call(req).await.unwrap().status()
    }

    let tmp = tempfile::tempdir()?;
    let db = Arc::new(Engine::open(tmp.path())?);
    let tokens = Tokens {
        writer: *blake3::hash(TOKEN.as_bytes()).as_bytes(),
        reader: None,
    };
    let (_drain, draining) = watch::channel(false);
    let (app, worker) = start(db, StoreMode::default(), tokens, None, draining);
    let router = routes(app.clone());
    let full = app.requests.try_acquire_many(32)?;
    let now = Instant::now();
    assert_eq!(
        post_search(router.clone()).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(now.elapsed(), Duration::ZERO);
    drop(full);

    for (pool, capacity, wait_ms) in [(&app.uploads, 8, 100), (&app.searches, 2, 20)] {
        let full = pool.try_acquire_many(capacity)?;
        let wait = Duration::from_millis(wait_ms);
        let now = Instant::now();
        let status = timeout(wait * 2, post_search(router.clone())).await?;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(now.elapsed() >= wait);
        assert_eq!(app.requests.available_permits(), 32);

        // Release capacity before the deadline while a second request is queued.
        let mut pending = std::pin::pin!(post_search(router.clone()));
        tokio::select! {
            status = &mut pending => panic!("request did not wait: {status}"),
            _ = sleep(wait / 2) => {}
        }
        assert_eq!(app.requests.available_permits(), 31);
        assert_eq!(app.reads.available_permits(), 4);
        drop(full);
        assert_eq!(pending.await, StatusCode::OK);
        assert_eq!(app.uploads.available_permits(), 8);
        assert_eq!(app.searches.available_permits(), 2);
        assert_eq!(app.requests.available_permits(), 32);
    }
    drop(router);
    drop(app);
    worker.join().unwrap();
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn delayed_body_reads_leave_capacity_for_catalog_queries() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Arc::new(Engine::open(tmp.path())?);
    let tokens = Tokens {
        writer: [0; 32],
        reader: None,
    };
    let (_drain, draining) = watch::channel(false);
    let mode = StoreMode {
        archive: true,
        ..Default::default()
    };
    let (app, worker) = start(db, mode, tokens, None, draining);
    let slots = app
        .body_reads
        .clone()
        .unwrap()
        .acquire_many_owned(3)
        .await?;
    let timeout = tokio::time::timeout;
    assert!(matches!(
        timeout(READ_WAIT * 2, app.read_page(true, Engine::revision)).await?,
        Err(Error(StatusCode::SERVICE_UNAVAILABLE, _))
    ));
    assert_eq!(app.reads.available_permits(), 4);
    tokio::time::resume();
    assert!(matches!(
        tokio::time::timeout(
            Duration::from_secs(2),
            app.read_page(false, Engine::revision)
        )
        .await?,
        Ok(0)
    ));
    drop(slots);
    let reads = app.reads.clone().acquire_many_owned(4).await?;
    assert!(matches!(
        timeout(READ_WAIT * 2, app.read_page(true, Engine::revision)).await?,
        Err(Error(StatusCode::SERVICE_UNAVAILABLE, _))
    ));
    assert_eq!(app.body_reads.as_ref().unwrap().available_permits(), 3);
    drop(reads);
    assert!(matches!(
        tokio::time::timeout(
            Duration::from_secs(2),
            app.read_page(true, Engine::revision)
        )
        .await?,
        Ok(0)
    ));
    drop(app);
    worker.join().unwrap();
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn admitted_stream_retries_at_the_same_cursor_after_read_pressure() -> Result<()> {
    use tokio::time::timeout;
    use tokio_stream::StreamExt;

    let tmp = tempfile::tempdir()?;
    let db = Arc::new(Engine::open(tmp.path())?);
    db.write(Write::Start(serde_json::from_value(
        json!({"title":"one"}),
    )?))?;
    let (_drain, draining) = watch::channel(false);
    let (app, worker) = start(db, StoreMode::default(), Tokens::default(), None, draining);
    let slots = app.reads.clone().acquire_many_owned(4).await?;
    let response = stream(app.clone(), None, HeaderMap::new(), Page::default())
        .await
        .unwrap();
    let mut body = response.into_body().into_data_stream();
    assert!(timeout(READ_WAIT * 2, body.next()).await.is_err());
    tokio::time::resume();
    drop(slots);
    let page = timeout(Duration::from_secs(2), body.next())
        .await?
        .context("stream closed")??;
    assert!(std::str::from_utf8(&page)?.contains(r#""cursor":1"#));
    drop(body);
    drop(app);
    worker.join().unwrap();
    Ok(())
}
