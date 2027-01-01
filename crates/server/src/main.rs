//! One server owns one volume. All handlers move blocking database operations
//! off the Tokio runtime. Notifications coalesce, committed offsets do not.

// A log line must never stop the thread that writes it, as eprintln! does
// when nobody reads stderr any longer.
macro_rules! log {
    ($($line:tt)*) => {{
        use std::io::Write as _;
        let _ = writeln!(std::io::stderr(), $($line)*);
    }};
}
mod embeddings;
mod listen;
mod text_index;
mod transport;
use tower_http::compression::{
    CompressionLayer, CompressionLevel,
    predicate::{DefaultPredicate, Predicate, SizeAbove},
};
use transport::{Tokens, auth};
#[cfg(feature = "s3")]
mod s3;
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::to_bytes,
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::{get, post},
};
use linkedflow::{
    Batch, Directory, Engine, Fault, Insert, MAX_REQUEST, Mode, Options, Patch, Search, Start,
    Update, Write,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{env, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::spawn_blocking,
};
use uuid::Uuid;

#[derive(Clone)]
struct App {
    db: Arc<Engine>,
    require_store: bool,
    tx: mpsc::Sender<Job>,
    // One global signal and a fixed number of session stripes. A hash
    // collision can cause an extra read, never an event from another session.
    signals: Arc<Signals>,
    draining: watch::Receiver<bool>,
    tokens: Arc<Tokens>,
    searches: Arc<Semaphore>,
    uploads: Arc<Semaphore>,
    requests: Arc<Semaphore>,
    response_bytes: Arc<Semaphore>,
    reads: Arc<Semaphore>,
    body_reads: Option<Arc<Semaphore>>,
    streams: Arc<Semaphore>,
    stream_bytes: Arc<Semaphore>,
    embed: Option<embeddings::Model>,
}
struct Signals {
    all: watch::Sender<()>,
    stripes: Vec<watch::Sender<()>>,
}
impl Signals {
    fn topic(&self, id: Option<Uuid>) -> &watch::Sender<()> {
        match id {
            None => &self.all,
            Some(id) => &self.stripes[id.as_bytes()[15] as usize],
        }
    }
}
struct Job {
    command: Write,
    reply: oneshot::Sender<ApiResult>,
    size: usize,
}
#[derive(Debug)]
struct Error(StatusCode, &'static str);
type ApiResult = Result<Json<Value>, Error>;
const BUSY: Error = Error(StatusCode::SERVICE_UNAVAILABLE, "busy, retry with backoff");
const INTERNAL: Error = Error(StatusCode::INTERNAL_SERVER_ERROR, "storage error");
const READ_WAIT: Duration = Duration::from_millis(100);
const STREAMS: usize = 512;
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error":self.1}))).into_response()
    }
}
impl From<Fault> for Error {
    fn from(e: Fault) -> Self {
        match e {
            Fault::Invalid(reason) => Self(StatusCode::BAD_REQUEST, reason),
            Fault::Missing(resource) => Self(StatusCode::NOT_FOUND, resource),
            Fault::Conflict(reason) => Self(StatusCode::CONFLICT, reason),
        }
    }
}
impl From<anyhow::Error> for Error {
    fn from(e: anyhow::Error) -> Self {
        match e.downcast::<Fault>() {
            Ok(f) => f.into(),
            Err(e) => {
                log!("storage failure: {e:#}");
                INTERNAL
            }
        }
    }
}

// Only requests within the handler limit may queue. The semaphore wakes
// waiters in order, with a deadline so a sustained overload still sheds work.
async fn admit(pool: &Arc<Semaphore>, wait: Duration) -> Result<OwnedSemaphorePermit, Error> {
    tokio::time::timeout(wait, pool.clone().acquire_owned())
        .await
        .map_err(|_| BUSY)?
        .map_err(|_| BUSY)
}

// For a worker that retries, a panic in the database is one more failure.
async fn blocking<T: Send + 'static>(
    run: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    spawn_blocking(run).await?
}

impl App {
    // Encode large replies before releasing the read permit. Otherwise a
    // backlog on the async workers can retain many expanded JSON trees.
    async fn json_page(
        &self,
        bodies: bool,
        run: impl FnOnce(&Engine) -> Result<Value> + Send + 'static,
    ) -> Result<Response, Error> {
        self.read_page(bodies, move |db| Ok(Json(run(db)?).into_response()))
            .await
    }

    // A slow archive must not occupy all four database read workers.
    // Acquire this permit first and keep it through blocking I/O even
    // when the HTTP request is cancelled.
    async fn read_page<T: Send + 'static>(
        &self,
        bodies: bool,
        run: impl FnOnce(&Engine) -> Result<T> + Send + 'static,
    ) -> Result<T, Error> {
        let guard = match (&self.body_reads, bodies) {
            (Some(pool), true) => Some(admit(pool, READ_WAIT).await?),
            _ => None,
        };
        self.read(move |db| {
            let _guard = guard;
            run(db)
        })
        .await
    }

    async fn read<T: Send + 'static>(
        &self,
        run: impl FnOnce(&Engine) -> Result<T> + Send + 'static,
    ) -> Result<T, Error> {
        let permit = admit(&self.reads, READ_WAIT).await?;
        let db = self.db.clone();
        spawn_blocking(move || {
            let _p = permit;
            run(&db)
        })
        .await
        .map_err(|_| INTERNAL)?
        .map_err(Error::from)
    }
    async fn write(&self, command: Write) -> ApiResult {
        let size = command.bytes()?;
        let (reply, rx) = oneshot::channel();
        self.tx
            .try_send(Job {
                command,
                reply,
                size,
            })
            .map_err(|_| BUSY)?;
        rx.await.map_err(|_| INTERNAL)?
    }
}
#[derive(Default)]
struct StoreMode {
    require_store: bool,
    archive: bool,
    defer_text_index: bool,
}

fn start(
    db: Arc<Engine>,
    mode: StoreMode,
    tokens: Tokens,
    embed: Option<embeddings::Model>,
    draining: watch::Receiver<bool>,
) -> (App, std::thread::JoinHandle<()>) {
    let (tx, mut rx) = mpsc::channel::<Job>(32);
    let signals = Arc::new(Signals {
        all: watch::channel(()).0,
        stripes: (0..256).map(|_| watch::channel(()).0).collect(),
    });
    let app = App {
        db: db.clone(),
        require_store: mode.require_store,
        tokens: Arc::new(tokens),
        searches: Arc::new(Semaphore::new(2)),
        uploads: Arc::new(Semaphore::new(8)),
        signals: signals.clone(),
        draining,
        tx,
        embed,
        reads: Arc::new(Semaphore::new(4)),
        body_reads: mode.archive.then(|| Arc::new(Semaphore::new(3))),
        requests: Arc::new(Semaphore::new(32)),
        response_bytes: Arc::new(Semaphore::new(64 << 20)),
        streams: Arc::new(Semaphore::new(STREAMS)),
        stream_bytes: Arc::new(Semaphore::new(32 << 20)),
    };
    // Drain an existing backlog with no artificial latency on an idle writer.
    let writer = std::thread::spawn(move || {
        while let Some(first) = rx.blocking_recv() {
            let mut size = first.size;
            let mut jobs = vec![first];
            while jobs.len() < 32 && size <= MAX_REQUEST {
                let Ok(next) = rx.try_recv() else { break };
                size += next.size;
                jobs.push(next);
            }
            let (commands, responders): (Vec<_>, Vec<_>) = jobs
                .into_iter()
                .map(|job| {
                    let id = match &job.command {
                        Write::Append(id, _) | Write::Insert(id, _) | Write::Update(id, _) => {
                            Some(*id)
                        }
                        _ => None,
                    };
                    (job.command, (id, job.reply))
                })
                .unzip();
            let result = if mode.defer_text_index {
                db.write_group_deferred(commands)
            } else {
                db.write_group(commands)
            };
            match result {
                Ok(replies) => {
                    let mut notify = false;
                    for ((id, reply), result) in responders.into_iter().zip(replies) {
                        if result.as_ref().is_ok_and(|v| v["replay"] != true) {
                            if id.is_some() {
                                signals.topic(id).send_replace(());
                            }
                            notify = true;
                        }
                        let _ = reply.send(result.map(Json).map_err(Error::from));
                    }
                    if notify {
                        signals.all.send_replace(());
                    }
                }
                Err(e) => {
                    log!("group commit failed: {e:#}");
                    for (_, reply) in responders {
                        let _ = reply.send(Err(INTERNAL));
                    }
                }
            }
        }
    });
    (app, writer)
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct List {
    #[serde(rename = "orgId")]
    org: Option<String>,
    #[serde(rename = "ownerId", alias = "userId")]
    owner: Option<String>,
    limit: Option<usize>,
    before: Option<Uuid>,
    waiting: Option<u8>,
    latest: Option<usize>,
}
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Preview {
    latest: Option<usize>,
}
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Entity {
    embedding: Option<bool>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ContextOptions {
    tokens: Option<u64>,
}
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Page {
    revision: Option<u64>,
    summary: Option<bool>,
    after: Option<u64>,
    limit: Option<usize>,
}
async fn list(State(app): State<App>, Query(p): Query<List>) -> ApiResult {
    Ok(Json(Value::Array(
        app.read(move |db| {
            db.scoped_sessions(
                p.limit.unwrap_or(20),
                p.waiting == Some(1),
                p.before,
                p.latest.unwrap_or(10),
                p.org.as_deref(),
                p.owner.as_deref(),
            )
        })
        .await?,
    )))
}
async fn context(
    State(app): State<App>,
    Path(id): Path<Uuid>,
    Query(p): Query<ContextOptions>,
) -> Result<Response, Error> {
    app.json_page(true, move |db| db.context(id, p.tokens))
        .await
}
async fn history(
    State(app): State<App>,
    Path(id): Path<Uuid>,
    Query(p): Query<Page>,
) -> Result<Response, Error> {
    let summary = p.summary.unwrap_or(false);
    app.json_page(!summary, move |db| {
        db.history_at(
            id,
            p.revision,
            p.after.unwrap_or(0),
            p.limit.unwrap_or(20),
            4 << 20,
            summary,
        )
        .map(Value::Array)
    })
    .await
}
async fn changes(State(app): State<App>, Query(p): Query<Page>) -> ApiResult {
    Ok(Json(Value::Array(
        app.read(move |db| db.changes(p.after.unwrap_or(0), p.limit.unwrap_or(100)))
            .await?,
    )))
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct SearchOptions {
    allow_index_lag: bool,
}

async fn search(
    State(app): State<App>,
    Query(options): Query<SearchOptions>,
    Json(mut q): Json<Search>,
) -> ApiResult {
    let slot = admit(&app.searches, Duration::from_millis(20)).await?;
    let mut fallback = false;
    if let Some(model) = &app.embed
        && q.embedding.is_none()
        && !q.q.is_empty()
        && q.q.len() <= 2048
        && q.mode != Mode::Keyword
        && (q.mode != Mode::Auto || !q.q.contains('"'))
    {
        match model.run(vec![q.q.clone()]).await {
            Ok(mut v) => q.embedding = v.pop(),
            Err(_) if q.mode == Mode::Auto => fallback = true,
            Err(_) => {
                return Err(Error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "encoder unavailable",
                ));
            }
        }
    }
    let mut result = app
        .read(move |db| {
            let _slot = slot;
            if options.allow_index_lag {
                db.search_indexed(&q)
            } else {
                db.search(&q)
            }
        })
        .await?;
    if fallback {
        result["embedding_unavailable"] = json!(true);
    }
    Ok(Json(result))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Enrich {
    model: String,
    items: Vec<(Uuid, Vec<f32>)>,
}
async fn enrich(State(app): State<App>, Json(e): Json<Enrich>) -> ApiResult {
    Ok(Json(
        json!({"added":app.read(move|db|db.add_embeddings(&e.model,e.items)).await?}),
    ))
}

// Encode on the read worker. A suspended stream must not retain the
// parsed document tree or a second copy of the JSON text.
fn live_page(
    db: &Engine,
    id: Option<Uuid>,
    cursor: u64,
    summary: bool,
) -> Result<Vec<(u64, Event)>> {
    let (rows, key, name) = match id {
        Some(s) => (
            db.stream_page(s, cursor, if summary { 64 } else { 4 }, 128 << 10, summary)?,
            "depth",
            "entity",
        ),
        None => (db.changes(cursor, 64)?, "cursor", "change"),
    };
    rows.into_iter()
        .map(|row| {
            let next = row[key].as_u64().context("missing stream cursor")?;
            let event = Event::default()
                .id(next.to_string())
                .event(name)
                .json_data(row)?;
            Ok((next, event))
        })
        .collect()
}

async fn stream(
    app: App,
    id: Option<Uuid>,
    headers: HeaderMap,
    p: Page,
) -> Result<Response, Error> {
    let mut cursor = match headers.get("last-event-id") {
        Some(value) => value
            .to_str()
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or(Error(StatusCode::BAD_REQUEST, "invalid cursor"))?,
        None => p.after.unwrap_or(0),
    };
    let permit = app.streams.clone().try_acquire_owned().map_err(|_| BUSY)?;
    // Subscribe BEFORE reading the snapshot. A commit during catch-up either
    // appears in the page or leaves a pending wakeup (possibly both).
    let mut rx = app.signals.topic(id).subscribe();
    if let Some(session) = id
        && app.read(move |db| db.session_preview(session, 0)).await?["edited"] == true
    {
        return Err(Error(
            StatusCode::CONFLICT,
            "edited history, use /changes/stream",
        ));
    }
    let mut draining = app.draining.clone();
    let budget = app.stream_bytes.clone();
    let summary = p.summary.unwrap_or(false);
    let bodies = id.is_some() && !summary;
    let events = async_stream::try_stream! {
        let _permit = permit;
        loop {
            if *draining.borrow() { break }
            let read = app.read_page(bodies, move |db| live_page(db, id, cursor, summary));
            let page = match read.await {
                Ok(page) => page,
                // The stream has its own permit. Retry the same durable cursor
                // after admission times out, without losing a notification.
                Err(Error(StatusCode::SERVICE_UNAVAILABLE, _)) => continue,
                Err(_) => Err(std::io::Error::other("event read failed"))?,
            };
            if page.is_empty() {
                tokio::select! {
                    _ = draining.changed() => break,
                    result = rx.changed() => if result.is_err() { break }
                }
            }
            for (next, event) in page {
                cursor = next;
                yield event;
            }
        }
    };
    use tokio_stream::StreamExt;
    let mut response = Sse::new(events.map(|row: Result<Event, std::io::Error>| row))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
        .map(|body| transport::budget_stream(body, budget));
    response
        .headers_mut()
        .insert("x-accel-buffering", "no".parse().unwrap());
    Ok(response)
}
// Extractors and the router refuse a request in plain text or without a
// word. Give clients the same JSON body as every other error.
async fn explain(req: Request, next: Next) -> Response {
    let res = next.run(req).await;
    let json = |v: &header::HeaderValue| v.as_bytes().starts_with(b"application/json");
    if !res.status().is_client_error() || res.headers().get(header::CONTENT_TYPE).is_some_and(json)
    {
        return res;
    }
    let (mut parts, body) = res.into_parts();
    let text = to_bytes(body, 16 << 10).await.unwrap_or_default();
    let reason = match std::str::from_utf8(&text) {
        Ok(text) if !text.is_empty() => text,
        _ => parts.status.canonical_reason().unwrap_or("bad request"),
    };
    parts.headers.remove(header::CONTENT_TYPE);
    parts.headers.remove(header::CONTENT_LENGTH);
    let mut res = Json(json!({"error":reason})).into_response();
    *res.status_mut() = parts.status;
    res.headers_mut().extend(parts.headers);
    res
}
fn routes(app: App) -> Router {
    Router::new()
        .route(
            "/sessions",
            get(list).post(async |State(a): State<App>, Json(c): Json<Start>| {
                a.write(Write::Start(c)).await
            }),
        )
        .route(
            "/sessions/{id}",
            get(
                async |State(a): State<App>,
                       Path(id): Path<Uuid>,
                       Query(p): Query<Preview>|
                       -> ApiResult {
                    Ok(Json(
                        a.read(move |db| db.session_preview(id, p.latest.unwrap_or(10)))
                            .await?,
                    ))
                },
            ),
        )
        .route("/sessions/{id}/context", get(context))
        .route(
            "/sessions/{id}/entities",
            get(history).post(
                async |State(a): State<App>, Path(id): Path<Uuid>, Json(b): Json<Batch>| {
                    a.write(Write::Append(id, b)).await
                },
            ),
        )
        .route(
            "/entities/{id}",
            get(
                async |State(a): State<App>, Path(id): Path<Uuid>, Query(p): Query<Entity>| {
                    a.json_page(true, move |db| {
                        db.load_entity(id, p.embedding.unwrap_or(true))
                    })
                    .await
                },
            ),
        )
        .route(
            "/sessions/{id}/insert",
            post(
                async |State(a): State<App>, Path(id): Path<Uuid>, Json(x): Json<Insert>| {
                    a.write(Write::Insert(id, Box::new(x))).await
                },
            ),
        )
        .route(
            "/sessions/{id}/update",
            post(
                async |State(a): State<App>, Path(id): Path<Uuid>, Json(p): Json<Update>| {
                    a.write(Write::Update(id, p)).await
                },
            ),
        )
        .route(
            "/entities/{id}/metadata",
            post(
                async |State(a): State<App>, Path(id): Path<Uuid>, Json(p): Json<Patch>| {
                    a.write(Write::Patch(id, p)).await
                },
            ),
        )
        .route("/search", post(search))
        .route("/embeddings", post(enrich))
        .route("/changes", get(changes))
        .route(
            "/revision",
            get(async |State(a): State<App>| -> ApiResult {
                Ok(Json(json!({"revision":a.read(Engine::revision).await?})))
            }),
        )
        .route(
            "/stats",
            get(async |State(a): State<App>| -> ApiResult {
                Ok(Json(a.read(Engine::stats).await?))
            }),
        )
        .route(
            "/changes/stream",
            get(
                async |State(a): State<App>, headers: HeaderMap, Query(p): Query<Page>| {
                    stream(a, None, headers, p).await
                },
            ),
        )
        .route(
            "/sessions/{id}/stream",
            get(
                async |State(a): State<App>,
                       Path(id): Path<Uuid>,
                       headers: HeaderMap,
                       Query(p): Query<Page>| stream(a, Some(id), headers, p).await,
            ),
        )
        .layer(middleware::from_fn(explain))
        .layer(DefaultBodyLimit::max(MAX_REQUEST))
        // Account for serialized bytes before compression can hide the size.
        .layer(middleware::from_fn_with_state(app.clone(), auth))
        .layer(
            CompressionLayer::new()
                .gzip(true)
                .quality(CompressionLevel::Fastest)
                .compress_when(DefaultPredicate::new().and(SizeAbove::new(1024))),
        )
        .route("/health", get(async || "ok"))
        .route(
            "/ready",
            get(async |State(app): State<App>| {
                if *app.draining.borrow() || app.tx.is_closed() || !app.db.writer_available() {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::OK
                }
            }),
        )
        .with_state(app)
}

fn setting(name: &str, fallback: &str) -> Result<String> {
    match env::var(name) {
        Ok(value) if !value.is_empty() => Ok(value),
        Err(env::VarError::NotUnicode(_)) => anyhow::bail!("{name} must be UTF-8"),
        _ => Ok(fallback.to_owned()),
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("register SIGTERM");
        tokio::select! { _=term.recv()=>{}, _=tokio::signal::ctrl_c()=>{} }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

// Container probe uses the shipped binary so the runtime needs no shell tools.
async fn probe() -> Result<()> {
    let mut addr = setting("LF_LISTEN", "127.0.0.1:7484")?.parse::<std::net::SocketAddr>()?;
    if addr.ip().is_unspecified() {
        addr.set_ip(if addr.is_ipv4() {
            std::net::Ipv4Addr::LOCALHOST.into()
        } else {
            std::net::Ipv6Addr::LOCALHOST.into()
        });
    }
    let response = transport::private_client()
        .timeout(Duration::from_secs(3))
        .build()?
        .get(format!("http://{addr}/ready"))
        .send()
        .await?;
    ensure!(response.status() == StatusCode::OK, "server not ready");
    Ok(())
}

const USAGE: &str = "usage: linkedflow-server [serve|ready|stats|space|maintain|compact|verify|flush-index|--version]";

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let cmd = env::args().nth(1);
    let serve = match cmd.as_deref() {
        Some("--help" | "-h" | "help") => {
            println!("{USAGE}");
            return Ok(());
        }
        Some("--version" | "-V") => {
            println!("linkedflow-server {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Some("ready") => return probe().await,
        None | Some("serve") => true,
        Some("verify" | "stats" | "space" | "maintain" | "compact" | "flush-index") => false,
        _ => anyhow::bail!(USAGE),
    };
    let mut options = Options {
        embedding_model: setting("LF_EMBED_MODEL", "external-384")?,
        ..Default::default()
    };
    let cache =
        setting("LF_CACHE_MIB", &(options.cache_bytes >> 20).to_string())?.parse::<usize>()?;
    let sketches = setting(
        "LF_SKETCH_CACHE_MIB",
        &(options.sketch_cache_bytes >> 20).to_string(),
    )?
    .parse::<usize>()?;
    let cold = setting("LF_COLD_CACHE_MIB", "16")?.parse::<usize>()?;
    let segment = setting("LF_SEGMENT_MIB", "32")?.parse::<u64>()?;
    ensure!(
        (1..=4096).contains(&cache)
            && sketches <= 4096
            && cold <= 1024
            && (1..=256).contains(&segment),
        "invalid cache or segment size"
    );
    options.sketch_cache_bytes = sketches << 20;
    options.cold_cache_bytes = cold << 20;
    options.cache_bytes = cache << 20;
    options.segment_bytes = segment << 20;
    let directory = setting("LF_ARCHIVE_DIR", "")?;
    if !directory.is_empty() {
        options.archive = Some(Arc::new(Directory(directory.into())));
    }
    let bucket = setting("LF_BUCKET", "")?;
    #[cfg(feature = "s3")]
    let (stop_archive, archive_stopped) = watch::channel(());
    if !bucket.is_empty() {
        ensure!(options.archive.is_none(), "choose one archive");
        #[cfg(feature = "s3")]
        {
            options.archive = Some(Arc::new(s3::S3::new(bucket, archive_stopped)?));
        }
        #[cfg(not(feature = "s3"))]
        anyhow::bail!("rebuild with --features s3");
    }
    let archive = options.archive.is_some();
    let path = setting("LF_DATA", "data/rust.lfdb")?;
    let pin = match setting("LF_EXPECTED_STORE_ID", "")? {
        s if s.is_empty() => None,
        s => Some(s.parse::<Uuid>().context("invalid LF_EXPECTED_STORE_ID")?),
    };
    let require_existing = setting("LF_REQUIRE_EXISTING", "false")?
        .parse::<bool>()
        .context("LF_REQUIRE_EXISTING must be true or false")?;
    let defer_text_index = setting("LF_DEFER_TEXT_INDEX", "false")?
        .parse::<bool>()
        .context("LF_DEFER_TEXT_INDEX must be true or false")?;
    // Opening can initialize a store or recover its log. Validate the serving
    // configuration first, while keeping offline tools independent of it.
    let server = if serve {
        let tokens = Tokens::load()?;
        let embed = embeddings::Model::from_env(&options.embedding_model)?;
        let age = if archive {
            let hours = setting("LF_HOT_HOURS", "24")?
                .parse::<u64>()
                .context("invalid LF_HOT_HOURS")?;
            Some(Duration::from_secs(
                hours.checked_mul(3600).context("LF_HOT_HOURS too large")?,
            ))
        } else {
            None
        };
        let listener = tokio::net::TcpListener::bind(setting("LF_LISTEN", "127.0.0.1:7484")?)
            .await
            .context("cannot bind LF_LISTEN")?;
        Some((tokens, embed, age, listener))
    } else {
        None
    };
    let db = Arc::new(if let Some(store) = pin {
        Engine::open_pinned(path, options, store)?
    } else if !serve || require_existing {
        Engine::open_existing_with_options(path, options)?
    } else {
        Engine::with_options(path, options)?
    });
    match cmd.as_deref() {
        Some("verify") => {
            println!(
                "verified {} entities",
                spawn_blocking(move || db.verify()).await??
            );
            return Ok(());
        }
        Some("flush-index") => {
            let cursor = spawn_blocking(move || db.flush_text_index()).await??;
            println!("{}", json!({"indexed_through":cursor}));
            return Ok(());
        }
        Some("maintain") => {
            let mut db = Arc::into_inner(db).unwrap();
            println!("{}", db.maintain()?);
            return Ok(());
        }
        Some("compact") => {
            let mut db = Arc::into_inner(db).unwrap();
            println!("compacted: {}", db.compact()?);
            return Ok(());
        }
        Some("space") => {
            println!("{}", db.space()?);
            return Ok(());
        }
        Some("stats") => {
            println!("{}", db.stats()?);
            return Ok(());
        }
        None | Some("serve") => {}
        _ => unreachable!("commands validated before opening the store"),
    }
    let (tokens, embed, age, listener) = server.context("missing server settings")?;
    db.check_local_segments()?;
    let (drain, draining) = watch::channel(false);
    let mut workers = tokio::task::JoinSet::new();
    if let Some(age) = age {
        let db = db.clone();
        workers.spawn(async move {
            loop {
                let d = db.clone();
                match blocking(move || d.archive_one(age)).await {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(e) => log!("archive failed, retrying: {e:#}"),
                }
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
        });
    }
    let mode = StoreMode {
        require_store: pin.is_some(),
        archive,
        defer_text_index,
    };
    let (app, writer) = start(db, mode, tokens, embed, draining);
    workers.spawn(text_index::worker(
        app.db.clone(),
        app.signals.all.subscribe(),
    ));
    if let Some(model) = &app.embed {
        workers.spawn(model.clone().worker(app.clone()));
    }
    log!("LinkedFlow DB listening on {}", listener.local_addr()?);
    listen::serve(listener, routes(app), async move {
        shutdown_signal().await;
        drain.send_replace(true);
    })
    .await;
    // Cancelling an async worker alone cannot interrupt its blocking
    // archive calls. End retries once the HTTP drain has finished.
    #[cfg(feature = "s3")]
    drop(stop_archive);
    // Drop the last queue senders, then finish even if a client disconnected
    // between submitting a write and receiving its acknowledgement.
    workers.shutdown().await;
    spawn_blocking(move || writer.join())
        .await?
        .map_err(|_| anyhow::anyhow!("writer thread panicked"))?;
    Ok(())
}
