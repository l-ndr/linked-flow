//! The optional encoder: an OpenAI-compatible endpoint on loopback or the
//! Compose sidecar, asked for query vectors and for the vectors of events
//! that arrived without one.
use super::*;
use reqwest::{Client, Url};
#[derive(Clone)]
pub struct Model {
    client: Client,
    url: Url,
    name: String,
    slots: Arc<Semaphore>,
}
#[derive(Deserialize)]
struct ResponseBody {
    data: Vec<Item>,
}
#[derive(Deserialize)]
struct Item {
    index: usize,
    embedding: Vec<f32>,
}

fn endpoint(address: &str) -> Result<Url> {
    let url = transport::checked_endpoint(address, &["127.0.0.1", "localhost", "[::1]", "encoder"])
        .context("invalid LF_EMBED_URL")?;
    ensure!(
        url.scheme() == "http",
        "use the private local embedding sidecar"
    );
    Ok(url)
}

impl Model {
    pub fn from_env(model: &str) -> Result<Option<Self>> {
        let address = setting("LF_EMBED_URL", "")?;
        if address.is_empty() {
            return Ok(None);
        }
        ensure!(
            model != "external-384",
            "set LF_EMBED_MODEL for automatic embeddings"
        );
        let url = endpoint(&address)?;
        let client = transport::private_client()
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Some(Self {
            client,
            url,
            name: model.into(),
            slots: Arc::new(Semaphore::new(3)),
        }))
    }
    pub async fn run(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>> {
        let _permit = self.slots.try_acquire()?;
        let mut response = self
            .client
            .post(self.url.clone())
            .json(&json!({"input":texts,"model":self.name}))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        ensure!(
            response.status().is_success(),
            "encoder returned HTTP {}",
            response.status().as_u16()
        );
        // Bound even a chunked response before deserializing the sidecar output.
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?
        {
            ensure!(
                body.len() + chunk.len() <= 512 * 1024,
                "embedding response too large"
            );
            body.extend_from_slice(&chunk);
        }
        let mut data = serde_json::from_slice::<ResponseBody>(&body)
            .map_err(|_| anyhow::anyhow!("invalid embedding response"))?
            .data;
        data.sort_unstable_by_key(|v| v.index);
        ensure!(data.len() == texts.len(), "wrong count");
        data.into_iter()
            .enumerate()
            .map(|(i, v)| {
                ensure!(
                    v.index == i
                        && v.embedding.len() == linkedflow::DIM
                        && v.embedding.iter().all(|x| x.is_finite() && x.abs() < 1e20)
                        && v.embedding.iter().any(|x| x.abs() > 1e-8),
                    "invalid embedding"
                );
                Ok(v.embedding)
            })
            .collect()
    }
    pub async fn worker(self, app: App) {
        let mut changes = app.signals.all.subscribe();
        loop {
            let result = async {
                let pending = app
                    .read_page(true, |db| db.pending_embeddings(16))
                    .await
                    .map_err(|_| anyhow::anyhow!("queue unavailable"))?;
                if pending.is_empty() {
                    return Ok::<_, anyhow::Error>(false);
                }
                let vectors = self
                    .run(pending.iter().map(|e| e.text.clone()).collect())
                    .await?;
                let pairs = pending.into_iter().map(|e| e.id).zip(vectors).collect();
                let model = self.name.clone();
                app.read(move |db| db.add_embeddings(&model, pairs))
                    .await
                    .map_err(|_| anyhow::anyhow!("index unavailable"))?;
                Ok(true)
            }
            .await;
            match result {
                Ok(true) => continue,
                Ok(false) => {
                    if changes.changed().await.is_err() {
                        return;
                    }
                }
                Err(e) => {
                    log!("embedding failed, retrying in 10s: {e:#}");
                    tokio::time::sleep(Duration::from_secs(10)).await
                }
            }
        }
    }
}

#[test]
fn local_endpoints_refuse_credentials_and_queries() {
    for host in ["127.0.0.1", "[::1]", "localhost", "encoder"] {
        endpoint(&format!("http://{host}:7486/v1/embeddings")).unwrap();
    }
    for value in [
        "http://sentinel@encoder:7486",
        "http://user:sentinel@localhost:7486",
        "http://127.0.0.1:7486?sentinel",
        "http://encoder:7486/#sentinel",
        "https://example.org",
        "http://127.1",
    ] {
        let error = endpoint(value).unwrap_err();
        assert!(!format!("{error:#}").contains("sentinel"));
    }
}

#[tokio::test]
async fn redirects_never_supply_vectors_or_receive_transcripts() -> Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let model = Model {
        client: transport::private_client()
            .timeout(Duration::from_secs(5))
            .build()?,
        url: endpoint(&format!("http://localhost:{}/embed", addr.port()))?,
        name: "fixture".into(),
        slots: Arc::new(Semaphore::new(1)),
    };
    // A plausible response body must only be used on a successful status.
    let app = Router::new().route(
        "/embed",
        post(async || {
            (
                StatusCode::TEMPORARY_REDIRECT,
                [(header::LOCATION, "/other")],
                Json(json!({"data":[{"index":0,"embedding":vec![1.0; linkedflow::DIM]}]})),
            )
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let result = model.run(vec!["synthetic".into()]).await;
    server.abort();
    assert_eq!(result.unwrap_err().to_string(), "encoder returned HTTP 307");
    Ok(())
}
