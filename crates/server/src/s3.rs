//! Sealed segments in S3-compatible storage. Objects are created only if
//! absent and read by range, so a retried upload can never replace one.
use super::*;
use object_store::{
    ClientConfigKey, ClientOptions, GetOptions, ObjectStore, ObjectStoreExt, PutMode,
    aws::{AmazonS3, AmazonS3Builder, AmazonS3ConfigKey as Key, S3ConditionalPut},
    client::{HttpClient, HttpConnector},
    path::Path as ObjectPath,
};
use std::ffi::OsString;
use tokio::runtime::Handle;
use tokio_stream::{Stream, StreamExt};

const MAX_RANGE: usize = 8 << 20;

// S3 PUTs contain private data and signed headers. Even a temporary redirect
// must not replay the body to a different destination.
#[derive(Debug)]
struct ArchiveConnector;

impl HttpConnector for ArchiveConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        // object_store also builds separate clients for AWS credential providers.
        // IMDS and container credentials require HTTP on link-local addresses.
        let http = options
            .get_config_value(&ClientConfigKey::AllowHttp)
            .as_deref()
            == Some("true");
        let client = transport::private_client()
            .https_only(!http)
            .connect_timeout(Duration::from_secs(if http { 1 } else { 5 }))
            .timeout(Duration::from_secs(30))
            .http1_only()
            // Preserve the byte ranges in the stored representation.
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate()
            .build()
            .map_err(|source| object_store::Error::Generic {
                store: "S3",
                source: Box::new(source),
            })?;
        Ok(HttpClient::new(client))
    }
}

// object_store treats even an empty AWS_ACCESS_KEY_ID as a request for
// static credentials, which would disable workload identity under Compose.
fn aws_settings(vars: impl IntoIterator<Item = (OsString, OsString)>) -> Result<AmazonS3Builder> {
    let mut builder = AmazonS3Builder::new();
    for (name, value) in vars {
        let Some(name) = name.to_str().filter(|s| s.starts_with("AWS_")) else {
            continue;
        };
        let Ok(key) = name.to_ascii_lowercase().parse::<Key>() else {
            continue;
        };
        if value.is_empty() && matches!(key, Key::AccessKeyId | Key::SecretAccessKey | Key::Token) {
            continue;
        }
        builder = builder.with_config(key, value.to_str().context("AWS setting must be UTF-8")?);
    }
    let has = |key| builder.get_config_value(&key).is_some();
    let access = has(Key::AccessKeyId);
    ensure!(
        access == has(Key::SecretAccessKey) && (access || !has(Key::Token)),
        "incomplete static AWS credentials"
    );
    Ok(builder)
}

fn archive_builder(mut builder: AmazonS3Builder, endpoint: &str) -> Result<AmazonS3Builder> {
    // Credential providers opt into HTTP independently of the S3 store.
    // Restrict that exception to their own AWS metadata addresses.
    for (key, hosts) in [
        (Key::StsEndpoint, &[][..]),
        (
            Key::MetadataEndpoint,
            &["169.254.169.254", "[fd00:ec2::254]"],
        ),
        (
            Key::ContainerCredentialsFullUri,
            &["169.254.170.2", "169.254.170.23", "[fd00:ec2::23]"],
        ),
    ] {
        if let Some(value) = builder.get_config_value(&key) {
            transport::checked_endpoint(&value, hosts)?;
        }
    }
    if let Some(path) = builder.get_config_value(&Key::ContainerCredentialsRelativeUri) {
        ensure!(path.starts_with('/'), "invalid AWS credential path");
    }

    // AWS_ENDPOINT_URL_S3 overrides with_endpoint() in object_store. Select
    // one effective URL, validate it and pin it at the highest priority.
    let endpoint = (!endpoint.is_empty())
        .then(|| endpoint.to_owned())
        .or_else(|| builder.get_config_value(&Key::S3Endpoint))
        .or_else(|| builder.get_config_value(&Key::Endpoint));
    let mut options = ClientOptions::new();
    if let Some(endpoint) = endpoint {
        let url = transport::checked_endpoint(&endpoint, &["127.0.0.1", "localhost", "[::1]"])?;
        options = options.with_allow_http(url.scheme() == "http");
        builder = builder.with_config(Key::S3Endpoint, url.as_str().trim_end_matches('/'));
    }
    Ok(builder
        .with_client_options(options)
        .with_http_connector(ArchiveConnector)
        .with_skip_signature(false)
        .with_unsigned_payload(false)
        .with_conditional_put(S3ConditionalPut::ETagMatch))
}

pub struct S3 {
    runtime: Handle,
    store: AmazonS3,
    stopped: watch::Receiver<()>,
}
impl S3 {
    pub fn new(bucket: String, stopped: watch::Receiver<()>) -> Result<Self> {
        let builder = archive_builder(aws_settings(env::vars_os())?, &setting("LF_ENDPOINT", "")?)?;
        Ok(Self {
            runtime: Handle::current(),
            store: builder
                .with_bucket_name(bucket)
                .build()
                .map_err(archive_error)?,
            stopped,
        })
    }

    async fn read_range(&self, path: &ObjectPath, offset: u64, len: usize) -> Result<Vec<u8>> {
        ensure!(
            (1..=MAX_RANGE).contains(&len),
            "invalid archive range length"
        );
        let end = offset
            .checked_add(len as u64)
            .context("invalid archive offset")?;
        let options = GetOptions::new().with_range(Some(offset..end));
        let response = self
            .store
            .get_opts(path, options)
            .await
            .map_err(archive_error)?;
        ensure!(response.range == (offset..end), "invalid archive range");
        collect_range(response.into_stream(), len).await
    }
}

// object_store can include a URL, object name and response body in its
// error chain. Keep only a diagnosis safe for stderr and offline commands.
fn archive_error(error: object_store::Error) -> anyhow::Error {
    use object_store::Error::*;
    anyhow::Error::msg(match error {
        NotFound { .. } => "S3 object missing",
        PermissionDenied { .. } => "S3 access denied",
        Unauthenticated { .. } => "S3 authentication failed",
        NotSupported { .. } => "unsupported S3 operation",
        _ => "S3 request failed, check the endpoint and credentials",
    })
}

// Include retries and every comparison range in a single deadline.
async fn bounded<T>(
    mut stopped: watch::Receiver<()>,
    limit: Duration,
    operation: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::select! {
        biased;
        _ = stopped.changed() => anyhow::bail!("S3 operation cancelled during shutdown"),
        result = tokio::time::timeout(limit, operation) => result.context("S3 operation timed out")?,
    }
}

// Collect directly into the caller's Vec. Bound the actual stream as
// well as Content-Range, even for chunked or truncated responses.
async fn collect_range(
    mut body: impl Stream<Item = object_store::Result<axum::body::Bytes>> + Unpin,
    len: usize,
) -> Result<Vec<u8>> {
    let mut data = Vec::with_capacity(len);
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(archive_error)?;
        ensure!(chunk.len() <= len - data.len(), "oversized archive range");
        data.extend_from_slice(&chunk);
    }
    ensure!(data.len() == len, "truncated archive range");
    Ok(data)
}

impl linkedflow::Archive for S3 {
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        let path = ObjectPath::from(key);
        let payload = axum::body::Bytes::from(data);
        self.runtime.block_on(bounded(
            self.stopped.clone(),
            Duration::from_secs(120),
            async {
                match self
                    .store
                    .put_opts(&path, payload.clone().into(), PutMode::Create.into())
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(object_store::Error::AlreadyExists { .. }) => {
                        // A retried PUT may have succeeded before the reply was lost.
                        // Compare in bounded ranges only on this exceptional path.
                        ensure!(
                            self.store.head(&path).await.map_err(archive_error)?.size
                                == payload.len() as u64,
                            "archive key collision"
                        );
                        for (i, chunk) in payload.chunks(MAX_RANGE).enumerate() {
                            let offset = (i * MAX_RANGE) as u64;
                            let stored = self.read_range(&path, offset, chunk.len()).await?;
                            ensure!(stored == chunk, "archive key collision");
                        }
                        Ok(())
                    }
                    Err(err) => Err(archive_error(err)),
                }
            },
        ))
    }
    fn range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        self.runtime.block_on(bounded(
            self.stopped.clone(),
            Duration::from_secs(30),
            self.read_range(&ObjectPath::from(key), offset, len),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optional_compose_credentials_do_not_mask_workload_identity() -> Result<()> {
        let vars = |id: &str, secret: &str, token: &str| {
            [
                ("AWS_ACCESS_KEY_ID", id),
                ("AWS_SECRET_ACCESS_KEY", secret),
                ("AWS_SESSION_TOKEN", token),
                ("AWS_REGION", "us-east-1"),
            ]
            .map(|(name, value)| (OsString::from(name), OsString::from(value)))
        };
        let role = aws_settings(vars("", "", ""))?;
        for key in [Key::AccessKeyId, Key::SecretAccessKey, Key::Token] {
            assert!(role.get_config_value(&key).is_none());
        }
        assert_eq!(
            role.get_config_value(&Key::Region).as_deref(),
            Some("us-east-1")
        );
        let static_keys = aws_settings(vars("test", "secret", ""))?;
        assert_eq!(
            static_keys.get_config_value(&Key::AccessKeyId).as_deref(),
            Some("test")
        );
        assert!(static_keys.get_config_value(&Key::Token).is_none());
        assert!(aws_settings(vars("test", "", "")).is_err());
        assert!(aws_settings(vars("", "secret", "")).is_err());
        assert!(aws_settings(vars("", "", "token")).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn allows_https_and_literal_loopback() {
        for endpoint in [
            "https://objects.example.org:8443/archive/",
            "http://127.0.0.1:9000",
            "http://localhost",
            "http://[::1]:9000",
        ] {
            let builder = archive_builder(AmazonS3Builder::new(), endpoint).unwrap();
            assert_eq!(
                builder.get_config_value(&Key::S3Endpoint).as_deref(),
                Some(endpoint.trim_end_matches('/'))
            );
            assert_eq!(
                builder.get_config_value(&Key::Client(ClientConfigKey::AllowHttp)),
                Some(endpoint.starts_with("http:").to_string())
            );
            builder
                .with_bucket_name("archive")
                .with_access_key_id("test")
                .with_secret_access_key("test")
                .build()
                .unwrap();
        }
    }

    #[test]
    fn rejects_ambiguous_or_unsafe_endpoints() {
        for endpoint in [
            "http://objects.example.org",
            "http://127.0.0.1:123@objects.example.org",
            "http://localhost.example.org",
            "http://127.0.0.2",
            "http://127.1",
            "http://[::ffff:127.0.0.1]",
            "http://localhost:0",
            "http://local\nhost",
            "http:///localhost",
            "ftp://localhost",
            "https://a:secret@objects.example.org",
            "https://objects.example.org/?key=secret",
            "https://objects.example.org/#secret",
        ] {
            let err = archive_builder(AmazonS3Builder::new(), endpoint).unwrap_err();
            assert!(!format!("{err:#}").contains("secret"));
        }
    }

    #[test]
    fn credential_providers_keep_link_local_http_separate_from_archive_urls() {
        let metadata = "http://169.254.169.254";
        let builder = AmazonS3Builder::new()
            .with_config(Key::MetadataEndpoint, metadata)
            .with_config(
                Key::ContainerCredentialsFullUri,
                "http://169.254.170.23/v1/credentials",
            );
        assert!(archive_builder(builder.clone(), "").is_ok());
        assert!(archive_builder(builder, metadata).is_err());
        for key in [
            Key::StsEndpoint,
            Key::MetadataEndpoint,
            Key::ContainerCredentialsFullUri,
            Key::ContainerCredentialsRelativeUri,
        ] {
            let inherited = AmazonS3Builder::new().with_config(key, "http://remote.example.org");
            assert!(archive_builder(inherited, "").is_err());
        }
    }

    #[test]
    fn inherited_options_cannot_weaken_or_override_the_archive_transport() {
        for key in [Key::Endpoint, Key::S3Endpoint] {
            let inherited = AmazonS3Builder::new()
                .with_config(key, "http://remote.example.org")
                .with_skip_signature(true)
                .with_unsigned_payload(true)
                .with_client_options(
                    ClientOptions::new()
                        .with_allow_http(true)
                        .with_allow_invalid_certificates(true),
                );
            assert!(archive_builder(inherited.clone(), "").is_err());
            let pinned = archive_builder(inherited, "https://storage.example.org").unwrap();
            assert_eq!(
                pinned.get_config_value(&Key::S3Endpoint).as_deref(),
                Some("https://storage.example.org")
            );
            for key in [
                Key::Client(ClientConfigKey::AllowHttp),
                Key::Client(ClientConfigKey::AllowInvalidCertificates),
                Key::SkipSignature,
                Key::UnsignedPayload,
            ] {
                assert_eq!(pinned.get_config_value(&key).as_deref(), Some("false"));
            }
        }
    }

    #[tokio::test]
    async fn enforces_exact_range_even_across_chunks() {
        let chunks = || tokio_stream::iter([Ok("abc".into()), Ok("de".into())]);
        assert_eq!(collect_range(chunks(), 5).await.unwrap(), b"abcde");
        assert!(collect_range(chunks(), 4).await.is_err());
        assert!(collect_range(chunks(), 6).await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_and_deadline_bound_archive_work() {
        let (stop, stopped) = watch::channel(());
        let limit = Duration::from_secs(30);
        let pending = std::future::pending::<Result<()>>;
        let start = tokio::time::Instant::now();
        let timeout = bounded(stopped.clone(), limit, pending())
            .await
            .unwrap_err();
        assert!(timeout.to_string().contains("timed out"));
        assert_eq!(start.elapsed(), limit);

        let cancel = async {
            tokio::task::yield_now().await;
            drop(stop);
        };
        let (result, ()) = tokio::join!(bounded(stopped, limit, pending()), cancel);
        assert!(result.unwrap_err().to_string().contains("shutdown"));
        assert_eq!(start.elapsed(), limit);
    }

    #[tokio::test]
    async fn provider_diagnostics_do_not_reach_logs() {
        let error = object_store::Error::PermissionDenied {
            path: "private-path".into(),
            source: "private-provider-response".into(),
        };
        let failed = tokio_stream::iter([Err(error)]);
        let err = collect_range(failed, 5).await.unwrap_err();
        assert_eq!(format!("{err:#}"), "S3 access denied");
    }
}
