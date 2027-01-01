//! Deterministic synthetic 1 KiB messages, shared by the ingestion and mixed
//! benchmarks. Each benchmark is a program in src/bin (docs/benchmarks.md).
use linkedflow::{DIM, Event, State};
use serde_json::json;
use uuid::Uuid;

pub const BODY: usize = 1024;

const TOPICS: [&str; 8] = [
    "billing", "router", "catalog", "metrics", "queue", "storage", "worker", "gateway",
];
pub fn id(n: u64) -> Uuid {
    Uuid::from_bytes(
        blake3::hash(&n.to_le_bytes()).as_bytes()[..16]
            .try_into()
            .unwrap(),
    )
}
pub fn topic(seed: &[u8]) -> &'static str {
    TOPICS[seed[0] as usize % TOPICS.len()]
}
pub fn vector(seed: &[u8]) -> Vec<f32> {
    let mut bytes = [0; DIM];
    blake3::Hasher::new()
        .update(seed)
        .finalize_xof()
        .fill(&mut bytes);
    bytes.into_iter().map(|v| v as f32 / 128.0 - 1.0).collect()
}
pub fn event(n: u64, vectors: bool) -> Event {
    let id = id(n);
    let seed = id.as_bytes();
    let topic = topic(seed);
    let mut body = format!(
        "Investigate the intermittent {topic} integration failure. \
         Trace request{n:016x} through src/{topic}/client.rs.\n\
         Keep retries bounded and preserve the original request identifier across attempts. \
         Verify the regression case before merging.\n\
         $ cargo test --release --test {topic} -- --nocapture\n"
    );
    for (i, byte) in seed.iter().enumerate() {
        let component = TOPICS[*byte as usize % TOPICS.len()];
        body.push_str(&format!(
            "test {topic}::{component}::retry_after_timeout_{i} ... ok ({byte} ms)\n"
        ));
    }
    body.truncate(BODY);
    assert_eq!(body.len(), BODY);
    Event {
        id,
        kind: if n.is_multiple_of(3) {
            "assistant"
        } else {
            "tool"
        }
        .into(),
        body: body.into(),
        meta: json!({"authorId":format!("agent{}",seed[1]),"component":topic,"attempt":n%4}),
        embedding: vectors.then(|| vector(seed)),
        added_at: None,
        state: State::Running,
    }
}
