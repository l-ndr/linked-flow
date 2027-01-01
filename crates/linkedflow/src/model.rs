//! The requests and stored records, and the limits checked before a write
//! is admitted. Requests use camel case in JSON and reject unknown fields.
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

/// Coordinates per document or query embedding.
pub const DIM: usize = 384;
/// Maximum serialized bytes per write command.
pub const MAX_REQUEST: usize = 4 << 20;
/// Maximum combined serialized command bytes in a commit group.
pub const MAX_GROUP: usize = 16 << 20;

/// A command-level error. Other commands in a commit group can still succeed.
#[derive(Debug, thiserror::Error)]
pub enum Fault {
    /// Nothing has this ID.
    #[error("unknown {0}")]
    Missing(&'static str),
    /// The request breaks a rule or a limit.
    #[error("{0}")]
    Invalid(&'static str),
    /// The store has moved on since the caller read it.
    #[error("{0}")]
    Conflict(&'static str),
}

pub(crate) fn require(valid: bool, message: &'static str) -> Result<()> {
    if !valid {
        return Err(Fault::Invalid(message).into());
    }
    Ok(())
}
pub(crate) fn now() -> i64 {
    Utc::now().timestamp_micros()
}
pub(crate) fn date(at: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(at).expect("valid timestamp")
}
pub(crate) fn time(input: Option<DateTime<Utc>>, fallback: i64) -> i64 {
    input
        .map(|t| t.timestamp_micros().min(fallback))
        .unwrap_or(fallback)
}

/// Agent status. The waiting feed selects sessions in [`State::Waiting`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    /// No turn in progress.
    #[default]
    Idle,
    /// Working on a turn.
    Running,
    /// Needs input from a person.
    Waiting,
    /// Finished.
    Done,
    /// Stopped by an error.
    Error,
}

/// An immutable body with a caller-assigned ID and initial metadata.
/// Supply a stable ID across retries. Metadata can be edited with [`Patch`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Event {
    /// Unique in the store and the same on every retry.
    pub id: Uuid,
    /// 1 to 64 of `a-z 0-9 _ . -`, starting with a letter. `message`, `user` and
    /// `assistant` without a vector are queued for one.
    pub kind: String,
    /// Any JSON but null, up to 1,024,000 bytes.
    pub body: Value,
    /// A JSON object of up to 4,096 bytes.
    #[serde(default = "empty_meta")]
    pub meta: Value,
    /// Defaults to now. A later time is set to now.
    pub added_at: Option<DateTime<Utc>>,
    /// [`DIM`] coordinates from the store's model.
    pub embedding: Option<Vec<f32>>,
    /// The session takes the state of its last event.
    #[serde(default)]
    pub state: State,
}

fn empty_meta() -> Value {
    json!({})
}
fn required_head<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Uuid>, D::Error> {
    Option::<Uuid>::deserialize(d)
}
/// Append 1 to 100 events in order. Set `expected_head` to the current head,
/// or `None` for an empty session. JSON callers must include `expectedHead`.
#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Batch {
    /// Last event the caller knows of.
    #[serde(deserialize_with = "required_head")]
    pub expected_head: Option<Uuid>,
    /// The events, oldest first.
    pub entities: Vec<Event>,
    /// Checked against the store's model.
    pub embedding_model: Option<String>,
}

/// A single command accepted by [`crate::Engine::write`].
#[derive(Debug, Clone)]
pub enum Write {
    /// Create a session or a fork.
    Start(Start),
    /// Add a missing event inside a session.
    Insert(Uuid, Box<Insert>),
    /// Change the metadata of an entity.
    Patch(Uuid, Patch),
    /// Change the scope or state of a session.
    Update(Uuid, Update),
    /// Add events to the end of a session.
    Append(Uuid, Batch),
}

/// In the embedded engine, `Auto` chooses retrieval channels from the
/// supplied text and vector. It never invokes an encoder.
#[derive(Debug, Default, Serialize, Deserialize, Copy, Clone, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Whatever the query has: text, a vector or both.
    #[default]
    Auto,
    /// Text only.
    Keyword,
    /// Vector only.
    Semantic,
    /// Text and vector together.
    Hybrid,
}

/// Ranked entity and session search. Scope fields filter results in the
/// current snapshot. The caller enforces access controls.
#[derive(Debug, Default, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Search {
    /// Current organization of the session.
    pub org_id: Option<String>,
    /// Current owner of the session.
    #[serde(alias = "userId")]
    pub owner_id: Option<String>,
    /// `authorId` in the event metadata.
    pub author_id: Option<String>,
    /// Exact matches on indexed top-level scalar metadata, combined with AND.
    pub filters: std::collections::BTreeMap<String, Value>,
    /// Which indexes to use.
    pub mode: Mode,
    /// Words that must all match, with quoted phrases.
    pub q: String,
    /// Checked against the store's model.
    pub embedding_model: Option<String>,
    /// Omit for exhaustive int8 scoring. A budget of 1..=32768 permits a
    /// signature shortlist. Small filtered sets can still use exact scoring.
    pub vector_candidates: Option<usize>,
    /// Lowest cosine of a vector match, from 0 to 1.
    pub min_similarity: Option<f32>,
    /// Query vector of [`DIM`] coordinates.
    pub embedding: Option<Vec<f32>>,
    /// Exclusive event time cutoff.
    pub before: Option<DateTime<Utc>>,
    /// Recency bonus half-life. Defaults to 14 days.
    pub half_life_days: Option<f64>,
    /// Maximum results per list, from 1 to 100. Defaults to 20.
    pub limit: Option<usize>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub(crate) struct Manifest {
    pub version: u8,
    pub model: String,
    pub store: Uuid,
    pub seq: u64,
    pub segment: u64,
    pub tail: u64,
    pub last_append: i64,
    pub archived: u64,
    /// Body text waits in the indexing queue.
    pub pending_text: bool,
}
#[derive(Debug, Serialize, Deserialize, Clone)]
pub(crate) struct Session {
    pub id: Uuid,
    pub title: String,
    pub base: Option<Uuid>,
    pub origin: Option<Uuid>,
    pub inherited: u64,
    pub head: Option<Uuid>,
    pub depth: u64,
    pub state: State,
    pub updated: i64,
    pub latest: Vec<u64>,
    pub org_id: Option<String>,
    pub owner_id: Option<String>,
    pub revision: u64,
    pub tree: crate::session::order::Tree,
    pub edited: bool,
}
impl Session {
    pub fn summary(&self) -> Value {
        json!({"revision":self.revision,"org_id":self.org_id,"owner_id":self.owner_id,"edited":self.edited,"id":self.id,"title":self.title,"base":self.base,"head":self.head,
          "depth":self.depth,"updated_at":date(self.updated),"state":self.state,
          "needs_input":self.state==State::Waiting})
    }
}
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Location {
    pub segment: u64,
    pub offset: u64,
    pub size: u32,
    pub start: u32,
    pub len: u32,
}
// Postcard stores fields by position, so their order is part of the catalog
// format, and both string types encode the same. The vector scan
// borrows both strings from the event guard instead of allocating copies.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Record<S = String> {
    pub id: Uuid,
    pub session: Uuid,
    pub parent: Option<Uuid>,
    pub depth: u64,
    pub kind: S,
    pub state: State,
    pub at: i64,
    pub hash: [u8; 32],
    pub loc: Location,
    pub vector: bool,
}
impl Record {
    // The on-disk postcard prefix is (entity ID, original session ID).
    pub fn identity(bytes: &[u8]) -> Result<(Uuid, Uuid)> {
        Ok(postcard::take_from_bytes(bytes)?.0)
    }
}
impl<S: Serialize> Record<S> {
    pub fn summary_at(&self, session: Uuid, depth: u64, preview: Option<&String>) -> Value {
        json!({"id":self.id,"session_id":session,"depth":depth,"parent":self.parent,
          "added_at":date(self.at),"kind":self.kind,"state":self.state,"needs_input":self.state==State::Waiting,
          "preview":preview.map_or("", |text| text)})
    }
}

// Size admission must not duplicate every queued request in memory.
#[derive(Default)]
struct Size(usize);
impl std::io::Write for Size {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// Embedded callers can construct Values deeper than serde_json can read.
// Its default reader accepts 127 nested containers. Bodies occupy one
// additional level in the persisted [body, metadata] frame envelope.
const JSON_DEPTH: u8 = 127;
fn check_depth(value: &Value, remaining: u8) -> Result<()> {
    let next = || {
        remaining
            .checked_sub(1)
            .ok_or(Fault::Invalid("JSON nesting too deep"))
    };
    match value {
        Value::Array(items) => {
            let depth = next()?;
            items.iter().try_for_each(|v| check_depth(v, depth))
        }
        Value::Object(fields) => {
            let depth = next()?;
            fields.values().try_for_each(|v| check_depth(v, depth))
        }
        _ => Ok(()),
    }
}
impl Event {
    fn check_depth(&self) -> Result<()> {
        check_depth(&self.body, JSON_DEPTH - 1)?;
        check_depth(&self.meta, JSON_DEPTH)
    }
}
impl Write {
    /// Validate nesting and measure the serialized payload for group admission.
    pub fn bytes(&self) -> Result<usize> {
        let mut size = Size::default();
        match self {
            Write::Start(c) => serde_json::to_writer(&mut size, c)?,
            Write::Insert(_, c) => {
                c.entity.check_depth()?;
                serde_json::to_writer(&mut size, c)?
            }
            Write::Patch(_, c) => {
                check_depth(&c.meta, JSON_DEPTH)?;
                serde_json::to_writer(&mut size, c)?
            }
            Write::Update(_, c) => serde_json::to_writer(&mut size, c)?,
            Write::Append(_, b) => {
                b.entities.iter().try_for_each(Event::check_depth)?;
                serde_json::to_writer(&mut size, b)?
            }
        }
        let bytes = size.0;
        require(bytes <= MAX_REQUEST, "batch exceeds 4 MiB")?;
        Ok(bytes)
    }
}

/// Create a session with an optional scope. For a pinned fork, set `from`
/// to the entity ID and `source` to the selected occurrence.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Start {
    /// 1 to 300 characters.
    pub title: String,
    /// Last event to share with the new fork.
    pub from: Option<Uuid>,
    /// Activity time of an imported session. Defaults to now.
    pub updated_at: Option<DateTime<Utc>>,
    /// Organization, or that of the source session.
    pub org_id: Option<String>,
    /// Owner, or that of the source session.
    #[serde(alias = "userId")]
    pub owner_id: Option<String>,
    /// Where `from` was seen. Without it, the position at which the event was recorded.
    pub source: Option<Position>,
}
/// One-based depth in a session's immutable order at a given revision.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Position {
    /// Session that shows the event.
    pub session_id: Uuid,
    /// Its revision.
    pub revision: u64,
    /// Position in that revision, from 1.
    pub depth: u64,
}
/// Insert one missing event between adjacent entities. Reuse the same
/// operation ID and request when retrying a lost acknowledgement.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Insert {
    /// Unique in the session, up to 128 bytes.
    pub operation_id: String,
    /// Session revision the positions refer to.
    pub expected_revision: u64,
    /// Event before the gap.
    pub after: Uuid,
    /// Event after the gap.
    pub before: Uuid,
    /// Depth of `after`.
    pub after_depth: u64,
    /// The missing event.
    pub entity: Event,
    /// Checked against the store's model.
    pub embedding_model: Option<String>,
}
/// Patch top-level metadata at the entity's metadata revision. JSON null
/// removes a field. The author ID is immutable. Forks share the edit.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Patch {
    /// Metadata revision, zero before the first patch.
    pub expected_revision: u64,
    /// Fields to set or remove.
    pub meta: Value,
}
/// Change a session's scope or state at its current session revision.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Update {
    /// New organization.
    pub org_id: Option<String>,
    /// Current session revision.
    pub expected_revision: u64,
    /// New owner.
    #[serde(alias = "userId")]
    pub owner_id: Option<String>,
    /// New state.
    pub state: Option<State>,
}
