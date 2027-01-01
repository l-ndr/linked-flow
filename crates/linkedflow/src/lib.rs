//! Embedded session storage with durable appends, revisioned forks and hybrid search.
//!
//! Open a directory once. Share the [`Engine`] between threads for snapshot reads
//! and grouped writes. Callers handle authorization, embedding inference and
//! agent execution. The local CLI uses the same directory format.
//!
//! ```
//! use linkedflow::{Batch, Engine, Event, Search, Start, State, Write};
//! use serde_json::json;
//! use uuid::Uuid;
//!
//! # fn main() -> anyhow::Result<()> {
//! let path = "work.lfdb";
//! # let root = tempfile::tempdir()?;
//! # let path = root.path().join(path);
//! let db = Engine::open(path)?;
//! let session = db.write(Write::Start(Start {
//!     title: "Delivery".into(),
//!     ..Default::default()
//! }))?;
//! let id = Uuid::new_v4();
//! db.write(Write::Append(serde_json::from_value(session["id"].clone())?, Batch {
//!     expected_head: None,
//!     entities: vec![Event {
//!         id, kind: "user".into(), body: json!("Check the retry policy"),
//!         meta: json!({}), state: State::Idle, added_at: None, embedding: None,
//!     }],
//!     embedding_model: None,
//! }))?;
//! let hits = db.search(&Search { q: "retry".into(), ..Default::default() })?;
//! assert_eq!(hits["entities"][0]["id"], json!(id));
//! # Ok(())
//! # }
//! ```
#![warn(missing_docs)]

mod engine;
mod model;
mod read;
mod search;
mod session;
mod storage;
#[cfg(test)]
mod tests;

pub use engine::{Engine, Options};
pub use model::*;
pub use search::{EmbeddingInput, TextIndexStatus};
pub use storage::{Archive, Directory};
