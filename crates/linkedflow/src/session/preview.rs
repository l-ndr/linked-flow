//! Recent snippets are a projection, separate from immutable event records.
//! One bounded row per session, updated atomically with its order and head.
//! Key by sequence so repairs and forks cannot display a different
//! event's text. Cache misses never require archive I/O.

use crate::{
    model::{Event, Session},
    storage::{pack, unpack},
};
use anyhow::{Result, ensure};
use redb::{ReadTransaction, ReadableTable, TableDefinition as Def, WriteTransaction};
use serde_json::Value;
use uuid::Uuid;

pub(crate) const RECENT: Def<u128, &[u8]> = Def::new("recent_previews");
pub(crate) const LIMIT: usize = 10;
const CHARS: usize = 120;
type Entries = Vec<(u64, String)>;

fn encode(entries: &Entries, version: u8) -> Result<Vec<u8>> {
    let raw = pack(entries)?;
    // Even two short turns can share enough text to compress. Skip tiny
    // rows where the frame overhead usually consumes the savings.
    let threshold = match version {
        0..=8 => return Ok(raw),
        9 => 240,
        _ => 128,
    };
    if raw.len() >= threshold {
        let frame = zstd::bulk::compress(&raw, 1)?;
        if frame.len() < raw.len() {
            return Ok(frame);
        }
    }
    Ok(raw)
}

fn decode(bytes: &[u8]) -> Result<Entries> {
    // Raw rows begin with a Postcard count in 0..=10. Zstd starts with
    // 0x28. Bound expansion by the count, sequence and UTF-8 length fields.
    const MAX_ROW: usize = 1 + LIMIT * (10 + 2 + 4 * CHARS);
    if bytes.starts_with(&zstd::zstd_safe::MAGICNUMBER.to_le_bytes()) {
        unpack(&zstd::bulk::decompress(bytes, MAX_ROW)?)
    } else {
        unpack(bytes)
    }
}

pub(crate) fn text(body: &Value) -> String {
    let value = body
        .get("text")
        .or_else(|| body.get("output"))
        .unwrap_or(body);
    match value.as_str() {
        Some(s) => s.chars().take(CHARS).collect(),
        None => {
            // A UTF-8 scalar takes at most four bytes. Filling this slice
            // stops the serializer even for a megabyte of nested output.
            let mut buf = [0; CHARS * 4];
            let mut out = &mut buf[..];
            let result = serde_json::to_writer(&mut out, value);
            debug_assert!(result.is_ok() || out.is_empty());
            let used = CHARS * 4 - out.len();
            String::from_utf8_lossy(&buf[..used])
                .chars()
                .take(CHARS)
                .collect()
        }
    }
}

pub(crate) fn read(tx: &ReadTransaction, session: Uuid) -> Result<Entries> {
    Ok(tx
        .open_table(RECENT)?
        .get(session.as_u128())?
        .map(|v| decode(v.value()))
        .transpose()?
        .unwrap_or_default())
}

pub(crate) fn lookup(entries: &[(u64, String)], seq: u64) -> Option<&String> {
    entries
        .iter()
        .find(|(id, _)| *id == seq)
        .map(|(_, text)| text)
}

pub(crate) fn verify(tx: &ReadTransaction, session: &Session) -> Result<()> {
    let entries = read(tx, session.id)?;
    ensure!(entries.len() <= LIMIT, "too many previews");
    for (i, (seq, text)) in entries.iter().enumerate() {
        ensure!(
            session.latest.contains(seq)
                && lookup(&entries[..i], *seq).is_none()
                && text.chars().count() <= CHARS,
            "invalid cached preview"
        );
    }
    Ok(())
}

pub(crate) fn update(
    tx: &WriteTransaction,
    session: &Session,
    source: Uuid,
    start: u64,
    batch: &[Event],
    version: u8,
) -> Result<()> {
    let mut table = tx.open_table(RECENT)?;
    let mut entries: Entries = if batch.len() >= LIMIT {
        Vec::with_capacity(LIMIT)
    } else {
        table
            .get(source.as_u128())?
            .map(|v| decode(v.value()))
            .transpose()?
            .unwrap_or_default()
    };
    entries.retain(|(seq, _)| session.latest.contains(seq));
    for &seq in &session.latest {
        if let Some(index) = seq.checked_sub(start)
            && let Some(event) = batch.get(index as usize)
        {
            entries.push((seq, text(&event.body)));
        }
    }
    if !entries.is_empty() {
        table.insert(session.id.as_u128(), encode(&entries, version)?.as_slice())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn short_preview_rows_compress_only_when_smaller() -> Result<()> {
        let entries = vec![(10, "abcdefgh".repeat(10)), (11, "abcdefgh".repeat(10))];
        let raw = pack(&entries)?;
        assert!((128..240).contains(&raw.len()));
        assert_eq!(encode(&entries, 9)?, raw);
        let compressed = encode(&entries, 10)?;
        assert!(compressed.len() < raw.len());
        assert_eq!(decode(&compressed)?, entries);

        let distinct: Entries = vec![(1, ('!'..='~').collect()), (2, ('¡'..='¿').collect())];
        let raw = pack(&distinct)?;
        assert!((128..240).contains(&raw.len()));
        assert_eq!(encode(&distinct, 10)?, raw);
        Ok(())
    }

    #[test]
    fn mixed_preview_rows_preserve_text_and_bound_expansion() -> Result<()> {
        for entries in [vec![], vec![(1, "brief".to_owned())]] {
            let raw = encode(&entries, 9)?;
            assert_eq!(raw, pack(&entries)?);
            assert_eq!(decode(&raw)?, entries);
        }
        let entries: Entries = (0..LIMIT)
            .map(|i| (u64::MAX - i as u64, "🦀".repeat(CHARS)))
            .collect();
        let raw = pack(&entries)?;
        for version in [1, 8] {
            assert_eq!(encode(&entries, version)?, raw);
        }
        let frame = encode(&entries, 9)?;
        assert!(frame.len() < raw.len());
        assert_eq!(decode(&raw)?, entries);
        assert_eq!(decode(&frame)?, entries);
        assert!(decode(&frame[..frame.len() - 1]).is_err());
        let oversized = zstd::bulk::compress(&vec![0; raw.len() + 1], 1)?;
        assert!(decode(&oversized).is_err());
        Ok(())
    }

    #[test]
    fn structured_output_is_truncated_on_character_boundaries() {
        let body = json!({"output":["🦀".repeat(4000)]});
        assert_eq!(
            text(&body),
            body["output"]
                .to_string()
                .chars()
                .take(CHARS)
                .collect::<String>()
        );
    }
}
