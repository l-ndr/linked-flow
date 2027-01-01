//! Each sealed run shares four minima. An ordinal addresses the timestamp,
//! sequence, document and encoded age directly, even if a column is constant.
use super::{Batch, MAX_LISTS};
use anyhow::{Context, Result, ensure};
use std::collections::HashMap;

type Row = (Batch, u8, u64);
const WIDTHS: [u8; 4] = [8, 8, 1, 8];
const STRIDE: usize = 25;
const COMPACT: u64 = 1 << 63;
// A merged tree leaves the online merge queue permanently. Keep this
// bit in the directory so reopening cannot amplify background writes.
const MERGED: u64 = 1 << 62;
const SIGN: u64 = 1 << 63;

// Bias the timestamp into unsigned sort order. The difference between
// i64::MIN and i64::MAX fits an unsigned field without losing a microsecond.
fn fields(((at, first), doc, age): Row) -> [u64; 4] {
    [(at as u64) ^ SIGN, first, u64::from(doc), age]
}

fn counts(header: &[u8]) -> Result<(u64, Option<usize>)> {
    let tag = u64::from_le_bytes(*header.first_chunk().context("truncated posting header")?);
    let (count, rows) = if tag & COMPACT == 0 {
        (tag, None)
    } else {
        (
            tag & u64::from(u32::MAX),
            Some(((tag & !(COMPACT | MERGED)) >> 32) as usize),
        )
    };
    ensure!(
        (1..=MAX_LISTS as u64).contains(&count)
            && rows.is_none_or(|n| (1..=count as usize).contains(&n)),
        "invalid posting count"
    );
    Ok((count, rows))
}

pub(super) fn merged(header: &[u8]) -> Result<bool> {
    let tag = u64::from_le_bytes(*header.first_chunk().context("truncated posting header")?);
    Ok(tag & MERGED != 0)
}

pub(super) fn count(header: &[u8]) -> Result<u64> {
    Ok(counts(header)?.0)
}

// The ordinal map is already resident during packing. Write into each
// ordinal's final slot without sorting it or building a second row buffer.
pub(super) fn encode(
    header: &mut Vec<u8>,
    ordinals: &HashMap<Row, u32>,
    merged: bool,
) -> Result<()> {
    let count = count(header)?;
    let n = ordinals.len();
    ensure!(
        (1..=count as usize).contains(&n),
        "invalid posting directory"
    );
    let mut base = [u64::MAX; 4];
    let mut max = [0; 4];
    for &row in ordinals.keys() {
        for (i, x) in fields(row).into_iter().enumerate() {
            base[i] = base[i].min(x);
            max[i] = max[i].max(x);
        }
    }
    let widths: [u8; 4] = std::array::from_fn(|i| 8 - (max[i] - base[i]).leading_zeros() as u8 / 8);
    let stride = widths.iter().sum::<u8>() as usize;
    // Store both counts so a truncated row or a zero-width directory
    // cannot silently change which ordinals are valid.
    let flags = if merged { COMPACT | MERGED } else { COMPACT };
    header[..8].copy_from_slice(&(flags | (n as u64) << 32 | count).to_le_bytes());
    header.extend_from_slice(&widths);
    for (value, width) in base.into_iter().zip(WIDTHS) {
        header.extend_from_slice(&value.to_le_bytes()[..width as usize]);
    }
    let start = header.len();
    header.resize(start + n * stride, 0);
    for (&row, &id) in ordinals {
        let mut offset = start + id as usize * stride;
        for (i, x) in fields(row).into_iter().enumerate() {
            let len = widths[i] as usize;
            header[offset..offset + len].copy_from_slice(&(x - base[i]).to_le_bytes()[..len]);
            offset += len;
        }
    }
    Ok(())
}

pub(super) struct Directory<'a> {
    pub(super) count: u64,
    rows: &'a [u8],
    n: usize,
    stride: usize,
    base: Option<[u64; 4]>,
    widths: [u8; 4],
}

fn read(row: &[u8], widths: [u8; 4]) -> [u64; 4] {
    let mut offset = 0;
    widths.map(|width| {
        let width = width as usize;
        let mut buf = [0; 8];
        buf[..width].copy_from_slice(&row[offset..offset + width]);
        offset += width;
        u64::from_le_bytes(buf)
    })
}

impl<'a> Directory<'a> {
    pub(super) fn parse(header: &'a [u8]) -> Result<Self> {
        let (count, n) = counts(header)?;
        let body = header
            .get(8 + (count as usize).div_ceil(2)..)
            .context("truncated posting filter")?;
        let (n, rows, widths, base) = if let Some(n) = n {
            let (info, rows) = body
                .split_at_checked(4 + STRIDE)
                .context("truncated posting directory")?;
            let widths: [u8; 4] = info[..4].try_into()?;
            ensure!(
                widths.into_iter().zip(WIDTHS).all(|(w, max)| w <= max),
                "invalid posting widths"
            );
            (n, rows, widths, Some(read(&info[4..], WIDTHS)))
        } else {
            // Plain directories store the signed timestamp's original bits.
            (body.len() / STRIDE, body, WIDTHS, None)
        };
        let stride = widths.iter().sum::<u8>() as usize;
        ensure!(
            (1..=count as usize).contains(&n)
                && rows.len() == n * stride
                && (stride != 0 || n == 1),
            "invalid posting directory"
        );
        Ok(Self {
            count,
            rows,
            n,
            stride,
            widths,
            base,
        })
    }

    pub(super) fn row(&self, index: u32) -> Result<Row> {
        ensure!((index as usize) < self.n, "invalid batch ordinal");
        let offset = index as usize * self.stride;
        let mut fields = read(&self.rows[offset..], self.widths);
        if let Some(base) = self.base {
            for (x, min) in fields.iter_mut().zip(base) {
                *x = x.checked_add(min).context("posting field overflow")?;
            }
            fields[0] ^= SIGN;
        }
        let [at, first, doc, age] = fields;
        let doc = u8::try_from(doc)?;
        ensure!(doc < 100 && first > 0, "invalid posting document");
        Ok(((at as i64, first), doc, age))
    }
}

#[cfg(test)]
fn packed(rows: &[Row]) -> Result<Vec<u8>> {
    let mut header = super::Builder::new(rows.len()).directory;
    let ordinals = rows
        .iter()
        .enumerate()
        .map(|(i, &r)| (r, i as u32))
        .collect();
    encode(&mut header, &ordinals, false)?;
    Ok(header)
}

#[test]
fn constant_and_variable_columns_support_direct_lookup() -> Result<()> {
    let first = ((-1, 10), 7, 52);
    let bytes = packed(&[first])?;
    let directory = Directory::parse(&bytes)?;
    assert_eq!(directory.stride, 0);
    assert_eq!(directory.row(0)?, first);
    assert!(directory.row(1).is_err());

    for (range, width) in [(255, 1), (256, 2), (65536, 3), (1 << 40, 6)] {
        let other = ((range - 1, 11), 7, 52);
        let bytes = packed(&[other, first])?;
        let directory = Directory::parse(&bytes)?;
        assert_eq!(directory.widths, [width, 1, 0, 0]);
        assert_eq!(directory.row(1)?, first);
        assert_eq!(directory.row(0)?, other);
    }
    let extremes = [((i64::MAX, u64::MAX), 0, u64::MAX), ((i64::MIN, 1), 99, 0)];
    let bytes = packed(&extremes)?;
    let directory = Directory::parse(&bytes)?;
    assert_eq!(directory.widths, WIDTHS);
    assert_eq!(directory.row(1)?, extremes[1]);
    assert_eq!(directory.row(0)?, extremes[0]);
    Ok(())
}

#[test]
fn plain_header_decodes_the_original_signed_timestamp_and_age() -> Result<()> {
    let mut bytes = super::Builder::new(7).directory;
    bytes.extend_from_slice(&(-42i64).to_le_bytes());
    bytes.extend_from_slice(&500u64.to_le_bytes());
    bytes.push(12);
    bytes.extend_from_slice(&38u64.to_le_bytes());
    let directory = Directory::parse(&bytes)?;
    assert_eq!(directory.count, 7);
    assert_eq!(directory.row(0)?, ((-42, 500), 12, 38));
    assert!(directory.row(1).is_err());
    bytes.pop();
    assert!(Directory::parse(&bytes).is_err());
    Ok(())
}

#[test]
fn malformed_widths_lengths_ordinals_and_overflow_are_rejected() -> Result<()> {
    let bytes = packed(&[((i64::MAX - 1, 5), 0, 0), ((i64::MAX, 5), 0, 0)])?;
    for end in 0..bytes.len() {
        assert!(Directory::parse(&bytes[..end]).is_err());
    }
    for (index, value) in [(0, 0), (4, 0), (4, 3), (9, 255), (11, 2)] {
        let mut corrupt = bytes.clone();
        corrupt[index] = value;
        assert!(Directory::parse(&corrupt).is_err());
    }
    let mut corrupt = bytes;
    *corrupt.last_mut().unwrap() = 2;
    let directory = Directory::parse(&corrupt)?;
    assert!(directory.row(1).is_err());
    assert!(directory.row(u32::MAX).is_err());
    corrupt.push(0);
    assert!(Directory::parse(&corrupt).is_err());
    Ok(())
}
