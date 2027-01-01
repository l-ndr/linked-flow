//! Persistent AVL rope. Leaves are contiguous runs of immutable global event
//! sequences. Internal nodes are shared across revisions and across forks.

use crate::{
    model::Fault,
    storage::{pack, unpack},
};
use anyhow::{Context, Result, ensure};
use redb::{ReadableTable, TableDefinition as Def, WriteTransaction};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub(crate) const NODES: Def<u128, &[u8]> = Def::new("order_nodes");
pub(crate) const ROOTS: Def<(u128, u64), &[u8]> = Def::new("order_roots");

#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Tree {
    pub len: u64,
    height: u8,
    // At height 0, the first sequence. Otherwise a node key.
    addr: u128,
}
type Pair = (Tree, Tree);
pub(crate) trait Pages: ReadableTable<u128, &'static [u8]> {}
impl<T: ReadableTable<u128, &'static [u8]>> Pages for T {}

impl Tree {
    pub fn run(start: u64, len: u64) -> Self {
        Self {
            len,
            height: 0,
            addr: start.into(),
        }
    }
    fn children(self, pages: &impl Pages) -> Result<Pair> {
        let pair: Pair = unpack(pages.get(self.addr)?.context("missing order node")?.value())?;
        let (l, r) = pair;
        ensure!(
            l.len > 0
                && r.len > 0
                && l.len.checked_add(r.len) == Some(self.len)
                && l.height.abs_diff(r.height) <= 1
                && l.height.max(r.height).checked_add(1) == Some(self.height),
            "invalid order node"
        );
        Ok(pair)
    }
    // Half-open, zero-based window. Never expand an unrequested prefix.
    pub fn visit(
        self,
        pages: &impl Pages,
        lo: u64,
        hi: u64,
        f: &mut impl FnMut(u64, u64) -> Result<()>,
    ) -> Result<()> {
        if lo >= hi {
            return Ok(());
        }
        ensure!(hi <= self.len, "invalid order window");
        if self.height == 0 {
            return f(self.addr as u64 + lo, hi - lo);
        }
        let (l, r) = self.children(pages)?;
        l.visit(pages, lo, hi.min(l.len), f)?;
        r.visit(pages, lo.saturating_sub(l.len), hi.saturating_sub(l.len), f)
    }
    pub fn page(self, pages: &impl Pages, lo: u64, hi: u64) -> Result<Vec<u64>> {
        ensure!(hi.saturating_sub(lo) <= 101, "order page too large");
        let mut rows = Vec::new();
        self.visit(pages, lo, hi, &mut |start, n| {
            rows.extend(start..start + n);
            Ok(())
        })?;
        Ok(rows)
    }
}

// Stage rotations in memory. Only nodes reachable from the published root
// enter redb. Cursor is unique for each successful write within a group.
struct Builder<'a> {
    pages: redb::Table<'a, u128, &'static [u8]>,
    base: u128,
    pending: Vec<Pair>,
}
impl Builder<'_> {
    fn pair(&self, t: Tree) -> Result<Pair> {
        if t.addr >= self.base {
            Ok(self.pending[(t.addr - self.base) as usize])
        } else {
            t.children(&self.pages)
        }
    }
    fn branch(&mut self, l: Tree, r: Tree) -> Tree {
        debug_assert!(l.height.abs_diff(r.height) <= 1 && l.len > 0 && r.len > 0);
        let addr = self.base + self.pending.len() as u128;
        self.pending.push((l, r));
        Tree {
            addr,
            len: l.len + r.len,
            height: l.height.max(r.height) + 1,
        }
    }
    fn balance(&mut self, l: Tree, r: Tree) -> Result<Tree> {
        if l.height > r.height + 1 {
            let (a, b) = self.pair(l)?;
            if a.height >= b.height {
                let right = self.branch(b, r);
                return Ok(self.branch(a, right));
            }
            let (b1, b2) = self.pair(b)?;
            let left = self.branch(a, b1);
            let right = self.branch(b2, r);
            return Ok(self.branch(left, right));
        }
        if r.height > l.height + 1 {
            let (a, b) = self.pair(r)?;
            if b.height >= a.height {
                let left = self.branch(l, a);
                return Ok(self.branch(left, b));
            }
            let (a1, a2) = self.pair(a)?;
            let left = self.branch(l, a1);
            let right = self.branch(a2, b);
            return Ok(self.branch(left, right));
        }
        Ok(self.branch(l, r))
    }
    fn join(&mut self, l: Tree, r: Tree) -> Result<Tree> {
        if l.len == 0 {
            return Ok(r);
        }
        if r.len == 0 {
            return Ok(l);
        }
        if l.height == 0 && r.height == 0 && l.addr + l.len as u128 == r.addr {
            return Ok(Tree::run(l.addr as u64, l.len + r.len));
        }
        if l.height > r.height + 1 {
            let (a, b) = self.pair(l)?;
            let right = self.join(b, r)?;
            return self.balance(a, right);
        }
        if r.height > l.height + 1 {
            let (a, b) = self.pair(r)?;
            let left = self.join(l, a)?;
            return self.balance(left, b);
        }
        Ok(self.branch(l, r))
    }
    // Appending to a previously edited session can still extend its last run.
    fn extend(&mut self, t: Tree, run: Tree) -> Result<Option<Tree>> {
        if t.height == 0 {
            return Ok((t.addr + t.len as u128 == run.addr)
                .then(|| Tree::run(t.addr as u64, t.len + run.len)));
        }
        let (l, r) = self.pair(t)?;
        Ok(self.extend(r, run)?.map(|tail| self.branch(l, tail)))
    }
    fn split(&mut self, t: Tree, n: u64) -> Result<Pair> {
        if n == 0 {
            return Ok((Tree::default(), t));
        }
        if n == t.len {
            return Ok((t, Tree::default()));
        }
        if t.height == 0 {
            return Ok((
                Tree::run(t.addr as u64, n),
                Tree::run(t.addr as u64 + n, t.len - n),
            ));
        }
        let (l, r) = self.pair(t)?;
        if n < l.len {
            let (a, b) = self.split(l, n)?;
            Ok((a, self.join(b, r)?))
        } else {
            let (a, b) = self.split(r, n - l.len)?;
            Ok((self.join(l, a)?, b))
        }
    }
    fn persist(&mut self, t: Tree) -> Result<()> {
        if t.height > 0 && t.addr >= self.base {
            let (l, r) = self.pair(t)?;
            self.persist(l)?;
            self.persist(r)?;
            self.pages.insert(t.addr, pack(&(l, r))?.as_slice())?;
        }
        Ok(())
    }
}
pub(crate) fn splice(
    tx: &WriteTransaction,
    cursor: u64,
    root: Tree,
    at: u64,
    insert: Option<Tree>,
) -> Result<Tree> {
    ensure!(at <= root.len, "invalid split");
    let mut b = Builder {
        pages: tx.open_table(NODES)?,
        base: (cursor as u128) << 32,
        pending: vec![],
    };
    let (prefix, suffix) = b.split(root, at)?;
    let next = if let Some(run) = insert {
        if at == root.len
            && root.height > 0
            && let Some(extended) = b.extend(root, run)?
        {
            extended
        } else {
            let left = b.join(prefix, run)?;
            b.join(left, suffix)?
        }
    } else {
        prefix
    };
    b.persist(next)?;
    Ok(next)
}
pub(crate) fn save(tx: &WriteTransaction, id: Uuid, revision: u64, t: Tree) -> Result<()> {
    tx.open_table(ROOTS)?
        .insert((id.as_u128(), revision), pack(&t)?.as_slice())?;
    Ok(())
}
pub(crate) fn get(
    table: &impl ReadableTable<(u128, u64), &'static [u8]>,
    id: Uuid,
    revision: u64,
) -> Result<Tree> {
    unpack(
        table
            .get((id.as_u128(), revision))?
            .ok_or(Fault::Conflict("unknown revision, resync"))?
            .value(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Engine;
    #[test]
    fn arbitrary_inserts_and_prefixes_match_flat_reference() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Engine::open(tmp.path())?;
        let tx = db.db.begin_write()?;
        let mut state = 9248297u64;
        let mut draw = |n: usize| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) as usize % n
        };
        let mut root = Tree::default();
        let mut flat = Vec::new();
        let mut checkpoints = vec![];
        for i in 1..=2500u64 {
            let at = if i % 7 == 0 {
                flat.len()
            } else {
                draw(flat.len() + 1)
            };
            root = splice(&tx, i, root, at as u64, Some(Tree::run(i, 1)))?;
            flat.insert(at, i);
            if i % 97 == 0 {
                checkpoints.push((root, flat.clone()))
            }
            if i % 251 == 0 {
                let n = draw(flat.len());
                let fork = splice(&tx, i + 10000, root, n as u64, None)?;
                checkpoints.push((fork, flat[..n].to_vec()));
            }
        }
        let pages = tx.open_table(NODES)?;
        for (tree, expected) in checkpoints {
            assert!(tree.height < 20);
            let mut actual = vec![];
            tree.visit(&pages, 0, tree.len, &mut |start, n| {
                actual.extend(start..start + n);
                Ok(())
            })?;
            assert_eq!(actual, expected);
        }
        Ok(())
    }
}
