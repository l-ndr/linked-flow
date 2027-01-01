//! The oldest waiter collects the next durable batch. After a shared commit
//! the first returning caller can collect its peers again. An idle writer
//! starts immediately. No background worker or unbounded queue.
use crate::{Engine, Fault, MAX_GROUP, Write, require};
use anyhow::{Context, Result};
use parking_lot::{Condvar, FairMutex, Mutex};
use serde_json::Value;
use std::{
    collections::VecDeque,
    mem,
    sync::mpsc::{SyncSender, sync_channel},
    time::{Duration, Instant},
};

const MAX_COMMANDS: usize = 64;
// An individually valid write must always fit an empty batch.
const _: () = assert!(crate::MAX_REQUEST <= MAX_GROUP);

#[derive(Default)]
pub(crate) struct Group {
    // Only the oldest caller can wait for capacity. New small requests
    // cannot keep overtaking a large request that needs an empty batch.
    admission: FairMutex<()>,
    room: Condvar,
    arrival: Condvar,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    active: bool,
    waiting: Batch,
    collect_until: Option<Instant>,
}

#[derive(Default)]
struct Batch {
    bytes: usize,
    commands: Vec<Result<Write, Fault>>,
    inline: bool,
    replies: VecDeque<(usize, SyncSender<Reply>)>,
}

impl Batch {
    fn fits(&self, count: usize, bytes: usize) -> bool {
        self.commands.len() + count <= MAX_COMMANDS && self.bytes + bytes <= MAX_GROUP
    }
}

type Answers = Vec<Result<Value, Fault>>;

enum Reply {
    Lead(Batch),
    Collect,
    Done(Answers),
}

struct Leader<'a> {
    group: &'a Group,
    shared: bool,
}

impl Drop for Leader<'_> {
    fn drop(&mut self) {
        // Hand off even on unwind. commit_mode fences the writer before
        // touching disk. Dropping outstanding senders releases their waiters.
        let mut state = self.group.state.lock();
        if let Some((_, next)) = state.waiting.replies.pop_front() {
            // Keep admission open while the new leader wakes up.
            if next.try_send(Reply::Collect).is_err() {
                state.waiting = Batch::default();
                state.active = false;
                self.group.room.notify_one();
            }
        } else {
            state.active = false;
            // Synchronous producers often all await the same commit. An
            // empty queue at handoff need not mean contention has ended.
            state.collect_until = self
                .shared
                .then(|| Instant::now() + Duration::from_millis(2));
        }
    }
}

impl Group {
    fn collect(&self) -> Batch {
        // Give the previous commit's callers a chance to resubmit. Only
        // small, contended groups wait, outside all database locks. A
        // single fixed deadline prevents arrivals extending the delay.
        let mut state = self.state.lock();
        self.arrival.wait_while_for(
            &mut state,
            |s| s.waiting.commands.len() < 8 && s.waiting.bytes < 128 << 10,
            Duration::from_micros(250),
        );
        let batch = mem::take(&mut state.waiting);
        self.room.notify_one();
        batch
    }

    fn admit(&self, commands: Vec<Write>, defer: bool) -> Result<Reply> {
        require(
            (1..=MAX_COMMANDS).contains(&commands.len()),
            "invalid group size",
        )?;
        let mut bytes = 0;
        let mut admitted = Vec::with_capacity(commands.len());
        for cmd in commands {
            match cmd.bytes() {
                Ok(size) => {
                    bytes += size;
                    require(bytes <= MAX_GROUP, "oversized group")?;
                    admitted.push(Ok(cmd));
                }
                Err(err) => admitted.push(Err(err.downcast::<Fault>()?)),
            }
        }
        if bytes == 0 {
            // Every command failed validation, so there is nothing to commit.
            return Ok(Reply::Done(
                admitted
                    .into_iter()
                    .filter_map(Result::err)
                    .map(Err)
                    .collect(),
            ));
        }
        let turn = self.admission.lock();
        let mut state = self.state.lock();
        while !state.waiting.fits(admitted.len(), bytes) {
            self.room.wait(&mut state);
        }
        if !state.active {
            state.active = true;
            let batch = Batch {
                bytes,
                commands: admitted,
                inline: !defer,
                ..Batch::default()
            };
            if state
                .collect_until
                .take()
                .is_some_and(|t| Instant::now() < t)
            {
                state.waiting = batch;
                return Ok(Reply::Collect);
            }
            return Ok(Reply::Lead(batch));
        }
        let (tx, rx) = sync_channel(1);
        let batch = &mut state.waiting;
        // Never split a caller's group. A mixed group takes the stronger
        // visibility guarantee for all commands.
        batch.replies.push_back((admitted.len(), tx));
        batch.commands.extend(admitted);
        batch.bytes += bytes;
        batch.inline |= !defer;
        self.arrival.notify_one();
        drop(state);
        drop(turn);
        rx.recv()
            .context("group commit failed, reopen for recovery")
    }

    pub fn write(&self, db: &Engine, commands: Vec<Write>, defer: bool) -> Result<Answers> {
        let size = commands.len();
        let batch = match self.admit(commands, defer)? {
            Reply::Done(result) => return Ok(result),
            Reply::Lead(batch) => batch,
            Reply::Collect => self.collect(),
        };
        let mut leader = Leader {
            group: self,
            shared: false,
        };
        // A strong search or flush prevents new deferral while catching up.
        let permit = if batch.inline {
            None
        } else {
            db.indexing.gate.try_read()
        };
        let answers = db.commit_mode(batch.commands, batch.bytes, permit.is_some())?;
        if batch.replies.is_empty() {
            return Ok(answers);
        }
        leader.shared = true;
        let mut answers = answers.into_iter();
        let first = answers.by_ref().take(size).collect();
        for (n, reply) in batch.replies {
            let _ = reply.try_send(Reply::Done(answers.by_ref().take(n).collect()));
        }
        Ok(first)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Start;
    use serde_json::json;
    use std::thread;
    use uuid::Uuid;

    fn create(title: impl Into<String>) -> Write {
        Write::Start(Start {
            title: title.into(),
            ..Default::default()
        })
    }

    fn append(session: Uuid, head: Option<Uuid>, id: Uuid) -> Write {
        Write::Append(
            session,
            serde_json::from_value(json!({
                "expectedHead": head, "entities": [{"id": id, "kind": "message", "body": "hello"}]
            }))
            .unwrap(),
        )
    }

    fn wait_until(mut ready: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ready() {
            assert!(Instant::now() < deadline, "write did not enter queue");
            thread::yield_now();
        }
    }

    // Hold the writer to put every call after the first in the same batch.
    // Wait for admission rather than depending on thread scheduling delays.
    fn queued(db: &Engine, writes: Vec<Write>) -> Vec<Result<Value>> {
        thread::scope(|scope| {
            let writer = db.writer.lock();
            let mut handles = Vec::new();
            for (i, cmd) in writes.into_iter().enumerate() {
                handles.push(scope.spawn(move || db.write(cmd)));
                wait_until(|| {
                    let state = db.group.state.lock();
                    state.active && state.waiting.commands.len() == i
                });
            }
            drop(writer);
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect()
        })
    }

    #[test]
    fn returning_leader_accounts_for_its_own_request_and_consumes_hint() -> Result<()> {
        let group = Group::default();
        // Pin the hint well beyond the test instead of racing its real expiry.
        group.state.lock().collect_until = Some(Instant::now() + Duration::from_secs(60));
        let cmd = create("first");
        let bytes = cmd.bytes()?;
        assert!(matches!(group.admit(vec![cmd], true)?, Reply::Collect));
        assert!(group.state.lock().collect_until.is_none());
        let batch = group.collect();
        assert_eq!(batch.bytes, bytes);
        assert_eq!(batch.commands.len(), 1);
        assert!(!batch.inline);
        assert!(batch.replies.is_empty());
        drop(Leader {
            group: &group,
            shared: false,
        });
        assert!(matches!(
            group.admit(vec![create("second")], false)?,
            Reply::Lead(_)
        ));
        Ok(())
    }

    #[test]
    fn expired_hint_starts_immediately() -> Result<()> {
        let group = Group::default();
        group.state.lock().collect_until = Some(Instant::now());
        assert!(matches!(
            group.admit(vec![create("first")], false)?,
            Reply::Lead(_)
        ));
        assert!(group.state.lock().collect_until.is_none());
        Ok(())
    }

    #[test]
    fn waiting_batch_respects_both_limits() {
        let mut batch = Batch {
            bytes: MAX_GROUP - 1,
            ..Batch::default()
        };
        assert!(batch.fits(1, 1));
        assert!(!batch.fits(1, 2));
        batch
            .commands
            .resize_with(MAX_COMMANDS, || Ok(create("session")));
        assert!(!batch.fits(1, 1));
    }

    #[test]
    fn oversized_request_never_enters_queue() {
        let group = Group::default();
        let request = create("x".repeat(crate::MAX_REQUEST));
        let Ok(Reply::Done(replies)) = group.admit(vec![request], false) else {
            panic!("unexpected admission");
        };
        assert!(matches!(replies.as_slice(), [Err(Fault::Invalid(_))]));
        assert!(!group.state.lock().active);
    }

    #[test]
    fn unwind_hands_off_and_releases_a_caller_waiting_for_space() -> Result<()> {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        let root = tempfile::tempdir()?;
        let db = Engine::open(root.path())?;
        thread::scope(|scope| -> Result<()> {
            assert!(matches!(
                db.group.admit(vec![create("first")], false)?,
                Reply::Lead(_)
            ));
            let leader = Leader {
                group: &db.group,
                shared: false,
            };
            let waiting = scope.spawn(|| db.write(create("second")));
            wait_until(|| db.group.state.lock().waiting.commands.len() == 1);
            // Simulate a full queue without allocating 16 MiB of test data.
            db.group.state.lock().waiting.bytes = MAX_GROUP;
            let blocked = scope.spawn(|| db.write(create("third")));
            wait_until(|| db.group.room.notify_one());
            let interrupted = catch_unwind(AssertUnwindSafe(move || {
                let _leader = leader;
                panic!("interrupted before acquiring the database writer");
            }));
            assert!(interrupted.is_err());
            assert_eq!(waiting.join().unwrap()?["revision"], 1);
            assert_eq!(blocked.join().unwrap()?["revision"], 2);
            Ok(())
        })
    }

    #[test]
    fn ordered_batch_isolates_validation_errors_and_conflicts() -> Result<()> {
        let root = tempfile::tempdir()?;
        let db = Engine::open(root.path())?;
        let sid = serde_json::from_value(db.write(create("origin"))?["id"].clone())?;
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let mut replies = queued(
            &db,
            vec![
                create("leader"),
                append(sid, None, a),
                create(""),
                append(sid, None, b),
                append(sid, Some(a), b),
            ],
        )
        .into_iter();
        assert_eq!(replies.next().unwrap()?["title"], "leader");
        assert_eq!(replies.next().unwrap()?["head"], json!(a));
        assert!(matches!(
            replies.next().unwrap().unwrap_err().downcast::<Fault>()?,
            Fault::Invalid(_)
        ));
        assert!(matches!(
            replies.next().unwrap().unwrap_err().downcast::<Fault>()?,
            Fault::Conflict(_)
        ));
        assert_eq!(replies.next().unwrap()?["head"], json!(b));
        assert!(db.writer_available());
        drop(db);
        assert_eq!(Engine::open_existing(root.path())?.verify()?, 2);
        Ok(())
    }

    #[test]
    fn coalesced_groups_keep_reply_boundaries_and_use_stronger_visibility() -> Result<()> {
        let root = tempfile::tempdir()?;
        let db = Engine::open(root.path())?;
        let s = serde_json::from_value(db.write(create("origin"))?["id"].clone())?;
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        thread::scope(|scope| -> Result<()> {
            let writer = db.writer.lock();
            let first = scope.spawn(|| db.write(create("leader")));
            wait_until(|| db.group.state.lock().active);
            let deferred =
                scope.spawn(|| db.write_group_deferred(vec![append(s, None, a), create("")]));
            wait_until(|| db.group.state.lock().waiting.commands.len() == 2);
            let inline = scope.spawn(|| {
                db.write_group(vec![
                    append(s, Some(a), b),
                    create("second"),
                    create("third"),
                ])
            });
            wait_until(|| db.group.state.lock().waiting.commands.len() == 5);
            drop(writer);
            first.join().unwrap()?;
            let left = deferred.join().unwrap()?;
            let right = inline.join().unwrap()?;
            assert_eq!(left.len(), 2);
            assert_eq!(right.len(), 3);
            assert_eq!(left[0].as_ref().unwrap()["head"], json!(a));
            assert!(matches!(left[1], Err(Fault::Invalid(_))));
            assert_eq!(right[0].as_ref().unwrap()["head"], json!(b));
            assert_eq!(right[2].as_ref().unwrap()["title"], "third");
            assert_eq!(db.text_index_status()?.pending_batches, 0);
            assert!(db.group.state.lock().collect_until.is_some());
            Ok(())
        })
    }

    #[test]
    fn failed_commit_releases_waiters_and_fences_future_writes() -> Result<()> {
        let root = tempfile::tempdir()?;
        let db = Engine::open(root.path())?;
        let sid = serde_json::from_value(db.write(create("origin"))?["id"].clone())?;
        // A read-only descriptor forces write_all to fail on the first append.
        let file = tempfile::NamedTempFile::new()?;
        db.writer.lock().file = std::fs::File::open(file.path())?;
        let mut replies = queued(
            &db,
            vec![
                create("leader"),
                create("must roll back"),
                append(sid, None, Uuid::new_v4()),
            ],
        )
        .into_iter();
        replies.next().unwrap()?;
        assert!(replies.all(|result| result.is_err()));
        assert!(!db.writer_available());
        assert!(db.write(create("fenced")).is_err());
        assert!(!db.group.state.lock().active);
        drop(db);
        let db = Engine::open_existing(root.path())?;
        assert_eq!(db.stats()?["sessions"], 2);
        assert_eq!(db.verify()?, 0);
        Ok(())
    }
}
