// Temporary transcripts only. No calls to a running sf daemon or the network.
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import {
  appendFileSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  renameSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as sleep } from 'node:timers/promises';
import { stop } from './server.ts';

const root = mkdtempSync(join(tmpdir(), 'lf-mirror-test-'));
const codex = join(root, 'codex');
const claude = join(root, 'claude');
const home = join(root, 'mirror');
const db = join(home, 'sessions.lfdb');
const backup = join(root, 'early.lfpack');
const env = {
  PATH: process.env.PATH,
  HOME: root,
  LF_MIRROR_HOME: home,
  CODEX_HOME: codex,
  CLAUDE_CONFIG_DIR: claude,
};
const cmd = ['--disable-warning=ExperimentalWarning', 'tools/adapters/mirror.mjs'];
function run(...args) {
  const r = spawnSync(process.execPath, [...cmd, ...args], { env, encoding: 'utf8', timeout: 30000 });
  if (r.error) throw r.error;
  assert.equal(r.status, 0, r.stderr + r.stdout);
  return JSON.parse(r.stdout);
}
function refused(...args) {
  const r = spawnSync(process.execPath, [...cmd, ...args], { env, encoding: 'utf8', timeout: 10000 });
  assert.equal(r.status, 1);
  assert.match(JSON.parse(r.stdout).error, /mirror database changed/);
}
const cli = (...args) => execFileSync('target/release/linkedflow', [db, ...args], { env, encoding: 'utf8' });
const line = (data) => JSON.stringify({ timestamp: '2023-02-01T01:02:03Z', ...data }) + '\n';
const message = (text) => line({ type: 'user', message: { role: 'user', content: text } });
const turn = (text) =>
  line({
    type: 'response_item',
    payload: { type: 'message', role: 'user', content: [{ type: 'input_text', text }] },
  });
const rollouts = join(codex, 'sessions/2026/01/01');
const project = join(claude, 'projects/sample');
const first = join(rollouts, 'rollout-abc.jsonl');
const secret = 'ghp_' + 'aB12'.repeat(9);
const main = join(project, secret + '.jsonl');
const subDir = join(project, secret, 'subagents');
const sub = join(subDir, secret + '.jsonl');
let watcher;
async function until(check) {
  for (let i = 0; i < 40; i++) {
    if (check()) return;
    await sleep(250);
  }
  throw Error('Timed out waiting for mirror');
}
try {
  for (const dir of [rollouts, join(codex, 'archived_sessions'), subDir]) mkdirSync(dir, { recursive: true });
  const original = turn('original ' + secret) + turn('duplicate') + turn('duplicate');
  writeFileSync(first, original);
  writeFileSync(main, message('cobalt'));
  writeFileSync(
    sub,
    line({
      type: 'assistant',
      isSidechain: true,
      message: { role: 'assistant', content: [{ type: 'text', text: 'satellite' }] },
    })
  );
  symlinkSync(first, join(project, 'not-a-session.jsonl'));
  assert.equal(run('discover').files, 3);
  const initial = run('once');
  assert.equal(initial.events, 5);
  assert.equal(initial.subagent, 1);
  assert.equal(run('once').entities, 5);
  const stats = run('stats');
  assert.equal(stats.sessions, 3);
  cli('backup', backup);
  // Keep stdin open. Once the declared bytes arrive the helper must reply.
  const framed = spawn('target/release/linkedflow-mirror', [db, 'list'], {
    env: {
      ...env,
      LF_INPUT_BYTES: '2',
      LF_EXPECTED_STORE_ID: stats.store,
      LF_MIRROR_REVISION: String(stats.revision),
    },
    timeout: 5000,
  });
  const exited = once(framed, 'exit');
  framed.stdin.write('[]');
  assert.deepEqual(await exited, [0, null]);
  assert.equal(run('ls', '--main').length, 2);
  assert.equal(run('search', '--subagents', 'satellite').entities.length, 1);
  assert.equal(run('search', '--main', 'satellite').entities.length, 0);
  const [side] = run('page', run('ls', '--subagents')[0].id, '0', '1');
  assert.match(side.meta.nativeId, /^lf[a-f0-9]{24}$/);
  assert.match(side.meta.parentSession, /^lf[a-f0-9]{24}$/);
  assert(!JSON.stringify(side).includes(secret));
  const codexId = run('ls', '--codex')[0].id;
  assert.match(run('session', codexId).title, /^Codex · lf[a-f0-9]{24}$/);
  const data = run('page', codexId, '0', '20');
  assert.match(data[0].body.text, /REDACTED/);
  assert(!JSON.stringify(data).includes(secret));
  assert.notEqual(data[1].id, data[2].id);
  assert.equal(readFileSync(first, 'utf8'), original);

  // Simulate an interrupted checkpoint after the engine committed.
  const sql = new DatabaseSync(join(home, 'offsets.sqlite'));
  sql.exec("DELETE FROM files WHERE json_extract(state,'$.agent')='codex'");
  sql.close();
  const moved = join(codex, 'archived_sessions/rollout-abc.jsonl');
  renameSync(first, moved);
  // Recover the prefix and commit multiple ordered 100-event chunks.
  appendFileSync(moved, turn('afterrestart').repeat(205));
  assert.equal(run('once').entities, 210);
  assert.equal(run('stats').sessions, 3);
  assert.equal(run('session', codexId).depth, 208);
  // One source record fits the helper request but its fragments together
  // exceed both a 4 MiB engine batch and the 65,536 distinct term limit.
  // Exercise admission and replay after both types of batch split.
  const offsets = new DatabaseSync(join(home, 'offsets.sqlite'));
  const saved = offsets.prepare("SELECT key,state FROM files WHERE json_extract(state,'$.agent')='codex'").get();
  const large = line({
    type: 'response_item',
    payload: {
      type: 'function_call_output',
      call_id: 'a',
      output: Array.from({ length: 70_000 }, (_, i) => 'item' + i).join(' ') + ' long text'.repeat(450000),
    },
  });
  appendFileSync(moved, large);
  const count = run('once').entities;
  assert(count > 280);
  const [firstPart] = run('page', codexId, '208', '1');
  assert.equal(firstPart.kind, 'transcript_part');
  assert.equal(firstPart.meta.parts, count - 210);
  offsets.prepare('UPDATE files SET state=? WHERE key=?').run(saved.state, saved.key);
  offsets.close();
  assert.equal(run('once').entities, count);
  assert.equal(run('session', codexId).depth, count - 2);
  assert.equal(run('search', 'item69999').entities.length, 1);
  assert.equal(run('verify').verified, count);
  assert.equal(run('once').entities, count);
  const piece = Buffer.from(message('next 🦆'));
  const split = piece.indexOf('🦆') + 1;
  appendFileSync(main, piece.subarray(0, split));
  assert.equal(run('once').entities, count);
  const previous = run('status').lastScan;
  // Exercise multiple vector pages and a second burst with no model download.
  const stub = join(root, 'encoder.mjs');
  const starts = join(root, 'starts');
  writeFileSync(
    stub,
    `#!${process.execPath}
import { appendFileSync } from 'node:fs';
import { createInterface } from 'node:readline';
appendFileSync(${JSON.stringify(starts)}, 'x');
for await (const line of createInterface({ input: process.stdin })) {
  console.log(JSON.stringify(JSON.parse(line).map(() => Array(384).fill(1))));
}
`,
    { mode: 0o700 }
  );
  const pending = run('stats').pending_embeddings;
  assert(pending > 192);
  watcher = spawn(process.execPath, [...cmd, 'watch', '--embeddings'], {
    env: { ...env, LF_MIRROR_UV: stub },
    stdio: 'ignore',
  });
  await until(() => run('status').lastScan !== previous);
  await until(() => run('stats').vectors === pending);
  const concurrent = spawnSync(process.execPath, [...cmd, 'once'], { env, encoding: 'utf8' });
  assert.match(concurrent.stdout, /already|another mirror/);
  appendFileSync(main, piece.subarray(split));
  const nativeId = '4b0de30f-6e63-4e93-82d9-59070828f1d0';
  const fresh = join(project, nativeId + '.jsonl');
  writeFileSync(fresh, message('newfile'));
  await until(() => run('status').entities === count + 2);
  await until(() => run('stats').vectors === pending + 2);
  assert.equal(readFileSync(starts, 'utf8'), 'x');
  const hits = run('search', 'newfile').entities;
  assert.equal(hits.length, 1);
  assert.equal(run('get', hits[0].id).meta.nativeId, nativeId);
  assert.equal(run('search', 'next').entities.length, 1);
  writeFileSync(main, message('short'));
  await until(() => Object.values(run('status').errors).includes('source replaced or truncated'));
  assert.equal(run('verify').verified, count + 2);

  // A new working directory changes which .env values the native redactor
  // knows. Both sides of the transition need the correct local patterns.
  const previousKey = 'rose-violet-furniture';
  const currentKey = 'garden-orchid-kitchen';
  writeFileSync(join(project, '.env'), 'GITHUB_TOKEN=' + previousKey + '\n');
  writeFileSync(join(rollouts, '.env'), 'GITHUB_TOKEN=' + currentKey + '\n');
  const context = (cwd) => line({ type: 'turn_context', payload: { cwd } });
  const switched = join(rollouts, 'rollout-changed.jsonl');
  writeFileSync(
    switched,
    context(project) + turn('beforemove ' + previousKey) + context(rollouts) + turn('aftermove ' + currentKey)
  );
  await until(() => run('status').entities === count + 4);
  appendFileSync(switched, turn('persistedmove ' + currentKey));
  await until(() => run('status').entities === count + 5);
  const session = run('search', 'beforemove').entities[0].session_id;
  const body = run('page', session, '0', '10').map((row) => row.body.text);
  assert.equal(body.length, 3);
  for (const text of body) {
    assert.match(text, /REDACTED/);
    assert.ok(!text.includes(previousKey) && !text.includes(currentKey));
  }

  // Replace the directory between helper calls while the watcher is alive.
  // Trigger both an offset-only advance and discovery of a new source.
  const before = run('status');
  renameSync(db, db + '.original');
  assert.notEqual(JSON.parse(cli('init')).store, stats.store);
  appendFileSync(fresh, '\n');
  writeFileSync(join(project, 'gamma.jsonl'), message('different store'));
  await until(() => watcher.exitCode !== null);
  assert.equal(watcher.exitCode, 1);
  assert.equal(run('status').bytes, before.bytes);
  assert.equal(JSON.parse(cli('stats')).sessions, 0);
  refused('stats');
  refused('index');

  // An older snapshot has the same identity but cannot satisfy the offsets.
  renameSync(db, db + '.other');
  cli('restore', backup);
  assert.equal(JSON.parse(cli('stats')).store, stats.store);
  refused('once');
  refused('index');
  assert.equal(run('status').bytes, before.bytes);
  console.log(
    'Mirror passed discovery, privacy, idempotency, crash replay, archive moves, large events, partial UTF-8, live updates, competing writer, truncation, store replacement and rollback checks.'
  );
} finally {
  await stop(watcher, 'SIGTERM');
  rmSync(root, { recursive: true, force: true });
}
