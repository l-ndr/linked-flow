// Local -> portable backup -> served copy. Uses no user configuration or data.
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { adapter } from 'session-foundry/dist/cli/src/agents/index.js';
import { startServer, stop } from './server.ts';
const root = await mkdtemp(join(tmpdir(), 'lf-local-'));
const db = join(root, 'local.lfdb'),
  copy = join(root, 'copy.lfdb'),
  backup = join(root, 'example.lfpack');
const cli = (path, ...args) =>
  execFileSync('target/release/linkedflow', [path, ...args], { encoding: 'utf8' }).trim();
const adapterCli = (...args) =>
  execFileSync(process.execPath, ['tools/adapters/local.ts', db, ...args], { encoding: 'utf8' }).trim();
let server;
try {
  cli(db, 'init');
  const secret = 'ghp_' + 'aB12'.repeat(9);
  for (const agent of ['claude', 'codex']) {
    const events = [
      { kind: 'message', role: 'user', text: 'Lost my password ' + secret },
      { kind: 'message', role: 'assistant', text: 'Subsequent work' },
    ];
    const { file } = adapter(agent).write(root, { agent, events }, undefined, root);
    const sid = adapterCli('import', agent, file, 'Native import');
    const rows = cli(db, 'show', sid)
      .split('\n')
      .map((s) => JSON.parse(s));
    assert.ok(JSON.stringify(rows).includes('REDACTED'));
    assert.ok(!JSON.stringify(rows).includes(secret));
    const fork = cli(db, 'fork', rows[0].id, 'Fork');
    const target = agent === 'claude' ? 'codex' : 'claude';
    const result = JSON.parse(adapterCli('export', fork, target, root));
    const restored = JSON.stringify(adapter(target).read(result.file).events);
    assert.ok(restored.includes('password') && !restored.includes('Subsequent work'));
  }
  const encode = (...args) =>
    JSON.parse(
      execFileSync(
        'uv',
        ['run', '--offline', '--python', '3.12', 'embeddings/encoder.py', '--local', db, ...args],
        { encoding: 'utf8' }
      )
    );
  const q = 'trouble signing in';
  const hits = encode(q);
  assert.equal(hits.mode, 'hybrid');
  assert.ok(hits.entities[0].preview.includes('password'));
  const stats = JSON.parse(cli(db, 'stats'));
  assert.equal(stats.vectors, 4);
  cli(db, 'backup', backup);
  cli(copy, 'restore', backup);
  assert.equal(cli(db, 'changes'), cli(copy, 'changes'));
  const token = randomUUID();
  server = await startServer({ LF_TOKEN: token, LF_DATA: copy, LF_EMBED_MODEL: stats.embedding_model });
  const read = async (path) => {
    const res = await fetch(server.origin + path, { headers: { authorization: 'Bearer ' + token } });
    assert.equal(res.status, 200);
    return res.json();
  };
  assert.deepEqual(await read('/stats'), stats);
  const event = await read('/entities/' + hits.entities[0].id);
  assert.equal(event.embedding.length, 384);
  assert.equal(event.branches.length, 1);
  const rows = await read('/sessions/' + event.branches[0] + '/entities');
  assert.equal(rows.length, 1);
  assert.equal(rows[0].id, event.id);
  const pipe = (input) =>
    spawnSync(
      process.execPath,
      [fileURLToPath(new URL('../../client/cli.ts', import.meta.url)), 'pipe', event.branches[0]],
      {
        cwd: root,
        env: { HOME: root, PATH: process.env.PATH, LF_DB_URL: server.origin, LF_DB_TOKEN: token },
        encoding: 'utf8',
        input,
        timeout: 10000,
      }
    );
  for (const invalid of [
    'PRIVATE_TEXT is not JSON',
    JSON.stringify({ kind: 'user', body: 'ok', meta: 'PRIVATE_TEXT' }),
    JSON.stringify({ kind: 'user', body: null, PRIVATE_TEXT: true }),
  ]) {
    const result = pipe('\n' + invalid + '\n');
    assert.equal(result.status, 1);
    assert.equal(result.stdout, '');
    assert.match(result.stderr, /input line 2/);
    assert.doesNotMatch(result.stderr, /PRIVATE/);
  }
  const valid = pipe(JSON.stringify({ kind: 'user', body: 'hello ' + secret, meta: { text: secret } }));
  assert.equal(valid.status, 0, valid.stderr);
  const added = await read('/entities/' + valid.stdout.trim());
  assert.match(added.body, /REDACTED/);
  assert.match(added.meta.text, /REDACTED/);
  assert.ok(!JSON.stringify(added).includes(secret));
  // The file fits a single byte-limited request but exceeds the number of
  // distinct terms the database accepts at once.
  const source = join(root, 'rollout-terms.jsonl');
  const output = Array.from({ length: 70_000 }, (_, i) => 'item' + i).join(' ');
  const turn = { type: 'response_item', payload: { type: 'function_call_output', call_id: 'a', output } };
  await writeFile(source, JSON.stringify(turn) + '\n');
  const session = adapterCli('import', 'codex', source, 'Many terms');
  const parts = cli(db, 'show', session)
    .split('\n')
    .map((line) => JSON.parse(line));
  assert.ok(parts.length > 1);
  assert.ok(JSON.parse(parts.map((part) => part.body.text).join('')).output === output);
  console.log('Offline native import, redaction, export, semantic search, snapshots and server handoff passed.');
} finally {
  await stop(server?.child);
  await rm(root, { recursive: true, force: true });
}
