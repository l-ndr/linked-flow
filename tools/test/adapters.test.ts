import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { fileURLToPath } from 'node:url';
import { adapter } from 'session-foundry/dist/cli/src/agents/index.js';
import { Client } from '../client/client.ts';
import { importFile, ingest, materialize } from '../adapters/foundry.ts';
import { entity, type Batch } from '../client/model.ts';

async function temporary(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), 'lf-adapter-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

function recorder() {
  const sent: unknown[] = [];
  const entries: Batch['entities'] = [];
  return {
    sent,
    entries,
    request: async (_route: string, body?: unknown) => {
      sent.push(body);
      return { id: randomUUID() };
    },
    append: async (_id: string, batch: Batch) => {
      sent.push(batch);
      entries.push(...batch.entities);
      return { head: entries.at(-1)!.id };
    },
  };
}

test('imports split only definitively rejected batches and preserve the head chain', async () => {
  const rows = [1, 2].map((body) => entity.parse({ id: randomUUID(), kind: 'tool', body }));
  const terms = 'too many distinct terms in one batch';
  const large = Object.assign(Error('request too large'), { status: 413 });
  for (const rejection of [large, Object.assign(Error(terms), { status: 400 }), Error('Error: ' + terms + '\n')]) {
    const batches: Batch[] = [];
    const append = async (_id: string, batch: Batch) => {
      batches.push(batch);
      if (batch.entities.length > 1) throw rejection;
      return { head: batch.entities[0].id };
    };
    assert.equal(await ingest({ append }, randomUUID(), null, rows), rows[1].id);
    assert.deepEqual(batches, [
      { expectedHead: null, entities: rows },
      { expectedHead: null, entities: [rows[0]] },
      { expectedHead: rows[0].id, entities: [rows[1]] },
    ]);
  }
  for (const error of [Error('connection lost'), Object.assign(Error(terms), { status: 500 }), large]) {
    let calls = 0;
    const append = async () => {
      calls++;
      throw error;
    };
    await assert.rejects(ingest({ append }, randomUUID(), null, error === large ? rows.slice(1) : rows), error);
    assert.equal(calls, 1);
  }
});

test('metadata uses the serialized UTF-8 byte limit', () => {
  const row = { id: randomUUID(), kind: 'user', body: 'ok', meta: { a: '🦆'.repeat(1022) } };
  assert.equal(Buffer.byteLength(JSON.stringify(row.meta)), 4096);
  assert.ok(entity.safeParse(row).success);
  row.meta.a += 'x';
  assert.ok(!entity.safeParse(row).success);
});

test('pipe reports the rejected line without leaking input or server messages', async (t) => {
  const cwd = await temporary(t);
  const mock = join(cwd, 'fetch.mjs');
  await writeFile(
    mock,
    `
    globalThis.fetch = async (_, {method}) => method === 'GET'
      ? Response.json({head: null})
      : Response.json({error: 'PRIVATE_RESPONSE'}, {status: 409});
  `
  );
  const cli = fileURLToPath(new URL('../client/cli.ts', import.meta.url));
  const result = spawnSync(process.execPath, ['--import', mock, cli, 'pipe', randomUUID()], {
    cwd,
    env: { HOME: cwd, PATH: process.env.PATH, LF_DB_TOKEN: 'x'.repeat(32) },
    encoding: 'utf8',
    input: '\n{"kind":"user","body":"PRIVATE_INPUT"}\n',
    timeout: 10000,
  });
  assert.equal(result.status, 1);
  assert.equal(result.stdout, '');
  assert.match(result.stderr, /Cannot confirm input line 2/);
  assert.doesNotMatch(result.stderr, /PRIVATE/);
});

test('export joins mirror fragments across pages and refuses incomplete forks', async (t) => {
  const dir = await temporary(t);
  const client = new Client('http://127.0.0.1', 'fixture');
  const id = randomUUID();
  const fragments = (kind: string, text: string) => {
    const json = JSON.stringify({ kind, role: 'user', text });
    return [json.slice(0, 10), json.slice(10)].map((piece, i) => ({
      kind: 'transcript_part',
      meta: { nativeId: 'source', agent: 'codex', originalKind: kind, part: i + 1, parts: 2 },
      body: { text: piece },
    }));
  };
  const [a, b] = fragments('message', 'one message 🦆');
  let rows = [a, b, ...fragments('reasoning', 'private reasoning')];
  client.request = async (path) => {
    const url = new URL(path, client.base);
    if (url.pathname === '/sessions/' + id) return { depth: rows.length, revision: 17 };
    assert.equal(url.searchParams.get('revision'), '17');
    const index = Number(url.searchParams.get('after'));
    return [{ ...rows[index], depth: index + 1, revision: 17 }];
  };
  const output = await materialize(client, id, 'codex', dir);
  const events = adapter('codex').read(output.file).events;
  assert.deepEqual(
    events.map((e) => [e.role, e.text]),
    [['user', 'one message 🦆']]
  );
  for (const bad of [[a], [b], [a, a], [a, { ...b, meta: { ...b.meta, nativeId: 'other' } }]]) {
    rows = bad;
    await assert.rejects(materialize(client, id, 'codex', dir), /transcript fragments/);
  }
});

test('import redacts a transcript before it is sent, and leaves the original as it was', async (t) => {
  const dir = await temporary(t);
  const secret = 'ghp_' + 'aB12'.repeat(9);
  const local = 'rose-violet-furniture';
  await writeFile(join(dir, '.env'), 'GITHUB_TOKEN=' + local + '\n');
  for (const agent of ['codex', 'claude']) {
    const events = [{ kind: 'message', role: 'user', text: 'please fix ' + secret }];
    const { file } = adapter(agent).write(dir, { agent, events }, undefined, dir);
    const original = await readFile(file, 'utf8');
    const client = recorder();
    await importFile(client, agent, file, 'Rotate ' + secret + ' and ' + local);
    const text = JSON.stringify(client.sent);
    assert.match(text, /please fix .*REDACTED/);
    assert.ok(!text.includes(secret));
    assert.ok(!text.includes(local));
    assert.equal(await readFile(file, 'utf8'), original);
  }
});

test('direct imports fragment large redacted events without splitting Unicode text', async (t) => {
  const dir = await temporary(t);
  const secret = 'ghp_' + 'aB12'.repeat(9);
  const text = 'large 🦆 '.repeat(30_000) + secret;
  const events = [{ kind: 'message', role: 'user', text }];
  const { file } = adapter('codex').write(dir, { agent: 'codex', events }, undefined, dir);
  const client = recorder();
  await importFile(client, 'codex', file, 'Long message');
  const { entries } = client;
  assert.ok(entries.length > 1);
  assert.equal(new Set(entries.map((row) => row.id)).size, entries.length);
  const parts = entries.map((row, i) => {
    assert.equal(row.kind, 'transcript_part');
    assert.equal(row.meta.part, i + 1);
    assert.equal(row.meta.parts, entries.length);
    const { text } = row.body as { text: string };
    assert.ok(text.isWellFormed());
    return text;
  });
  const restored = JSON.parse(parts.join(''));
  assert.ok(restored.text.startsWith(text.slice(0, -secret.length)));
  assert.ok(restored.text.includes('REDACTED'));
  assert.ok(!restored.text.includes(secret));
});

test('direct import checks complete source records and redacts every project in a session', async (t) => {
  const dirs = [await temporary(t), await temporary(t)];
  const keys = ['rose-violet-furniture', 'garden-orchid-kitchen'];
  const path = join(dirs[0], 'rollout.jsonl');
  const line = (row: object) => JSON.stringify(row) + '\n';
  let source = '';
  for (const [i, cwd] of dirs.entries()) {
    await writeFile(join(cwd, '.env'), 'GITHUB_TOKEN=' + keys[i] + '\n');
    source += line({ type: 'turn_context', payload: { cwd } });
    source += line({
      type: 'response_item',
      payload: { type: 'message', role: 'user', content: [{ type: 'input_text', text: keys[i] }] },
    });
  }
  const client = recorder();
  await writeFile(path, source + 'PRIVATE_TEXT\n');
  await assert.rejects(importFile(client, 'codex', path, 'demo'), {
    message: 'Invalid JSON record in transcript. Check the source before importing.',
  });
  assert.deepEqual(client.sent, []);
  const many = Array.from({ length: 17 }, (_, i) =>
    line({ type: 'turn_context', payload: { cwd: join(dirs[0], String(i)) } })
  ).join('');
  await writeFile(path, source + many);
  await assert.rejects(importFile(client, 'codex', path, 'demo'), /More than 16 working directories/);
  assert.deepEqual(client.sent, []);
  await writeFile(path, source);
  await importFile(client, 'codex', path, keys.join(' '));
  const payload = JSON.stringify(client.sent);
  for (const key of keys) assert.ok(!payload.includes(key));
  assert.equal(payload.match(/REDACTED/g)?.length, 4);
});

test('a client refuses plain HTTP to another machine', () => {
  assert.throws(() => new Client('http://example.com', 'fixture'), /HTTPS/);
});
