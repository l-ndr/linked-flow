import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { Client } from '../client/client.ts';
import { configuredClient } from '../client/placement.ts';

const a = {
  workspace: 'team-a',
  store: 'c980e351-df5c-448a-bd59-d075a33973a1',
  origin: 'https://a.example',
  tokenEnv: 'A_TOKEN',
};
const b = {
  workspace: 'team-b',
  store: 'c0b7cfb4-3547-4d48-9ce4-2c62ed7b7961',
  origin: 'http://[::1]:7484',
  tokenEnv: 'B_TOKEN',
};
const direct = { LF_DB_URL: 'https://default.example', LF_DB_TOKEN: 'd'.repeat(32), LF_TOKEN: 't'.repeat(32) };

function fixture(t: TestContext) {
  const dir = mkdtempSync(join(tmpdir(), 'lf-routes-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, 'routes.json');
  writeFileSync(path, JSON.stringify([a, b]));
  return { ...direct, LF_DB_ROUTES: path, LF_WORKSPACE: b.workspace, B_TOKEN: 'b'.repeat(32) };
}

test('a workspace pins requests and both streams to one endpoint and credential', async (t) => {
  const env = fixture(t);
  const client = configuredClient(env);
  const seen: string[] = [];
  t.mock.method(globalThis, 'fetch', async (url: URL, init: RequestInit) => {
    const headers = new Headers(init.headers);
    assert.equal(headers.get('authorization'), 'Bearer ' + env.B_TOKEN);
    assert.equal(headers.get('x-linkedflow-store'), b.store);
    assert.equal(init.redirect, 'error');
    assert.equal(url.origin, b.origin);
    seen.push(url.pathname);
    return new Response('{}');
  });
  // Neither a changed manifest nor an externally mutated URL can redirect a live client.
  writeFileSync(env.LF_DB_ROUTES, '[]');
  client.base.hostname = 'other.example';
  await client.request('/stats');
  await client.request('/search', { q: 'hello' });
  const signal = new AbortController().signal;
  await (await client.stream(undefined, 1, signal)).cancel();
  await (await client.stream(a.store, 2, signal)).cancel();
  await assert.rejects(client.request(a.origin), /Cross-origin/);
  assert.deepEqual(seen, ['/stats', '/search', '/changes/stream', '/sessions/' + a.store + '/stream']);
});

test('a wrong-store response aborts without retrying another endpoint', async (t) => {
  const client = configuredClient(fixture(t));
  const fetch = t.mock.method(globalThis, 'fetch', async () => new Response('{}', { status: 421 }));
  await assert.rejects(client.append(a.store, { expectedHead: null, entities: [] }), { status: 421 });
  assert.equal(fetch.mock.callCount(), 1);
});

test('a live client preserves Unicode text across network chunks and LF or CRLF frames', async (t) => {
  const client = configuredClient(fixture(t));
  const row = { body: 'one\u2028id: 9\u2029two 🦆' };
  const data = 'data: ' + JSON.stringify(row);
  const bytes = Buffer.from(': ping\n\n' + data + '\nid: 1\n\nid: 2\r\n' + data + '\r\n\r\n');
  const source = new ReadableStream({
    start(controller) {
      for (const byte of bytes) controller.enqueue(Uint8Array.of(byte));
      controller.close();
    },
  });
  const response = new Response(source);
  t.mock.method(globalThis, 'fetch', async () => {
    assert.ok(!response.bodyUsed, 'unexpected reconnect');
    return response;
  });
  const stream = client.follow(a.store);
  try {
    assert.deepEqual((await stream.next()).value, row);
    assert.deepEqual((await stream.next()).value, row);
  } finally {
    await stream.return(undefined);
  }
});

test('live stream errors bound incomplete frames and omit private JSON excerpts', async (t) => {
  const client = configuredClient(fixture(t));
  let frame = 'id: 1\ndata: PRIVATE_TEXT\n\n';
  t.mock.method(globalThis, 'fetch', async () => new Response(frame));
  await assert.rejects(client.follow().next(), { message: 'Invalid JSON in live stream' });
  frame = 'id: 1\ndata: ' + 'x'.repeat(2 << 20);
  await assert.rejects(client.follow().next(), /Oversized live stream frame/);
});

test('routing never falls back to a default endpoint or credential', (t) => {
  const env = fixture(t);
  for (const override of [
    { LF_DB_ROUTES: undefined },
    { LF_DB_ROUTES: '' },
    { LF_WORKSPACE: undefined },
    { LF_WORKSPACE: '' },
    { LF_WORKSPACE: 'Team-b' },
    { LF_WORKSPACE: a.workspace },
    { B_TOKEN: undefined },
    { B_TOKEN: '' },
    { B_TOKEN: 'b'.repeat(32) + '\n' },
  ])
    assert.throws(() => configuredClient({ ...env, ...override }));
  writeFileSync(env.LF_DB_ROUTES, 'broken');
  assert.throws(() => configuredClient(env), /JSON/);
});

test('an invalid reader override never falls back to the writer', () => {
  for (const token of ['', ' ', 'short', 'x'.repeat(32) + '\n', 'x'.repeat(513)]) {
    assert.throws(() => configuredClient({ ...direct, LF_DB_TOKEN: token }), /LF_DB_TOKEN/);
  }
  assert.throws(() => configuredClient({}), /LF_TOKEN/);
});

test('an invalid direct origin never falls back to loopback or silently drops a gateway path', () => {
  for (const LF_DB_URL of [
    '',
    'https://user@domain.example',
    'https://domain.example/api/..',
    'https://domain.example?x',
  ]) {
    assert.throws(() => configuredClient({ ...direct, LF_DB_URL }), /server origin/);
  }
  assert.equal(configuredClient({ ...direct, LF_DB_URL: direct.LF_DB_URL + '/' }).base.origin, direct.LF_DB_URL);
});

test('invalid and duplicate records fail even after the matching route', (t) => {
  const env = fixture(t);
  for (const invalid of [
    { workspace: b.workspace },
    { workspace: '' },
    { store: b.store.toUpperCase() },
    { store: 'bad' },
    { tokenEnv: '$TOKEN' },
    { token: 'secret' },
    { origin: 'http://remote.example' },
    { origin: 'https://a.example/..' },
    { origin: 'https://user@a.example' },
    { origin: 'https://a.example?p' },
    { origin: 'https://a.example#f' },
  ]) {
    writeFileSync(env.LF_DB_ROUTES, JSON.stringify([b, { ...a, ...invalid }]));
    assert.throws(() => configuredClient(env));
  }
});

test('unrouted clients preserve existing credentials and omit the pin', async (t) => {
  t.mock.method(globalThis, 'fetch', async (url: URL, init: RequestInit) => {
    const headers = new Headers(init.headers);
    const token = url.origin === direct.LF_DB_URL ? direct.LF_DB_TOKEN : direct.LF_TOKEN;
    assert.equal(headers.get('authorization'), 'Bearer ' + token);
    assert.equal(headers.has('x-linkedflow-store'), false);
    return new Response('{}');
  });
  await configuredClient(direct).request('/stats');
  await configuredClient({ LF_TOKEN: direct.LF_TOKEN }).request('/sessions');
  assert.throws(() => new Client(a.origin, direct.LF_DB_TOKEN, undefined, 'bad'));
});
