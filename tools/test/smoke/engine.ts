// Test the compiled binary, real local embedding model, CLI and browser. With
// --s3 it archives to an S3 emulator on port 57648 that takes unsigned requests. No database or credentials from .env are used.
import type { ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { chromium } from 'playwright-core';
import assert from 'node:assert/strict';
import { Client } from '../../client/client.ts';
import { startServer, stop } from './server.ts';
import { dashboard } from '../../console/server.ts';
import { importFile, materialize } from '../../adapters/foundry.ts';
import { adapter } from 'session-foundry/dist/cli/src/agents/index.js';

const token = randomUUID();
const dir = await mkdtemp(join(tmpdir(), 'lf-engine-'));
const env: NodeJS.ProcessEnv = {
  LF_DATA: join(dir, 'db'),
  LF_HOT_HOURS: '0',
  LF_EMBED_URL: 'http://127.0.0.1:7486/v1/embeddings',
  LF_EMBED_MODEL: 'sentence-transformers/all-MiniLM-L6-v2',
  LF_TOKEN: token,
};
if (process.argv.includes('--s3')) {
  const endpoint = 'http://127.0.0.1:57648';
  const Bucket = 'lf-' + randomUUID();
  Object.assign(env, {
    LF_ENDPOINT: endpoint,
    LF_BUCKET: Bucket,
    AWS_REGION: 'us-east-1',
    AWS_ACCESS_KEY_ID: 'test',
    AWS_SECRET_ACCESS_KEY: 'test',
  });
  assert.ok((await fetch(endpoint + '/' + Bucket, { method: 'PUT' })).ok);
} else env.LF_ARCHIVE_DIR = join(dir, 'cold');

let child: ChildProcess | undefined;
async function start() {
  await stop(child);
  const server = await startServer(env);
  child = server.child;
  child.stderr?.pipe(process.stderr);
  return new Client(server.origin, token);
}
async function waitFor(check: () => Promise<boolean>) {
  for (let i = 0; i < 120; i++) {
    if (await check()) return;
    await delay(100);
  }
  assert.fail('Timed out');
}

try {
  let db = await start();
  const messages = [
    'I forgot my password and cannot sign in.',
    'A worker redeployed the service.',
    'Customers report duplicate credit card charges.',
  ];
  const native = adapter('codex').write(
    dir,
    {
      agent: 'codex',
      events: messages.map((text, i) => ({ kind: 'message', role: i === 1 ? 'assistant' : 'user', text })),
    },
    undefined,
    dir
  );
  const id = await importFile(db, 'codex', native.file, 'login');
  await waitFor(async () => (await db.request('/stats')).vectors === 3);
  const q = 'locked out of my profile';
  const results = await db.request('/search', { q });
  assert.equal(results.mode, 'hybrid');
  assert.equal(results.entities[0].preview, messages[0]);
  assert.ok(results.entities[0].cosine > 0.1);
  const anchor = results.entities[0].id;
  const meaning = await db.request('/search', { q, mode: 'semantic', vectorCandidates: 128 });
  assert.equal(meaning.mode, 'semantic');
  assert.equal(meaning.entities[0].id, anchor);
  assert.equal((await db.request('/search', { q, mode: 'keyword' })).entities.length, 0);
  db = await start();
  await waitFor(async () => (await db.request('/stats')).archived_segments === 1);
  const reads = await Promise.all(
    Array.from({ length: 8 }, () => db.request('/entities/' + anchor + '?embedding=false'))
  );
  assert.ok(reads.every((x) => x.body.text === messages[0] && !('embedding' in x)));
  const { cold } = await db.request('/stats');
  assert.equal(cold.range_requests, 1);
  assert.equal(cold.hits, 7);
  assert.equal((await db.request('/search', { q })).entities[0].id, anchor);
  const ui = await dashboard(db, 0);
  const browser = await chromium.launch({ channel: 'chrome' });
  try {
    const page = await browser.newPage();
    const errors: string[] = [];
    page.on('pageerror', (e) => errors.push(e.message));
    page.setDefaultTimeout(8000);
    const history: string[] = [];
    page.on('request', (r) => {
      if (r.url().includes('/api/history/')) history.push(r.url());
    });
    await page.goto(ui.address);
    await page.locator('#title').waitFor();
    await page.locator('#mode').selectOption('semantic');
    await page.locator('#q').fill(q);
    await page.locator('#q').press('Enter');
    await page.locator('.row').filter({ hasText: messages[0] }).first().click();
    await page.locator('article.match button').click();
    await page.locator('#save').click();
    await page.getByRole('heading', { name: 'Fork of login' }).waitFor();
    const [s] = await db.request('/sessions');
    assert.equal(s.depth, 1);
    const follow = db.follow(s.id, 1);
    const next = follow.next();
    const message = 'New event streamed through the live feed';
    await db.request('/sessions/' + s.id + '/entities', {
      expectedHead: s.head,
      entities: [
        {
          id: randomUUID(),
          kind: 'message',
          body: { kind: 'message', role: 'assistant', text: message },
          state: 'waiting',
        },
      ],
    });
    const row = await Promise.race([next, delay(5000, null, { ref: false })]);
    assert.equal(row?.value.body.text, message);
    await follow.return(undefined);
    await page.getByText(message, { exact: true }).last().waitFor();
    assert.ok(history.at(-1)?.includes('after=1&limit=1&revision='), JSON.stringify(history));
    assert.deepEqual(errors, []);
    const output = await materialize(db, s.id, 'claude', dir);
    const exported = JSON.stringify(adapter('claude').read(output.file).events);
    assert.ok(exported.includes(messages[0]) && exported.includes(message) && !exported.includes(messages[2]));
    const current = await db.session(s.id);
    const missing = randomUUID();
    await db.request('/sessions/' + s.id + '/insert', {
      expectedRevision: current.revision,
      operationId: 'smoke',
      after: anchor,
      afterDepth: 1,
      before: current.head,
      entity: { id: missing, kind: 'tool_result', body: 'Recovered response' },
    });
    await page.getByText('Recovered response', { exact: true }).waitFor();
    await page.locator('article').last().locator('button').click();
    await page.locator('#name').fill('Recovered fork');
    await page.locator('#save').click();
    await page.getByRole('heading', { name: 'Recovered fork' }).waitFor();
    await page.getByText('Recovered response', { exact: true }).waitFor();
    const [fork] = await db.request('/sessions');
    assert.equal(fork.depth, 3);
    assert.deepEqual(
      (await Array.fromAsync(db.history(fork.id))).map((e) => e.id),
      [anchor, missing, current.head]
    );
    await db.request('/entities/' + missing + '/metadata', {
      expectedRevision: 0,
      meta: { tag: 'corrected-response' },
    });
    await waitFor(async () =>
      (await page.locator('article details pre').allTextContents()).some((text) =>
        text.includes('corrected-response')
      )
    );
    // A shared metadata update must refresh the focused occurrence without
    // jumping from the selected search result to the session's latest page.
    await page.locator('#mode').selectOption('keyword');
    await page.locator('#q').fill('"Recovered response"');
    await page.locator('#q').press('Enter');
    await page.locator('.row').filter({ hasText: 'Recovered response' }).first().click();
    await page.locator('article.match').waitFor();
    assert.equal(await page.locator('article').count(), 2);
    const prior = await db.request('/entities/' + missing);
    await db.request('/entities/' + missing + '/metadata', {
      expectedRevision: prior.metadata_revision,
      meta: { tag: 'updated-from-another-client' },
    });
    await waitFor(
      async () =>
        (await page.locator('article.match details pre').textContent())?.includes(
          'updated-from-another-client'
        ) === true
    );
    assert.equal(await page.locator('article').count(), 2);
    // Hold an old history response while another client patches a row that
    // isn't present on the previously displayed page.
    await page.locator('#all').click();
    await page.locator(`.row[data-id="${id}"]`).click();
    await page.locator('article').filter({ hasText: messages[2] }).waitFor();
    const patch = await db.request('/entities/' + missing);
    await page.route(
      '**/api/history/' + fork.id + '?*',
      async (route) => {
        const response = await route.fetch();
        await db.request('/entities/' + missing + '/metadata', {
          expectedRevision: patch.metadata_revision,
          meta: { tag: 'patched-during-load' },
        });
        // Observing a later change on the feed proves that the earlier
        // metadata notification has reached the browser before delivery.
        await db.request('/sessions', { title: 'Refresh barrier' });
        await page.locator('.row').filter({ hasText: 'Refresh barrier' }).waitFor();
        await route.fulfill({ response });
      },
      { times: 1 }
    );
    await page.locator(`.row[data-id="${fork.id}"]`).click();
    await waitFor(async () =>
      (await page.locator('article details pre').allTextContents()).some((text) =>
        text.includes('patched-during-load')
      )
    );
    assert.deepEqual(errors, []);
  } finally {
    await browser.close();
    await ui.app.close();
  }
  console.log('Real MiniLM, archive, restart, browser fork, CLI stream, live refresh and native export passed.');
} finally {
  await stop(child);
  await rm(dir, { recursive: true, force: true });
}
