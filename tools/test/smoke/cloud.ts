// Two private stores and a loopback-only, in-memory object endpoint. The
// endpoint checks conditional publication and the exact requested byte ranges.
import assert from 'node:assert/strict';
import { execFileSync, type ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { configuredClient } from '../../client/placement.ts';
import { startServer, stop } from './server.ts';

const bin = process.env.LF_TEST_BIN_DIR || 'target/release';
const root = await mkdtemp(join(tmpdir(), 'lf-cloud-'));
const objects = new Map<string, Buffer>();
const children: ChildProcess[] = [];
let reads = 0;
let bytes = 0;
const archive = createServer(async (req, res) => {
  try {
    const key = req.url!;
    assert.match(key, /^\/test-bucket\/[0-9a-f]{32}-[0-9a-f]{16}\.lfs$/);
    assert.match(req.headers.authorization ?? '', /^AWS4-HMAC-SHA256 /);
    res.setHeader('ETag', '"test"');
    res.setHeader('Last-Modified', new Date().toUTCString());
    if (req.method === 'PUT') {
      assert.equal(req.headers['if-none-match'], '*');
      assert(!objects.has(key));
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      objects.set(key, Buffer.concat(chunks));
      res.end();
      return;
    }
    assert.equal(req.method, 'GET');
    const data = objects.get(key)!;
    // Each store has exactly eight adjacent frames in a single segment.
    assert.equal(req.headers.range, 'bytes=0-' + (data.length - 1));
    reads++;
    bytes += data.length;
    res.writeHead(206, {
      'Content-Length': data.length,
      'Content-Range': 'bytes 0-' + (data.length - 1) + '/' + data.length,
    });
    res.end(data);
  } catch (error) {
    console.error(error);
    res.writeHead(400).end();
  }
});

try {
  archive.listen(0, '127.0.0.1');
  await once(archive, 'listening');
  const addr = archive.address();
  assert(addr && typeof addr === 'object');
  const routes = [];
  const env: NodeJS.ProcessEnv = { LF_DB_ROUTES: join(root, 'routes.json') };
  const sessions = new Map<string, string>();
  for (const workspace of ['east', 'west']) {
    const path = join(root, workspace);
    const run = (args: string[], input?: string) =>
      execFileSync(join(bin, 'linkedflow'), [path, ...args], { encoding: 'utf8', input }).trim();
    const store: string = JSON.parse(run(['init', 'external-384'])).store;
    const session = run(['new', workspace]);
    sessions.set(workspace, session);
    let expectedHead: string | null = null;
    for (let i = 0; i < 8; i++) {
      const id = randomUUID();
      run(
        ['batch', session],
        JSON.stringify({ expectedHead, entities: [{ id, kind: 'message', body: workspace + ' ' + i }] })
      );
      expectedHead = id;
    }
    const tokenEnv = 'STORE_' + workspace;
    const token = randomUUID();
    env[tokenEnv] = token;
    const { child, origin } = await startServer(
      {
        LF_DATA: path,
        LF_EXPECTED_STORE_ID: store,
        LF_TOKEN: token,
        LF_HOT_HOURS: '0',
        LF_BUCKET: 'test-bucket',
        LF_ENDPOINT: 'http://127.0.0.1:' + addr.port,
        AWS_REGION: 'us-east-1',
        AWS_ACCESS_KEY_ID: 'local',
        AWS_SECRET_ACCESS_KEY: 'local',
      },
      join(bin, 'linkedflow-server')
    );
    children.push(child);
    routes.push({ workspace, store, origin, tokenEnv });
  }
  await writeFile(env.LF_DB_ROUTES!, JSON.stringify(routes));
  await Promise.all(
    routes.map(async ({ workspace, store }) => {
      const db = configuredClient({ ...env, LF_WORKSPACE: workspace });
      for (let i = 0; i < 100; i++) {
        const stats = await db.request('/stats');
        assert.equal(stats.store, store);
        if (stats.archived_segments === 1) break;
        assert(i < 99, 'archive did not publish');
        await delay(50);
      }
      const result = await db.request('/search', { q: workspace });
      assert.equal(result.entities.length, 8);
      assert.equal((await db.request('/stats')).cold.range_requests, 0);
      for (let pass = 0; pass < 2; pass++) {
        const rows = [];
        for await (const row of db.history(sessions.get(workspace)!, 0, 8)) rows.push(row.body);
        assert.deepEqual(
          rows,
          Array.from({ length: 8 }, (_, i) => workspace + ' ' + i)
        );
      }
      assert.equal((await db.request('/stats')).cold.range_requests, 1);
    })
  );
  assert.equal(objects.size, 2);
  assert.equal(reads, 2);
  assert.equal(
    bytes,
    [...objects.values()].reduce((total, data) => total + data.length, 0)
  );
  console.log({ stores: routes.length, puts: objects.size, rangeGets: reads, bytes });
} finally {
  for (const child of children) await stop(child);
  archive.closeAllConnections();
  archive.close();
  await rm(root, { recursive: true, force: true });
}
