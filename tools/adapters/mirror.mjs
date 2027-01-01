// Local, one-way transcript mirror. No sf commands, hooks, sockets or cloud clients.
import { spawn, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import {
  closeSync,
  constants,
  existsSync,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
  realpathSync,
  readdirSync,
  readSync,
  statSync,
  watch,
  writeFileSync,
} from 'node:fs';
import { homedir } from 'node:os';
import { basename, dirname, join, relative, resolve, sep } from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { parseClaude, claudeSaid } from 'session-foundry/dist/cli/src/agents/claude.js';
import { parseCodex } from 'session-foundry/dist/cli/src/agents/codex.js';
import { uuidFrom } from 'session-foundry/dist/cli/src/util.js';
import { redact } from 'session-foundry/dist/cli/src/sync/redact.js';
import { entries, workingDirectory } from './entries.ts';

process.umask(0o077);
const script = fileURLToPath(import.meta.url);
const repo = resolve(dirname(script), '../..');
const home = resolve(process.env.LF_MIRROR_HOME || join(homedir(), '.local/share/linkedflow/mirror'));
const db = join(home, 'sessions.lfdb');
const binary = join(repo, 'target/release/linkedflow');
const helper = join(repo, 'target/release/linkedflow-mirror');
const codex = resolve(process.env.CODEX_HOME || join(homedir(), '.codex'));
const claude = resolve(process.env.CLAUDE_CONFIG_DIR || join(homedir(), '.claude'));
const roots = [join(codex, 'sessions'), join(codex, 'archived_sessions'), join(claude, 'projects')];
const [command = 'status', ...args] = process.argv.slice(2);
const embeddings = args.includes('--embeddings');
const model = 'sentence-transformers/all-MiniLM-L6-v2';
const hash = (s) => createHash('sha256').update(s).digest('hex');
const label = 'dev.linkedflow.mirror.' + hash(home).slice(0, 12);
const log = (value) => console.log(JSON.stringify(value));
const error = (reason) => Object.assign(Error(reason), { reason });
const changed = error('mirror database changed or rolled back, restore matching data and checkpoints');
const missingBuild = error('run cargo build --release --locked -p linkedflow -p linkedflow-mirror');
const delay = (ms) => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
let checkStop, pin;

function call(bin, args, input) {
  const env = { PATH: '/usr/bin:/bin' };
  pin ??= stateStore(true).pin;
  if (pin.id) env.LF_EXPECTED_STORE_ID = pin.id;
  else if (args[0] !== 'init') throw changed;
  // A helper can finish reading without waiting for the parent to close its
  // end of the pipe. Identical retries are safe after an ambiguous commit.
  if (bin === helper) {
    env.LF_INPUT_BYTES = String(Buffer.byteLength(input));
    env.LF_MIRROR_REVISION = pin.revision;
  }
  for (let i = 0; ; i++) {
    checkStop?.();
    const r = spawnSync(bin, [db, ...args], {
      encoding: 'utf8',
      input,
      maxBuffer: 16 << 20,
      env,
      timeout: bin === helper ? 30_000 : 0,
    });
    if (r.error?.code === 'ETIMEDOUT' && i === 0) continue;
    if (r.error?.code === 'ENOENT') throw missingBuild;
    if (r.error && r.error.code !== 'EPIPE') throw error(r.error.code || 'local binary failed');
    if (r.status === 0) return r.stdout;
    if (/store UUID mismatch|mirror checkpoint ahead of store|missing catalog/.test(r.stderr)) throw changed;
    if ((r.stderr?.includes('store already open') || r.error?.code === 'EPIPE') && i < 100) {
      delay(75);
      continue;
    }
    // Never copy a parse error containing transcript data into the service log.
    const why = [
      'source head diverged',
      'source session was edited',
      'store already open',
      'too many distinct terms',
      'invalid body',
      'recursion limit',
      'invalid metadata',
      'invalid title',
      'oversized group',
      'batch exceeds',
      'unknown session',
      'head changed',
      'No space left',
      'duplicate source',
    ].find((s) => r.stderr?.includes(s));
    throw error(why || 'local database command failed');
  }
}
const cli = (...args) => JSON.parse(call(binary, args));

function uv() {
  const path =
    process.env.LF_MIRROR_UV ||
    process.env.PATH.split(':')
      .map((dir) => join(dir, 'uv'))
      .find(existsSync);
  if (!path || !existsSync(path)) throw error('install uv to use offline embeddings');
  return resolve(path);
}

// The Python process receives only redacted text and has no database handle.
function encoder() {
  const worker = spawn(
    '/usr/bin/nice',
    ['-n', '10', uv(), 'run', '--offline', '--python', '3.12', 'embeddings/encoder.py', '--pipe'],
    {
      cwd: repo,
      stdio: ['pipe', 'pipe', 'ignore'],
      env: { HOME: homedir(), PATH: '/usr/bin:/bin', TOKENIZERS_PARALLELISM: 'false', UV_OFFLINE: '1' },
    }
  );
  const lines = createInterface({ input: worker.stdout, crlfDelay: Infinity });
  const replies = lines[Symbol.asyncIterator]();
  worker.on('error', () => lines.close());
  worker.stdin.on('error', () => lines.close());
  return {
    async encode(texts) {
      worker.stdin.write(JSON.stringify(texts) + '\n');
      const { value, done } = await replies.next();
      if (done) throw error('offline encoder failed, check uv and cached MiniLM assets');
      const vectors = JSON.parse(value);
      if (vectors.length !== texts.length) throw error('encoder returned wrong vector count');
      return vectors;
    },
    close() {
      worker.stdin.end();
    },
  };
}

// Only the watcher can run multiple passes. Keep its model warm between
// nearby bursts without pinning it for the lifetime of the daemon.
let warmEncoder, idleTimer;
async function indexPending(follow = false) {
  let added = 0,
    input = '',
    worker;
  try {
    for (;;) {
      const [count, rows] = JSON.parse(call(helper, ['index', model], input));
      added += count;
      if (!rows.length) {
        if (follow && worker) {
          warmEncoder = worker;
          worker = undefined;
          idleTimer = setTimeout(() => {
            warmEncoder.close();
            warmEncoder = undefined;
          }, 30_000).unref();
        }
        return { added };
      }
      if (!worker) {
        clearTimeout(idleTimer);
        worker = warmEncoder ?? encoder();
        warmEncoder = undefined;
      }
      const vectors = await worker.encode(rows.map(([, text]) => text));
      input = JSON.stringify(rows.map(([id], i) => [id, vectors[i]]));
    }
  } finally {
    worker?.close();
  }
}

// Filenames come from outside the redacted transcript. Preserve native UUIDs
// and agent identifiers while keeping arbitrary names out of the indexes.
function sourceId(name) {
  return /^(?:[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}|agent-[a-f\d]{7,64})$/i.test(name)
    ? name
    : 'lf' + hash(name).slice(0, 24);
}

function source(path) {
  const file = basename(path);
  if (!file.endsWith('.jsonl')) return;
  const nativeId = file.slice(0, -6);
  for (const root of roots) {
    const rel = relative(root, path);
    if (rel.startsWith('..')) continue;
    const parts = rel.split(sep);
    const agent = root === roots[2] ? 'claude' : 'codex';
    const subagent = agent === 'claude' && parts.length === 4 && parts[2] === 'subagents';
    if (agent === 'claude' && parts.length !== 2 && !subagent) continue;
    if (agent === 'codex' && !file.startsWith('rollout-')) continue;
    // Codex can move rollouts between live and archived directories.
    const identity = agent === 'codex' ? file : rel;
    const key = hash(agent + '\n' + identity).slice(0, 24);
    return {
      path,
      root,
      key,
      agent,
      subagent,
      parent: subagent ? sourceId(parts[1]) : undefined,
      nativeId: sourceId(agent === 'codex' ? nativeId.slice(-36) : nativeId),
    };
  }
}

function* discover(dir, depth = 0) {
  if (!existsSync(dir) || lstatSync(dir).isSymbolicLink()) return;
  for (const item of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, item.name);
    if (item.isDirectory() && depth < 3) yield* discover(path, depth + 1);
    if (item.isFile()) {
      const found = source(path);
      if (found) yield found;
    }
  }
}

// Read up to the size captured before scanning. Leave an unterminated last
// line for the next pass, even if it happens to be valid JSON already.
function* records(fd, pos, size) {
  const carry = [];
  let length = 0;
  const decoder = new TextDecoder('utf-8', { fatal: true });
  const buf = Buffer.allocUnsafe(512 << 10);
  while (pos < size) {
    const count = readSync(fd, buf, 0, Math.min(size - pos, buf.length), pos);
    if (!count) throw error('file shortened during read');
    const bytes = buf.subarray(0, count);
    let start = 0;
    while (start < count) {
      const end = bytes.indexOf(10, start);
      const piece = bytes.subarray(start, end < 0 ? count : end);
      length += piece.length;
      if (length > 32 << 20) throw error('native line exceeds 32 MiB');
      // Retain only bytes that outlive this read. Join a large record once.
      if (end < 0) {
        carry.push(Buffer.from(piece));
        break;
      }
      const line = decoder.decode(carry.length ? Buffer.concat([...carry, piece], length) : piece);
      carry.length = 0;
      length = 0;
      start = end + 1;
      yield { end: pos + start, line };
    }
    pos += count;
  }
}

function fingerprint(fd, end) {
  // Check both boundaries before resuming. No reread of a growing multi-GB file.
  const h = createHash('sha256');
  for (const start of new Set([0, Math.max(0, end - 8192)])) {
    const buf = Buffer.alloc(Math.min(8192, end - start));
    if (buf.length && readSync(fd, buf, 0, buf.length, start) !== buf.length) throw error('short prefix');
    h.update(buf);
  }
  return h.digest('hex');
}

function parse(row, src, seen) {
  if (src.agent === 'codex') {
    // A compaction replacement repeats earlier messages in a nonempty rollout.
    if (seen && row.type === 'compacted' && !row.payload?.message) return [];
    return parseCodex([row]).events;
  }
  // Dedicated sidechain files are separate transcripts. Native file order
  // retains historical branches and compacted turns, like an event log.
  if (src.subagent) row.isSidechain = false;
  if (row.type === 'attachment' || (row.type === 'user' && typeof row.message?.content === 'string')) {
    const said = claudeSaid(row);
    if (said) return [{ kind: 'message', ...said }];
  }
  return parseClaude([row], '', true).events;
}

function stateStore(readOnly = false) {
  const file = join(home, 'offsets.sqlite');
  const sql = new DatabaseSync(file, { readOnly });
  sql.exec('PRAGMA busy_timeout=3000');
  if (!readOnly)
    sql.exec(
      'PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE IF NOT EXISTS files (key TEXT PRIMARY KEY, state TEXT NOT NULL); CREATE TABLE IF NOT EXISTS info (key TEXT PRIMARY KEY, value TEXT NOT NULL)'
    );
  const put = sql.prepare('INSERT OR REPLACE INTO files VALUES (?,?)');
  const set = sql.prepare('INSERT OR REPLACE INTO info VALUES (?,?)');
  const get = sql.prepare('SELECT value FROM info WHERE key=?');
  // Read commands can check the pin without loading every source checkpoint.
  let saved;
  return {
    pin: { id: get.get('store')?.value, revision: get.get('revision')?.value ?? '0' },
    get saved() {
      return (saved ??= new Map(
        sql
          .prepare('SELECT key, state FROM files')
          .all()
          .map((r) => [r.key, JSON.parse(r.state)])
      ));
    },
    get: (k) => get.get(k)?.value,
    set: (k, v) => set.run(k, String(v)),
    commit(group, { results, revision }) {
      if (results.length !== group.length) throw error('incomplete response');
      sql.exec('BEGIN IMMEDIATE');
      try {
        for (const [i, { key, next }] of group.entries()) {
          Object.assign(next, results[i]);
          put.run(key, JSON.stringify(next));
        }
        set.run('revision', revision);
        sql.exec('COMMIT');
      } catch (e) {
        sql.exec('ROLLBACK');
        throw e;
      }
      this.pin.revision = revision;
      for (const { key, next } of group) this.saved.set(key, next);
    },
  };
}

function summary(saved) {
  const counts = { codex: 0, claude: 0, subagent: 0, events: 0, entities: 0, empty: 0, bytes: 0 };
  for (const s of saved.values()) {
    counts[s.subagent ? 'subagent' : s.agent]++;
    counts.events += s.events;
    counts.entities += s.entities;
    counts.bytes += s.offset;
    if (!s.events) counts.empty++;
  }
  return counts;
}

function mirror(state) {
  let queue = [],
    bytes = 0;
  const failures = new Map();
  const fail = (src, e) => failures.set(src.key, e.reason || e.code || 'invalid record');
  function inputs(group) {
    // The native redactor reads the project's local secret patterns.
    // Share one invocation only within the same directory. Slice at
    // exact source boundaries before deriving event IDs or titles.
    const clean = redact(
      group.flatMap((item) => item.raw),
      { cwd: group[0].dir }
    );
    let offset = 0;
    return group.map(({ src, prev, next, raw, firstTime }) => {
      const events = clean.slice(offset, offset + raw.length);
      offset += raw.length;
      const meta = { agent: src.agent, subagent: src.subagent, nativeId: src.nativeId, parentSession: src.parent };
      const rows = events.flatMap((event, i) => {
        const key = src.key + ':' + ((prev?.events ?? 0) + i);
        return entries(event, meta, (part) => uuidFrom(part === undefined ? key : key + ':' + part));
      });
      next.entities = (prev?.entities ?? 0) + rows.length;
      if (prev) return { session: prev.session, head: prev.head, events: rows };
      // Keep the stable recovery tag without copying the first prompt into the catalog.
      const agent = src.subagent ? 'Claude subagent' : src.agent === 'claude' ? 'Claude' : 'Codex';
      const title = `${agent} · lf${src.key}`;
      const updatedAt = rows.find((r) => r.addedAt)?.addedAt ?? firstTime ?? new Date(next.mtime).toISOString();
      return { start: { title, updatedAt }, events: rows };
    });
  }
  function apply(group) {
    try {
      state.commit(group, JSON.parse(call(helper, [], JSON.stringify(inputs(group)))));
      for (const item of group) failures.delete(item.key);
    } catch (e) {
      if (e === changed || e === missingBuild) throw e;
      // One bad file must not stall other agents. Retrying is safe after
      // an ambiguous write because the tag and event IDs are deterministic.
      if (group.length === 1) return fail(group[0], e);
      const mid = group.length >> 1;
      apply(group.slice(0, mid));
      apply(group.slice(mid));
    }
  }
  function flush() {
    if (queue.length) apply(queue);
    queue = [];
    bytes = 0;
  }
  function sync(src) {
    const stamp = lstatSync(src.path);
    if (!stamp.isFile()) return;
    const initial = state.saved.get(src.key);
    if (initial && initial.size === stamp.size && initial.mtime === stamp.mtimeMs && initial.ino === stamp.ino)
      return;
    if (realpathSync.native(src.path) !== join(realpathSync.native(src.root), relative(src.root, src.path)))
      throw error('refusing symbolic link');
    const fd = openSync(src.path, constants.O_RDONLY | constants.O_NOFOLLOW);
    try {
      const file = fstatSync(fd);
      const offset = initial?.offset ?? 0;
      if (
        initial &&
        (file.size < offset ||
          fingerprint(fd, offset) !== initial.signature ||
          (offset && initial.ino !== file.ino && file.size !== offset))
      )
        throw error('source replaced or truncated');
      let cwd = initial?.cwd,
        end = offset,
        raw = [],
        size = 0,
        firstTime;
      function stage(final) {
        const prev = state.saved.get(src.key);
        if (end === (prev?.offset ?? 0) && !final) return;
        const dir = cwd && existsSync(cwd) ? cwd : undefined;
        const next = {
          agent: src.agent,
          subagent: src.subagent,
          offset: end,
          signature: fingerprint(fd, end),
          events: (prev?.events ?? 0) + raw.length,
          entities: prev?.entities ?? 0,
          cwd,
          ino: file.ino,
          size: final ? file.size : -1,
          mtime: file.mtimeMs,
        };
        // Even an offset-only advance must check the pinned store and head.
        if (bytes + size > 2_500_000 || queue.length === 24 || queue[0]?.dir !== dir) flush();
        queue.push({ key: src.key, src, prev, next, raw, dir, firstTime });
        bytes += size;
        if (!final || bytes > 2_000_000) flush();
        if (failures.has(src.key)) throw error(failures.get(src.key));
        raw = [];
        size = 0;
      }
      for (const record of records(fd, offset, file.size)) {
        const row = record.line.trim() ? JSON.parse(record.line) : null;
        const location = workingDirectory(src.agent, row);
        if (location && location !== cwd) {
          // A turn can switch projects. Redact earlier events with their own
          // folder and checkpoint only up to the preceding source record.
          if (cwd && raw.length) stage(false);
          cwd = location;
        }
        end = record.end;
        if (!firstTime && Number.isFinite(Date.parse(row?.timestamp)))
          firstTime = new Date(row.timestamp).toISOString();
        if (!row) continue;
        const additions = parse(
          row,
          src,
          (initial?.events ?? 0) > 0 || raw.length > 0 || (state.saved.get(src.key)?.events ?? 0) > 0
        );
        for (const event of additions) {
          raw.push(event);
          size += Buffer.byteLength(JSON.stringify(event));
        }
        if (size >= 1_500_000 || raw.length >= 400) stage(false);
      }
      stage(true);
    } finally {
      closeSync(fd);
    }
  }
  function scan(files) {
    for (const src of files) {
      failures.delete(src.key);
      try {
        sync(src);
      } catch (e) {
        if (e === changed || e === missingBuild) throw e;
        fail(src, e);
      }
    }
    flush();
    state.set('errors', JSON.stringify(Object.fromEntries(failures)));
    state.set('scan', new Date().toISOString());
  }
  return { scan, failures };
}

function setup() {
  mkdirSync(home, { recursive: true, mode: 0o700 });
  const info = lstatSync(home);
  if (!info.isDirectory() || info.mode & 0o077 || info.uid !== process.getuid())
    throw error('mirror folder must be private');
}

// One independent user job. Its plist stays in the mirror directory, so
// a local test ends at logout and installs no login items or agent hooks.
function service(action) {
  if (process.platform !== 'darwin') throw error('use watch in the foreground on this platform');
  const domain = 'gui/' + process.getuid();
  const target = domain + '/' + label;
  const ctl = (...args) => spawnSync('/bin/launchctl', args, { encoding: 'utf8' });
  const job = ctl('print', target);
  const running = job.status === 0;
  const pid = job.stdout?.match(/^\s*pid = (\d+)$/m)?.[1];
  if (action === 'status') return { loaded: running, pid: pid ? Number(pid) : null };
  if (action === 'stop') {
    if (!running) return { loaded: false };
    if (pid && job.stdout.includes('--managed') && existsSync(join(home, 'offsets.sqlite'))) {
      // launchd can terminate all children on bootout. Wait for the watcher
      // to park outside a native database operation before unloading it.
      const state = stateStore();
      state.set('stop', pid);
      try {
        const deadline = Date.now() + 30000;
        while (state.get('idle') !== pid) {
          if (Date.now() >= deadline) throw error('still finishing a database operation, retry stop');
          delay(50);
        }
        if (ctl('bootout', target).status !== 0) throw error('could not unload local mirror');
      } finally {
        state.set('stop', '');
      }
    } else if (ctl('bootout', target).status !== 0) throw error('could not unload local mirror');
    return { loaded: false };
  }
  if (running) {
    if (embeddings && !job.stdout.includes('--embeddings')) throw error('stop first to enable embeddings');
    return service('status');
  }
  setup();
  for (const path of [helper, binary]) if (!existsSync(path)) throw missingBuild;
  const plist = join(home, 'mirror.plist');
  const settings = {
    Label: label,
    ProgramArguments: [process.execPath, '--disable-warning=ExperimentalWarning', script, 'watch', '--managed'],
    EnvironmentVariables: { LF_MIRROR_HOME: home, CODEX_HOME: codex, CLAUDE_CONFIG_DIR: claude },
    WorkingDirectory: repo,
    RunAtLoad: true,
    KeepAlive: true,
    ThrottleInterval: 30,
    Nice: 10,
    StandardOutPath: join(home, 'service.log'),
    StandardErrorPath: join(home, 'service.log'),
  };
  if (embeddings) {
    settings.ProgramArguments.push('--embeddings');
    settings.EnvironmentVariables.LF_MIRROR_UV = uv();
  }
  const converted = spawnSync('/usr/bin/plutil', ['-convert', 'xml1', '-o', '-', '--', '-'], {
    input: JSON.stringify(settings),
  });
  if (converted.status !== 0) throw error('could not create service description');
  writeFileSync(plist, converted.stdout, {
    mode: 0o600,
    flag: constants.O_WRONLY | constants.O_CREAT | constants.O_TRUNC | constants.O_NOFOLLOW,
  });
  if (ctl('bootstrap', domain, plist).status !== 0)
    throw error('could not start local mirror, use watch in the foreground');
  return service('status');
}

function allSources() {
  const found = new Map();
  for (const root of roots) for (const f of discover(root)) if (!found.has(f.key)) found.set(f.key, f);
  return [...found.values()].sort((a, b) => Number(a.subagent) - Number(b.subagent));
}

async function run(follow) {
  setup();
  const lock = new DatabaseSync(join(home, 'writer.sqlite'));
  try {
    lock.exec('BEGIN EXCLUSIVE');
  } catch {
    throw error('another mirror is running');
  }
  const state = stateStore();
  if (follow && args.includes('--managed')) {
    const pid = String(process.pid);
    state.set('idle', '');
    checkStop = () => {
      if (state.get('stop') !== pid) return;
      state.set('idle', pid);
      // No database command can start on this event loop while parked.
      // Resume if the controller goes away before unloading the job.
      const deadline = Date.now() + 40000;
      while (state.get('stop') === pid && Date.now() < deadline) delay(100);
      state.set('idle', '');
      state.set('stop', '');
    };
  }
  pin = state.pin;
  if (!pin.id) {
    if (existsSync(db) || state.saved.size) throw changed;
    pin.id = cli('init').store;
    state.set('store', pin.id);
  } else {
    const stats = cli('stats');
    if (stats.store !== pin.id || BigInt(stats.revision) < BigInt(pin.revision)) throw changed;
    if (!state.get('revision')) {
      pin.revision = String(stats.revision);
      state.set('revision', pin.revision);
    }
  }
  const { scan, failures } = mirror(state);
  state.set('embeddings', embeddings);
  state.set('indexError', '');
  let indexing, indexFailure;
  function scheduleIndex() {
    if (!embeddings || indexing) return;
    indexing = indexPending(follow)
      .then(() => state.set('indexError', ''))
      .catch((e) => {
        state.set('indexError', e.reason || 'indexing failed');
        if (e === changed || e === missingBuild) indexFailure = e;
        if (!follow) process.exitCode = 1;
      })
      .finally(() => {
        indexing = undefined;
      });
  }
  const watchers = new Map(),
    pending = new Map(),
    hot = new Map();
  function remember(f) {
    hot.delete(f.key);
    hot.set(f.key, f);
    if (hot.size > 64) hot.delete(hot.keys().next().value);
  }
  let wake;
  function watchRoots() {
    for (const root of roots) {
      if (watchers.has(root) || !existsSync(root) || lstatSync(root).isSymbolicLink()) continue;
      try {
        // The poll timer keeps a healthy watcher alive. A fatal error must
        // allow exit without leaving filesystem listeners holding it open.
        const w = watch(root, { recursive: true, persistent: false }, (_, name) => {
          if (!name || !name.endsWith('.jsonl')) return;
          const entry = source(join(root, name));
          if (entry) {
            pending.set(entry.key, entry);
            remember(entry);
            wake?.();
          }
        });
        w.on('error', () => {
          w.close();
          watchers.delete(root);
        });
        watchers.set(root, w);
      } catch {
        /* periodic reconciliation still runs */
      }
    }
  }
  let nextScan = 0;
  do {
    if (indexFailure) throw indexFailure;
    checkStop?.();
    if (Date.now() >= nextScan) {
      if (follow) watchRoots();
      const files = allSources();
      scan(files);
      if (follow) state.set('ready', process.pid);
      if (follow) {
        hot.clear();
        for (const f of files
          .filter((f) => state.saved.get(f.key)?.mtime > Date.now() - 1800000)
          .sort((a, b) => state.saved.get(a.key).mtime - state.saved.get(b.key).mtime))
          remember(f);
      }
      scheduleIndex();
      nextScan = Date.now() + 60000;
      if (!follow)
        log({ discovered: files.length, ...summary(state.saved), errors: Object.fromEntries(failures) });
    } else {
      // Some filesystem notifications are coalesced while a writer keeps
      // a descriptor open. Stat only the recent working set between scans.
      for (const f of hot.values()) {
        if (pending.has(f.key) || failures.has(f.key)) continue;
        const stamp = lstatSync(f.path, { throwIfNoEntry: false });
        const prior = state.saved.get(f.key);
        if (!stamp) hot.delete(f.key);
        else if (!prior || stamp.size !== prior.size || stamp.mtimeMs !== prior.mtime || stamp.ino !== prior.ino)
          pending.set(f.key, f);
      }
      const list = [...pending.values()].filter((f) => existsSync(f.path));
      pending.clear();
      if (list.length) {
        scan(list);
        scheduleIndex();
      }
    }
    if (!follow) break;
    if (!pending.size) {
      await new Promise((resolve) => {
        const timer = setTimeout(resolve, 1500);
        wake = () => {
          clearTimeout(timer);
          resolve();
        };
      });
      wake = undefined;
    }
    // Coalesce notification storms without sleeping through a fresh turn.
    if (pending.size) await sleep(100);
  } while (true);
  await indexing;
  lock.close();
  if (failures.size) process.exitCode = 1;
}

function filters(values) {
  const result = {};
  for (const arg of values) {
    if (arg === '--main') result.subagent = false;
    else if (arg === '--subagents') result.subagent = true;
    else if (arg === '--claude') result.agent = 'claude';
    else if (arg === '--codex') result.agent = 'codex';
  }
  return result;
}

function list() {
  const requested = filters(args);
  if (!Object.keys(requested).length)
    return JSON.parse(call(binary, ['feed'], JSON.stringify({ limit: 20, latest: 0 })));
  const { saved } = stateStore(true);
  const ids = [...saved.values()]
    .filter((s) => Object.entries(requested).every(([k, v]) => s[k] === v))
    .map((s) => s.session);
  return JSON.parse(call(helper, ['list'], JSON.stringify(ids)));
}

try {
  if (command === 'once' || command === 'watch') await run(command === 'watch');
  else if (command === 'index') log(await indexPending());
  else if (command === 'start' || command === 'stop') log(service(command));
  else if (command === 'discover') {
    const files = allSources();
    log({
      files: files.length,
      subagents: files.filter((f) => f.subagent).length,
      bytes: files.reduce((n, f) => n + statSync(f.path).size, 0),
    });
  } else if (command === 'status') {
    if (!existsSync(join(home, 'offsets.sqlite'))) throw error('no local mirror yet');
    const state = stateStore(true);
    const job = process.platform === 'darwin' ? service('status') : undefined;
    if (job?.loaded) job.ready = !!job.pid && String(job.pid) === state.get('ready');
    log({
      db,
      service: job,
      ...summary(state.saved),
      lastScan: state.get('scan'),
      embeddings: state.get('embeddings') === 'true',
      indexError: state.get('indexError') || undefined,
      errors: JSON.parse(state.get('errors') || '{}'),
    });
  } else if (command === 'ls') log(list());
  else if (['search', 'hybrid', 'semantic'].includes(command)) {
    const q = args.filter((s) => !['--main', '--subagents', '--claude', '--codex'].includes(s)).join(' ');
    if (!q) throw error('provide a search term');
    const payload = { q, filters: filters(args) };
    if (command !== 'search') {
      const worker = encoder();
      try {
        payload.mode = command;
        payload.embeddingModel = model;
        [payload.embedding] = await worker.encode([q]);
      } finally {
        worker.close();
      }
    }
    process.stdout.write(call(binary, ['query'], JSON.stringify(payload)));
  } else if (command === 'show') {
    const id = args[0];
    if (!id) throw error('provide a LinkedFlow session ID');
    const { depth, revision } = cli('session', id);
    let after = Number(args[1] ?? 0);
    while (after < depth) {
      const page = cli('page', id, String(after), '100', String(revision));
      if (!page.length) throw error('incomplete page');
      for (const row of page) {
        if (!process.stdout.write(JSON.stringify(row) + '\n')) await once(process.stdout, 'drain');
      }
      after += page.length;
    }
  } else if (['stats', 'session', 'get', 'changes', 'verify', 'page'].includes(command)) {
    process.stdout.write(call(binary, [command, ...args]));
  } else
    throw error(
      'use discover, once, watch, start, stop, status, stats, ls, show, page, session, get, search, index, semantic, hybrid, changes, verify'
    );
} catch (e) {
  warmEncoder?.close();
  log({ error: e.reason || e.code || 'local mirror failed' });
  process.exitCode = 1;
}
