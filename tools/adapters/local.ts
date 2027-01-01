// Session Foundry adapters for an embedded store. Use stdin for payloads
// to avoid putting transcript text in command-line arguments.
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { walk } from '../client/client.ts';
import { importFile, materialize } from './foundry.ts';
import { uuid, type Batch } from '../client/model.ts';

const [path, command, ...args] = process.argv.slice(2);
const binary = fileURLToPath(new URL('../../target/release/linkedflow', import.meta.url));
function run(parameters: string[], body?: unknown) {
  const result = spawnSync(binary, [path, ...parameters], {
    input: JSON.stringify(body),
    encoding: 'utf8',
    maxBuffer: 8 << 20,
  });
  if (result.error) throw result.error;
  if (result.status !== 0) throw Error(result.stderr || 'Local database command failed');
  return JSON.parse(result.stdout);
}

const local = {
  async request(route: string, body?: unknown) {
    if (route !== '/sessions' || !body) throw Error('Unsupported local route');
    return run(['create'], body);
  },
  async append(id: string, batch: Batch) {
    return run(['batch', uuid.parse(id)], batch);
  },
  async session(id: string) {
    return run(['session', uuid.parse(id)]);
  },
  history(id: string, after = 0, through = Infinity, revision?: number) {
    const page = (after: number, limit: number, revision?: number) =>
      run([
        'page',
        uuid.parse(id),
        String(after),
        String(limit),
        ...(revision === undefined ? [] : [String(revision)]),
      ]);
    return walk(page, 100, after, through, revision);
  },
};
if (command === 'import' && args.length >= 2) {
  const follow = args.at(-1) === '--follow';
  if (follow) args.pop();
  await importFile(local, args[0], args[1], args.slice(2).join(' ') || args[0], follow, console.log);
} else if (command === 'export' && args.length >= 2) {
  console.log(JSON.stringify(await materialize(local, args[0], args[1], args[2])));
} else {
  console.log('npm run local -- DATABASE.lfdb import codex|claude FILE [TITLE] [--follow]');
  console.log('npm run local -- DATABASE.lfdb export SESSION codex|claude [DIR]');
  process.exitCode = 1;
}
