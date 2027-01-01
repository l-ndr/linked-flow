// The command line of the Rust server, run with npm run db.
import { createInterface } from 'node:readline';
import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { configuredClient } from './placement.ts';
import { clean, importFile, materialize } from '../adapters/foundry.ts';
import { entity, uuid } from './model.ts';

if (existsSync('.env')) process.loadEnvFile();
const [command, id, ...args] = process.argv.slice(2);
const print = (x: any) => console.log(JSON.stringify(x, null, 2));
const help = `npm run db -- <command>
  new TITLE                   create a session
  import codex|claude FILE TITLE [--follow]
  pipe SESSION                ingest JSON lines from stdin, stopping at the first error
  ls [waiting]                recent sessions and their latest 10 events
  monitor                     live session list
  ui                          browser console for a trusted single-user host
  show SESSION                transcript as JSON lines
  get ENTITY                  load one event and its forks
  search [--semantic|--keyword|--hybrid] QUERY
  fork ENTITY TITLE           create an independent session through ENTITY
  export SESSION codex|claude [DIR]
  follow SESSION [DEPTH]      stream events and reconnect
  changes [CURSOR]            watch workspace commits
  stats                       storage and embedding status`;

// The reader of a pipe has seen enough, as in `npm run -s db -- show ID | head`.
process.stdout.on('error', (err: NodeJS.ErrnoException) => {
  if (err.code !== 'EPIPE') throw err;
  process.exit(141);
});

async function writeLine(text: string) {
  if (!process.stdout.write(text + '\n')) await once(process.stdout, 'drain');
}

function pipeEntry(line: string, lineNumber: number) {
  try {
    const { body: rawBody = null, meta: rawMeta = {}, ...fields } = JSON.parse(line);
    const [body, meta] = clean([rawBody, rawMeta]);
    return entity.parse({ id: randomUUID(), ...fields, body, meta });
  } catch {
    // Parser and validation messages can contain unredacted transcript text.
    throw Error(`Cannot process input line ${lineNumber}. Check the event JSON and redaction settings.`);
  }
}

async function main() {
  if (!command || command === 'help' || command === '--help') return console.log(help);
  const client = configuredClient();
  switch (command) {
    case 'follow':
    case 'changes': {
      const session = command === 'follow' ? uuid.parse(id) : undefined;
      const cursor = session ? args[0] : id;
      for await (const row of client.follow(session, Number(cursor ?? 0))) await writeLine(JSON.stringify(row));
      return;
    }
    case 'stats':
      return print(await client.request('/stats'));
    case 'ui': {
      const { dashboard } = await import('../console/server.ts');
      console.log((await dashboard(client)).address);
      return;
    }
    case 'new':
      return print(await client.request('/sessions', { title: clean([[id, ...args].join(' ')])[0] }));
    case 'fork':
      return print(await client.request('/sessions', { title: clean([args.join(' ')])[0], from: uuid.parse(id) }));
    case 'import': {
      const follow = args.at(-1) === '--follow';
      if (follow) args.pop();
      await importFile(client, id, args[0], args.slice(1).join(' ') || id, follow, console.log);
      return;
    }
    case 'export':
      return print(await materialize(client, id, args[0], args[1]));
    case 'ls':
      return print(await client.request('/sessions' + (id === 'waiting' ? '?waiting=1' : '')));
    case 'monitor': {
      let last = '';
      const render = async () => {
        const rows = await client.request('/sessions?latest=1');
        const lines = rows
          .map((s: any) =>
            [
              s.id,
              s.updated_at,
              s.state.padEnd(8),
              JSON.stringify(s.title),
              JSON.stringify(s.latest[0]?.preview ?? '').slice(0, 90),
            ].join('  ')
          )
          .join('\n');
        if (lines !== last) {
          console.clear();
          await writeLine(lines);
          last = lines;
        }
      };
      let { revision } = await client.request('/revision');
      await render();
      for await (const change of client.follow(undefined, revision)) {
        if (change.cursor <= revision) continue;
        await delay(250);
        // Read the high-water mark first so a racing append is never lost.
        revision = (await client.request('/revision')).revision;
        await render();
      }
      return;
    }
    case 'get':
      return print(await client.request('/entities/' + uuid.parse(id)));
    case 'show': {
      for await (const row of client.history(id)) await writeLine(JSON.stringify(row));
      return;
    }
    case 'search': {
      const mode = ['--semantic', '--keyword', '--hybrid'].includes(id) ? id.slice(2) : undefined;
      return print(await client.request('/search', { q: (mode ? args : [id, ...args]).join(' '), mode }));
    }
    case 'pipe': {
      let head: string | null;
      try {
        head = uuid.nullable().parse((await client.session(id)).head);
      } catch {
        throw Error('Cannot read the session. Check the session ID and server connection.');
      }
      let lineNumber = 0;
      for await (const line of createInterface({ input: process.stdin })) {
        lineNumber++;
        if (!line.trim()) continue;
        const entry = pipeEntry(line, lineNumber);
        try {
          const result = await client.append(id, { expectedHead: head, entities: [entry] });
          if (result.head !== entry.id) throw Error('Unexpected session head');
          head = entry.id;
        } catch {
          // The server may have committed before the connection failed.
          throw Error(`Cannot confirm input line ${lineNumber}. Check the session before retrying.`);
        }
        await writeLine(head);
      }
      return;
    }
    default:
      throw Error(help);
  }
}
main().catch((err) => {
  console.error(err.name === 'ZodError' ? 'Invalid arguments. Run npm run db -- help' : err.message);
  process.exitCode = 1;
});
