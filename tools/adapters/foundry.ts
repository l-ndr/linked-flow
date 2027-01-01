// Import and export of Codex and Claude Code transcripts through Session
// Foundry's adapters. Everything imported passes its redactor first.
import { createHash, randomUUID } from 'node:crypto';
import { stat } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { adapter } from 'session-foundry/dist/cli/src/agents/index.js';
import { portableEvents } from 'session-foundry/dist/cli/src/translate.js';
import { soundEvent } from 'session-foundry/dist/cli/src/model.js';
import { redact } from 'session-foundry/dist/cli/src/sync/redact.js';
import { scanJsonl } from 'session-foundry/dist/cli/src/util.js';
import { entity, type Entry } from '../client/model.ts';
import type { Client } from '../client/client.ts';
import { entries, maxEventBytes, workingDirectory } from './entries.ts';

export function clean<T>(data: T[], cwd = process.cwd()) {
  return redact(data, { cwd });
}

export async function ingest(client: Pick<Client, 'append'>, id: string, head: string | null, entries: Entry[]) {
  // Dense JSON and keyword counts can exceed limits before the byte cap.
  // Never split after an ambiguous write. Keep the original event IDs.
  async function append(entities: Entry[]): Promise<void> {
    try {
      head = (await client.append(id, { expectedHead: head, entities })).head;
    } catch (e) {
      if (entities.length < 2 || !(e instanceof Error)) throw e;
      const status = 'status' in e ? e.status : undefined;
      const terms = 'too many distinct terms in one batch';
      if (
        status !== 413 &&
        !(status === 400 && e.message === terms) &&
        !(status === undefined && e.message.trim() === 'Error: ' + terms)
      )
        throw e;
      const mid = entities.length >> 1;
      await append(entities.slice(0, mid));
      await append(entities.slice(mid));
    }
  }
  for (let offset = 0; offset < entries.length;) {
    const batch: Entry[] = [];
    let bytes = 0;
    while (offset < entries.length && batch.length < 100) {
      bytes += Buffer.byteLength(JSON.stringify(entries[offset]));
      if (bytes > 3_900_000 && batch.length) break;
      batch.push(entries[offset++]);
    }
    await append(batch);
  }
  return head;
}

// Use the same native parser and fail-closed redaction as sf. When following,
// refuse to silently splice a rewritten file into the previous branch.
export async function importFile(
  client: Pick<Client, 'request' | 'append'>,
  agent: string,
  path: string,
  title: string,
  follow = false,
  created: (id: string) => void = () => {}
) {
  const reader = adapter(agent);
  let id = '',
    head: string | null = null,
    previous = 0,
    digest = '',
    stamp = '';
  do {
    if (id) await delay(1500);
    const info = await stat(path);
    const next = info.size + ':' + info.mtimeMs;
    if (next === stamp) continue;
    const session = reader.read(path);
    // The native parser picks the active branch and reports just one cwd.
    // Check the source for other projects before sending anything upstream.
    const folders = new Set([session.cwd || process.cwd()]);
    scanJsonl(
      path,
      (row) => {
        const cwd = workingDirectory(agent, row);
        if (cwd) folders.add(cwd);
        // Each distinct directory costs a full redaction pass. Keep paths
        // supplied by the transcript from multiplying that work indefinitely.
        if (folders.size > 16) throw Error('More than 16 working directories. Use the incremental mirror.');
      },
      Infinity,
      () => {
        throw Error('Invalid JSON record in transcript. Check the source before importing.');
      }
    );
    let events = session.events;
    let safeTitle = id ? '' : clean([title])[0];
    for (const cwd of folders) {
      events = clean(events, cwd);
      if (!id && cwd !== process.cwd()) [safeTitle] = clean([safeTitle], cwd);
    }
    if (follow) {
      // Hold only the length and digest of the accepted prefix between polls.
      const hash = createHash('sha256');
      if (events.length < previous) throw Error('Source history changed. Import as a new session.');
      for (const [i, e] of events.entries()) {
        hash.update(JSON.stringify(e)).update('\n');
        if (i + 1 === previous && hash.copy().digest('hex') !== digest)
          throw Error('Source history changed. Import as a new session.');
      }
      digest = hash.digest('hex');
    }
    const batch = events
      .slice(previous)
      .flatMap((e) => entries(e, { agent }, () => randomUUID()).map((row) => entity.parse(row)));
    if (!id) {
      const updatedAt = batch.find((e) => e.addedAt)?.addedAt;
      id = (await client.request('/sessions', { title: safeTitle, updatedAt })).id;
      created(id);
    }
    head = await ingest(client, id, head, batch);
    previous = events.length;
    stamp = next;
  } while (follow);
  return id;
}

export function asEvent(row: any) {
  const event = soundEvent(row.body);
  if (event) return event;
  return {
    kind: 'message',
    role: row.kind === 'user' ? 'user' : 'assistant',
    ts: row.added_at,
    text: typeof row.body === 'string' ? row.body : JSON.stringify(row.body),
  };
}

// A mirror fragment is serialized event data, never an assistant message.
// Reassemble across pages before portableEvents filters reasoning and pairs tools.
async function* exportEvents(rows: AsyncIterable<any>) {
  let pending: { source: string; text: string[]; bytes: number } | undefined;
  const invalid = () => Error('Incomplete or invalid transcript fragments');
  for await (const row of rows) {
    if (row.kind !== 'transcript_part') {
      if (pending) throw invalid();
      yield asEvent(row);
      continue;
    }
    const { nativeId, agent, originalKind, part, parts } = row.meta ?? {};
    const source = JSON.stringify([nativeId, agent, originalKind, parts]);
    const text = row.body?.text;
    pending ??= { source, text: [], bytes: 0 };
    if (
      pending.source !== source ||
      part !== pending.text.length + 1 ||
      !Number.isSafeInteger(parts) ||
      parts < 2 ||
      typeof text !== 'string' ||
      !text
    )
      throw invalid();
    pending.bytes += Buffer.byteLength(text);
    if (pending.bytes > maxEventBytes) throw invalid();
    pending.text.push(text);
    if (part === parts) {
      let event;
      try {
        event = soundEvent(JSON.parse(pending.text.join('')));
      } catch {
        throw invalid(); // Do not print transcript excerpts from JSON.parse.
      }
      if (!event || event.kind !== originalKind) throw invalid();
      pending = undefined;
      yield event;
    }
  }
  if (pending) throw invalid();
}

export async function materialize(
  client: Pick<Client, 'session' | 'history'>,
  id: string,
  agent: string,
  dir?: string
) {
  const target = adapter(agent);
  const session = await client.session(id);
  const events = await Array.fromAsync(exportEvents(client.history(id, 0, session.depth, session.revision)));
  const portable = portableEvents({ events });
  if (!portable.length) throw Error('No portable conversation yet');
  return target.write(
    dir || process.env[target.envVar] || target.defaultDir(),
    { agent, nativeId: randomUUID(), events: portable },
    undefined,
    process.cwd()
  );
}
