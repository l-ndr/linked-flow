// Keep native imports and the mirror on the same lossless fragment format.
// Redact the whole event before splitting so a secret cannot span two pieces.
import { isAbsolute } from 'node:path';

export const maxEventBytes = 12 << 20;

// Only native session or turn metadata selects a project's redaction rules.
export function workingDirectory(agent: string, row: any): string | undefined {
  if (agent === 'codex' && row?.type !== 'session_meta' && row?.type !== 'turn_context') return;
  const cwd = agent === 'codex' ? row.payload?.cwd : row?.cwd;
  return typeof cwd === 'string' && isAbsolute(cwd) ? cwd : undefined;
}

export function entries(
  event: { kind: string; ts?: string },
  meta: Record<string, unknown>,
  id: (part?: number) => string
) {
  const addedAt = event.ts && Number.isFinite(Date.parse(event.ts)) ? new Date(event.ts).toISOString() : undefined;
  const encoded = JSON.stringify(event);
  const bytes = Buffer.byteLength(encoded);
  if (bytes > maxEventBytes) throw Error('A normalized event exceeds the 12 MiB transcript limit.');
  if (bytes <= 240_000) return [{ id: id(), kind: event.kind, addedAt, meta, body: event }];

  // Split on code point boundaries, even for non-BMP text. A 60k-character
  // piece also stays below the per-batch distinct term limit.
  const parts = encoded.match(/[\s\S]{1,60000}/gu)!;
  return parts.map((text, i) => ({
    id: id(i),
    kind: 'transcript_part',
    addedAt,
    meta: { ...meta, originalKind: event.kind, part: i + 1, parts: parts.length },
    body: { text },
  }));
}
