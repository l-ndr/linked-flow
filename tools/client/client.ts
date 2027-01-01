// The HTTP client of the Rust server. It refuses plain HTTP
// outside loopback, so a token never crosses a network in the clear.
import { gzip } from 'node:zlib';
import { promisify } from 'node:util';
import { setTimeout as delay } from 'node:timers/promises';
import { loopback, uuid, type Batch } from './model.ts';

const compress = promisify(gzip);
// A live frame contains at most one 1,024,000-byte body plus metadata.
const maxFrame = 2 << 20;

export function serverUrl(address: string) {
  // Requests use absolute paths. Reject userinfo and paths before URL
  // normalization, so neither can be silently discarded or logged.
  if (!/^https?:\/\/[^\\/@?#\s\x00-\x1f\x7f]+\/?$/i.test(address))
    throw Error('Use a server origin without credentials, path, query or fragment');
  const url = URL.parse(address);
  if (!url) throw Error('Invalid server URL');
  if (url.protocol !== 'https:' && !(url.protocol === 'http:' && loopback(url.hostname)))
    throw Error('Use HTTPS for a remote server');
  return url;
}

// Read a session in depth order, a page at a time. Later pages keep the first
// page's revision even when the caller only gave a session.
export async function* walk(
  page: (after: number, limit: number, revision?: number) => any,
  size: number,
  after = 0,
  through = Infinity,
  revision?: number
) {
  while (after < through) {
    const rows = await page(after, Math.min(size, through - after), revision);
    if (!rows.length) {
      if (revision !== undefined && Number.isFinite(through)) throw Error('Incomplete pinned history');
      return;
    }
    revision ??= rows[0].revision;
    for (const row of rows) {
      if (revision !== undefined && row.revision !== revision) throw Error('History revision changed');
      if (row.depth !== ++after) throw Error('Incomplete history');
      yield row;
    }
  }
}

export class Client {
  private readonly destination: URL;
  private readonly headers: Record<string, string>;
  private readonly vectorCandidates?: number;
  constructor(address: string, token: string, vectorCandidates?: number, store?: string) {
    if (
      vectorCandidates !== undefined &&
      (!Number.isInteger(vectorCandidates) || vectorCandidates < 1 || vectorCandidates > 32768)
    ) {
      throw Error('LF_VECTOR_CANDIDATES must be an integer from 1 to 32768');
    }
    this.vectorCandidates = vectorCandidates;
    this.destination = serverUrl(address);
    if (!token) throw Error('Missing LF_TOKEN');
    this.headers = { authorization: 'Bearer ' + token };
    if (store !== undefined) this.headers['x-linkedflow-store'] = uuid.parse(store);
  }

  get base() {
    // URL objects are mutable. Keep the credential's destination pinned for this client's lifetime.
    return new URL(this.destination);
  }

  async request(path: string, body?: unknown) {
    if (path === '/search' && this.vectorCandidates !== undefined && body && typeof body === 'object') {
      body = { vectorCandidates: this.vectorCandidates, ...body };
    }
    const url = new URL(path, this.destination);
    if (url.origin !== this.destination.origin) throw Error('Cross-origin request refused');
    const headers: Record<string, string> = { ...this.headers };
    let payload: BodyInit | undefined;
    if (body !== undefined) {
      headers['content-type'] = 'application/json';
      const json = JSON.stringify(body);
      payload = json;
      if (json.length >= 2048) {
        const encoded = await compress(json, { level: 1 });
        if (encoded.length < Buffer.byteLength(json)) {
          headers['content-encoding'] = 'gzip';
          payload = new Uint8Array(encoded.buffer, encoded.byteOffset, encoded.length);
        }
      }
    }
    const response = await fetch(url, {
      method: body === undefined ? 'GET' : 'POST',
      headers,
      body: payload,
      redirect: 'error',
      signal: AbortSignal.timeout(30_000),
    });
    if (!response.ok) {
      const reason = await response.json().catch(() => ({}));
      throw Object.assign(Error(reason.error || 'HTTP ' + response.status), { status: response.status });
    }
    return response.json();
  }
  session(id: string) {
    return this.request('/sessions/' + uuid.parse(id) + '?latest=0');
  }
  async append(id: string, batch: Batch) {
    for (let i = 0; ; i++) {
      try {
        return await this.request('/sessions/' + uuid.parse(id) + '/entities', batch);
      } catch (e: any) {
        if (i >= 5 || e.status < 500) throw e;
        await delay(250 * 2 ** i);
      }
    }
  }
  history(id: string, after = 0, through = Infinity, revision?: number) {
    const path = '/sessions/' + uuid.parse(id) + '/entities?after=';
    const page = (after: number, limit: number, revision?: number) =>
      this.request(path + after + '&limit=' + limit + (revision === undefined ? '' : '&revision=' + revision));
    return walk(page, 50, after, through, revision);
  }
  async stream(id: string | undefined, after: number, signal: AbortSignal) {
    if (!Number.isSafeInteger(after) || after < 0) throw Error('Invalid cursor');
    const path = id ? '/sessions/' + uuid.parse(id) + '/stream' : '/changes/stream';
    const response = await fetch(new URL(path + '?after=' + after, this.destination), {
      headers: this.headers,
      redirect: 'error',
      signal,
    });
    if (!response.ok || !response.body) {
      await response.body?.cancel();
      throw Object.assign(Error('Stream failed, HTTP ' + response.status), { status: response.status });
    }
    return response.body;
  }

  async *follow(id?: string, after = 0) {
    let cursor = after;
    let delayMs = 500;
    for (;;) {
      const controller = new AbortController();
      let buffer = '';
      try {
        const source = await this.stream(id, cursor, controller.signal);
        const reader = source.pipeThrough(new TextDecoderStream()).getReader();
        for (;;) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += value;
          // Only CR and LF delimit SSE fields. Unicode line separators are
          // valid inside a JSON string and must survive the trip unchanged.
          let end;
          while ((end = /\r?\n\r?\n/.exec(buffer))) {
            if (end.index > maxFrame) throw Error('Oversized live stream frame');
            const frame = buffer.slice(0, end.index);
            buffer = buffer.slice(end.index + end[0].length);
            const next = Number(/(?:^|\n)id: *(\d+)\r?(?:\n|$)/.exec(frame)?.[1]);
            const data = /(?:^|\n)data: *([^\r\n]*)/.exec(frame)?.[1];
            if (!data || !Number.isSafeInteger(next) || next <= cursor) continue;
            if (id && next !== cursor + 1) throw Error('Non-contiguous session history');
            let row;
            try {
              row = JSON.parse(data);
            } catch {
              // JSON.parse may quote private transcript contents.
              throw Error('Invalid JSON in live stream');
            }
            yield row;
            cursor = next;
            delayMs = 500;
          }
          if (buffer.length > maxFrame) throw Error('Oversized live stream frame');
        }
      } catch (e: any) {
        if (!(e instanceof TypeError) && ![429, 502, 503, 504].includes(e.status)) throw e;
      } finally {
        controller.abort();
      }
      await delay(delayMs * (0.75 + Math.random() / 2));
      delayMs = Math.min(delayMs * 2, 15000);
    }
  }
}
