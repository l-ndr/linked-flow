// This local process holds the credentials. The browser can call only the
// named operations below, over a same-origin loopback connection.
import Fastify from 'fastify';
import { z } from 'zod';
import { readFile } from 'node:fs/promises';
import { uuid, create, search } from '../client/model.ts';
import { clean } from '../adapters/foundry.ts';
import type { Client } from '../client/client.ts';

export async function dashboard(client: Client, port = 7485) {
  const app = Fastify({ requestTimeout: 15000 });
  const assets = await Promise.all(
    ['index.html', 'app.js', 'style.css'].map((name) => readFile(new URL(name, import.meta.url)))
  );
  app.addHook('onRequest', async (req, reply) => {
    const host = '127.0.0.1:' + req.socket.localPort;
    reply.header('Cache-Control', 'no-store');
    reply.header('X-Content-Type-Options', 'nosniff');
    reply.header(
      'Content-Security-Policy',
      "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'"
    );
    if (
      req.headers.host !== host ||
      (req.headers.origin && req.headers.origin !== 'http://' + host) ||
      (!['/', '/style.css', '/app.js'].includes(req.url) && req.headers['x-linkedflow'] !== 'local')
    )
      return reply.code(403).send();
  });
  app.get('/api/changes', async (req, reply) => {
    const { after } = z.object({ after: z.coerce.number().int().nonnegative() }).parse(req.query);
    const controller = new AbortController();
    reply.raw.on('close', () => controller.abort());
    const stream = await client.stream(undefined, after, controller.signal);
    return reply.type('text/event-stream').send(stream);
  });
  app.setErrorHandler((err: any, _req, reply) =>
    reply.code(err.status || 400).send({ error: err instanceof z.ZodError ? 'Invalid request' : err.message })
  );
  app.get('/', async (_, reply) => reply.type('text/html').send(assets[0]));
  app.get('/app.js', async (_, reply) => reply.type('application/javascript').send(assets[1]));
  app.get('/style.css', async (_, reply) => reply.type('text/css').send(assets[2]));
  const idOf = (params: unknown) => z.object({ id: uuid }).parse(params).id;
  app.get('/api/revision', async () => client.request('/revision'));
  app.get('/api/sessions', async (req) => {
    const { waiting, before } = z
      .object({ waiting: z.enum(['0', '1']), before: uuid.optional() })
      .parse(req.query);
    const path = '/sessions?latest=1&waiting=' + waiting + (before ? '&before=' + before : '');
    return { sessions: await client.request(path) };
  });
  app.get('/api/session/:id', async (req) => client.request('/sessions/' + idOf(req.params) + '?latest=1'));
  app.get('/api/history/:id', async (req) => {
    const { after, limit, revision } = z
      .object({
        revision: z.coerce.number().int().positive().optional(),
        after: z.coerce.number().int().nonnegative(),
        limit: z.coerce.number().int().min(1).max(50),
      })
      .parse(req.query);
    return Array.fromAsync(client.history(idOf(req.params), after, after + limit, revision));
  });
  const searchInput = search.safeExtend({ mode: z.enum(['auto', 'semantic', 'keyword', 'hybrid']).optional() });
  app.post('/api/search', async (req) => client.request('/search', searchInput.parse(req.body)));
  const createInput = create.extend({
    source: z
      .strictObject({ sessionId: uuid, revision: z.int().positive(), depth: z.int().positive() })
      .optional(),
  });
  app.post('/api/sessions', async (req) => {
    const body = createInput.parse(req.body);
    return client.request('/sessions', { ...body, title: clean([body.title])[0] });
  });
  const address = await app.listen({ port, host: '127.0.0.1' });
  return { address, app };
}
