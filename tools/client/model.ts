// The request shapes of the HTTP API, checked on both sides of it.
import { z } from 'zod';

export const loopback = (host: string) => ['127.0.0.1', 'localhost', '[::1]'].includes(host);
export const uuid = z.uuid().transform((v) => v.toLowerCase());
const text = z.string().refine((s) => !s.includes('\0') && s.isWellFormed());
const vector = z
  .array(z.number().min(-1).max(1))
  .length(384)
  .refine((a) => a.some((x) => Math.abs(x) > 1e-6));
export const create = z.strictObject({
  title: text.pipe(z.string().trim().min(1).max(300)),
  from: uuid.optional(),
  updatedAt: z.iso.datetime({ offset: true }).optional(),
});
export const entity = z.strictObject({
  id: uuid,
  kind: z.string().regex(/^[a-z][a-z0-9_.-]{0,63}$/),
  body: z.json().refine((x) => x !== null && JSON.stringify(x).length <= 256_000),
  meta: z
    .record(z.string(), z.json())
    .default({})
    .refine((x) => Buffer.byteLength(JSON.stringify(x)) <= 4096),
  embedding: vector.optional(),
  state: z.enum(['idle', 'running', 'waiting', 'done', 'error']).default('idle'),
  addedAt: z.iso.datetime({ offset: true }).optional(),
});
const append = z.strictObject({
  expectedHead: uuid.nullable(),
  entities: z.array(entity).min(1).max(100),
});
export const search = z
  .strictObject({
    before: z.iso.datetime({ offset: true }).optional(),
    q: text.pipe(z.string().trim().max(512)).default(''),
    embedding: vector.optional(),
    halfLifeDays: z.number().min(0.01).max(3650).default(14),
    limit: z.int().min(1).max(100).default(20),
  })
  .refine((x) => x.q || x.embedding);
export type Entry = z.output<typeof entity>;
export type Batch = z.output<typeof append>;
