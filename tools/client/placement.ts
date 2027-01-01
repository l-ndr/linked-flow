// Which Rust server holds a workspace. A routes file names each store's
// origin and the variable with its token, so no token is written to disk.
import { readFileSync } from 'node:fs';
import { z } from 'zod';
import { Client, serverUrl } from './client.ts';
import { uuid } from './model.ts';

const route = z.strictObject({
  workspace: z
    .string()
    .min(1)
    .refine((s) => s.trim() === s && s.isWellFormed() && !/[\x00-\x1f\x7f]/.test(s)),
  store: uuid,
  origin: z.string(),
  tokenEnv: z.string().regex(/^[A-Za-z_][A-Za-z0-9_]*$/),
});

function placement(path: string, workspace: string) {
  let records: unknown;
  try {
    records = JSON.parse(readFileSync(path, 'utf8'));
  } catch {
    throw Error('Cannot read LF_DB_ROUTES as JSON');
  }
  if (!Array.isArray(records)) throw Error('LF_DB_ROUTES must contain an array');
  const workspaces = new Set<string>();
  const stores = new Set<string>();
  let selected: z.output<typeof route> | undefined;
  for (const record of records) {
    const parsed = route.safeParse(record);
    if (!parsed.success) throw Error('Invalid LF_DB_ROUTES entry');
    const entry = parsed.data;
    const origin = serverUrl(entry.origin).origin;
    if (workspaces.has(entry.workspace) || stores.has(entry.store))
      throw Error('Duplicate workspace or store in LF_DB_ROUTES');
    workspaces.add(entry.workspace);
    stores.add(entry.store);
    if (entry.workspace === workspace) selected = { ...entry, origin };
  }
  if (!selected) throw Error('No route for LF_WORKSPACE');
  return selected;
}

function credential(env: NodeJS.ProcessEnv, name: string) {
  const token = Object.hasOwn(env, name) && env[name];
  if (!token || !/^[!-~]{32,512}$/.test(token)) throw Error('Missing or invalid ' + name);
  return token;
}

// Resolve once per command, including every reconnect and retry. A cursor is local to its store.
export function configuredClient(env: NodeJS.ProcessEnv = process.env) {
  const candidates = env.LF_VECTOR_CANDIDATES ? Number(env.LF_VECTOR_CANDIDATES) : undefined;
  const { LF_DB_ROUTES: path, LF_WORKSPACE: workspace } = env;
  if (path !== undefined || workspace !== undefined) {
    if (!path || !workspace) throw Error('Set both LF_DB_ROUTES and LF_WORKSPACE');
    const { origin, store, tokenEnv } = placement(path, workspace);
    return new Client(origin, credential(env, tokenEnv), candidates, store);
  }
  // An empty reader override must never select the writer credential.
  const name = env.LF_DB_TOKEN === undefined ? 'LF_TOKEN' : 'LF_DB_TOKEN';
  return new Client(env.LF_DB_URL ?? 'http://127.0.0.1:7484', credential(env, name), candidates);
}
