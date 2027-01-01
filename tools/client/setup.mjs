// Writes a private .env with fresh random tokens, and never over an existing one.
import { randomBytes } from 'node:crypto';
import { writeFileSync } from 'node:fs';

const key = () => randomBytes(32).toString('hex');
writeFileSync('.env', 'LF_TOKEN=' + key() + '\nLF_READ_TOKEN=' + key() + '\n', { mode: 0o600, flag: 'wx' });
