// The smoke tests run the release build of linkedflow-server
// on a free loopback port. One place starts it, reads the address it prints
// and stops it, so each script only says what it sets.
import { spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';

export async function stop(child?: ChildProcess, signal: NodeJS.Signals = 'SIGKILL') {
  if (child?.pid && child.exitCode === null && !child.signalCode) {
    const done = once(child, 'exit');
    child.kill(signal);
    await done;
  }
}

export async function startServer(env: NodeJS.ProcessEnv, binary = 'target/release/linkedflow-server') {
  const child = spawn(binary, [], {
    env: { PATH: process.env.PATH, LF_LISTEN: '127.0.0.1:0', ...env },
    stdio: ['ignore', 'ignore', 'pipe'],
  });
  try {
    const [line] = await once(createInterface({ input: child.stderr }), 'line', {
      signal: AbortSignal.timeout(10000),
    });
    const address = String(line).match(/127\.0\.0\.1:\d+/)?.[0];
    if (!address) throw Error(String(line));
    return { child, origin: 'http://' + address };
  } catch (e) {
    await stop(child);
    throw e;
  }
}
