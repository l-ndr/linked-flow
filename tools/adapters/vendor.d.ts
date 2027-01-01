// Session Foundry ships no types. This declares the parts of its adapters used here.
declare module 'session-foundry/dist/cli/src/agents/index.js' {
  export function adapter(agent: string): {
    defaultDir(): string;
    envVar: string;
    read(file: string): { events: any[]; cwd?: string; createdAt?: string };
    write(dir: string, session: unknown, note: undefined, cwd: string): { sessionId: string; file: string };
  };
}
declare module 'session-foundry/dist/cli/src/sync/redact.js' {
  export function redact<T>(items: T[], o: { cwd?: string }): T[];
}
declare module 'session-foundry/dist/cli/src/util.js' {
  export function scanJsonl(
    file: string,
    onLine: (row: unknown) => void,
    maxBytes: number,
    onInvalid: () => void
  ): void;
}
declare module 'session-foundry/dist/cli/src/translate.js' {
  export function portableEvents(session: unknown): unknown[];
}
declare module 'session-foundry/dist/cli/src/model.js' {
  export function soundEvent(event: unknown): any;
}
