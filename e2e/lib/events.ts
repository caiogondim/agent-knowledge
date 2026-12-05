// The JSON-lines event file a peer writes with AGENT_KNOWLEDGE_EVENTS set.

import { existsSync, readFileSync } from "node:fs";

export type Event = { ev: string; ts_ms: number; [key: string]: unknown };

export function readEvents(path: string): Event[] {
  if (!existsSync(path)) return [];
  const events: Event[] = [];
  for (const line of readFileSync(path, "utf8").split("\n")) {
    if (!line.trim()) continue;
    try {
      events.push(JSON.parse(line));
    } catch {
      // A line still being written.
    }
  }
  return events;
}

export class Events {
  /** Events before this index are ignored, so a scenario can count only what follows a step. */
  private from = 0;

  constructor(readonly path: string) {}

  all(): Event[] {
    return readEvents(this.path).slice(this.from);
  }

  /** Forget what happened so far; `count` and `waitFor` look only at later events. */
  mark() {
    this.from = readEvents(this.path).length;
  }

  count(pred: (event: Event) => boolean): number {
    return this.all().filter(pred).length;
  }

  async waitFor(pred: (event: Event) => boolean, what: string, timeoutMs = 30_000): Promise<Event> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const hit = this.all().find(pred);
      if (hit) return hit;
      await Bun.sleep(100);
    }
    throw new Error(`timed out after ${timeoutMs}ms waiting for event: ${what} (${this.path})`);
  }
}
