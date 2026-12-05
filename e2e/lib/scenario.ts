// What a scenario file exports, and the context it runs in.

import { appendFileSync, cpSync, existsSync, mkdirSync, readFileSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";

import { readEvents } from "./events";
import { Peer, type PeerOptions, stamp } from "./peer";

export type Scenario = {
  name: string;
  /** One line: what it checks. */
  checks: string;
  /** True if today's engine is expected to pass it. The rest are the new engine's acceptance tests. */
  baseline?: boolean;
  /** Only with an explicit name or flag, e.g. it needs internet. */
  optIn?: "relay";
  timeoutMs?: number;
  run(ctx: Context): Promise<void>;
};

export class Context {
  readonly peers: Peer[] = [];
  /** Every step and peer lifecycle line, timestamped: `<dir>/runner.log`. */
  readonly runnerLog: string;
  private readonly started = Date.now();
  private readonly peerOptions: PeerOptions;

  constructor(
    readonly dir: string,
    peerOptions: Omit<PeerOptions, "log">,
  ) {
    mkdirSync(dir, { recursive: true });
    this.runnerLog = join(dir, "runner.log");
    this.peerOptions = { ...peerOptions, log: (message) => this.record(message) };
  }

  /** A peer sandbox, not started yet. */
  peer(name: string): Peer {
    const peer = Peer.create(name, this.dir, this.peerOptions);
    this.peers.push(peer);
    return peer;
  }

  /**
   * The usual pair: A shares, B mounts A's hash. `seed` runs on A's folder before A starts,
   * `seedB` on B's folder before B starts.
   */
  async pair(seed?: (folder: string) => void, seedB?: (folder: string) => void): Promise<[Peer, Peer]> {
    const a = this.peer("A");
    const b = this.peer("B");
    seed?.(a.folder);
    seedB?.(b.folder);
    const hash = await a.share();
    this.record(`A shares mesh ${hash}`);
    await b.mount(hash);
    this.record("B mounted");
    return [a, b];
  }

  /** A scenario step: printed to the console and recorded in the runner log. */
  log(message: string) {
    console.log(`    · ${this.elapsed()} ${message}`);
    this.record(message);
  }

  /** Recorded in the runner log only. */
  record(message: string) {
    appendFileSync(this.runnerLog, `${stamp()} +${this.elapsed()} ${message}\n`);
  }

  private elapsed(): string {
    return `${((Date.now() - this.started) / 1000).toFixed(1)}s`;
  }

  /** Stop every peer that is still running: SIGINT, then SIGKILL. */
  async teardown() {
    await Promise.all(
      this.peers.map(async (peer) => {
        try {
          await peer.stop(5_000);
        } catch {
          await peer.kill().catch(() => {});
        }
      }),
    );
  }

  path(...parts: string[]): string {
    return join(this.dir, ...parts);
  }

  /**
   * After a failure: write each peer's folder listing (with sizes and hashes of the index dir
   * included) to `<peer>/tree.txt`, then copy every log, event file and listing (not the synced
   * data) to `dest`, which outlives the /tmp cleanup.
   */
  saveDiagnostics(dest: string, error: string) {
    for (const peer of this.peers) writeFileSync(join(peer.dir, "tree.txt"), listing(peer.folder));
    mkdirSync(dest, { recursive: true });
    writeFileSync(join(dest, "error.txt"), error + "\n");
    if (existsSync(this.runnerLog)) cpSync(this.runnerLog, join(dest, "runner.log"));
    for (const peer of this.peers) {
      const out = join(dest, peer.name);
      mkdirSync(out, { recursive: true });
      for (const file of ["stderr.log", "events.jsonl", "tree.txt"]) {
        const src = join(peer.dir, file);
        if (existsSync(src)) cpSync(src, join(out, file));
      }
      const home = join(peer.dir, "home");
      if (existsSync(home)) cpSync(home, join(out, "home"), { recursive: true });
    }
  }

  /** A short console summary of a failure: the tail of each peer's stderr and events. */
  summary(lines = 15): string {
    const out: string[] = [`runner.log (last ${lines}):`, ...tail(this.runnerLog, lines)];
    for (const peer of this.peers) {
      out.push(`${peer.name} stderr.log (last ${lines}):`, ...tail(peer.stderrLog, lines));
      const events = readEvents(peer.events.path).slice(-lines);
      out.push(`${peer.name} events.jsonl (last ${events.length}):`, ...events.map((e) => `  ${JSON.stringify(e)}`));
    }
    return out.join("\n");
  }
}

/** Periodic status lines that crowd out the useful tail; they stay in the full logs. */
const NOISE = /mesh census/;

function tail(path: string, lines: number): string[] {
  if (!existsSync(path)) return ["  (none)"];
  return readFileSync(path, "utf8")
    .split("\n")
    .filter((line) => line && !NOISE.test(line))
    .slice(-lines)
    .map((line) => `  ${line}`);
}

/** Every entry under `root`, hidden ones and the index dir included, with size and mtime. */
function listing(root: string): string {
  const out: string[] = [];
  const walk = (dir: string) => {
    for (const name of readdirSync(dir).sort()) {
      const path = join(dir, name);
      const stat = statSync(path, { throwIfNoEntry: false });
      if (!stat) continue;
      const rel = relative(root, path);
      if (stat.isDirectory()) {
        out.push(`${rel}/`);
        walk(path);
      } else {
        out.push(`${rel}\t${stat.size}B\tmtime ${stat.mtime.toISOString()}`);
      }
    }
  };
  if (existsSync(root)) walk(root);
  return out.join("\n") + "\n";
}
