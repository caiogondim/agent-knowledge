// One agent-knowledge process (a `share` or a `mount`) with its own sandbox:
// <dir>/{folder,home,tmp,events.jsonl,stderr.log}. Everything it writes lands there.

import { appendFileSync, mkdirSync } from "node:fs";
import { join } from "node:path";
import type { Subprocess } from "bun";

import { Events } from "./events";
import { MARKER } from "./sandbox";

export type PeerOptions = {
  binary: string;
  runId: string;
  /** `loopback` (default), or a comma list of mdns, dht, relay. */
  lookup: string;
  /** Stream each peer's stderr to the console as it arrives. */
  verbose?: boolean;
  /** Where lifecycle lines go (spawn, pid, exit): the scenario's runner log. */
  log: (message: string) => void;
};

export class Peer {
  readonly folder: string;
  readonly events: Events;
  /** Extra env for this peer's process, set before it starts (e.g. `AGENT_KNOWLEDGE_MAX_PEERS`). */
  readonly env: Record<string, string> = {};
  private proc: Subprocess<"ignore", "pipe", "pipe"> | null = null;
  private hash: string | null = null;
  private exitCode: number | null = null;
  private id: string | null = null;

  private constructor(
    readonly name: string,
    readonly dir: string,
    private readonly opts: PeerOptions,
  ) {
    this.folder = join(dir, "folder");
    for (const sub of ["folder", "home", "tmp"]) mkdirSync(join(dir, sub), { recursive: true });
    this.events = new Events(join(dir, "events.jsonl"));
  }

  /** Create the peer's sandbox without starting it, so a scenario can seed the folder first. */
  static create(name: string, scenarioDir: string, opts: PeerOptions): Peer {
    return new Peer(name, join(scenarioDir, name), opts);
  }

  /** The mesh id: the hash `share` printed, which `mount` takes. */
  get meshHash(): string {
    if (!this.hash) throw new Error(`${this.name} has no mesh hash yet`);
    return this.hash;
  }

  get running(): boolean {
    return this.proc !== null && this.proc.exitCode === null && this.proc.signalCode === null;
  }

  get lastExitCode(): number | null {
    return this.exitCode;
  }

  /** The id this peer reports in its `ready` event; other peers name it in `from` / `to`. */
  get peerId(): string {
    if (!this.id) throw new Error(`${this.name} has no peer id yet`);
    return this.id;
  }

  /**
   * Run `change` on this (running) peer's folder and wait until the peer records it in its
   * index (`indexed` event for `path`). This replaces a sleep for the watcher.
   */
  async indexed(path: string, change: () => void, timeoutMs = 15_000): Promise<void> {
    if (!this.running) throw new Error(`${this.name} is not running; it indexes the change when it starts`);
    this.events.mark();
    change();
    await this.events.waitFor((e) => e.ev === "indexed" && e.path === path, `${this.name} indexes ${path}`, timeoutMs);
  }

  /** `agent-knowledge share <folder>`: creates the mesh, resolves once the hash is printed. */
  async share(): Promise<string> {
    this.spawn(["share", this.folder]);
    this.hash = await this.readHash();
    const ready = await this.events.waitFor((e) => e.ev === "ready", `${this.name} ready`);
    this.id = String(ready.peer_id ?? "");
    return this.hash;
  }

  /** `agent-knowledge mount <hash> <folder>`: joins the mesh, resolves once ready. */
  async mount(hash: string): Promise<void> {
    this.hash = hash;
    this.events.mark();
    this.spawn(["mount", hash, this.folder]);
    const ready = await this.events.waitFor((e) => e.ev === "ready", `${this.name} ready`);
    this.id = String(ready.peer_id ?? "");
  }

  /**
   * Start again on the same folder and mesh. A restarted `share` rejoins with `mount <hash>`,
   * since `share` would mint a new mesh.
   */
  async restart(): Promise<void> {
    if (this.running) throw new Error(`${this.name} is still running`);
    await this.mount(this.meshHash);
  }

  /** SIGINT, the Ctrl-C path: the peer departs the mesh and exits. Returns the exit code. */
  async stop(timeoutMs = 10_000): Promise<number | null> {
    return this.signal("SIGINT", timeoutMs);
  }

  /** SIGKILL: a crash. No departure, no cleanup. */
  async kill(): Promise<void> {
    await this.signal("SIGKILL", 5_000);
  }

  private async signal(signal: NodeJS.Signals, timeoutMs: number): Promise<number | null> {
    const proc = this.proc;
    if (!proc || !this.running) return this.exitCode;
    this.opts.log(`${this.name} ← ${signal} (pid ${proc.pid})`);
    proc.kill(signal);
    const exited = await Promise.race([proc.exited, Bun.sleep(timeoutMs).then(() => "timeout" as const)]);
    if (exited === "timeout") {
      proc.kill("SIGKILL");
      await proc.exited;
      throw new Error(`${this.name} did not exit within ${timeoutMs}ms of ${signal}`);
    }
    this.exitCode = proc.exitCode;
    return this.exitCode;
  }

  /** The file the peer's stderr goes to, one timestamped line per line. */
  get stderrLog(): string {
    return join(this.dir, "stderr.log");
  }

  private spawn(args: string[]) {
    const env: Record<string, string> = {};
    for (const [key, value] of Object.entries(process.env)) {
      // The session id of the agent that runs the suite would make both peers claim one session.
      if (value === undefined || key === "CLAUDE_CODE_SESSION_ID" || key === "CODEX_THREAD_ID") continue;
      env[key] = value;
    }
    Object.assign(env, {
      [MARKER]: this.opts.runId,
      AGENT_KNOWLEDGE_HOME: join(this.dir, "home"),
      AGENT_KNOWLEDGE_SESSION: `e2e-${this.name}`,
      AGENT_KNOWLEDGE_EVENTS: this.events.path,
      AGENT_KNOWLEDGE_LOOKUP: this.opts.lookup,
      TMPDIR: join(this.dir, "tmp"),
      NO_COLOR: "1",
      RUST_LOG: process.env.RUST_LOG ?? "info,agent_knowledge=debug,agent_sync=debug",
    });
    Object.assign(env, this.env);
    const stderrLog = this.stderrLog;
    appendFileSync(stderrLog, `\n${stamp()} [${this.name}] === agent-knowledge ${args.join(" ")}\n`);
    this.exitCode = null;
    const proc = Bun.spawn([this.opts.binary, ...args], { env, stdin: "ignore", stdout: "pipe", stderr: "pipe" });
    this.proc = proc;
    this.opts.log(`${this.name} spawned pid ${proc.pid}: agent-knowledge ${args.join(" ")}`);
    const name = this.name;
    const verbose = this.opts.verbose;
    void pumpLines(proc.stderr, (line) => {
      // Strip ANSI colors in case a logger ignores NO_COLOR.
      const tagged = `${stamp()} [${name}] ${line.replace(/\x1b\[[0-9;]*m/g, "")}`;
      appendFileSync(stderrLog, tagged + "\n");
      if (verbose) console.log(`      ${tagged}`);
    });
    void proc.exited.then(() => {
      const how = proc.signalCode ? `signal ${proc.signalCode}` : `code ${proc.exitCode}`;
      appendFileSync(stderrLog, `${stamp()} [${name}] === exited (${how})\n`);
      this.opts.log(`${name} pid ${proc.pid} exited (${how})`);
    });
  }

  private async readHash(timeoutMs = 30_000): Promise<string> {
    const proc = this.proc!;
    const reader = proc.stdout.getReader();
    const decoder = new TextDecoder();
    let buffered = "";
    const deadline = Date.now() + timeoutMs;
    try {
      while (Date.now() < deadline) {
        const next = await Promise.race([reader.read(), Bun.sleep(deadline - Date.now()).then(() => null)]);
        if (next === null || next.done) break;
        buffered += decoder.decode(next.value, { stream: true });
        const newline = buffered.indexOf("\n");
        if (newline >= 0) return buffered.slice(0, newline).trim();
      }
    } finally {
      reader.releaseLock();
    }
    throw new Error(`${this.name}: share printed no hash within ${timeoutMs}ms (see ${join(this.dir, "stderr.log")})`);
  }
}

/** Local wall-clock time with milliseconds, the same format the runner log uses. */
export function stamp(): string {
  const now = new Date();
  const pad = (n: number, width = 2) => String(n).padStart(width, "0");
  return `${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}.${pad(now.getMilliseconds(), 3)}`;
}

/** Call `sink` once per complete line of `stream`, and once for a trailing partial line. */
async function pumpLines(stream: ReadableStream<Uint8Array>, sink: (line: string) => void) {
  const decoder = new TextDecoder();
  let buffered = "";
  for await (const chunk of stream) {
    buffered += decoder.decode(chunk, { stream: true });
    let newline: number;
    while ((newline = buffered.indexOf("\n")) >= 0) {
      sink(buffered.slice(0, newline));
      buffered = buffered.slice(newline + 1);
    }
  }
  if (buffered) sink(buffered);
}
