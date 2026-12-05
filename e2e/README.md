# agent-knowledge e2e

End-to-end tests with two (or more) real `agent-knowledge` processes on this machine. The
tests are in Bun and TypeScript.

## Run

```sh
cd e2e
bun install
bun run.ts all              # build, then every scenario except opt-in ones
bun run.ts baseline         # only the scenarios today's engine should pass
bun run.ts two-way rename   # some scenarios by name
bun run.ts list             # every scenario, with tags
bun run.ts all --relay      # also the opt-in relay scenario (needs internet)
```

| Flag | What it does |
|---|---|
| `--no-build` | Reuse `target/release/agent-knowledge` and skip `cargo build --release`. |
| `--verbose` | Stream each peer's stderr live, tagged `[A]` / `[B]`. |
| `--keep` | Keep `/tmp/agent-knowledge-e2e/<runId>/` after the run. |
| `--relay` | Include opt-in scenarios that use the public relay. |

The exit code is 0 if every scenario passed, 1 if one failed, and 2 for an error or
leftovers.

## Rules

- A run always builds the binary from this checkout first, unless you pass `--no-build`. It
  never uses the `agent-knowledge` on `PATH`.
- All test files live under `/tmp/agent-knowledge-e2e/<runId>/`. Each peer gets its own
  `folder`, `home` (`AGENT_KNOWLEDGE_HOME`) and `tmp` (`TMPDIR`), so nothing leaks into
  `~/.agent-knowledge` or `/var/folders`.
- Each peer process carries `AGENT_KNOWLEDGE_E2E=<runId>` in its env.
- **Start of run:** kill every process that has the marker and remove `/tmp/agent-knowledge-e2e/`
  and `e2e/logs/`, so an earlier run that crashed can't clash with this one.
- **End of run** (also on error, Ctrl-C and SIGTERM): SIGINT every peer, then SIGKILL after
  5 s, remove the run folder, and check that 0 processes and 0 files are left.
- Peers use `AGENT_KNOWLEDGE_LOOKUP=loopback`, so the default suite runs offline.

## Logs

Each scenario writes, under its run folder:

| File | What it holds |
|---|---|
| `runner.log` | Each step, spawn (pid and args), signal and exit, with wall-clock and elapsed time. |
| `<peer>/stderr.log` | The peer's stderr, one line per line, with time and `[peer]` tags. `RUST_LOG` defaults to `info,agent_knowledge=debug,agent_sync=debug`; set `RUST_LOG` to override it. |
| `<peer>/events.jsonl` | Protocol events from `AGENT_KNOWLEDGE_EVENTS`: `ready`, `peer_joined`/`peer_left`, `published`, `committed`, `removed`, `error`, and later `index_sent`, `chunk_fetched`, `conflict`, `scan`. |

When a scenario fails, the runner:
1. Prints the error and the tail of `runner.log` and of each peer's `stderr.log` and
   `events.jsonl`. Periodic `mesh census` lines are left out of this summary only.
2. Copies those files, plus a `tree.txt` listing of each peer's folder (hidden files and the
   index included) and `error.txt`, to `e2e/logs/<runId>/<scenario>/`. That folder outlives the
   `/tmp` cleanup and is gitignored. The next run clears it.

## Scenarios

`bun run.ts list` prints them. Every scenario passes, and CI runs `bun run.ts all`. The ones
tagged `baseline` also passed on the engine before `agent-sync`; `bun run.ts baseline` runs only
those. The protocol-level checks (delta index, chunk reuse, conflict winner) read the events in
`events.jsonl`, whose names are listed in `docs/sync-protocol.md` and `src/sync.rs` (`report`).

## Write a scenario

Add `scenarios/NN-name.ts`:

```ts
import { waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "my-case",
  checks: "one line: what it proves",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => write(folder, "x.md", "x"));
    await waitFor(b.folder, "x.md", "x");
    ctx.log("B goes offline");
    await b.stop();
    // ...
    await b.restart();
  },
} satisfies Scenario;
```

To prove an event did or didn't happen, use `peer.events.mark()` then `peer.events.count(...)`.
To prove something stays true for a while, use `holds(check, what, ms)`.
