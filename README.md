# agent-knowledge

Share a folder with live two-way sync over
[habilis-network](https://github.com/agent-habilis/habilis-network).

```bash
agent-knowledge share <folder>          # prints a hash
agent-knowledge mount <hash> <target>   # keeps <target> in sync with <folder>
agent-knowledge plug                    # installs the skills into Claude Code, Codex, and Pi
agent-knowledge status                  # prints this session's memory bank folder
```

### Skills

| Skill | What it does |
|---|---|
| `/knowledge-share <folder>` | Runs `share` in the background and prints the hash. |
| `/knowledge-mount <hash> <target>` | Runs `mount` in the background. The target is the memory bank. |
| `/knowledge-write <what>` | Writes an [OKF](https://github.com/GoogleCloudPlatform/open-knowledge-format) concept to the session's memory bank. Errors if there is none. |
| `/knowledge-read [question]` | Answers from the session's memory bank. Errors if there is none. |

### One memory per session

Each agent session runs at most one memory: one `share` or one `mount`. A
second one in the same session fails with `this session already runs a ...
memory`. `status` prints the folder of the running one, and
`/knowledge-write` and `/knowledge-read` use it.

The session is `$CLAUDE_CODE_SESSION_ID` in Claude Code, `$CODEX_THREAD_ID` in
Codex, or `$AGENT_KNOWLEDGE_SESSION`. Without any of them (Pi, a plain
terminal), everything shares the session `default`. Each session's memory is
recorded in `~/.agent-knowledge/sessions/<session>.json` (or under
`$AGENT_KNOWLEDGE_HOME`); an entry whose process died is ignored.

The table uses the Claude Code form. In Codex, a skill command starts with `$`
(`$knowledge-share`). In Pi, it starts with `/skill:` (`/skill:knowledge-share`).

`plug` writes the 4 skills into each agent that it finds on this machine, and
replaces older copies:

| Agent | Skills folder | Override | Skill command |
|---|---|---|---|
| Claude Code | `~/.claude/skills` | `$CLAUDE_CONFIG_DIR/skills` | `/knowledge-share` |
| Codex | `~/.codex/skills` | `$CODEX_HOME/skills` | `$knowledge-share` |
| Pi | `~/.pi/agent/skills` | `$PI_CODING_AGENT_DIR/skills` | `/skill:knowledge-share` |

`plug` finds an agent by its config folder (for example `~/.pi/agent`). To
pick agents, use `--agent claude-code`, `--agent codex`, or `--agent pi`, one
or more times. Restart the agent to load the skills.

## Install

The skills call `agent-knowledge` from `PATH`, so install the binary before
you plug the skills:

```bash
# From a clone
cargo install --path .

# Without a clone
cargo install --git https://github.com/caiogondim/agent-knowledge

# Then plug the skills and restart Claude Code, Codex, or Pi
agent-knowledge plug
```

`cargo install` puts the binary in `~/.cargo/bin`. If the shell cannot find
`agent-knowledge`, run `source ~/.cargo/env` or open a new terminal.

## Development

### Requirements

- Rust 1.95.0. `rust-toolchain.toml` pins this version, so `rustup` installs it on the first build.
- Read access to the `agent-habilis/habilis-network` GitHub repo. Cargo fetches it as a git dependency.

### Build

```bash
cargo build
```

### Run

**Caution:** the sync goes both ways. An edit or a delete in `<path>` also changes `<folder>`.

1. In terminal 1, share a folder. The command prints the hash on stdout:

   ```bash
   cargo run -- share <folder>
   ```

2. In terminal 2, mount the hash. If `<path>` does not exist, the command creates it:

   ```bash
   cargo run -- mount <hash> <path>
   ```

3. Edit, create, or delete a file on one side. The change appears on the other side in a few seconds.

4. To stop a side, press Ctrl-C.

### Test

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build -p agent-sync --target wasm32-unknown-unknown
cd e2e && bun install && bun run.ts all
```

- `crates/agent-sync` has the unit tests of the engine and `tests/sim.rs`, a deterministic
  simulation of several devices over an in-memory disk and network. `tests/isolation.rs` fails if
  the engine gains a runtime, watcher or network dependency.
- `src/host/` has the unit tests of the disk, index store and transport adapters.
- `tests/memory.rs` checks the session id, the registry, and the one-memory rule.
- `tests/plug.rs` checks the embedded skills, the skills folder and the detection of each agent, and the install.
- `tests/two_way.rs` runs a `share` loop and a `mount` loop in 1 process. `tests/relay_only.rs`
  does the same with every direct path blocked.
- `e2e/` runs the release binary as real processes on this machine. See `e2e/README.md`.

### Code map

- `src/main.rs`: the CLI, with the `share`, `mount`, `plug` and `status` commands.
- `src/memory.rs`: the one-memory-per-session registry behind `share`, `mount`, and `status`.
- `src/plug.rs`: embeds `src/skills/*/SKILL.md` in the binary and writes them to an agent's skills folder.
- `src/skills/`: the skills that `plug` installs. Edit them here, then rebuild.
- `src/sync.rs`: joins the mesh, finds peers, and runs the engine. Both commands run it.
- `src/host/`: what the engine needs from this machine: `disk.rs` (scan, stage, commit),
  `store.rs` (device id and index), `net.rs` (the iroh transport).
- `src/watch.rs`: the file watcher. It sends 1 tick after 300ms with no changes.
- `crates/agent-sync`: the sync engine. It does no I/O, so other hosts (agent-share, a browser) can
  reuse it.

### How it works

The full spec is in [`docs/sync-protocol.md`](docs/sync-protocol.md).

- **The hash** is a habilis-network mesh id. The mesh finds peers (mDNS, DHT, relay) and is the
  trust boundary: each member publishes its sync address in the mesh state.
- **The files** move over their own protocol, like Syncthing's: each side keeps an index with a
  version vector per path, sends only what changed since the peer last saw it, and fetches 64 KiB
  chunks by their blake3 address from any peer that has them. A rename or an append moves no bytes
  it already has.
- **Deletes** are tombstones, kept in the index, so a file deleted while a peer was offline does not
  come back.
- **Conflicts:** if 2 sides edit 1 file at the same time, the newer edit wins and the other is kept
  as `name.sync-conflict-YYYYMMDD-HHMMSS-DEVICE.ext` on every side. An edit beats a delete.
- **State on disk:** `<folder>/.agent-knowledge/` holds the device id, the index and the staging
  files. It never syncs.

### Limits

- Hidden files and folders (`.git`, `.DS_Store`) do not sync. `.agentignore` lists more globs to skip.
- Symlinks do not sync.
- A file larger than about 15 GiB is not synced.
- Each side keeps a full copy of the folder.
- Do not copy `.agent-knowledge/` to another folder: two folders with one device id confuse each
  other. Delete `device` and `index` in the copy.
