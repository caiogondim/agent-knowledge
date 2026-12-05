// Build the agent-knowledge binary from the checked-out branch, so a run tests this tree and
// never the binary on PATH.

import { existsSync } from "node:fs";
import { join, resolve } from "node:path";

export const REPO_ROOT = resolve(import.meta.dir, "..", "..");

/**
 * Where cargo puts this repo's binaries. Asked from cargo itself, so CARGO_TARGET_DIR and
 * `build.target-dir` are honored and the suite never runs a stale binary from another dir.
 */
function targetDir(): string {
  const out = Bun.spawnSync(["cargo", "metadata", "--format-version", "1", "--no-deps"], {
    cwd: REPO_ROOT,
    stderr: "inherit",
  });
  if (out.exitCode !== 0) throw new Error("cargo metadata failed");
  return JSON.parse(out.stdout.toString()).target_directory as string;
}

export function binaryPath(): string {
  return join(targetDir(), "release", "agent-knowledge");
}

export async function build(): Promise<string> {
  console.log(`build · cargo build --release (${REPO_ROOT})`);
  const proc = Bun.spawn(["cargo", "build", "--release", "--bin", "agent-knowledge"], {
    cwd: REPO_ROOT,
    stdout: "inherit",
    stderr: "inherit",
  });
  const code = await proc.exited;
  if (code !== 0) throw new Error(`cargo build failed with exit code ${code}`);
  return requireBinary();
}

export function requireBinary(): string {
  const binary = binaryPath();
  if (!existsSync(binary)) throw new Error(`no binary at ${binary}; run without --no-build`);
  console.log(`binary · ${binary}`);
  return binary;
}
