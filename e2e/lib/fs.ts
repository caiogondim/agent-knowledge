// Filesystem helpers for scenarios: write, wait for content, and compare two trees.

import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";

/** The folder where the engine keeps its index. It never syncs, so tree comparisons skip it. */
export const META_DIR = ".agent-knowledge";

export function write(root: string, rel: string, content: string | Uint8Array) {
  const path = join(root, rel);
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, content);
}

export function read(root: string, rel: string): string | null {
  try {
    return readFileSync(join(root, rel), "utf8");
  } catch {
    return null;
  }
}

export function remove(root: string, rel: string) {
  rmSync(join(root, rel), { force: true, recursive: true });
}

export function exists(root: string, rel: string): boolean {
  return existsSync(join(root, rel));
}

/** Every regular file under `root` as relative path → sha256, skipping META_DIR. */
export function tree(root: string, { includeHidden = false } = {}): Map<string, string> {
  const files = new Map<string, string>();
  const walk = (dir: string) => {
    for (const name of readdirSync(dir)) {
      if (name === META_DIR) continue;
      if (!includeHidden && name.startsWith(".")) continue;
      const path = join(dir, name);
      const stat = statSync(path, { throwIfNoEntry: false });
      if (!stat) continue;
      if (stat.isDirectory()) walk(path);
      else if (stat.isFile()) files.set(relative(root, path), createHash("sha256").update(readFileSync(path)).digest("hex"));
    }
  };
  if (existsSync(root)) walk(root);
  return new Map([...files.entries()].sort(([a], [b]) => a.localeCompare(b)));
}

/** What differs between two trees, capped so a large tree still gives a readable message. */
function diff(a: Map<string, string>, b: Map<string, string>, max = 20): string {
  const lines: string[] = [];
  for (const [path, sha] of a) {
    if (!b.has(path)) lines.push(`only in first:  ${path}`);
    else if (b.get(path) !== sha) lines.push(`differs:        ${path} (${sha.slice(0, 8)} vs ${b.get(path)!.slice(0, 8)})`);
  }
  for (const path of b.keys()) if (!a.has(path)) lines.push(`only in second: ${path}`);
  const shown = lines.slice(0, max).map((line) => `    ${line}`);
  if (lines.length > max) shown.push(`    … and ${lines.length - max} more`);
  return [`${a.size} vs ${b.size} files, ${lines.length} difference(s):`, ...shown].join("\n");
}

function sameTree(a: Map<string, string>, b: Map<string, string>): boolean {
  if (a.size !== b.size) return false;
  for (const [path, sha] of a) if (b.get(path) !== sha) return false;
  return true;
}

export async function waitUntil(check: () => boolean, what: string, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (check()) return;
    await Bun.sleep(150);
  }
  throw new Error(`timed out after ${timeoutMs}ms waiting for ${what}`);
}

/** Wait until `root/rel` holds `want`, or is absent when `want` is null. */
export async function waitFor(root: string, rel: string, want: string | null, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  let got: string | null = null;
  while (Date.now() < deadline) {
    got = read(root, rel);
    if (got === want) return;
    await Bun.sleep(150);
  }
  throw new Error(`timed out: ${join(root, rel)} is ${JSON.stringify(got)}, want ${JSON.stringify(want)}`);
}

/** Wait until both folders hold the same files with the same bytes. */
export async function waitConverged(a: string, b: string, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  let ta = tree(a);
  let tb = tree(b);
  while (Date.now() < deadline) {
    ta = tree(a);
    tb = tree(b);
    if (sameTree(ta, tb)) return ta;
    await Bun.sleep(200);
  }
  throw new Error(`not converged after ${timeoutMs}ms\n  first:  ${a}\n  second: ${b}\n  ${diff(ta, tb)}`);
}

/** Hold for `ms` and fail if `check` ever stops holding: proves something does NOT happen. */
export async function holds(check: () => boolean, what: string, ms = 3_000) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    if (!check()) throw new Error(`${what} stopped holding`);
    await Bun.sleep(150);
  }
}

export function assert(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(`assertion failed: ${message}`);
}

/** Deterministic pseudo-random bytes, so a large file is the same on every run. */
export function bytes(size: number, seed = 1): Uint8Array {
  const out = new Uint8Array(size);
  let x = seed >>> 0 || 1;
  for (let i = 0; i < size; i++) {
    x ^= x << 13;
    x ^= x >>> 17;
    x ^= x << 5;
    out[i] = x & 0xff;
  }
  return out;
}
