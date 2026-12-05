import { createHash } from "node:crypto";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";

import { META_DIR, assert, bytes, exists, waitConverged, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

const MIB = 1024 * 1024;
/** Where the new engine stages partial files. Contract: empty once the folder has converged. */
const STAGING = join(META_DIR, "staging");

/** Hidden files outside META_DIR, plus anything in the staging dir. */
function leftovers(folder: string): string[] {
  const out: string[] = [];
  const walk = (dir: string) => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (entry.name === META_DIR) continue;
      const path = join(dir, entry.name);
      if (entry.isDirectory()) walk(path);
      else if (entry.name.startsWith(".")) out.push(path);
    }
  };
  walk(folder);
  const staging = join(folder, STAGING);
  if (existsSync(staging)) for (const name of readdirSync(staging)) out.push(join(staging, name));
  return out;
}

export default {
  name: "crash-mid-transfer",
  checks: "SIGKILL B while it pulls a big file (proven mid-pull), restart → no partial file or staging left, converged",
  timeoutMs: 180_000,
  async run(ctx) {
    const content = bytes(256 * MIB, 3);
    const want = createHash("sha256").update(content).digest("hex");
    const [a, b] = await ctx.pair((folder) => write(folder, "small.md", "small"));
    await waitConverged(a.folder, b.folder);

    b.events.mark();
    await a.indexed("big.bin", () => write(a.folder, "big.bin", content), 60_000);

    // Kill only once B is provably mid-pull: some chunks fetched, the file not committed yet.
    const pulling = () => b.events.count((e) => e.ev === "chunk_fetched" && e.path === "big.bin") > 0;
    const committed = () => b.events.count((e) => e.ev === "committed" && e.path === "big.bin") > 0;
    await b.events.waitFor(() => pulling() || committed(), "B starts pulling big.bin");
    assert(!committed(), "B committed big.bin before it could be killed: the test did not interrupt a transfer");
    await b.kill();
    ctx.log(`killed B mid-pull after ${b.events.count((e) => e.ev === "chunk_fetched")} chunks`);

    if (exists(b.folder, "big.bin")) {
      const got = createHash("sha256").update(readFileSync(join(b.folder, "big.bin"))).digest("hex");
      assert(got === want, "a big.bin at the final path must be complete");
    }

    await b.restart();
    await waitConverged(a.folder, b.folder, 120_000);
    await Bun.sleep(500);
    const left = leftovers(b.folder);
    assert(left.length === 0, `partial or staging files left after recovery: ${left.join(", ")}`);
  },
} satisfies Scenario;
