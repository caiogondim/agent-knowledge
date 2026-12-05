import { renameSync } from "node:fs";
import { join } from "node:path";

import { assert, bytes, exists, waitConverged, waitUntil, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "rename",
  checks: "A renames a.bin → b.bin: B ends with only b.bin and fetches 0 chunks",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => write(folder, "a.bin", bytes(1024 * 1024, 5)));
    await waitConverged(a.folder, b.folder);
    assert(b.events.count((e) => e.ev === "chunk_fetched") > 0, "B emits chunk_fetched on the first sync");

    b.events.mark();
    renameSync(join(a.folder, "a.bin"), join(a.folder, "b.bin"));
    await waitUntil(() => exists(b.folder, "b.bin") && !exists(b.folder, "a.bin"), "B has b.bin and not a.bin");
    await waitConverged(a.folder, b.folder);
    const fetched = b.events.count((e) => e.ev === "chunk_fetched");
    assert(fetched === 0, `B fetched ${fetched} chunks for a rename, want 0 (local reuse)`);
    const reused = b.events.count((e) => e.ev === "chunk_reused" && e.path === "b.bin");
    assert(reused > 0, "B reports chunk_reused for b.bin");
  },
} satisfies Scenario;
