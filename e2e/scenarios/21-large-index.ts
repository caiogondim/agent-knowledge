import { waitConverged, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "large-index",
  checks: "3000 files (an index larger than one frame) converge, then a single edit still propagates",
  timeoutMs: 240_000,
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => {
      for (let i = 0; i < 3000; i++) write(folder, `d${i % 30}/f${String(i).padStart(4, "0")}.md`, `file ${i} `.repeat(4));
    });
    await waitConverged(a.folder, b.folder, 180_000);
    write(b.folder, "d7/f0007.md", "edited on B");
    await waitFor(a.folder, "d7/f0007.md", "edited on B");
  },
} satisfies Scenario;
