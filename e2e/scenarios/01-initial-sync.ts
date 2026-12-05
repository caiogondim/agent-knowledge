import { waitConverged, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "initial-sync",
  checks: "nested tree on A, empty B → converged",
  baseline: true,
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => {
      write(folder, "README.md", "# root\n");
      write(folder, "notes/2026/12/05.md", "today\n");
      write(folder, "notes/ideas.md", "sync like syncthing\n");
      write(folder, "deep/a/b/c/d/e.txt", "deep\n");
    });
    const files = await waitConverged(a.folder, b.folder);
    if (files.size !== 4) throw new Error(`want 4 files, got ${files.size}`);
  },
} satisfies Scenario;
