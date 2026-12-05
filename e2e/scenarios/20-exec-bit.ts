import { chmodSync, statSync } from "node:fs";
import { join } from "node:path";

import { waitConverged, waitUntil, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

const isExec = (path: string) => (statSync(path).mode & 0o111) !== 0;

export default {
  name: "exec-bit",
  checks: "chmod +x on A reaches B, and chmod -x too",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => {
      write(folder, "run.sh", "#!/bin/sh\necho hi\n");
      chmodSync(join(folder, "run.sh"), 0o755);
    });
    await waitConverged(a.folder, b.folder);
    await waitUntil(() => isExec(join(b.folder, "run.sh")), "run.sh is executable on B", 10_000);

    chmodSync(join(a.folder, "run.sh"), 0o644);
    await waitUntil(() => !isExec(join(b.folder, "run.sh")), "run.sh is not executable on B");
  },
} satisfies Scenario;
