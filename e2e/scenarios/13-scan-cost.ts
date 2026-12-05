import { assert, waitConverged, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "scan-cost",
  checks: "1000 files, A touches 1 → A's scan rehashes 1 file, not 1000",
  timeoutMs: 180_000,
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => {
      for (let i = 0; i < 1000; i++) write(folder, `n/${String(i).padStart(4, "0")}.md`, `note ${i}`);
    });
    await waitConverged(a.folder, b.folder, 120_000);
    await Bun.sleep(1_000);

    a.events.mark();
    write(a.folder, "n/0500.md", "touched");
    await waitFor(b.folder, "n/0500.md", "touched");

    const scans = a.events.all().filter((e) => e.ev === "scan");
    assert(scans.length > 0, "A emits scan events");
    const most = Math.max(...scans.map((e) => Number(e.rehashed ?? Infinity)));
    assert(most === 1, `a scan rehashed ${most} files after touching 1, want 1`);
  },
} satisfies Scenario;
