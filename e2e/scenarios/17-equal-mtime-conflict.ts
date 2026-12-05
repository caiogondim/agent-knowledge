import { utimesSync } from "node:fs";
import { join } from "node:path";

import { assert, read, waitConverged, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

const SAME = new Date("2026-01-01T00:00:00Z");

export default {
  name: "equal-mtime-conflict",
  checks: "concurrent edits with the same size and mtime → device-id tie-break, one conflict copy, converged",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => write(folder, "x.md", "base"));
    await waitFor(b.folder, "x.md", "base");

    await b.stop();
    await a.indexed("x.md", () => {
      write(a.folder, "x.md", "AAAA");
      utimesSync(join(a.folder, "x.md"), SAME, SAME);
    });
    write(b.folder, "x.md", "BBBB");
    utimesSync(join(b.folder, "x.md"), SAME, SAME);

    await b.restart();
    const files = await waitConverged(a.folder, b.folder);
    const conflicts = [...files.keys()].filter((path) => path.startsWith("x.sync-conflict-"));
    assert(conflicts.length === 1, `want 1 conflict copy, got ${JSON.stringify([...files.keys()])}`);
    const contents = new Set([read(a.folder, "x.md"), read(a.folder, conflicts[0])]);
    assert(contents.has("AAAA") && contents.has("BBBB"), `both edits kept, got ${JSON.stringify([...contents])}`);

    const winners = [...a.events.all(), ...b.events.all()].filter((e) => e.ev === "conflict").map((e) => e.winner);
    assert(new Set(winners).size === 1, `A and B must pick the same winner, got ${JSON.stringify(winners)}`);
  },
} satisfies Scenario;
