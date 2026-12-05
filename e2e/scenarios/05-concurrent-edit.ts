import { assert, read, tree, waitConverged, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "concurrent-edit",
  checks: "both edit x while B is offline → one winner + one identical x.sync-conflict-* on both",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => write(folder, "x.md", "base"));
    await waitFor(b.folder, "x.md", "base");

    ctx.log("B offline; both sides edit x.md");
    await b.stop();
    await a.indexed("x.md", () => write(a.folder, "x.md", "edit from A"));
    write(b.folder, "x.md", "edit from B"); // B is offline: it indexes this when it starts

    ctx.log("B back; expect a conflict copy on both");
    await b.restart();
    // Either side may resolve it first.
    await Promise.any([
      a.events.waitFor((e) => e.ev === "conflict", "A reports a conflict"),
      b.events.waitFor((e) => e.ev === "conflict", "B reports a conflict"),
    ]).catch(() => {
      throw new Error("neither A nor B reported a conflict within 30s");
    });
    const files = await waitConverged(a.folder, b.folder);

    const conflicts = [...files.keys()].filter((path) => /^x\.sync-conflict-\d{8}-\d{6}-[^.]+\.md$/.test(path));
    assert(conflicts.length === 1, `want 1 conflict copy, got ${JSON.stringify([...files.keys()])}`);
    assert(files.has("x.md"), "x.md is still there");
    const contents = new Set([read(a.folder, "x.md"), read(a.folder, conflicts[0])]);
    assert(
      contents.has("edit from A") && contents.has("edit from B"),
      `winner + conflict copy must hold both edits, got ${JSON.stringify([...contents])}`,
    );
    assert(tree(a.folder).size === 2, "only x.md and its conflict copy");
  },
} satisfies Scenario;
