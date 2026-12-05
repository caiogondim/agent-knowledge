import { remove, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "two-way",
  checks: "create, edit, delete on each side → converged after each step",
  baseline: true,
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => write(folder, "sub/start.md", "from A"));
    await waitFor(b.folder, "sub/start.md", "from A");

    ctx.log("B creates");
    write(b.folder, "back.md", "from B");
    await waitFor(a.folder, "back.md", "from B");

    ctx.log("A edits B's file");
    write(a.folder, "back.md", "edited by A");
    await waitFor(b.folder, "back.md", "edited by A");

    ctx.log("B edits A's file");
    write(b.folder, "sub/start.md", "edited by B");
    await waitFor(a.folder, "sub/start.md", "edited by B");

    ctx.log("B deletes");
    remove(b.folder, "sub/start.md");
    await waitFor(a.folder, "sub/start.md", null);

    ctx.log("A deletes");
    remove(a.folder, "back.md");
    await waitFor(b.folder, "back.md", null);
  },
} satisfies Scenario;
