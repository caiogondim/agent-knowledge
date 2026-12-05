import { holds, read, remove, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "edit-vs-delete",
  checks: "A deletes x while offline B edits it → the edit wins on both, nothing lost",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => write(folder, "x.md", "base"));
    await waitFor(b.folder, "x.md", "base");

    await b.stop();
    await a.indexed("x.md", () => remove(a.folder, "x.md"));
    write(b.folder, "x.md", "edit from B"); // B is offline

    await b.restart();
    await waitFor(a.folder, "x.md", "edit from B");
    await holds(
      () => read(a.folder, "x.md") === "edit from B" && read(b.folder, "x.md") === "edit from B",
      "the edit survives on both",
      5_000,
    );
  },
} satisfies Scenario;
