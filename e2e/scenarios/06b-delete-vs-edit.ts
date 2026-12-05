import { holds, read, remove, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "delete-vs-edit",
  checks: "offline B deletes x while A edits it → the edit wins on both (mirror of edit-vs-delete)",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => write(folder, "x.md", "base"));
    await waitFor(b.folder, "x.md", "base");

    await b.stop();
    await a.indexed("x.md", () => write(a.folder, "x.md", "edit from A"));
    remove(b.folder, "x.md"); // B is offline: it indexes the delete when it starts

    await b.restart();
    await waitFor(b.folder, "x.md", "edit from A");
    await holds(
      () => read(a.folder, "x.md") === "edit from A" && read(b.folder, "x.md") === "edit from A",
      "the edit survives on both",
      5_000,
    );
  },
} satisfies Scenario;
