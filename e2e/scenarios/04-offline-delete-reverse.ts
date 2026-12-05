import { exists, holds, remove, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "offline-delete-reverse",
  checks: "stop A (the sharer), B deletes x, restart A → x stays gone on both",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => {
      write(folder, "x.md", "x");
      write(folder, "keep.md", "keep");
    });
    await waitFor(b.folder, "x.md", "x");

    ctx.log("A goes offline; B deletes x.md");
    await a.stop();
    await b.indexed("x.md", () => remove(b.folder, "x.md"));

    ctx.log("A comes back");
    b.events.mark();
    await a.restart();
    await b.events.waitFor((e) => e.ev === "peer_joined", "B sees A again");
    await waitFor(a.folder, "x.md", null);
    await holds(() => !exists(a.folder, "x.md") && !exists(b.folder, "x.md"), "x.md stays deleted on both", 5_000);
  },
} satisfies Scenario;
