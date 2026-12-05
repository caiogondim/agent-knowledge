import { exists, holds, remove, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "offline-delete",
  checks: "stop B, A deletes x, restart B → x stays gone on both (no resurrection)",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => {
      write(folder, "x.md", "x");
      write(folder, "keep.md", "keep");
    });
    await waitFor(b.folder, "x.md", "x");

    ctx.log("B goes offline; A deletes x.md");
    await b.stop();
    await a.indexed("x.md", () => remove(a.folder, "x.md"));

    ctx.log("B comes back");
    a.events.mark();
    await b.restart();
    await a.events.waitFor((e) => e.ev === "peer_joined", "A sees B again");
    await waitFor(b.folder, "x.md", null);
    await holds(() => !exists(a.folder, "x.md") && !exists(b.folder, "x.md"), "x.md stays deleted on both", 5_000);
    await waitFor(b.folder, "keep.md", "keep");
  },
} satisfies Scenario;
