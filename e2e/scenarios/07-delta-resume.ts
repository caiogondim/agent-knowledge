import { assert, waitConverged, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "delta-resume",
  checks: "100 files synced, B offline, A edits 1, B back → A sends an index delta of 1 file, not 100",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => {
      for (let i = 0; i < 100; i++) write(folder, `f/${String(i).padStart(3, "0")}.md`, `file ${i}`);
    });
    await waitConverged(a.folder, b.folder, 60_000);

    await b.stop();
    await a.indexed("f/042.md", () => write(a.folder, "f/042.md", "changed while B was away"));

    a.events.mark();
    await b.restart();
    await waitFor(b.folder, "f/042.md", "changed while B was away");
    await waitConverged(a.folder, b.folder);

    const sent = a.events.all().filter((e) => e.ev === "index_sent" && e.to === b.peerId);
    assert(sent.length > 0, "A emits index_sent events to B");
    assert(sent.every((e) => e.full === false), `the reconnect index must be a delta, got ${JSON.stringify(sent)}`);
    const total = sent.reduce((sum, e) => sum + Number(e.count ?? 0), 0);
    assert(total === 1, `A sent ${total} index entries on reconnect, want 1 (${JSON.stringify(sent)})`);
  },
} satisfies Scenario;
