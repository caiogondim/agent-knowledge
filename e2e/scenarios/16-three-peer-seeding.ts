import { assert, bytes, waitConverged, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "three-peer-seeding",
  checks: "A syncs to B, A stops, new C pulls every chunk from B (a non-origin peer)",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => {
      write(folder, "data.bin", bytes(2 * 1024 * 1024, 9));
      write(folder, "note.md", "hello");
    });
    await waitConverged(a.folder, b.folder);

    ctx.log("A (the origin) stops; C joins");
    await a.stop();
    const c = ctx.peer("C");
    await c.mount(b.meshHash);
    await waitConverged(b.folder, c.folder, 60_000);

    const fetched = c.events.all().filter((e) => e.ev === "chunk_fetched");
    assert(fetched.length > 0, "C emits chunk_fetched");
    const notFromB = fetched.filter((e) => e.from !== b.peerId);
    assert(notFromB.length === 0, `C fetched chunks from someone other than B (${b.peerId}): ${JSON.stringify(notFromB.slice(0, 3))}`);
  },
} satisfies Scenario;
