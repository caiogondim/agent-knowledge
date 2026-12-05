import { assert, bytes, waitConverged, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

const MIB = 1024 * 1024;

export default {
  name: "block-reuse",
  checks: "10 MiB file synced, A appends 1 byte → B fetches exactly 1 chunk",
  async run(ctx) {
    const original = bytes(10 * MIB + 1000, 7);
    const [a, b] = await ctx.pair((folder) => write(folder, "big.bin", original));
    await waitConverged(a.folder, b.folder, 60_000);
    assert(b.events.count((e) => e.ev === "chunk_fetched") > 0, "B emits chunk_fetched on the first sync");

    b.events.mark();
    const appended = new Uint8Array(original.length + 1);
    appended.set(original);
    appended[original.length] = 42;
    write(a.folder, "big.bin", appended);
    await waitConverged(a.folder, b.folder, 60_000);

    const fetched = b.events.count((e) => e.ev === "chunk_fetched");
    assert(fetched === 1, `B fetched ${fetched} chunks after a 1-byte append, want 1`);
  },
} satisfies Scenario;
