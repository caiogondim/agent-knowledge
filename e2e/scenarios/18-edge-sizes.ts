import { bytes, waitConverged, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

const KIB = 1024;

export default {
  name: "edge-sizes",
  checks: "0-byte, exactly 64 KiB, 128 KiB and 64 KiB+1 files sync, and resize across chunk boundaries",
  baseline: true,
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => {
      write(folder, "empty.txt", "");
      write(folder, "one-chunk.bin", bytes(64 * KIB, 1));
      write(folder, "two-chunks.bin", bytes(128 * KIB, 2));
      write(folder, "chunk-plus-one.bin", bytes(64 * KIB + 1, 3));
    });
    await waitConverged(a.folder, b.folder);

    ctx.log("resize: 64 KiB → 0, 0 → 64 KiB, 128 KiB → 64 KiB+1");
    write(a.folder, "one-chunk.bin", "");
    write(a.folder, "empty.txt", bytes(64 * KIB, 4));
    write(a.folder, "two-chunks.bin", bytes(64 * KIB + 1, 5));
    await waitConverged(a.folder, b.folder);
  },
} satisfies Scenario;
