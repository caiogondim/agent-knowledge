import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";

import { assert, bytes, waitConverged, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

const MIB = 1024 * 1024;
const sha = (data: Uint8Array) => createHash("sha256").update(data).digest("hex");

export default {
  name: "atomic-read",
  checks: "a reader polling B's file during a pull sees only the old or the new bytes, never a mix",
  baseline: true,
  async run(ctx) {
    const v1 = bytes(16 * MIB, 11);
    const v2 = bytes(16 * MIB, 22);
    const [h1, h2] = [sha(v1), sha(v2)];
    const [a, b] = await ctx.pair((folder) => write(folder, "doc.bin", v1));
    await waitConverged(a.folder, b.folder, 60_000);

    const seen = new Map<string, number>();
    write(a.folder, "doc.bin", v2);
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      let h: string;
      try {
        h = sha(readFileSync(join(b.folder, "doc.bin")));
      } catch {
        h = "ENOENT";
      }
      seen.set(h, (seen.get(h) ?? 0) + 1);
      if (h === h2) break;
    }
    const torn = [...seen.keys()].filter((h) => h !== h1 && h !== h2);
    assert(seen.has(h2), "B ends with the new bytes");
    assert(torn.length === 0, `reader saw torn or missing content: ${JSON.stringify(Object.fromEntries(seen))}`);
  },
} satisfies Scenario;
