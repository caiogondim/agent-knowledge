import { assert, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "clean-shutdown",
  checks: "SIGINT → exit 0, the other peer sees it leave",
  baseline: true,
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => write(folder, "x.md", "x"));
    await waitFor(b.folder, "x.md", "x");
    await a.events.waitFor((e) => e.ev === "peer_joined", "A sees B join");

    const code = await b.stop();
    assert(code === 0, `B exit code is ${code}, want 0`);
    await b.events.waitFor((e) => e.ev === "stopped", "B logs stopped");
    await a.events.waitFor((e) => e.ev === "peer_left", "A sees B leave", 20_000);

    const codeA = await a.stop();
    assert(codeA === 0, `A exit code is ${codeA}, want 0`);
  },
} satisfies Scenario;
