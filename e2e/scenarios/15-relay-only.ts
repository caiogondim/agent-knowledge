import { waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

// Peers find each other through the public relay only (no mDNS, no DHT). It does not prove
// payload goes over the relay: once found, they may still dial each other's direct addresses.
// Forcing relay-only payload needs `block_ip_paths`, a test hook the release binary lacks;
// `cargo test --test relay_only` covers that in-process.
export default {
  name: "relay-lookup",
  checks: "the two peers find each other through the public relay lookup alone (needs internet)",
  optIn: "relay",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => write(folder, "start.md", "from A"));
    await waitFor(b.folder, "start.md", "from A", 60_000);
    write(b.folder, "back.md", "from B");
    await waitFor(a.folder, "back.md", "from B", 60_000);
  },
} satisfies Scenario;
