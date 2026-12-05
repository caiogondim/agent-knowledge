import { readEvents } from "../lib/events";
import { assert, waitConverged, waitFor, waitUntil, write } from "../lib/fs";
import type { Peer } from "../lib/peer";
import type { Scenario } from "../lib/scenario";

const MAX_PEERS = 2;
const NAMES = ["A", "B", "C", "D", "E"];

/** Links a peer holds now, from its connect and disconnect events. */
function linked(peer: Peer): Set<string> {
  const live = new Set<string>();
  for (const e of readEvents(peer.events.path)) {
    if (e.ev === "peer_connected") live.add(String(e.peer));
    if (e.ev === "peer_disconnected") live.delete(String(e.peer));
  }
  return live;
}

export default {
  name: "peer-cap-ring",
  checks: `5 peers capped at ${MAX_PEERS} links each form a ring; changes still reach everyone hop by hop`,
  async run(ctx) {
    const peers = NAMES.map((name) => {
      const peer = ctx.peer(name);
      peer.env.AGENT_KNOWLEDGE_MAX_PEERS = String(MAX_PEERS);
      return peer;
    });
    const [a, ...rest] = peers;
    write(a.folder, "seed.md", "from A");
    const hash = await a.share();
    for (const peer of rest) await peer.mount(hash);

    for (const peer of rest) await waitConverged(a.folder, peer.folder, 60_000);
    ctx.log("seed reached every peer");

    // 5 devices over a cap of 2: each links to its 2 ring neighbors and no one else.
    const counts = () => peers.map((peer) => `${peer.name}=${linked(peer).size}`).join(" ");
    await waitUntil(() => peers.every((peer) => linked(peer).size === MAX_PEERS), `every peer at ${MAX_PEERS} links (${counts()})`, 30_000);
    ctx.log(`ring formed: ${counts()}`);

    // A change on one peer reaches the 2 peers it has no link to through the others.
    const last = peers[peers.length - 1];
    await last.indexed("from-e.md", () => write(last.folder, "from-e.md", "from E"));
    for (const peer of peers) await waitFor(peer.folder, "from-e.md", "from E", 60_000);
    ctx.log("E's change reached every peer");
    for (const peer of peers) assert(linked(peer).size <= MAX_PEERS, `${peer.name} went over the cap: ${counts()}`);
  },
} satisfies Scenario;
