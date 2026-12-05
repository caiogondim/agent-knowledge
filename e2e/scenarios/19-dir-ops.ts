import { waitConverged, write, remove, exists, waitUntil, assert } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "dir-ops",
  checks: "deleting a whole dir, and replacing file foo with dir foo/bar.md, sync both ways",
  async run(ctx) {
    const [a, b] = await ctx.pair((folder) => {
      write(folder, "dir/a.md", "a");
      write(folder, "dir/sub/b.md", "b");
      write(folder, "foo", "i am a file");
      write(folder, "keep.md", "keep");
    });
    await waitConverged(a.folder, b.folder);

    ctx.log("A deletes dir/ recursively");
    remove(a.folder, "dir");
    await waitUntil(() => !exists(b.folder, "dir/a.md") && !exists(b.folder, "dir/sub/b.md"), "dir/ files gone on B");
    await waitUntil(() => !exists(b.folder, "dir"), "empty dir/ removed on B", 10_000);

    ctx.log("A replaces file foo with dir foo/bar.md");
    remove(a.folder, "foo");
    write(a.folder, "foo/bar.md", "now a dir");
    const files = await waitConverged(a.folder, b.folder);
    assert(files.has("foo/bar.md") && !files.has("foo"), `B tree: ${JSON.stringify([...files.keys()])}`);

    ctx.log("B replaces dir foo/ with file foo");
    remove(b.folder, "foo");
    write(b.folder, "foo", "a file again");
    const after = await waitConverged(a.folder, b.folder);
    assert(after.has("foo") && !after.has("foo/bar.md"), `A tree: ${JSON.stringify([...after.keys()])}`);
  },
} satisfies Scenario;
