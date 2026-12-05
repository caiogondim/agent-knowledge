import { assert, holds, tree, waitFor, write } from "../lib/fs";
import type { Scenario } from "../lib/scenario";

export default {
  name: "ignore",
  checks: "dotfiles, .agentignore globs and .agent-knowledge/ never reach the peer",
  async run(ctx) {
    const [, b] = await ctx.pair((folder) => {
      write(folder, ".agentignore", "build/\n*.log\n");
      write(folder, "keep.md", "keep");
      write(folder, ".hidden", "no");
      write(folder, ".git/config", "no");
      write(folder, "notes/.x.swp", "no");
      write(folder, "build/out.o", "no");
      write(folder, "debug.log", "no");
      write(folder, "notes/keep.md", "keep");
    });
    await waitFor(b.folder, "notes/keep.md", "keep");
    const want = ["keep.md", "notes/keep.md"];
    const check = () => {
      const got = [...tree(b.folder, { includeHidden: true }).keys()];
      return JSON.stringify(got) === JSON.stringify(want);
    };
    await holds(check, `B holds only ${want.join(", ")}`, 4_000).catch(() => {
      const got = [...tree(b.folder, { includeHidden: true }).keys()];
      assert(false, `B holds ${JSON.stringify(got)}, want ${JSON.stringify(want)}`);
    });
  },
} satisfies Scenario;
