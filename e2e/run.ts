// agent-knowledge e2e runner: two (or more) real processes on this machine.
//
//   bun run.ts all                 every scenario except opt-in ones
//   bun run.ts baseline            only the scenarios today's engine should pass
//   bun run.ts two-way offline-delete
//   bun run.ts list
//
// Flags: --no-build (reuse target/release/agent-knowledge), --keep (keep the run folder),
//        --relay (include opt-in relay scenarios; needs internet),
//        --verbose (stream every peer's stderr live).
//
// A run: build → pre-clean → scenarios → cleanup → leftover check.
//
// Logs: each scenario writes <run>/<scenario>/runner.log and, per peer, stderr.log (timestamped,
// tagged by peer) and events.jsonl. When a scenario fails, those files, a tree listing of each
// peer's folder and the error are copied to e2e/logs/<runId>/<scenario>/, which outlives the
// /tmp cleanup. The next run clears e2e/logs/ first. RUST_LOG overrides the peers' log filter.
// Exit code: 0 all passed, 1 a scenario failed, 2 an error or leftovers.

import { existsSync, readdirSync, rmSync } from "node:fs";
import { join } from "node:path";

import { build, requireBinary } from "./lib/build";
import { cleanup, leftovers, newRunId, preClean, runDir } from "./lib/sandbox";
import { Context, type Scenario } from "./lib/scenario";

async function loadScenarios(): Promise<Scenario[]> {
  const dir = join(import.meta.dir, "scenarios");
  const files = readdirSync(dir).filter((name) => name.endsWith(".ts")).sort();
  const scenarios: Scenario[] = [];
  for (const file of files) scenarios.push((await import(join(dir, file))).default as Scenario);
  return scenarios;
}

function parseArgs(argv: string[]) {
  const flags = new Set(argv.filter((arg) => arg.startsWith("--")));
  const names = argv.filter((arg) => !arg.startsWith("--"));
  return {
    names: names.length ? names : ["all"],
    build: !flags.has("--no-build"),
    keep: flags.has("--keep"),
    relay: flags.has("--relay"),
    verbose: flags.has("--verbose"),
  };
}

function select(all: Scenario[], names: string[], relay: boolean): Scenario[] {
  if (names.includes("all")) return all.filter((s) => !s.optIn || (s.optIn === "relay" && relay));
  if (names.includes("baseline")) return all.filter((s) => s.baseline && !s.optIn);
  return names.map((name) => {
    const hit = all.find((s) => s.name === name);
    if (!hit) throw new Error(`no scenario named ${name}; try \`bun run.ts list\``);
    return hit;
  });
}

async function withTimeout<T>(promise: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: Timer | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${what} timed out after ${ms}ms`)), ms);
  });
  try {
    return await Promise.race([promise, timeout]);
  } finally {
    clearTimeout(timer);
  }
}

async function main(): Promise<number> {
  const args = parseArgs(Bun.argv.slice(2));
  const all = await loadScenarios();
  if (args.names[0] === "list") {
    for (const s of all) {
      const tags = [s.baseline ? "baseline" : "", s.optIn ? `opt-in:${s.optIn}` : ""].filter(Boolean).join(",");
      console.log(`${s.name.padEnd(24)} ${tags.padEnd(16)} ${s.checks}`);
    }
    return 0;
  }
  const scenarios = select(all, args.names, args.relay);

  const binary = args.build ? await build() : requireBinary();
  preClean();
  const logsRoot = join(import.meta.dir, "logs");
  if (existsSync(logsRoot)) rmSync(logsRoot, { recursive: true, force: true });
  const runId = newRunId();
  const dir = runDir(runId);
  console.log(`run ${runId} · ${dir} · ${scenarios.length} scenario(s)`);

  let stopping = false;
  const onSignal = async (signal: string) => {
    if (stopping) return;
    stopping = true;
    console.log(`\n${signal}: cleaning up`);
    await cleanup(runId, args.keep);
    process.exit(2);
  };
  process.on("SIGINT", () => void onSignal("SIGINT"));
  process.on("SIGTERM", () => void onSignal("SIGTERM"));

  const results: { name: string; ok: boolean; ms: number; error?: string; baseline?: boolean }[] = [];
  let errored = false;
  try {
    let failed: { ctx: Context; message: string } | null = null;
    for (const scenario of scenarios) {
      const started = Date.now();
      console.log(`▶ ${scenario.name} — ${scenario.checks}`);
      const lookup = scenario.optIn === "relay" ? "relay" : "loopback";
      const ctx = new Context(join(dir, scenario.name), { binary, runId, lookup, verbose: args.verbose });
      try {
        await withTimeout(scenario.run(ctx), scenario.timeoutMs ?? 120_000, scenario.name);
        results.push({ name: scenario.name, ok: true, ms: Date.now() - started, baseline: scenario.baseline });
        console.log(`  ✓ ${scenario.name} (${Date.now() - started}ms)`);
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        results.push({ name: scenario.name, ok: false, ms: Date.now() - started, error: message, baseline: scenario.baseline });
        console.log(`  ✗ ${scenario.name} (${Date.now() - started}ms)\n    ${message.replaceAll("\n", "\n    ")}`);
        ctx.record(`FAILED: ${message}`);
        failed = { ctx, message };
      } finally {
        await ctx.teardown();
      }
      if (failed) {
        // After teardown, so the logs hold each peer's exit line.
        const dest = join(logsRoot, runId, scenario.name);
        failed.ctx.saveDiagnostics(dest, failed.message);
        console.log(failed.ctx.summary().replace(/^/gm, "    "));
        console.log(`    full logs: ${dest}`);
        failed = null;
      }
    }
  } catch (error) {
    errored = true;
    console.error(`error: ${error instanceof Error ? error.stack : error}`);
  } finally {
    await cleanup(runId, args.keep);
  }

  const left = leftovers(runId, args.keep);
  const passed = results.filter((r) => r.ok).length;
  console.log(`\n${passed}/${results.length} passed`);
  for (const r of results.filter((r) => !r.ok)) console.log(`  ✗ ${r.name}${r.baseline ? " (baseline!)" : ""}`);
  if (left.length) console.log(`leftovers: ${left.join("; ")}`);
  else console.log("cleanup · no leftovers");
  if (existsSync(join(logsRoot, runId))) console.log(`failure logs: ${join(logsRoot, runId)}`);

  if (errored || left.length) return 2;
  return passed === results.length ? 0 : 1;
}

process.exit(await main());
