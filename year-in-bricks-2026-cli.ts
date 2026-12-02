import "dotenv/config";
import { writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import type { QueryProgress } from "./year-in-bricks-2026";

const usage = `Usage:
  npm run yib:2026 -- --user-id <id> [--output <path>]
  npm run yib:2026 -- --refresh-community
`;

const idArgument = (raw: string | undefined, name: string) => {
  const id = Number(raw);
  if (
    !raw ||
    !/^\d+$/.test(raw) ||
    !Number.isInteger(id) ||
    id < 1 ||
    id > 2147483647
  ) {
    throw new Error(`--${name} requires a positive integer ID`);
  }
  return id;
};

const printTiming = (label: string, durationMs: number) => {
  process.stderr.write(`[timing] ${label} took ${durationMs.toFixed(1)} ms\n`);
};

const printQueryProgress = (progress: QueryProgress) => {
  switch (progress.status) {
    case "started":
      process.stderr.write(`[query] Starting ${progress.label}\n`);
      break;
    case "finished":
      printTiming(progress.label, progress.durationMs);
      break;
    case "failed":
      process.stderr.write(
        `[query] ${progress.label} failed after ${progress.durationMs.toFixed(1)} ms\n`,
      );
      break;
    case "cache-hit":
      process.stderr.write(`[query] ${progress.label} loaded from Redis\n`);
      break;
  }
};

const run = async () => {
  const { values } = parseArgs({
    options: {
      "user-id": { type: "string" },
      output: { type: "string", short: "o" },
      "refresh-community": { type: "boolean" },
      help: { type: "boolean", short: "h" },
    },
  });

  if (values.help) {
    process.stdout.write(usage);
    return;
  }

  if (values["refresh-community"]) {
    if (values["user-id"] !== undefined || values.output !== undefined) {
      throw new Error("--refresh-community is a standalone command");
    }
    const { get2026CommunityStats } = await import("./year-in-bricks-2026");
    const stats = await get2026CommunityStats({
      refresh: true,
      onQueryProgress: printQueryProgress,
    });
    process.stdout.write(
      `Cached ${stats.totalPieces} pieces across ${stats.totalBuilders} builders\n`,
    );
    return;
  }

  const userId = idArgument(values["user-id"], "user-id");
  const output = resolve(values.output ?? `year-in-bricks-2026-${userId}.json`);
  const { generateSingleYearInBricks2026 } =
    await import("./year-in-bricks-2026");
  const startedAt = performance.now();
  const { report } = await generateSingleYearInBricks2026(
    userId,
    printQueryProgress,
  );
  const json = `${JSON.stringify(report, null, 2)}\n`;
  await writeFile(output, json, { encoding: "utf8", mode: 0o600 });
  process.stdout.write(json);
  process.stderr.write(`Saved ${output}\n`);
  printTiming(
    "Report generation and file write",
    performance.now() - startedAt,
  );
};

void run().catch((error) => {
  process.stderr.write(
    `${error instanceof Error ? error.message : String(error)}\n`,
  );
  process.exitCode = 1;
});
