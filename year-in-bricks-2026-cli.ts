import "dotenv/config";
import { writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import type { QueryProgress } from "./year-in-bricks-2026";

const usage = `Usage:
  npm run yib:2026 -- --user-id <id> [--output <path>]
  npm run yib:2026 -- --user-id <id> --publish --report-id <id> [--output <path>]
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
      publish: { type: "boolean" },
      "report-id": { type: "string" },
      "refresh-community": { type: "boolean" },
      help: { type: "boolean", short: "h" },
    },
  });

  if (values.help) {
    process.stdout.write(usage);
    return;
  }

  if (values["refresh-community"]) {
    if (
      values["user-id"] !== undefined ||
      values.output !== undefined ||
      values.publish ||
      values["report-id"] !== undefined
    ) {
      throw new Error("--refresh-community is a standalone command");
    }
    const { get2026CommunityStats } = await import("./year-in-bricks-2026");
    const stats = await get2026CommunityStats({
      refresh: true,
      onQueryProgress: printQueryProgress,
    });
    process.stdout.write(
      `Cached ${stats.totalPieces} pieces across ${stats.pieces.totalBuilders} builders\n`,
    );
    return;
  }

  const userId = idArgument(values["user-id"], "user-id");
  if (!values.publish && values["report-id"] !== undefined) {
    throw new Error("--report-id is only used with --publish");
  }
  let reportId: number | undefined;
  if (values.publish) {
    reportId = idArgument(values["report-id"], "report-id");
    const { default: prisma } = await import("./db");
    const { yib2026Year } = await import("./year-in-bricks-2026-sql");
    const target = await prisma.brickd_UserRecapReport.findUnique({
      where: { id: reportId, isYIB: 1, yibYear: yib2026Year },
      select: { id: true },
    });
    if (!target) {
      throw new Error(`Report ${reportId} is not a 2026 Year in Bricks report`);
    }
  }
  const output = resolve(values.output ?? `year-in-bricks-2026-${userId}.json`);
  const { generateSingleYearInBricks2026 } =
    await import("./year-in-bricks-2026");
  const startedAt = performance.now();
  const generated = await generateSingleYearInBricks2026(
    userId,
    printQueryProgress,
  );
  const json = `${JSON.stringify(generated.report, null, 2)}\n`;
  await writeFile(output, json, { encoding: "utf8", mode: 0o600 });
  process.stdout.write(json);
  process.stderr.write(`Saved ${output}\n`);
  printTiming(
    "Report generation and file write",
    performance.now() - startedAt,
  );

  if (reportId !== undefined) {
    const { publishYearInBricks2026 } =
      await import("./year-in-bricks-2026-publish");
    const publishStartedAt = performance.now();
    process.stderr.write(`Publishing report ${reportId} for user ${userId}\n`);
    const dataUrl = await publishYearInBricks2026({
      reportId,
      generated,
      startedAtMs: startedAt,
    });
    process.stderr.write(`Published ${dataUrl}\n`);
    printTiming(
      "S3 upload and database update",
      performance.now() - publishStartedAt,
    );
  }
};

void run().catch((error) => {
  process.stderr.write(
    `${error instanceof Error ? error.message : String(error)}\n`,
  );
  process.exitCode = 1;
});
