import { SendMessageCommand } from "@aws-sdk/client-sqs";
import { Prisma, type brickd_UserRecapReport } from "@prisma/client";
import { DateTime } from "luxon";
import prisma from "./db";
import { uploadUserRecaps } from "./s3";
import sqs, { USER_RECAP_BATCH_SIZE, USER_RECAP_QUEUE_URL } from "./sqs";
import {
  audience2026,
  reportingWindows2026,
  yib2026Year,
} from "./year-in-bricks-2026-sql";
import {
  generateSingleYearInBricks2026,
  generateYearInBricks2026,
  get2026CommunityStats,
  type GeneratedYearInBricks2026,
  type QueryProgress,
} from "./year-in-bricks-2026";

type Report = Pick<
  brickd_UserRecapReport,
  "id" | "isYIB" | "yibYear" | "startTime"
>;
type Audience = { id: number; totalSets: number; totalMinifigs: number };
type ReportingWindowLog = {
  userTimeZone: string;
  userLocalStart: string | null;
  userLocalEndExclusive: string | null;
  prismaUtcStart: string;
  prismaUtcEndExclusive: string;
};

const getReportingWindows = async (userIds: number[]) => {
  const windows = new Map<number, ReportingWindowLog>();
  if (!userIds.length) return windows;

  const rows = await prisma.$queryRaw<
    { userId: number; zone: string; starts: Date; ends: Date }[]
  >(reportingWindows2026(userIds));
  for (const { userId, zone, starts, ends } of rows) {
    windows.set(userId, {
      userTimeZone: zone,
      userLocalStart: DateTime.fromJSDate(starts, { zone }).toISO(),
      userLocalEndExclusive: DateTime.fromJSDate(ends, { zone }).toISO(),
      prismaUtcStart: starts.toISOString(),
      prismaUtcEndExclusive: ends.toISOString(),
    });
  }
  return windows;
};

const assert2026Report = (report: Report | null) => {
  if (report?.isYIB !== 1 || report.yibYear !== yib2026Year) {
    throw new Error("Expected a 2026 Year in Bricks report ID");
  }
  return report;
};

export const kickOffYearInBricks2026 = async (
  report: Report,
  rebuild = false,
) => {
  assert2026Report(report);
  console.log(`Starting ${report.id} ${report.isYIB}`);

  const audience = report.startTime
    ? []
    : await prisma.$queryRaw<Audience[]>(audience2026);
  const prepareRun = () =>
    prisma.$transaction(
      async (tx) => {
        const current = await tx.brickd_UserRecapReport.findUniqueOrThrow({
          where: { id: report.id },
          select: { startTime: true },
        });
        const newRun =
          !current.startTime ||
          (rebuild &&
            current.startTime.getTime() === report.startTime?.getTime());

        if (!current.startTime) {
          for (let offset = 0; offset < audience.length; offset += 300) {
            await tx.brickd_UserRecapReportAudience.createMany({
              data: audience.slice(offset, offset + 300).map((user) => ({
                reportId: report.id,
                userId: user.id,
                totalSets: user.totalSets,
                totalMinifigs: user.totalMinifigs,
                createdAt: new Date(),
              })),
            });
          }
        }

        const startedAt = newRun
          ? new Date(
              Math.max(Date.now(), (current.startTime?.getTime() ?? 0) + 1),
            )
          : current.startTime;
        const logFilter = {
          reportId: report.id,
          createdAt: { gte: startedAt },
        };
        if (newRun) {
          const [row] = await tx.$queryRaw<{ total: number }[]>`
        SELECT COUNT(DISTINCT "userId")::int AS total
        FROM brickd."brickd_UserRecapReportAudience" WHERE "reportId" = ${report.id}
      `;
          const logs = Array.from(
            { length: Math.ceil(row.total / USER_RECAP_BATCH_SIZE) },
            (_, page) => ({
              reportId: report.id,
              offset: page * USER_RECAP_BATCH_SIZE,
              status: "QUEUED" as const,
              createdAt: startedAt,
              updatedAt: startedAt,
              startTime: startedAt,
            }),
          );
          if (logs.length)
            await tx.brickd_UserRecapReportLog.createMany({ data: logs });
          await tx.brickd_UserRecapReport.update({
            where: { id: report.id },
            data: {
              startTime: startedAt,
              endTime: logs.length ? null : startedAt,
              status: logs.length ? "RUNNING" : "COMPLETE",
              totalUsers: row.total,
              updatedAt: startedAt,
              error: null,
            },
          });
        }

        const logs = await tx.brickd_UserRecapReportLog.findMany({
          where: { ...logFilter, sqsIngestedAt: null, status: "QUEUED" },
          orderBy: { offset: "asc" },
          select: { id: true, offset: true },
        });
        return logs;
      },
      {
        timeout: 60_000,
        isolationLevel: Prisma.TransactionIsolationLevel.Serializable,
      },
    );
  const run = await prepareRun().catch((error) => {
    // A concurrent kickoff may have created the audience and logs.
    if (
      error instanceof Prisma.PrismaClientKnownRequestError &&
      error.code === "P2034"
    ) {
      return prepareRun();
    }
    throw error;
  });

  if (!run.length) {
    console.log(
      JSON.stringify({
        event: "yib_recap_kickoff_skipped",
        reportId: report.id,
        rebuild,
        reason: "no_batches_to_queue",
      }),
    );
    return 0;
  }
  await get2026CommunityStats();

  for (const log of run) {
    const result = await sqs.send(
      new SendMessageCommand({
        QueueUrl: USER_RECAP_QUEUE_URL,
        MessageBody: JSON.stringify({
          batch: true,
          isYIB: 1,
          yibYear: yib2026Year,
          reportId: report.id,
          logId: log.id,
          offset: log.offset,
        }),
      }),
    );
    await prisma.brickd_UserRecapReportLog.update({
      where: { id: log.id },
      data: {
        sqsMessageId: result.MessageId,
        sqsIngestedAt: new Date(),
        updatedAt: new Date(),
      },
    });
  }
  return run.length;
};

const publishYearInBricks2026 = async (
  reportId: number,
  generated: GeneratedYearInBricks2026,
  itemCount: number,
  progress: {
    logId: number | null;
    batchStartOffset?: number;
    batchEndOffset?: number;
    userOffset?: number;
    startedAt: Date;
    startedAtMs: number;
    socialQueryMs?: number;
    queriesMs: Record<string, number>;
    reportingWindow?: ReportingWindowLog;
  },
) => {
  const { userId, userUuid, report } = generated;
  // The legacy table has no unique constraint for (reportId, userId).
  const row = await prisma.$transaction(async (tx) => {
    await tx.$executeRaw`SELECT pg_advisory_xact_lock(${reportId}::int, ${userId}::int)`;
    const existing = await tx.brickd_YearInBrickUser.findFirst({
      where: { reportId, userId },
      orderBy: { id: "asc" },
      select: { id: true },
    });
    return (
      existing ??
      tx.brickd_YearInBrickUser.create({
        data: {
          reportId,
          userId,
          itemCount,
          collectionCount: 0,
          dataUrlStatus: 0,
          dataUrl: "",
          createdAt: new Date(),
          updatedAt: new Date(),
        },
        select: { id: true },
      })
    );
  });

  const key = `${yib2026Year}/${userUuid}.json`;
  await uploadUserRecaps({ data: JSON.stringify(report), key, isYIB: 1 });
  const dataUrl = `https://brickd-yib.s3.amazonaws.com/${key}`;
  await prisma.brickd_YearInBrickUser.update({
    where: { id: row.id },
    data: {
      itemCount,
      dataUrl,
      updatedAt: new Date(),
      timeTaken: performance.now() - progress.startedAtMs,
    },
  });

  if (progress.logId !== null && progress.userOffset !== undefined) {
    await prisma.brickd_UserRecapReportLog.updateMany({
      where: {
        id: progress.logId,
        OR: [
          { currentOffset: null },
          { currentOffset: { lt: progress.userOffset } },
        ],
      },
      data: { currentOffset: progress.userOffset, updatedAt: new Date() },
    });
  }

  console.log(
    JSON.stringify({
      event: "yib_recap_user_complete",
      reportId,
      logId: progress.logId,
      batchStartOffset: progress.batchStartOffset ?? null,
      batchEndOffset: progress.batchEndOffset ?? null,
      userOffset: progress.userOffset ?? null,
      userId,
      userName: report.user.userName,
      totalSets: itemCount,
      durationMs: Number((performance.now() - progress.startedAtMs).toFixed(3)),
      socialQueryMs: progress.socialQueryMs,
      queriesMs: progress.queriesMs,
      startedAt: progress.startedAt.toISOString(),
      completedAt: new Date().toISOString(),
      userTimeZone: report.window.timeZone,
      startDate: report.window.startDate,
      endDateInclusive: report.window.endDateInclusive,
      ...progress.reportingWindow,
    }),
  );
  return dataUrl;
};

export const processYearInBricks2026 = async (
  report: Report,
  {
    userId,
    offset,
    logId,
    logName,
  }: {
    userId?: number;
    offset?: number;
    logId: number | null;
    logName?: string | null;
  },
) => {
  assert2026Report(report);
  const batchStartedAtMs = performance.now();
  const logUsers = (userIds: number[], batchStartOffset: number | null) => {
    console.log(
      JSON.stringify({
        event: "yib_recap_users_started",
        reportId: report.id,
        logId,
        batchStartOffset,
        totalUsers: userIds.length,
        userIds,
      }),
    );
  };
  const startUser = (
    userId: number,
    userOffset: number | null,
    reportingWindow?: ReportingWindowLog,
  ) => {
    const startedAt = new Date();
    const startedAtMs = performance.now();
    const timings: {
      socialQueryMs?: number;
      queriesMs: Record<string, number>;
    } = { queriesMs: {} };
    console.log(
      JSON.stringify({
        event: "yib_recap_user_started",
        reportId: report.id,
        logId,
        batchStartOffset: offset ?? null,
        userOffset,
        userId,
        ...reportingWindow,
      }),
    );
    const onQueryProgress = (progress: QueryProgress) => {
      if (progress.status === "finished") {
        const durationMs = Number(progress.durationMs.toFixed(3));
        if (progress.userId === undefined)
          timings.queriesMs[progress.label] = durationMs;
        else timings.socialQueryMs = durationMs;
      } else if (progress.status === "failed") {
        console.error(
          JSON.stringify({
            event: "yib_recap_query_failed",
            reportId: report.id,
            logId,
            batchStartOffset: offset ?? null,
            userOffset,
            userId,
            query: progress.label,
            durationMs: Number(progress.durationMs.toFixed(3)),
            ...reportingWindow,
          }),
        );
      }
    };
    return { startedAt, startedAtMs, timings, onQueryProgress };
  };
  if (userId !== undefined) {
    logUsers([userId], null);
    const reportingWindow = (await getReportingWindows([userId])).get(userId);
    const user = startUser(userId, null, reportingWindow);
    const generated = await generateSingleYearInBricks2026(
      userId,
      user.onQueryProgress,
    );
    return publishYearInBricks2026(report.id, generated, generated.itemCount, {
      logId,
      startedAt: user.startedAt,
      startedAtMs: user.startedAtMs,
      reportingWindow,
      ...user.timings,
    });
  }
  if (offset == null || !logId || !report.startTime) {
    throw new Error(
      "2026 Year in Bricks batch requires an active run, offset and log ID",
    );
  }

  const runFilter = {
    reportId: report.id,
    createdAt: { gte: report.startTime },
  };
  const log = await prisma.brickd_UserRecapReportLog.findFirst({
    where: { ...runFilter, id: logId, offset },
    select: { id: true, status: true, currentOffset: true },
  });
  if (!log || log.status === "JOBCOMPLETE") return;

  const audience = await prisma.$queryRaw<
    { userId: number; totalSets: number }[]
  >`
    SELECT DISTINCT ON ("userId") "userId", "totalSets"
    FROM brickd."brickd_UserRecapReportAudience"
    WHERE "reportId" = ${report.id}
    ORDER BY "userId", id
    OFFSET ${offset} LIMIT ${USER_RECAP_BATCH_SIZE}
  `;
  await prisma.brickd_UserRecapReportLog.update({
    where: { id: log.id },
    data: {
      status: "RUNNING",
      totalUsers: audience.length,
      lambdaStartedAt: new Date(),
      updatedAt: new Date(),
      error: null,
      ...(logName && { logName }),
    },
  });

  try {
    const pending = audience
      .map((user, index) => ({ ...user, userOffset: offset + index }))
      .filter(
        ({ userOffset }) => userOffset > (log.currentOffset ?? offset - 1),
      );
    const batchEndOffset = offset + audience.length - 1;
    const pendingUserIds = pending.map(({ userId }) => userId);
    logUsers(pendingUserIds, offset);
    const reportingWindows = await getReportingWindows(pendingUserIds);

    let communityStats: ReturnType<typeof get2026CommunityStats> | undefined;
    for (const { userId, totalSets, userOffset } of pending) {
      const reportingWindow = reportingWindows.get(userId);
      const progress = startUser(userId, userOffset, reportingWindow);
      communityStats ??= get2026CommunityStats({
        onQueryProgress: progress.onQueryProgress,
      });
      const [user] = await generateYearInBricks2026(
        [userId],
        progress.onQueryProgress,
        communityStats,
      );
      if (!user) {
        console.log(
          JSON.stringify({
            event: "yib_recap_user_skipped",
            reportId: report.id,
            logId: log.id,
            userId,
            userOffset,
            reason: "user_not_found",
            ...reportingWindow,
          }),
        );
        continue;
      }

      await publishYearInBricks2026(
        report.id,
        user,
        totalSets ?? user.itemCount,
        {
          logId: log.id,
          batchStartOffset: offset,
          batchEndOffset,
          userOffset,
          startedAt: progress.startedAt,
          startedAtMs: progress.startedAtMs,
          reportingWindow,
          ...progress.timings,
        },
      );
    }
  } catch (error) {
    await prisma.brickd_UserRecapReportLog.updateMany({
      where: { id: log.id, status: { not: "JOBCOMPLETE" } },
      data: { status: "ERROR", error: String(error), updatedAt: new Date() },
    });
    throw error;
  }

  const endTime = new Date();
  await prisma.brickd_UserRecapReportLog.update({
    where: { id: log.id },
    data: {
      status: "JOBCOMPLETE",
      endTime,
      timeTaken: performance.now() - batchStartedAtMs,
      updatedAt: endTime,
    },
  });
  const remaining = await prisma.brickd_UserRecapReportLog.count({
    where: { ...runFilter, status: { not: "JOBCOMPLETE" } },
  });
  if (remaining === 0) {
    await prisma.brickd_UserRecapReport.updateMany({
      where: { id: report.id, startTime: report.startTime },
      data: { status: "COMPLETE", endTime, updatedAt: endTime, error: null },
    });
  }
};
