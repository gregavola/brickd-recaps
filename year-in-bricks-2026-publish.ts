import prisma from "./db";
import { uploadUserRecaps } from "./s3";
import { yib2026Year } from "./year-in-bricks-2026-sql";
import type { GeneratedYearInBricks2026 } from "./year-in-bricks-2026";

export const publishYearInBricks2026 = async ({
  reportId,
  generated,
  itemCount = generated.itemCount,
  startedAtMs,
}: {
  reportId: number;
  generated: GeneratedYearInBricks2026;
  itemCount?: number;
  startedAtMs: number;
}) => {
  const { userId, userUuid, report } = generated;
  const key = `${yib2026Year}/${userUuid}.json`;
  await uploadUserRecaps({ data: JSON.stringify(report), key, isYIB: 1 });

  const dataUrl = `https://brickd-yib.s3.amazonaws.com/${key}`;
  await prisma.$transaction(async (tx) => {
    // The legacy table has no unique constraint for (reportId, userId).
    await tx.$executeRaw`SELECT pg_advisory_xact_lock(${reportId}::int, ${userId}::int)`;
    const existing = await tx.brickd_YearInBrickUser.findFirst({
      where: { reportId, userId },
      orderBy: { id: "asc" },
      select: { id: true },
    });
    const data = {
      itemCount,
      dataUrl,
      timeTaken: performance.now() - startedAtMs,
      updatedAt: new Date(),
    };
    if (existing) {
      await tx.brickd_YearInBrickUser.update({
        where: { id: existing.id },
        data,
      });
    } else {
      await tx.brickd_YearInBrickUser.create({
        data: {
          ...data,
          reportId,
          userId,
          collectionCount: 0,
          dataUrlStatus: 0,
          createdAt: data.updatedAt,
        },
      });
    }
  });
  return dataUrl;
};
