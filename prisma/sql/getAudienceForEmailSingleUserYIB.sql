SELECT
    u.id,
    u."uuid",
    yibu."createdAt",
    u."userName",
    yibu."uuid" AS "reportUuid",
    u."enableCommunicationEmails"
FROM "brickd"."brickd_YearInBrickUser" AS yibu
JOIN "brickd"."brickd_User" AS u ON u.id = yibu."userId"
WHERE yibu."reportId" = $1
    AND u.id = $2
    AND BTRIM(yibu."dataUrl") <> ''
ORDER BY yibu.id
LIMIT 1;
