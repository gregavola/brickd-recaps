SELECT COUNT(DISTINCT u.id) AS "totalCount"
FROM "brickd"."brickd_YearInBrickUser" AS yibu
JOIN "brickd"."brickd_User" AS u ON u.id = yibu."userId"
WHERE yibu."reportId" = $1
    AND BTRIM(yibu."dataUrl") <> '';
