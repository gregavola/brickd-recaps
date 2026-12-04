WITH page AS (
    SELECT DISTINCT ON (u.id)
        u.id,
        u."uuid",
        yibu."createdAt",
        yibu."uuid" AS "reportUuid",
        u."userName",
        u."enableCommunicationEmails",
        yibu."status"
    FROM "brickd"."brickd_YearInBrickUser" AS yibu
    JOIN "brickd"."brickd_User" AS u ON u.id = yibu."userId"
    WHERE yibu."reportId" = $1
        AND BTRIM(yibu."dataUrl") <> ''
    ORDER BY u.id, yibu.id
    OFFSET $2
    LIMIT $3
)
SELECT id, "uuid", "createdAt", "reportUuid", "userName", "enableCommunicationEmails"
FROM page
-- Choose the page before filtering completed sends to keep offsets stable.
WHERE "status" <> 'COMPLETE'
ORDER BY id;
