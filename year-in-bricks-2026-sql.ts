import { Prisma } from "@prisma/client";

export const yib2026Year = 2026;
export const yib2026Start = "2026-01-01";
export const yib2026End = "2026-12-31";
const nextYear = "2027-01-01";

// Prisma DateTime columns are timestamp without time zone and store UTC.
const windows = (filter: Prisma.Sql) => Prisma.sql`
  time_zones AS MATERIALIZED (
    SELECT name
    FROM pg_timezone_names
    WHERE name NOT IN ('localtime', 'Factory', 'posixrules')
      AND name NOT LIKE 'posix/%' AND name NOT LIKE 'right/%'
  ),
  user_windows AS (
    SELECT u.id, u.uuid, u."userName", u.avatar, u."isPrivate",
      COALESCE(tz.name, 'UTC') AS zone,
      (${yib2026Start}::timestamp AT TIME ZONE COALESCE(tz.name, 'UTC')) AT TIME ZONE 'UTC' AS starts,
      (${nextYear}::timestamp AT TIME ZONE COALESCE(tz.name, 'UTC')) AT TIME ZONE 'UTC' AS ends
    FROM brickd."brickd_User" u
    LEFT JOIN time_zones tz ON LOWER(tz.name) = LOWER(BTRIM(u."timeZone"))
    WHERE ${filter}
  )
`;

const selectedWindows = (userIds: number[]) =>
  windows(Prisma.sql`u.id IN (${Prisma.join(userIds)})`);

export const reportingWindows2026 = (userIds: number[]) => Prisma.sql`
  WITH ${selectedWindows(userIds)}
  SELECT id AS "userId", zone, starts, ends FROM user_windows
`;

export const audience2026 = Prisma.sql`
  WITH ${windows(Prisma.sql`u."isActive" = 1`)},
  audience AS (
    SELECT w.id,
      (
        SELECT COUNT(*) FROM brickd."brickd_UserCollectionItem" i
        WHERE i."userId" = w.id AND i."createdAt" >= w.starts AND i."createdAt" < w.ends
      )::int AS "totalSets",
      (
        SELECT COUNT(*) FROM brickd."brickd_UserCollectionMinifigItem" i
        WHERE i."userId" = w.id AND i."createdAt" >= w.starts AND i."createdAt" < w.ends
      )::int AS "totalMinifigs"
    FROM user_windows w
  )
  SELECT * FROM audience
  WHERE "totalSets" >= 2 OR "totalMinifigs" >= 5
  ORDER BY id
`;

const inWindow = (column: Prisma.Sql) =>
  Prisma.sql`${column} >= i.starts AND ${column} < i.ends`;

const childCompletion = Prisma.sql`
  c."buildStatus" = 'BUILT' AND ${inWindow(Prisma.sql`c."builtDate"`)}
`;
const legacyCompletion = Prisma.sql`
  r.item_id IS NULL AND i."buildStatus" = 'BUILT' AND ${inWindow(Prisma.sql`i."builtDate"`)}
`;

const minimumRankedBuildSeconds = 60;
const maximumRankedBuildSeconds = 72 * 3600;

const runCompletions = Prisma.sql`
  run_completions AS (
    SELECT r."collectionItemId" AS item_id,
      MAX(r."completedAt") FILTER (WHERE ${inWindow(Prisma.sql`r."completedAt"`)}) AS completed_at
    FROM owned_items i
    JOIN brickd."brickd_UserCollectionItemBuildRun" r ON r."collectionItemId" = i.id
    WHERE r."buildStatus" = 'BUILT' AND r."completedAt" IS NOT NULL
    GROUP BY r."collectionItemId"
  )
`;

const buildTimeTotals = Prisma.sql`
  timed_builds AS (
    SELECT i."userId", COALESCE(r."totalDuration", n.duration) AS duration
    FROM owned_items i
    JOIN brickd."brickd_UserCollectionItemBuildRun" r ON r."collectionItemId" = i.id
    LEFT JOIN LATERAL (
      SELECT SUM(n.duration)::bigint AS duration
      FROM brickd."brickd_UserCollectionItemNote" n
      WHERE r."totalDuration" IS NULL AND n."buildRunId" = r.id AND n.duration > 0
    ) n ON TRUE
    WHERE r."buildStatus" = 'BUILT' AND ${inWindow(Prisma.sql`r."completedAt"`)}
    UNION ALL
    SELECT i."userId", i."totalDuration"
    FROM owned_items i
    LEFT JOIN run_completions r ON r.item_id = i.id
    WHERE ${legacyCompletion}
  ),
  time_totals AS (
    SELECT "userId", SUM(duration)::bigint AS seconds, COUNT(*) AS builds,
      (SUM(duration) FILTER (
        WHERE duration BETWEEN ${minimumRankedBuildSeconds} AND ${maximumRankedBuildSeconds}
      ))::bigint AS ranked_seconds
    FROM timed_builds
    WHERE duration > 0
    GROUP BY "userId"
  )
`;

// The item is the primary copy. Its runs are rebuilds of that copy. Additional
// copies have their own dates; any quantity without detail uses the legacy row.
const buildEvents = Prisma.sql`
  child_counts AS (
    SELECT c."collectionItemId" AS item_id, COUNT(*)::int AS copies,
      COUNT(*) FILTER (WHERE ${childCompletion})::int AS built,
      MAX(c."builtDate") FILTER (WHERE ${childCompletion}) AS completed_at
    FROM owned_items i
    JOIN brickd."brickd_UserCollectionItemChildren" c ON c."collectionItemId" = i.id
    GROUP BY c."collectionItemId"
  ),
  ${runCompletions},
  completed_copies AS (
    SELECT i.id AS item_id, i."userId", i."setId",
      COALESCE(c.built, 0) + CASE
        WHEN r.completed_at IS NOT NULL THEN 1
        WHEN ${legacyCompletion}
          THEN GREATEST(i.quantity - COALESCE(c.copies, 0), CASE WHEN c.copies > 0 THEN 1 ELSE 0 END)
        ELSE 0
      END AS copies,
      GREATEST(c.completed_at, r.completed_at,
        CASE WHEN ${legacyCompletion} THEN i."builtDate" END
      ) AS completed_at
    FROM owned_items i
    LEFT JOIN child_counts c ON c.item_id = i.id
    LEFT JOIN run_completions r ON r.item_id = i.id
  ),
  built_by_user AS (
    SELECT b."userId", SUM(b.copies)::bigint AS sets,
      SUM(b.copies::bigint * GREATEST(s."numberOfParts", 0))::bigint AS pieces
    FROM completed_copies b
    JOIN brickd."brickd_Set" s ON s.id = b."setId"
    WHERE b.copies > 0
    GROUP BY b."userId"
  )
`;

// First narrow global builds by the widest possible UTC window, then qualify
// each completion against its owner's exact boundaries in the shared CTEs.
const possibleReportingDate = (column: Prisma.Sql) => Prisma.sql`
  ${column} >= ${yib2026Start}::timestamp - INTERVAL '1 day'
  AND ${column} < ${nextYear}::timestamp + INTERVAL '1 day'
`;

const communityRunItems = Prisma.sql`
  SELECT r."collectionItemId"
  FROM brickd."brickd_UserCollectionItemBuildRun" r
  WHERE r."buildStatus" = 'BUILT' AND ${possibleReportingDate(Prisma.sql`r."completedAt"`)}
`;

const communityBuildItems = (candidates: Prisma.Sql) => Prisma.sql`
  candidate_items AS (${candidates}),
  ${windows(Prisma.sql`TRUE`)},
  owned_items AS (
    SELECT i.*, w.starts, w.ends
    FROM candidate_items b
    JOIN brickd."brickd_UserCollectionItem" i ON i.id = b.id
    JOIN user_windows w ON w.id = i."userId"
    JOIN brickd."brickd_UserCollection" c ON c.id = i."collectionId"
    WHERE c."isTestingCollection" = 0 AND c."isWishList" = 0 AND c."collectionType" = 'SETS'
  )
`;

export const community2026 = Prisma.sql`
  WITH ${communityBuildItems(Prisma.sql`
    SELECT i.id
    FROM brickd."brickd_UserCollectionItem" i
    WHERE i."buildStatus" = 'BUILT' AND ${possibleReportingDate(Prisma.sql`i."builtDate"`)}
    UNION
    SELECT c."collectionItemId"
    FROM brickd."brickd_UserCollectionItemChildren" c
    WHERE c."buildStatus" = 'BUILT' AND ${possibleReportingDate(Prisma.sql`c."builtDate"`)}
    UNION
    ${communityRunItems}
  `)},
  ${buildEvents},
  ranked AS (
    SELECT "userId", pieces,
      RANK() OVER (ORDER BY pieces DESC) AS rank,
      COUNT(*) OVER (PARTITION BY pieces) AS "tiedBuilders",
      COUNT(*) OVER () AS "totalBuilders",
      SUM(pieces) OVER ()::bigint AS "totalPieces"
    FROM built_by_user
    WHERE pieces > 0
  )
  SELECT pieces, rank, "tiedBuilders", "totalBuilders", "totalPieces",
    ARRAY_AGG("userId") AS "builderIds"
  FROM ranked
  GROUP BY pieces, rank, "tiedBuilders", "totalBuilders", "totalPieces"
`;

export const communityBuildTime2026 = Prisma.sql`
  WITH ${communityBuildItems(Prisma.sql`
    SELECT i.id
    FROM brickd."brickd_UserCollectionItem" i
    WHERE i."buildStatus" = 'BUILT' AND i."totalDuration" > 0
      AND ${possibleReportingDate(Prisma.sql`i."builtDate"`)}
    UNION
    ${communityRunItems}
  `)},
  ${runCompletions},
  ${buildTimeTotals},
  ranked AS (
    SELECT "userId", ranked_seconds AS seconds,
      RANK() OVER (ORDER BY ranked_seconds DESC) AS rank,
      COUNT(*) OVER (PARTITION BY ranked_seconds) AS "tiedBuilders",
      COUNT(*) OVER () AS "totalBuilders"
    FROM time_totals
    WHERE ranked_seconds IS NOT NULL
  )
  SELECT seconds, rank, "tiedBuilders", "totalBuilders", ARRAY_AGG("userId") AS "builderIds"
  FROM ranked
  GROUP BY seconds, rank, "tiedBuilders", "totalBuilders"
`;

const catalogImage = (column: Prisma.Sql) => Prisma.sql`
  CASE WHEN BTRIM(${column}) ~* '^https://[^[:space:]/?#]+(/[^[:space:]]*)?$'
    AND BTRIM(${column}) !~* '/(empy-set|empty-set|placeholder|no[-_]?image)([._/?#-]|$)'
  THEN BTRIM(${column}) END
`;

const recentSetArtwork = (
  sets: Prisma.Sql,
  extraColumns: Prisma.Sql = Prisma.empty,
) => Prisma.sql`
  COALESCE((
    SELECT jsonb_agg(to_jsonb(r) - 'id' - 'sort_at' ORDER BY r.sort_at DESC, r.id)
    FROM (
      SELECT s.id, s.uuid, s."setNumber", s.name, art."setImageUrl",
        art."customSetImageUrl", recent.sort_at${extraColumns}
      FROM (${sets}) recent
      JOIN brickd."brickd_Set" s ON s.id = recent."setId"
      CROSS JOIN LATERAL (
        SELECT
          ${catalogImage(Prisma.sql`s."setImageUrl"`)} AS "setImageUrl",
          ${catalogImage(Prisma.sql`s."customSetImageUrl"`)} AS "customSetImageUrl"
      ) art
      WHERE art."setImageUrl" IS NOT NULL OR art."customSetImageUrl" IS NOT NULL
      ORDER BY recent.sort_at DESC, s.id LIMIT 10
    ) r
  ), '[]'::jsonb)
`;

const collectionItems = (candidateJoin = Prisma.empty) => Prisma.sql`
  items AS (
    SELECT i.*, c."isWishList", w.starts, w.ends
    FROM user_windows w
    JOIN brickd."brickd_UserCollectionItem" i ON i."userId" = w.id
    ${candidateJoin}
    JOIN brickd."brickd_UserCollection" c ON c.id = i."collectionId"
    WHERE c."isTestingCollection" = 0 AND c."collectionType" = 'SETS'
  ),
  owned_items AS (
    SELECT * FROM items WHERE "isWishList" = 0
  )
`;

const catalogReleaseYears = (editions: Prisma.Sql) => Prisma.sql`
  COALESCE((
    SELECT jsonb_agg(jsonb_build_object('setId', e."setId", 'year', e.year) ORDER BY e."setId")
    FROM (
      SELECT d."setId", CASE
        WHEN s."yearNumeric" > 0 THEN s."yearNumeric"
        WHEN s.year ~ '^[0-9]{4}$' THEN s.year::int
      END AS year
      FROM (${editions}) d
      JOIN brickd."brickd_Set" s ON s.id = d."setId"
    ) e
    WHERE e.year BETWEEN 1 AND ${yib2026Year}
  ), '[]'::jsonb)
`;

export const buildStories2026 = (userIds: number[]) => Prisma.sql`
  WITH ${selectedWindows(userIds)},
  ${collectionItems()},
  ${buildEvents},
  recent_built_sets AS (
    SELECT b."userId", b."setId", MAX(b.completed_at) AS completed_at
    FROM completed_copies b
    WHERE b.copies > 0
    GROUP BY b."userId", b."setId"
  ),
  ${buildTimeTotals}
  SELECT w.id, w.uuid, w."userName", w.avatar, w.zone,
    (
      SELECT COUNT(*) FROM brickd."brickd_UserCollectionItem" i
      WHERE i."userId" = w.id AND i."createdAt" >= w.starts AND i."createdAt" < w.ends
    )::int AS "itemCount",
    COALESCE(b.sets, 0)::bigint AS "setsBuilt", COALESCE(b.pieces, 0)::bigint AS "piecesBuilt",
    ${recentSetArtwork(Prisma.sql`
      SELECT "setId", completed_at AS sort_at FROM recent_built_sets WHERE "userId" = w.id
    `)} AS "builtSets",
    t.seconds, t.builds, t.ranked_seconds AS "rankedSeconds",
    ${catalogReleaseYears(Prisma.sql`
      SELECT "setId" FROM recent_built_sets WHERE "userId" = w.id
    `)} AS "builtEditions"
  FROM user_windows w
  LEFT JOIN built_by_user b ON b."userId" = w.id
  LEFT JOIN time_totals t ON t."userId" = w.id
  ORDER BY w.id
`;

const collectionMoves = Prisma.sql`
  moves AS (
    SELECT i.id AS item_id,
      MIN(m."createdAt") AS first_move,
      (ARRAY_AGG(src."isWishList" = 1 AND src."isTestingCollection" = 0
        ORDER BY m."createdAt", m.id))[1] AS started_in_wishlist,
      BOOL_OR(m.reason IN ('USER', 'USERWISHLIST', 'BACKLOG')) AS reset_created_at,
      MAX(m."createdAt") FILTER (
        WHERE src."isWishList" = 1 AND dst."isWishList" = 0 AND dst."isTestingCollection" = 0
      ) AS entered_owned_at,
      MAX(m."createdAt") FILTER (
        WHERE src."isWishList" = 0 AND dst."isWishList" = 1
          AND dst."isTestingCollection" = 0 AND ${inWindow(Prisma.sql`m."createdAt"`)}
      ) AS wished_at,
      MAX(m."createdAt") FILTER (
        WHERE (m.reason = 'USERWISHLIST' OR (src."isWishList" = 1 AND dst."isWishList" = 0))
          AND COALESCE(src."isTestingCollection", 0) = 0 AND COALESCE(dst."isTestingCollection", 0) = 0
          AND ${inWindow(Prisma.sql`m."createdAt"`)}
      ) AS acquired_at
    FROM items i
    JOIN brickd."brickd_MoveAuditLog" m ON m."collectionItemId" = i.id
    LEFT JOIN brickd."brickd_UserCollection" src ON src.id = m."oldCollectionId"
    LEFT JOIN brickd."brickd_UserCollection" dst ON dst.id = m."newCollectionId"
    WHERE m."collectionType" = 'SETS'
    GROUP BY i.id
  )
`;

const addedSetCopyDates = Prisma.sql`
  copy_dates AS (
    SELECT i.id AS item_id, i."userId", i."setId", i.starts, i.ends, i."locationId",
      COALESCE(m.entered_owned_at, i."addedAt",
        CASE WHEN m.reset_created_at IS NOT TRUE THEN i."createdAt" END) AS added_at,
      i."purchaseDate" AS purchase_at,
      GREATEST(i.quantity - COALESCE(c.copies, 0), CASE WHEN c.copies > 0 THEN 1 ELSE 0 END) AS copies
    FROM owned_items i
    LEFT JOIN moves m ON m.item_id = i.id
    LEFT JOIN LATERAL (
      SELECT COUNT(*)::int AS copies
      FROM brickd."brickd_UserCollectionItemChildren" c
      WHERE c."collectionItemId" = i.id
    ) c ON TRUE
    UNION ALL
    SELECT i.id, i."userId", i."setId", i.starts, i.ends, c."locationId",
      c."createdAt", c."purchaseDate", 1
    FROM owned_items i
    JOIN brickd."brickd_UserCollectionItemChildren" c ON c."collectionItemId" = i.id
  )
`;

export const communitySetAdditions2026 = Prisma.sql`
  WITH candidate_items AS (
    SELECT i.id
    FROM brickd."brickd_UserCollectionItem" i
    WHERE ${possibleReportingDate(Prisma.sql`COALESCE(i."addedAt", i."createdAt")`)}
    UNION
    SELECT m."collectionItemId"
    FROM brickd."brickd_MoveAuditLog" m
    WHERE m."collectionType" = 'SETS' AND ${possibleReportingDate(Prisma.sql`m."createdAt"`)}
    UNION
    SELECT c."collectionItemId"
    FROM brickd."brickd_UserCollectionItemChildren" c
    WHERE ${possibleReportingDate(Prisma.sql`c."createdAt"`)}
  ),
  ${windows(Prisma.sql`TRUE`)},
  ${collectionItems(Prisma.sql`JOIN candidate_items candidate ON candidate.id = i.id`)},
  ${collectionMoves},
  ${addedSetCopyDates}
  SELECT COALESCE(SUM(i.copies), 0)::bigint AS "totalSetsAdded"
  FROM copy_dates i
  WHERE i.copies > 0 AND ${inWindow(Prisma.sql`i.added_at`)}
`;

export const collectionChanges2026 = (userIds: number[]) => Prisma.sql`
  WITH ${selectedWindows(userIds)},
  ${collectionItems()},
  ${collectionMoves},
  ${addedSetCopyDates},
  added_sets AS (
    SELECT i."userId", i."setId", SUM(i.copies)::bigint AS copies
    FROM copy_dates i
    WHERE i.copies > 0 AND ${inWindow(Prisma.sql`i.added_at`)}
    GROUP BY i."userId", i."setId"
  ),
  wishlist_additions AS (
    SELECT i."userId", i."setId", addition.added_at
    FROM items i
    LEFT JOIN moves m ON m.item_id = i.id
    CROSS JOIN LATERAL (
      SELECT GREATEST(m.wished_at, CASE WHEN
        COALESCE(m.started_in_wishlist, i."isWishList" = 1)
        AND (m.first_move IS NULL OR COALESCE(i."addedAt", i."createdAt") < m.first_move
          AND (m.reset_created_at IS NOT TRUE OR i."addedAt" IS NOT NULL))
        AND ${inWindow(Prisma.sql`COALESCE(i."addedAt", i."createdAt")`)}
      THEN COALESCE(i."addedAt", i."createdAt") END) AS added_at
    ) addition
    WHERE addition.added_at IS NOT NULL
  ),
  wishlist_counts AS (
    SELECT "userId", COUNT(*) AS adds FROM wishlist_additions
    GROUP BY "userId"
  ),
  acquisition_events AS (
    SELECT w.id AS "userId", d."collectionItemId", d."createdAt" AS acquired_at
    FROM user_windows w
    JOIN brickd."brickd_DeleteCollectionItemLog" d ON d."userId" = w.id
    WHERE d.reason = 'WISHLIST' AND d."createdAt" >= w.starts AND d."createdAt" < w.ends
    UNION ALL
    SELECT i."userId", m.item_id, m.acquired_at
    FROM items i
    JOIN moves m ON m.item_id = i.id
    WHERE m.acquired_at IS NOT NULL
  ),
  acquisition_items AS (
    SELECT "userId", "collectionItemId", MAX(acquired_at) AS acquired_at
    FROM acquisition_events
    GROUP BY "userId", "collectionItemId"
  ),
  acquisitions AS (
    SELECT "userId", COUNT(*) AS acquired FROM acquisition_items GROUP BY "userId"
  ),
  -- Adding an owned copy can delete the wishlist row and log only its old ID.
  -- The same add request creates a new item and may post collection-add activity.
  recovered_acquisitions AS (
    SELECT a."userId", matched."setId", a.acquired_at
    FROM acquisition_items a
    CROSS JOIN LATERAL (
      SELECT MIN(candidate."setId") AS "setId"
      FROM (
        SELECT i."setId"
        FROM owned_items i
        WHERE i."userId" = a."userId"
          AND i."createdAt" BETWEEN a.acquired_at AND a.acquired_at + INTERVAL '10 seconds'
        UNION
        SELECT i."setId"
        FROM brickd."brickd_UserActivity" p
        JOIN owned_items i ON i.id = p."collectionItemId" AND i."userId" = p."userId"
        WHERE p."userId" = a."userId" AND p."activityType" = 'ADDLIST'
          AND p."createdAt" BETWEEN a.acquired_at AND a.acquired_at + INTERVAL '10 seconds'
      ) candidate
      HAVING COUNT(*) = 1
    ) matched
    WHERE NOT EXISTS (
      SELECT 1 FROM brickd."brickd_UserCollectionItem" original WHERE original.id = a."collectionItemId"
    )
  ),
  wishlist_card_events AS (
    SELECT "userId", "setId", added_at AS event_at
    FROM wishlist_additions
    UNION ALL
    SELECT a."userId", i."setId", a.acquired_at
    FROM acquisition_items a
    JOIN items i ON i.id = a."collectionItemId" AND i."userId" = a."userId"
    UNION ALL
    SELECT "userId", "setId", acquired_at FROM recovered_acquisitions
  ),
  location_counts AS (
    SELECT i."userId", i."locationId", SUM(i.copies)::bigint AS count
    FROM copy_dates i
    WHERE i.copies > 0 AND i."locationId" IS NOT NULL
      AND ${inWindow(Prisma.sql`COALESCE(i.purchase_at, i.added_at)`)}
    GROUP BY i."userId", i."locationId"
  )
  SELECT w.id,
    COALESCE((SELECT SUM(a.copies) FROM added_sets a WHERE a."userId" = w.id), 0)::bigint AS "addedToList",
    COALESCE(wa.adds, 0)::bigint AS "setsAdded", COALESCE(ac.acquired, 0)::bigint AS "setsAcquired",
    ${recentSetArtwork(
      Prisma.sql`
        SELECT "setId", MAX(event_at) AS sort_at
        FROM wishlist_card_events WHERE "userId" = w.id
        GROUP BY "setId"
      `,
      Prisma.sql`, EXISTS (
        SELECT 1 FROM items i
        WHERE i."userId" = w.id AND i."setId" = recent."setId" AND i."isWishList" = 1
      ) AS "isPending"`,
    )} AS "wishlistAddedSets",
    COALESCE((
      SELECT jsonb_agg(to_jsonb(r) - 'id' ORDER BY r.count DESC, r.id)
      FROM (
        SELECT l.id, l.name, NULLIF(CONCAT_WS(', ', NULLIF(l.city, ''), NULLIF(l.region, '')), '') AS city,
          CASE WHEN l."isOnline" = 0 AND l.latitude BETWEEN -90 AND 90
            AND l.longitude BETWEEN -180 AND 180 THEN l.latitude END AS latitude,
          CASE WHEN l."isOnline" = 0 AND l.latitude BETWEEN -90 AND 90
            AND l.longitude BETWEEN -180 AND 180 THEN l.longitude END AS longitude,
          lc.count
        FROM location_counts lc JOIN brickd."brickd_Location" l ON l.id = lc."locationId"
        WHERE lc."userId" = w.id
        ORDER BY lc.count DESC, l.id LIMIT 5
      ) r
    ), '[]'::jsonb) AS locations,
    ${catalogReleaseYears(Prisma.sql`
      SELECT "setId" FROM added_sets WHERE "userId" = w.id
    `)} AS "addedEditions"
  FROM user_windows w
  LEFT JOIN wishlist_counts wa ON wa."userId" = w.id
  LEFT JOIN acquisitions ac ON ac."userId" = w.id
  ORDER BY w.id
`;

export const themeStories2026 = (userIds: number[]) => Prisma.sql`
  WITH ${selectedWindows(userIds)},
  theme_built_sets AS (
    SELECT DISTINCT i."userId", i."setId"
    FROM user_windows w
    JOIN brickd."brickd_UserCollectionItem" i ON i."userId" = w.id
    JOIN brickd."brickd_UserCollection" c ON c.id = i."collectionId"
    WHERE c."isTestingCollection" = 0 AND c."isWishList" = 0 AND c."collectionType" <> 'LIST'
      AND EXISTS (
        SELECT 1
        FROM (
          SELECT i."builtDate" AS completed_at WHERE i."buildStatus" = 'BUILT'
          UNION ALL
          SELECT child."builtDate"
          FROM brickd."brickd_UserCollectionItemChildren" child
          WHERE child."collectionItemId" = i.id AND child."buildStatus" = 'BUILT'
          UNION ALL
          SELECT run."completedAt"
          FROM brickd."brickd_UserCollectionItemBuildRun" run
          WHERE run."collectionItemId" = i.id AND run."buildStatus" = 'BUILT'
        ) completions
        WHERE completions.completed_at >= w.starts AND completions.completed_at < w.ends
      )
  ),
  parent_theme_counts AS (
    SELECT b."userId", p.id, p.name, COUNT(DISTINCT b."setId") AS count
    FROM theme_built_sets b
    JOIN brickd."brickd_Set" s ON s.id = b."setId"
    JOIN brickd."brickd_ParentThemeItems" m ON m."themeId" = s."themeId"
    JOIN brickd."brickd_ParentTheme" p ON p.id = m."parentId"
    GROUP BY b."userId", p.id
  )
  SELECT w.id,
    COALESCE((
      SELECT jsonb_agg(to_jsonb(r) - 'id' ORDER BY r.count DESC, r.id)
      FROM (
        SELECT p.id, p.name, p.count
        FROM parent_theme_counts p
        WHERE p."userId" = w.id
        ORDER BY p.count DESC, p.id LIMIT 5
      ) r
    ), '[]'::jsonb) AS themes
  FROM user_windows w
  ORDER BY w.id
`;

const qualifyingView = Prisma.sql`
  v."isBot" = 0 AND BTRIM(v."ipAddress") <> '' AND ${inWindow(Prisma.sql`v."createdAt"`)}
`;

export const socialStories2026 = (userIds: number[]) => Prisma.sql`
  WITH ${selectedWindows(userIds)},
  activities AS (
    SELECT a.id, a.uuid, a."userId", a."discussionId", a."isGroupItem", a."groupId",
      a."mediaId", a."buildNoteId", a."parentId", a."collectionMediaId", a."collectionItemId",
      a."collectionMinifigItemId", a."discussionRepostId", a."postId", a."eventId", a."contestEntryId",
      w.starts, w.ends, w."isPrivate" AS private_author
    FROM user_windows w
    JOIN brickd."brickd_UserActivity" a ON a."userId" = w.id
  ),
  discussions AS (
    SELECT d.id, d.uuid, d."userId", d."isPublished", d."needsAuth", w.starts, w.ends
    FROM user_windows w
    JOIN brickd."brickd_Discussion" d ON d."userId" = w.id
    WHERE d."isDeleted" = 0
  ),
  published_discussions AS (
    SELECT * FROM discussions WHERE "isPublished" = 1 AND "needsAuth" = 0
  ),
  interactions AS (
    SELECT i."userId",
      SUM((
        SELECT COUNT(*) FROM brickd."brickd_UserLike" l
        WHERE l."activityId" = i.id AND ${inWindow(Prisma.sql`l."createdAt"`)}
      )) AS likes,
      SUM((
        SELECT COUNT(*) FROM brickd."brickd_UserComment" c
        WHERE c."activityId" = i.id AND c."isActive" = 1 AND ${inWindow(Prisma.sql`c."createdAt"`)}
      )) AS comments
    FROM activities i
    GROUP BY i."userId"
    UNION ALL
    SELECT i."userId",
      SUM((
        SELECT COUNT(*) FROM brickd."brickd_DiscussionLike" l
        WHERE l."discussionId" = i.id AND ${inWindow(Prisma.sql`l."createdAt"`)}
      )),
      SUM((
        SELECT COUNT(*) FROM brickd."brickd_DiscussionMessage" m
        WHERE m."discussionId" = i.id AND m."isDeleted" = 0 AND ${inWindow(Prisma.sql`m."createdAt"`)}
      ))
    FROM discussions i
    GROUP BY i."userId"
  ),
  engagement AS (
    SELECT "userId", SUM(likes)::bigint AS likes, SUM(comments)::bigint AS comments
    FROM interactions GROUP BY "userId"
  ),
  viewed_activities AS MATERIALIZED (
    SELECT i.*
    FROM activities i
    WHERE i.private_author = 0 AND i."isGroupItem" = 0
      AND EXISTS (
        SELECT 1 FROM brickd."brickd_Views" v
        WHERE v."activityId" = i.id AND ${qualifyingView}
      )
  ),
  public_activities AS (
    SELECT a.id, a.uuid, a."userId", a."discussionId", a.starts, a.ends
    FROM viewed_activities a
    LEFT JOIN brickd."brickd_UserCollectionItemMedia" m ON m.id = a."mediaId"
    LEFT JOIN brickd."brickd_UserCollectionItemNote" n ON n.id = a."buildNoteId"
    LEFT JOIN brickd."brickd_UserCollectionItemMediaGroupParent" mg ON mg.id = a."parentId"
    LEFT JOIN brickd."brickd_UserCollectionMedia" cm ON cm.id = a."collectionMediaId"
    LEFT JOIN brickd."brickd_UserCollectionItem" s ON s.id = COALESCE(
      a."collectionItemId", m."collectionItemId", n."collectionItemId", mg."collectionItemId"
    )
    LEFT JOIN brickd."brickd_UserCollectionMinifigItem" f ON f.id = a."collectionMinifigItemId"
    LEFT JOIN brickd."brickd_DiscussionRepost" dr ON dr.id = a."discussionRepostId"
    LEFT JOIN brickd."brickd_Discussion" rd ON rd.id = dr."discussionId"
    LEFT JOIN brickd."brickd_BuildEventPost" p ON p.id = a."postId"
    LEFT JOIN brickd."brickd_BuildEvent" e ON e.id = COALESCE(a."eventId", p."eventId")
    LEFT JOIN brickd."brickd_ContestEntry" ce ON ce.id = a."contestEntryId"
    LEFT JOIN brickd."brickd_Contest" contest ON contest.id = ce."contestId"
    WHERE (m.id IS NULL OR (m."isPrivate" = 0 AND m."isActive" = 1))
      AND (cm.id IS NULL OR cm."isActive" = 1)
      AND (dr.id IS NULL OR (rd."isDeleted" = 0 AND rd."isPublished" = 1 AND rd."needsAuth" = 0))
      AND (p.id IS NULL OR p."isActive" = 1)
      AND (e.id IS NULL OR (e."isPrivate" = 0 AND e."isPublished" = 1 AND e."isDeleted" = 0))
      AND (ce.id IS NULL OR (ce."isHidden" = 0 AND ce."isDeleted" = 0 AND contest."isAdminOnly" = 0))
      AND NOT EXISTS (
        SELECT 1 FROM brickd."brickd_UserCollection" c
        WHERE c.id IN (s."collectionId", f."collectionId", cm."collectionId", ce."collectionId")
          AND (c."isPrivate" <> 0 OR c."isPublished" <> 1 OR c."isTestingCollection" <> 0)
      )
      AND NOT EXISTS (
        SELECT 1 FROM brickd."brickd_UserActivityCollectionItemGroupItems" g
        LEFT JOIN brickd."brickd_UserCollectionItem" gs ON gs.id = g."collectionItemId"
        LEFT JOIN brickd."brickd_UserCollectionMinifigItem" gf ON gf.id = g."collectionMinifigItemId"
        JOIN brickd."brickd_UserCollection" c ON c.id IN (gs."collectionId", gf."collectionId")
        WHERE g."groupId" = a."groupId"
          AND (c."isPrivate" <> 0 OR c."isPublished" <> 1 OR c."isTestingCollection" <> 0)
      )
  ),
  activity_views AS (
    SELECT i."userId", i.uuid, i.id AS activity_id, NULL::int AS discussion_id, counted.views
    FROM public_activities i
    CROSS JOIN LATERAL (
      SELECT COUNT(DISTINCT BTRIM(v."ipAddress")) AS views
      FROM brickd."brickd_Views" v
      WHERE v."activityId" = i.id AND ${qualifyingView}
    ) counted
    WHERE i."discussionId" IS NULL AND counted.views > 0
  ),
  discussion_ips AS (
    SELECT i."userId", d.uuid, d.id AS discussion_id, viewers.ip
    FROM public_activities i
    JOIN published_discussions d ON d.id = i."discussionId" AND d."userId" = i."userId"
    CROSS JOIN LATERAL (
      SELECT DISTINCT BTRIM(v."ipAddress") AS ip
      FROM brickd."brickd_Views" v
      WHERE v."activityId" = i.id AND ${qualifyingView}
    ) viewers
    UNION ALL
    SELECT i."userId", i.uuid, i.id, viewers.ip
    FROM published_discussions i
    CROSS JOIN LATERAL (
      SELECT DISTINCT BTRIM(v."ipAddress") AS ip
      FROM brickd."brickd_DiscussionView" v
      WHERE v."discussionId" = i.id AND ${qualifyingView}
    ) viewers
  ),
  viewed_posts AS (
    SELECT * FROM activity_views
    UNION ALL
    SELECT "userId", uuid, NULL, discussion_id, COUNT(DISTINCT ip) AS views
    FROM discussion_ips
    GROUP BY "userId", uuid, discussion_id
  ),
  winners AS (
    SELECT DISTINCT ON ("userId") "userId", activity_id, discussion_id, views
    FROM viewed_posts
    ORDER BY "userId", views DESC, uuid, discussion_id, activity_id
  )
  SELECT w.id, COALESCE(e.likes, 0)::bigint AS likes, COALESCE(e.comments, 0)::bigint AS comments,
    p.activity_id AS "activityId", p.discussion_id AS "discussionId", p.views
  FROM user_windows w
  LEFT JOIN engagement e ON e."userId" = w.id
  LEFT JOIN winners p ON p."userId" = w.id
`;

// MediaViewed tracks set media assets. Minifig views are recorded at item or activity level.
export const mediaStories2026 = (userIds: number[]) => Prisma.sql`
  WITH ${selectedWindows(userIds)}
  SELECT w.id AS "userId", r."mediaId", r.views
  FROM user_windows w
  CROSS JOIN LATERAL (
    SELECT m.id AS "mediaId", COUNT(*) AS views
    FROM brickd."brickd_UserCollectionItem" i
    JOIN brickd."brickd_UserCollection" c ON c.id = i."collectionId"
    JOIN brickd."brickd_UserCollectionItemMedia" m ON m."collectionItemId" = i.id
    JOIN brickd."brickd_MediaViewed" v ON v."mediaId" = m.id
    WHERE w."isPrivate" = 0 AND i."userId" = w.id
      AND c."isPrivate" = 0 AND c."isPublished" = 1 AND c."isTestingCollection" = 0
      AND m."isActive" = 1 AND m."isPrivate" = 0
      AND m."createdAt" >= w.starts AND m."createdAt" < w.ends
      AND v."isBot" = 0
    GROUP BY m.id
    ORDER BY views DESC, m.id LIMIT 5
  ) r
  ORDER BY w.id, r.views DESC, r."mediaId"
`;

export const minifigStories2026 = (userIds: number[]) => Prisma.sql`
  WITH ${selectedWindows(userIds)},
  minifig_additions AS (
    SELECT i."userId", i."minifigId", SUM(i.quantity) AS quantity,
      MAX(COALESCE(i."addedAt", i."createdAt")) AS added_at
    FROM user_windows w
    JOIN brickd."brickd_UserCollectionMinifigItem" i ON i."userId" = w.id
    JOIN brickd."brickd_UserCollection" c ON c.id = i."collectionId"
    WHERE c."collectionType" = 'MINIFIG' AND c."isTestingCollection" = 0 AND c."isWishList" = 0
      AND i.quantity > 0
      AND COALESCE(i."addedAt", i."createdAt") >= w.starts
      AND COALESCE(i."addedAt", i."createdAt") < w.ends
    GROUP BY i."userId", i."minifigId"
  ),
  ranked_minifigs AS (
    SELECT a."userId", a.quantity, m.uuid, m."figureNumber", m.name,
      CASE WHEN m."isEmptyImage" = 0 THEN m."figureImageUrl" END AS "figureImageUrl",
      ROW_NUMBER() OVER (
        PARTITION BY a."userId" ORDER BY a.added_at DESC, a."minifigId"
      ) AS rank
    FROM minifig_additions a
    JOIN brickd."brickd_Minifig" m ON m.id = a."minifigId"
  )
  SELECT "userId" AS id, SUM(quantity)::bigint AS "totalAdded", COUNT(*) AS "uniqueAdded",
    COUNT(*) FILTER (WHERE (
      SELECT COUNT(DISTINCT s."setNumber")
      FROM brickd."brickd_SetMinifigs" s
      WHERE s."figureNumber" = m."figureNumber"
    ) = 1) AS "exclusiveAdded",
    jsonb_agg(jsonb_build_object(
      'uuid', uuid,
      'figureNumber', "figureNumber",
      'name', name,
      'quantityAdded', quantity,
      'figureImageUrl', "figureImageUrl"
    ) ORDER BY rank) FILTER (WHERE rank <= 6) AS "recentMinifigures"
  FROM ranked_minifigs m
  GROUP BY "userId"
`;

export const badgeStories2026 = (userIds: number[]) => Prisma.sql`
  WITH ${selectedWindows(userIds)},
  earned_badges AS (
    SELECT DISTINCT ON (a."userId", a."levelId")
      a."userId", a."levelId", a.id, a."createdAt"
    FROM user_windows w
    JOIN brickd."brickd_UserBuildChallengeLevels" a ON a."userId" = w.id
    WHERE a."createdAt" >= w.starts AND a."createdAt" < w.ends
    ORDER BY a."userId", a."levelId", a."createdAt" DESC, a.id DESC
  ),
  ranked_badges AS (
    SELECT a."userId", l."challengeId", l.uuid, l.name,
      c.name AS "challengeName", l."imageUrl" AS "levelImageUrl",
      c."imageUrl" AS "challengeImageUrl",
      ROW_NUMBER() OVER (
        PARTITION BY a."userId" ORDER BY a."createdAt" DESC, a.id DESC
      ) AS rank
    FROM earned_badges a
    JOIN brickd."brickd_BuildChallengeLevels" l ON l.id = a."levelId"
    JOIN brickd."brickd_BuildChallenge" c ON c.id = l."challengeId"
  )
  SELECT "userId" AS id, COUNT(*) AS count,
    COUNT(DISTINCT "challengeId") AS "challengeCount",
    jsonb_agg(jsonb_build_object(
      'uuid', uuid,
      'name', name,
      'challengeName', "challengeName",
      'levelImageUrl', "levelImageUrl",
      'challengeImageUrl', "challengeImageUrl"
    ) ORDER BY rank) FILTER (WHERE rank <= 6) AS "recentBadges"
  FROM ranked_badges
  GROUP BY "userId"
`;
