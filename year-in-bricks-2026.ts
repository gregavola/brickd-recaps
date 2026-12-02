import {
  CollectionItemMediaType,
  Prisma,
  UserActivityType,
} from "@prisma/client";
import { Redis } from "@upstash/redis";
import { randomUUID } from "node:crypto";
import { setTimeout } from "node:timers/promises";
import prisma from "./db";
import {
  badgeStories2026,
  buildStories2026,
  collectionChanges2026,
  community2026,
  communityBuildTime2026,
  communitySetAdditions2026,
  mediaStories2026,
  minifigStories2026,
  socialStories2026,
  themeStories2026,
  yib2026End,
  yib2026Start,
  yib2026Year,
} from "./year-in-bricks-2026-sql";

const ugcCdn = "https://d3g3b82j64lfzs.cloudfront.net";
const setCdn = "https://d1vkkzx0dvroko.cloudfront.net";

const setSelect = {
  uuid: true,
  setNumber: true,
  name: true,
  slug: true,
  setImageUrl: true,
  customSetImageUrl: true,
  year: true,
  numberOfParts: true,
  theme: { select: { id: true, name: true } },
} satisfies Prisma.brickd_SetSelect;

const minifigSelect = {
  uuid: true,
  figureNumber: true,
  name: true,
  shortName: true,
  slug: true,
  figureImageUrl: true,
  isCustom: true,
  vendor: { select: { uuid: true, name: true } },
} satisfies Prisma.brickd_MinifigSelect;

const mediaSelect = {
  mediaUrl: true,
  mediaAltKey: true,
  mediaThumbnailKey: true,
  mediaType: true,
} satisfies Prisma.brickd_UserCollectionItemMediaSelect;

const publicMedia = { isPrivate: 0, isActive: 1 };

const discussionSelect = {
  id: true,
  uuid: true,
  slug: true,
  discussionType: true,
  title: true,
  shortTag: true,
  message: true,
  imageUri: true,
  mediaAltKey: true,
  category: { select: { uuid: true, name: true } },
  set: { select: setSelect },
  discussionSets: {
    select: { set: { select: setSelect } },
    orderBy: { setId: "asc" },
  },
  discussionMedia: {
    select: mediaSelect,
    orderBy: [{ position: "asc" }, { id: "asc" }],
    take: 1,
  },
} satisfies Prisma.brickd_DiscussionSelect;

const activitySelect = {
  id: true,
  uuid: true,
  activityType: true,
  buildStatus: true,
  comment: true,
  collectionItem: { select: { set: { select: setSelect } } },
  collectionMinifig: { select: { minifig: { select: minifigSelect } } },
  currentMedia: {
    select: {
      ...mediaSelect,
      collectionItem: { select: { set: { select: setSelect } } },
    },
  },
  currentBuildNote: {
    select: {
      notes: true,
      collectionItem: { select: { set: { select: setSelect } } },
      media: {
        where: publicMedia,
        select: mediaSelect,
        orderBy: [{ position: "asc" }, { id: "asc" }],
        take: 1,
      },
    },
  },
  parentMedia: {
    select: {
      collectionItem: { select: { set: { select: setSelect } } },
      medias: {
        where: { media: publicMedia },
        select: { media: { select: mediaSelect } },
        orderBy: { id: "asc" },
        take: 1,
      },
    },
  },
  collectionMedia: {
    select: {
      mediaUrl: true,
      mediaAltKey: true,
      mediaType: true,
      collection: { select: { name: true } },
    },
  },
  groupItem: {
    select: {
      groupItems: {
        select: {
          collectionItem: { select: { set: { select: setSelect } } },
          collectionMinifig: { select: { minifig: { select: minifigSelect } } },
        },
        orderBy: { id: "asc" },
      },
    },
  },
  setUpdates: {
    select: {
      set: { select: setSelect },
      comment: true,
      setUpdateMedias: {
        select: mediaSelect,
        orderBy: [{ position: "asc" }, { id: "asc" }],
        take: 1,
      },
    },
  },
  discussionRepost: {
    select: { comment: true, discussion: { select: discussionSelect } },
  },
  contestEntry: {
    select: {
      title: true,
      set: { select: setSelect },
      media: {
        select: { mediaUrl: true, mediaAltKey: true, mediaType: true },
        orderBy: [{ position: "asc" }, { id: "asc" }],
        take: 1,
      },
    },
  },
  buildEventPost: {
    select: {
      message: true,
      media: {
        where: { isActive: 1 },
        select: mediaSelect,
        orderBy: { id: "asc" },
        take: 1,
      },
    },
  },
} satisfies Prisma.brickd_UserActivitySelect;

type CatalogSet = Prisma.brickd_SetGetPayload<{ select: typeof setSelect }>;
type SetArtwork = Pick<CatalogSet, "uuid" | "setNumber" | "name"> & {
  setImageUrl: string | null;
  customSetImageUrl: string | null;
};
type Minifig = Prisma.brickd_MinifigGetPayload<{
  select: typeof minifigSelect;
}>;
type Activity = Prisma.brickd_UserActivityGetPayload<{
  select: typeof activitySelect;
}>;
type Discussion = Prisma.brickd_DiscussionGetPayload<{
  select: typeof discussionSelect;
}>;
type Media = {
  mediaUrl: string;
  mediaAltKey: string | null;
  mediaThumbnailKey?: string | null;
  mediaType: CollectionItemMediaType;
};

type Location = {
  name: string;
  city: string | null;
  latitude: number | null;
  longitude: number | null;
  count: number;
};
type Theme = { name: string; count: number };
type ReleaseEdition = { setId: number; year: number };
type ReleaseYear = {
  year: number;
  built: number;
  addedOnly: number;
  exampleSetId: number;
};
type BuildStory = {
  id: number;
  uuid: string;
  userName: string;
  avatar: string;
  zone: string;
  itemCount: number;
  setsBuilt: bigint;
  piecesBuilt: bigint;
  builtSets: SetArtwork[];
  seconds: bigint | null;
  rankedSeconds: bigint | null;
  builds: bigint | null;
  builtEditions: ReleaseEdition[];
};
type CollectionChanges = {
  id: number;
  addedToList: bigint;
  setsAdded: bigint;
  setsAcquired: bigint;
  wishlistAddedSets: (SetArtwork & { isPending: boolean })[];
  locations: Location[];
  addedEditions: ReleaseEdition[];
};
type ThemeStory = { id: number; themes: Theme[] };
type SocialStory = {
  id: number;
  likes: bigint;
  comments: bigint;
  activityId: number | null;
  discussionId: number | null;
  views: bigint | null;
};
type MediaRanking = { userId: number; mediaId: number; views: bigint };
type MinifigStory = {
  id: number;
  totalAdded: bigint;
  uniqueAdded: bigint;
  exclusiveAdded: bigint;
  recentMinifigures: {
    uuid: string;
    figureNumber: string;
    name: string;
    quantityAdded: number;
    figureImageUrl: string | null;
  }[];
};
type BadgeStory = {
  id: number;
  count: bigint;
  challengeCount: bigint;
  recentBadges: {
    uuid: string;
    name: string;
    challengeName: string;
    levelImageUrl: string;
    challengeImageUrl: string | null;
  }[];
};
type CommunityRank = {
  rank: number;
  tiedBuilders: number;
  totalBuilders: number;
};
type CommunityRankRow = {
  rank: bigint;
  tiedBuilders: bigint;
  totalBuilders: bigint;
  builderIds: number[];
};
type CommunityRow = CommunityRankRow & { pieces: bigint; totalPieces: bigint };
type CommunityBuildTimeRow = CommunityRankRow & { seconds: bigint };
type CommunityRanking = {
  totalBuilders: number;
  ranks: Record<string, [rank: number, tiedBuilders: number]>;
  valuesByUser: Record<number, number>;
};
type CommunityStats2026 = {
  totalPieces: number;
  totalSetsAdded: number;
  pieces: CommunityRanking;
  buildTime: CommunityRanking;
};

const count = (value: number | bigint) => {
  const result = Number(value);
  if (!Number.isSafeInteger(result) || result < 0) {
    throw new Error(`Invalid 2026 Year in Bricks count: ${value}`);
  }
  return result;
};

export type QueryProgress = (
  | { status: "started" | "cache-hit"; label: string }
  | { status: "finished" | "failed"; label: string; durationMs: number }
) & { userId?: number };

type QueryReporter = (progress: QueryProgress) => void;

const trackQuery = async <T>(
  label: string,
  query: () => PromiseLike<T>,
  onQueryProgress?: QueryReporter,
): Promise<T> => {
  if (!onQueryProgress) return query();
  const startedAt = performance.now();
  onQueryProgress({ status: "started", label });
  try {
    const result = await query();
    onQueryProgress({
      status: "finished",
      label,
      durationMs: performance.now() - startedAt,
    });
    return result;
  } catch (error) {
    onQueryProgress({
      status: "failed",
      label,
      durationMs: performance.now() - startedAt,
    });
    throw error;
  }
};

const rankCommunityTotals = <Row extends CommunityRankRow>(
  rows: Row[],
  getTotal: (row: Row) => bigint,
): CommunityRanking => {
  const valuesByUser: CommunityRanking["valuesByUser"] = {};
  const ranks: CommunityRanking["ranks"] = {};
  for (const row of rows) {
    const total = count(getTotal(row));
    ranks[total] = [count(row.rank), count(row.tiedBuilders)];
    for (const userId of row.builderIds) valuesByUser[userId] = total;
  }
  return {
    totalBuilders: count(rows[0]?.totalBuilders ?? 0),
    ranks,
    valuesByUser,
  };
};

const communityRankFor = (
  ranking: CommunityRanking,
  userId: number,
  total: number,
): CommunityRank | undefined => {
  // A preview may be generated after the cached community snapshot.
  if (ranking.valuesByUser[userId] !== total) return undefined;
  const placement = ranking.ranks[total];
  if (!placement) return undefined;
  const [rank, tiedBuilders] = placement;
  return { rank, tiedBuilders, totalBuilders: ranking.totalBuilders };
};

const queryCommunityStats = async (
  onQueryProgress?: QueryReporter,
): Promise<CommunityStats2026> => {
  const [rows, additions, buildTimeRows] = await Promise.all([
    trackQuery(
      "Community totals and placement",
      () => prisma.$queryRaw<CommunityRow[]>(community2026),
      onQueryProgress,
    ),
    trackQuery(
      "Community sets added",
      () =>
        prisma.$queryRaw<{ totalSetsAdded: bigint }[]>(
          communitySetAdditions2026,
        ),
      onQueryProgress,
    ),
    trackQuery(
      "Community build duration placement",
      () => prisma.$queryRaw<CommunityBuildTimeRow[]>(communityBuildTime2026),
      onQueryProgress,
    ),
  ]);
  return {
    totalPieces: count(rows[0]?.totalPieces ?? 0),
    totalSetsAdded: count(additions[0]?.totalSetsAdded ?? 0),
    pieces: rankCommunityTotals(rows, (row) => row.pieces),
    buildTime: rankCommunityTotals(buildTimeRows, (row) => row.seconds),
  };
};

const communityKey = "global-yib-stats:2026:v3";
const communityLock = `${communityKey}:lock`;

const loadCommunityStats = async (
  refresh: boolean,
  onQueryProgress?: QueryReporter,
) => {
  const url = process.env.UPSTASH_REDIS_REST_URL;
  const token = process.env.UPSTASH_REDIS_REST_TOKEN;
  if (!url || !token)
    throw new Error(
      "2026 community placement requires Upstash Redis credentials",
    );
  const redis = new Redis({ url, token });
  const lockToken = randomUUID();
  const deadline = Date.now() + 60_000;

  const reportCacheHit = (stats: CommunityStats2026) => {
    onQueryProgress?.({ status: "cache-hit", label: "Community placement" });
    return stats;
  };

  // Only one process queries PostgreSQL on a cache miss. An explicit refresh
  // keeps the previous snapshot available to readers until the new one is ready.
  while (Date.now() < deadline) {
    const cached = refresh
      ? null
      : await redis.get<CommunityStats2026>(communityKey);
    if (cached) return reportCacheHit(cached);
    if (await redis.set(communityLock, lockToken, { nx: true, ex: 600 })) {
      try {
        const existing = refresh
          ? null
          : await redis.get<CommunityStats2026>(communityKey);
        if (existing) return reportCacheHit(existing);
        const stats = await queryCommunityStats(onQueryProgress);
        const stored = await redis.eval(
          "if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end " +
            "redis.call('SET', KEYS[2], ARGV[2]); return 1",
          [communityLock, communityKey],
          [lockToken, JSON.stringify(stats)],
        );
        if (stored !== 1)
          throw new Error("The 2026 community calculation lost its Redis lock");
        return stats;
      } finally {
        await redis
          .eval(
            "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end",
            [communityLock],
            [lockToken],
          )
          .catch((error) =>
            console.warn(
              "Could not release the 2026 community Redis lock",
              error,
            ),
          );
      }
    }
    if (refresh)
      throw new Error("The 2026 community calculation is already running");
    await setTimeout(1000);
  }
  throw new Error("Timed out waiting for the 2026 community calculation");
};

export const get2026CommunityStats = ({
  refresh = false,
  onQueryProgress,
}: { refresh?: boolean; onQueryProgress?: QueryReporter } = {}) =>
  trackQuery(
    "Community placement cache (Redis)",
    () => loadCommunityStats(refresh, onQueryProgress),
    onQueryProgress,
  );

const label = (text: string | null | undefined, max = 200) =>
  text
    ?.trim()
    .slice(0, max)
    .replace(/[\uD800-\uDBFF]$/, "")
    .trimEnd() || undefined;

const plainText = (text: string | null | undefined, max = 200) =>
  label(
    text
      ?.replace(/!?(?:\[([^\]]*)\])\([^)]+\)/g, "$1")
      .replace(/<[^>]*>/g, " ")
      .replace(/&(?:amp|lt|gt|quot|apos|nbsp|#39);/g, (entity) => {
        const entities = {
          "&amp;": "&",
          "&lt;": "<",
          "&gt;": ">",
          "&quot;": '"',
          "&apos;": "'",
          "&#39;": "'",
          "&nbsp;": " ",
        };
        return entities[entity] ?? entity;
      })
      .replace(/^[#>]+\s*/gm, "")
      .replace(/(\*{1,3}|_{1,3}|`)(.*?)\1/g, "$2")
      .replace(/\s+/g, " "),
    max,
  );

const webUrl = (value: string | null | undefined) => {
  const url = value?.trim();
  if (!url || url.length > 2048 || url.includes("\\")) return undefined;
  if (url.startsWith("/") && !url.startsWith("//")) return url;
  if (!/^https?:\/\//i.test(url)) return undefined;
  try {
    const normalized = new URL(url).href;
    return normalized.length <= 2048 ? normalized : undefined;
  } catch {
    return undefined;
  }
};

const catalogArtwork = (set: SetArtwork) => {
  const customImage = webUrl(set.customSetImageUrl);
  const customImageUrl =
    customImage?.startsWith(`${setCdn}/`) &&
    /\/main-[0-9a-f-]{36}\.jpg$/i.test(customImage)
      ? customImage
      : `${setCdn}/${encodeURIComponent(set.setNumber)}/main.jpg`;
  return {
    uuid: set.uuid,
    setNumber: set.setNumber,
    name: label(set.name) ?? set.setNumber,
    setImageUrl: customImage ? customImageUrl : webUrl(set.setImageUrl),
  };
};

const setCardsWithArtwork = (sets: SetArtwork[]) =>
  sets.map(catalogArtwork).filter(({ setImageUrl }) => setImageUrl);

const catalogSet = (set: CatalogSet | null | undefined) => {
  if (!set) return undefined;
  return {
    ...catalogArtwork(set),
    slug: label(set.slug),
    year: label(set.year),
    numberOfParts: count(Math.max(0, set.numberOfParts)),
    theme: {
      id: count(set.theme.id),
      name: label(set.theme.name) ?? "Unknown theme",
    },
  };
};

const reference = (value: { uuid: string; name: string } | null) => {
  const name = label(value?.name);
  return name ? { uuid: value.uuid, name } : undefined;
};

const catalogMinifig = (minifig: Minifig | null | undefined) =>
  minifig
    ? {
        uuid: minifig.uuid,
        figureNumber: minifig.figureNumber,
        name: label(minifig.name) ?? minifig.figureNumber,
        shortName: label(minifig.shortName),
        slug: label(minifig.slug),
        figureImageUrl: webUrl(minifig.figureImageUrl),
        isCustom: minifig.isCustom === 1 ? (1 as const) : (0 as const),
        vendor: reference(minifig.vendor),
      }
    : undefined;

const cdnAsset = (key: string | null | undefined) =>
  key ? webUrl(`${ugcCdn}/${key}`) : undefined;
const asset = (media: Media) =>
  cdnAsset(media.mediaAltKey) ?? webUrl(media.mediaUrl);

const poster = (media: Media | null | undefined) => {
  if (!media) return undefined;
  if (media.mediaType === "IMAGE") return asset(media);
  const cloudinaryId = /\/brickd-ugc\/([^?]+?)(?:\.[a-z0-9]+)?(?:\?|$)/i.exec(
    media.mediaUrl,
  )?.[1];
  return (
    cdnAsset(media.mediaThumbnailKey) ??
    (cloudinaryId &&
    media.mediaUrl.startsWith("https://res.cloudinary.com/dyqnzewes/")
      ? webUrl(
          `https://res.cloudinary.com/dyqnzewes/video/upload/f_auto,q_auto/v1/brickd-ugc/${cloudinaryId}.jpg`,
        )
      : undefined)
  );
};

const discussionImage = (discussion: Discussion) =>
  poster(discussion.discussionMedia[0]) ??
  cdnAsset(discussion.mediaAltKey) ??
  webUrl(discussion.imageUri);

const discussionPost = (data: Discussion, views: number) => {
  const excerpt = plainText(data.message, 280);
  const imageUri = discussionImage(data);
  const title = plainText(data.title);
  const slug = label(data.slug) ?? label(data.shortTag) ?? data.uuid;
  return {
    uuid: data.uuid,
    title: title ?? label(excerpt) ?? "Discussion post",
    views,
    url: `/discussion/${encodeURIComponent(slug)}/${encodeURIComponent(data.uuid)}`,
    imageUrl: imageUri,
    set: catalogSet(data.set),
    type: "Discussion post",
    activityType: UserActivityType.DISCUSSION,
    discussion: {
      uuid: data.uuid,
      slug,
      discussionType: data.discussionType,
      title,
      shortTag: label(data.shortTag),
      excerpt,
      imageUri,
      category: reference(data.category),
      sets: [
        ...new Map(
          data.discussionSets.map(({ set }) => [set.uuid, catalogSet(set)]),
        ).values(),
      ],
    },
  };
};

const activityLabels: Record<UserActivityType, string> = {
  ITEMGROUP: "Collection update",
  ADDLIST: "Set added",
  ADDMINIFIG: "Minifigure added",
  ADDMEDIA: "Media post",
  ADDITEMNOTE: "Build note",
  EVENTATTEND: "Event attendance",
  EVENTPOST: "Event post",
  SETUPDATE: "Set update",
  POST: "Post",
  CONTESTENTRY: "Contest entry",
  EVENT: "Event",
  BUILT: "Completed build",
  NOTBUILT: "Set added",
  COLLECTIONMEDIA: "Collection media",
  DISCUSSION: "Discussion post",
  DISCUSSIONREPOST: "Discussion repost",
  BRACKET: "Bracket post",
};

const activityPost = (data: Activity, views: number) => {
  const group = data.groupItem?.groupItems ?? [];
  const repost = data.discussionRepost?.discussion;
  const set = catalogSet(
    data.collectionItem?.set ??
      data.currentBuildNote?.collectionItem.set ??
      data.currentMedia?.collectionItem.set ??
      data.parentMedia?.collectionItem.set ??
      data.setUpdates?.set ??
      data.contestEntry?.set ??
      repost?.set ??
      group.find((item) => item.collectionItem)?.collectionItem.set,
  );
  const minifig = catalogMinifig(
    data.collectionMinifig?.minifig ??
      group.find((item) => item.collectionMinifig)?.collectionMinifig.minifig,
  );
  const type =
    data.activityType === "ADDLIST" && data.buildStatus === "BUILT"
      ? activityLabels.BUILT
      : activityLabels[data.activityType];
  const name =
    set?.name ?? minifig?.name ?? data.collectionMedia?.collection.name;
  const caption =
    plainText(data.comment) ??
    plainText(data.currentBuildNote?.notes) ??
    plainText(data.setUpdates?.comment) ??
    plainText(data.contestEntry?.title) ??
    plainText(data.buildEventPost?.message) ??
    plainText(data.discussionRepost?.comment) ??
    plainText(repost?.title);
  const media =
    data.currentMedia ??
    data.currentBuildNote?.media[0] ??
    data.parentMedia?.medias[0]?.media ??
    data.collectionMedia ??
    data.setUpdates?.setUpdateMedias[0] ??
    data.contestEntry?.media[0] ??
    data.buildEventPost?.media[0];
  return {
    uuid: data.uuid,
    title: caption ?? label(name) ?? type,
    views,
    url: `/activity/${encodeURIComponent(data.uuid)}`,
    imageUrl:
      poster(media) ??
      (repost ? discussionImage(repost) : undefined) ??
      set?.setImageUrl ??
      minifig?.figureImageUrl,
    set,
    minifig,
    type,
    activityType: data.activityType,
  };
};

const mediaDetails = {
  id: true,
  uuid: true,
  ...mediaSelect,
  collectionItem: { select: { shortTag: true, set: { select: setSelect } } },
  itemNote: { select: { notes: true } },
  userActivity: {
    where: { isGroupItem: 0, user: { isPrivate: 0 } },
    select: { uuid: true, comment: true },
    orderBy: { id: "asc" },
    take: 1,
  },
} satisfies Prisma.brickd_UserCollectionItemMediaSelect;

type MediaDetails = Prisma.brickd_UserCollectionItemMediaGetPayload<{
  select: typeof mediaDetails;
}>;
const mediaPost = (media: MediaDetails, views: number) => {
  const activity = media.userActivity[0];
  const set = catalogSet(media.collectionItem.set);
  return {
    uuid: media.uuid,
    title:
      plainText(activity?.comment) ??
      plainText(media.itemNote?.notes) ??
      set?.name ??
      (media.mediaType === "IMAGE" ? "Photo" : "Video"),
    views,
    url: activity
      ? `/activity/${encodeURIComponent(activity.uuid)}`
      : media.collectionItem.shortTag
        ? `/i/${encodeURIComponent(media.collectionItem.shortTag)}`
        : undefined,
    imageUrl: poster(media),
    mediaType: media.mediaType,
    mediaUrl: asset(media),
    set,
  };
};

const indexById = <T extends { id: number }>(rows: T[]) =>
  new Map(rows.map((row) => [row.id, row]));
const present = <T>(value: T | null | undefined): value is T => value != null;

const releaseYearsFor = (
  builtEditions: ReleaseEdition[],
  addedEditions: ReleaseEdition[],
) => {
  const builtIds = new Set(builtEditions.map(({ setId }) => setId));
  // SQL orders editions by set ID. Process built sets first so the example
  // for each year is the lowest-ID built set if there is one.
  const editions = [
    ...builtEditions.map((edition) => ({ ...edition, built: true })),
    ...addedEditions
      .filter(({ setId }) => !builtIds.has(setId))
      .map((edition) => ({ ...edition, built: false })),
  ];
  const years = new Map<number, ReleaseYear>();
  for (const { setId, year, built } of editions) {
    const totals = years.get(year) ?? {
      year,
      built: 0,
      addedOnly: 0,
      exampleSetId: setId,
    };
    if (built) totals.built++;
    else totals.addedOnly++;
    years.set(year, totals);
  }
  return [...years.values()].sort((a, b) => a.year - b.year);
};

const getSocialStories = async (
  userIds: number[],
  onQueryProgress?: QueryReporter,
) => {
  const rows: SocialStory[] = [];
  // Keep each view query within the statement timeout independently of the SQS page size.
  for (const userId of userIds) {
    const result = await trackQuery(
      `Engagement and most-viewed activity (user ${userId})`,
      () => prisma.$queryRaw<SocialStory[]>(socialStories2026([userId])),
      onQueryProgress &&
        ((progress) => onQueryProgress({ ...progress, userId })),
    );
    rows.push(...result);
  }
  return rows;
};

export const generateYearInBricks2026 = async (
  userIds: number[],
  onQueryProgress?: QueryReporter,
  communityStats?: Promise<CommunityStats2026>,
) => {
  if (userIds.length === 0) return [];
  const [
    buildRows,
    changeRows,
    themeRows,
    socialRows,
    mediaRows,
    minifigRows,
    badgeRows,
    community,
  ] = await Promise.all([
    trackQuery(
      "Build stats",
      () => prisma.$queryRaw<BuildStory[]>(buildStories2026(userIds)),
      onQueryProgress,
    ),
    trackQuery(
      "Collection changes and locations",
      () =>
        prisma.$queryRaw<CollectionChanges[]>(collectionChanges2026(userIds)),
      onQueryProgress,
    ),
    trackQuery(
      "Top themes",
      () => prisma.$queryRaw<ThemeStory[]>(themeStories2026(userIds)),
      onQueryProgress,
    ),
    getSocialStories(userIds, onQueryProgress),
    trackQuery(
      "Media rankings",
      () => prisma.$queryRaw<MediaRanking[]>(mediaStories2026(userIds)),
      onQueryProgress,
    ),
    trackQuery(
      "Minifigures added",
      () => prisma.$queryRaw<MinifigStory[]>(minifigStories2026(userIds)),
      onQueryProgress,
    ),
    trackQuery(
      "Badges earned",
      () => prisma.$queryRaw<BadgeStory[]>(badgeStories2026(userIds)),
      onQueryProgress,
    ),
    communityStats ?? get2026CommunityStats({ onQueryProgress }),
  ]);
  const changesById = indexById(changeRows);
  const themesById = indexById(themeRows);
  const collectionRows = buildRows.map((row) => {
    const changes = changesById.get(row.id);
    return {
      ...row,
      changes,
      releaseYears: releaseYearsFor(
        row.builtEditions,
        changes?.addedEditions ?? [],
      ),
    };
  });
  const setIds = [
    ...new Set(
      collectionRows.flatMap((row) =>
        row.releaseYears.map((year) => year.exampleSetId),
      ),
    ),
  ];
  const activityIds = socialRows.map((row) => row.activityId).filter(present);
  const discussionIds = socialRows
    .map((row) => row.discussionId)
    .filter(present);
  const mediaIds = mediaRows.map((row) => row.mediaId);
  const [sets, activities, discussions, media] = await Promise.all([
    setIds.length
      ? trackQuery(
          "LEGO Age set details",
          () =>
            prisma.brickd_Set.findMany({
              where: { id: { in: setIds } },
              select: { ...setSelect, id: true },
            }),
          onQueryProgress,
        )
      : [],
    activityIds.length
      ? trackQuery(
          "Most-viewed activity details",
          () =>
            prisma.brickd_UserActivity.findMany({
              where: { id: { in: activityIds } },
              select: activitySelect,
            }),
          onQueryProgress,
        )
      : [],
    discussionIds.length
      ? trackQuery(
          "Most-viewed discussion details",
          () =>
            prisma.brickd_Discussion.findMany({
              where: { id: { in: discussionIds } },
              select: discussionSelect,
            }),
          onQueryProgress,
        )
      : [],
    mediaIds.length
      ? trackQuery(
          "Top media details",
          () =>
            prisma.brickd_UserCollectionItemMedia.findMany({
              where: { id: { in: mediaIds }, ...publicMedia },
              select: mediaDetails,
            }),
          onQueryProgress,
        )
      : [],
  ]);
  const setsById = indexById(sets);
  const activitiesById = indexById(activities);
  const discussionsById = indexById(discussions);
  const mediaById = indexById(media);
  const socialById = indexById(socialRows);
  const minifigsById = indexById(minifigRows);
  const badgesById = indexById(badgeRows);
  const mediaByUser = new Map<number, ReturnType<typeof mediaPost>[]>();
  for (const row of mediaRows) {
    const item = mediaById.get(row.mediaId);
    if (!item) continue;
    const posts = mediaByUser.get(row.userId) ?? [];
    posts.push(mediaPost(item, count(row.views)));
    mediaByUser.set(row.userId, posts);
  }

  return collectionRows.map((row) => {
    const social = socialById.get(row.id);
    const minifigures = minifigsById.get(row.id);
    const badges = badgesById.get(row.id);
    const discussion = discussionsById.get(social?.discussionId);
    const activity = activitiesById.get(social?.activityId);
    const views = count(social?.views ?? 0);
    const userName = label(row.userName.trim().replace(/^@+/, ""));
    if (!userName)
      throw new Error(`User ${row.id} has no username for Year in Bricks`);

    const piecesBuilt = count(row.piecesBuilt);
    const piecesBuiltRank = communityRankFor(
      community.pieces,
      row.id,
      piecesBuilt,
    );
    const buildSeconds = count(row.seconds ?? 0);
    const rankedBuildSeconds = count(row.rankedSeconds ?? 0);
    const buildTimeRank = communityRankFor(
      community.buildTime,
      row.id,
      rankedBuildSeconds,
    );
    const buildTimePlacement = buildTimeRank
      ? {
          ...buildTimeRank,
          rankedSeconds: rankedBuildSeconds,
          topPercent: Math.ceil(
            ((buildTimeRank.rank - 1 + buildTimeRank.tiedBuilders) * 100) /
              buildTimeRank.totalBuilders,
          ),
        }
      : undefined;

    const releaseYears = row.releaseYears.map(
      ({ exampleSetId, year, built, addedOnly }) => ({
        year,
        built: count(built),
        addedOnly: count(addedOnly),
        exampleSet: catalogSet(setsById.get(exampleSetId)),
      }),
    );
    const builtReleaseYears = row.releaseYears.filter(({ built }) => built > 0);
    const oldestBuild = builtReleaseYears[0];
    const newestBuild = builtReleaseYears[builtReleaseYears.length - 1];
    const oldestSet = oldestBuild && setsById.get(oldestBuild.exampleSetId);
    const buildTimeline = oldestBuild
      ? {
          oldestReleaseYear: oldestBuild.year,
          newestReleaseYear: newestBuild.year,
          builtSetCount: count(
            builtReleaseYears.reduce((total, { built }) => total + built, 0),
          ),
          currentYearBuiltSetCount: count(
            builtReleaseYears.find(({ year }) => year === yib2026Year)?.built ??
              0,
          ),
          oldestSet: oldestSet ? catalogArtwork(oldestSet) : undefined,
        }
      : undefined;

    return {
      userId: row.id,
      userUuid: row.uuid,
      itemCount: row.itemCount,
      report: {
        schemaVersion: 1 as const,
        year: yib2026Year,
        window: {
          startDate: yib2026Start,
          endDateInclusive: yib2026End,
          timeZone: row.zone,
        },
        user: { userName, avatar: webUrl(row.avatar) },
        numbers: {
          addedToList: count(row.changes?.addedToList ?? 0),
          setsBuilt: count(row.setsBuilt),
          piecesBuilt,
          builtSets: setCardsWithArtwork(row.builtSets),
          global: {
            totalPieces: community.totalPieces,
            totalSetsAdded: community.totalSetsAdded,
            piecesBuiltRank,
          },
          buildTime:
            row.builds === null
              ? null
              : {
                  sum: buildSeconds,
                  total: count(row.builds),
                  placement: buildTimePlacement,
                },
        },
        engagement: social
          ? { likes: count(social.likes), comments: count(social.comments) }
          : null,
        mostViewedActivity: discussion
          ? discussionPost(discussion, views)
          : activity
            ? activityPost(activity, views)
            : null,
        wishlist: {
          setsAdded: count(row.changes?.setsAdded ?? 0),
          setsAcquired: count(row.changes?.setsAcquired ?? 0),
          addedSets: (row.changes?.wishlistAddedSets ?? [])
            .map((set) => ({
              ...catalogArtwork(set),
              isPending: set.isPending,
            }))
            .filter(({ setImageUrl }) => setImageUrl),
        },
        places: {
          locations: (row.changes?.locations ?? []).map((location) => ({
            ...location,
            name: label(location.name) ?? "Unknown location",
            city: label(location.city),
            count: count(location.count),
          })),
        },
        themes: {
          topThemes: (themesById.get(row.id)?.themes ?? []).map((theme) => ({
            name: label(theme.name) ?? "Unknown theme",
            count: count(theme.count),
          })),
        },
        media: { topPosts: mediaByUser.get(row.id) ?? [] },
        minifigures: {
          totalAdded: count(minifigures?.totalAdded ?? 0),
          uniqueAdded: count(minifigures?.uniqueAdded ?? 0),
          exclusiveAdded: count(minifigures?.exclusiveAdded ?? 0),
          recentMinifigures: (minifigures?.recentMinifigures ?? []).map(
            (minifig) => ({
              uuid: minifig.uuid,
              figureNumber: minifig.figureNumber,
              name: label(minifig.name) ?? minifig.figureNumber,
              quantityAdded: count(minifig.quantityAdded),
              figureImageUrl: webUrl(minifig.figureImageUrl),
            }),
          ),
        },
        badges: {
          count: count(badges?.count ?? 0),
          challengeCount: count(badges?.challengeCount ?? 0),
          recentBadges: (badges?.recentBadges ?? []).map((badge) => ({
            uuid: badge.uuid,
            name: label(badge.name) ?? "Badge",
            challengeName: label(badge.challengeName) ?? "Challenge",
            imageUrl:
              webUrl(badge.levelImageUrl) ?? webUrl(badge.challengeImageUrl),
          })),
        },
        buildTimeline,
        legoAge: releaseYears.length ? { releaseYears } : undefined,
      },
    };
  });
};

export type GeneratedYearInBricks2026 = Awaited<
  ReturnType<typeof generateYearInBricks2026>
>[number];

export const generateSingleYearInBricks2026 = async (
  userId: number,
  onQueryProgress?: QueryReporter,
) => {
  const [report] = await generateYearInBricks2026([userId], onQueryProgress);
  if (!report) throw new Error(`User ${userId} was not found`);
  return report;
};
