import { Context, SQSBatchResponse, SQSRecord } from "aws-lambda";
import { DateTime } from "luxon";
import dayjs from "dayjs";
import utc from "dayjs/plugin/utc";
import timezone from "dayjs/plugin/timezone";
import {
  getAudienceCount,
  getAudienceCountForUserRecaps,
  getAudienceCountForYearInBricks,
  getAudienceForEmailForUserRecap,
  getAudienceForEmailForYib,
  getAudienceForEmailSingleUser,
  getAudienceForEmailSingleUserYIB,
  getAudienceForMonthlyRecapsWithOffset,
  getAudienceForMonthlyRecapTest,
  getGlobalBuiltStats,
  getTopUserActivity,
  getTotalPieceCountForUserWithRange,
  getUnqiueLocationCountForUser,
  getUserRecapStandardStats,
  getUserStreakThisMonth,
  getUserTopActivityTypesByDate,
  getUserTopLocations,
  getUserTopMediaTypesByDates,
  getUserTopThemeCount,
  getUserTopThemes,
  yibBigNumbersByUser,
  yibDiscussionEngagement,
  yibGetAudienceTest,
  yibGetAudienceWithOffset,
  yibGetSetsAndPieceCountByMonth,
  yibGetUserTopThemes,
  yibLongestStreak,
  yibMinifiguresByUser,
  yibOverallEngagement,
  yibTopUserHourDay,
  yibTotalDuration,
  yibTotalSetRetailValue,
  yibUserBadges,
  yibUserTopLocations,
  yibUserTotalMedia,
  yibWishListAdds,
} from "@prisma/client/sql";
import prisma from "./db";
import s3, { uploadUserRecaps } from "./s3";
import sqs, { USER_RECAP_BATCH_SIZE, USER_RECAP_QUEUE_URL } from "./sqs";
import { GetObjectCommand } from "@aws-sdk/client-s3";
import { LoopsClient, RateLimitExceededError } from "loops";
import { setTimeout as sleep } from "node:timers/promises";
import {
  CollectionItemMediaType,
  DiscussionPostType,
  Prisma,
} from "@prisma/client";
import { JsonArray } from "@prisma/client/runtime/library";
import { SendMessageCommand } from "@aws-sdk/client-sqs";
import { Redis, SetCommandOptions } from "@upstash/redis";
import {
  kickOffYearInBricks2026,
  processYearInBricks2026,
} from "./year-in-bricks-2026-job";
import { yib2026Year } from "./year-in-bricks-2026-sql";

// types

type MonthlyRecapAudienceUser = {
  id?: number;
  uuid: string;
  userId: number;
  userName: string | null;
  totalSets: number | bigint;
  totalMinifigs: number | bigint;
};

interface StreakData {
  rank: number | null;
  total: number;
  updatedAt?: Date | string | null;
  currentStreak: number;
  longestStreak: number;
  currentStreakDates: {
    start: Date | null;
    end: Date | null;
  };
  longestStreakDates: {
    start: Date | null;
    end: Date | null;
  };
}

export interface Set {
  uuid: string;
  name: string;
  year: string;
  setNumber: string;
  setImageUrl: string;
  customSetImageUrl: string | null;
  numberOfParts: number;
  theme: { id: number; name: string } | null;
}

export interface CollectionItem {
  set: Set;
  notes: string | null;
}

export interface MinifigInfo {
  uuid: string;
  figureNumber: string;
  figureImageUrl: string;
  slug: string | null;
  name: string;
  shortName: string | null;
  description: string | null;
}

export interface CollectionMinfigItem {
  uuid: string;
  createdAt: Date | string;
  addedAt: string | Date | null;
  shortTag: string | null;
  quantity: number;
  minifig: MinifigInfo;
}

export interface CollectionMedia {
  uuid: string;
  mediaType: CollectionItemMediaType;
  mediaUrl: string;
  mediaSource: "CLOUDINARY" | "S3";
  mediaAltKey: string | null;
  mediaThumbnailKey?: string | null;
  mediaKey: string | null;
  createdAt: string | Date;
}

export interface YIBActivity {
  uuid: string;
  shortTag: string | null;
  createdAt: Date | string;
  likes: number;
  views: number;
  comments: number;
  collectionItem: CollectionItem | null;
  collectionMinifig?: CollectionMinfigItem | null;
  currentMedia: CollectionMedia | null;
  parentMedia: CollectionMedia[] | null;
}

export interface DiscussionCategory {
  uuid: string;
  name: string;
  bgColor: string | null;
}

export interface YIBDiscussion {
  uuid: string;
  title: string;
  message: string | null;
  shortTag: string;
  category: DiscussionCategory | null;
  comments: number;
  views: number;
  discussionType: DiscussionPostType;
  link: string | null;
  imageUri: string | null;
  mediaAltKey: string | null;
  createdAt: Date | string;
  updatedAt: Date | string;
  likes: number;
  discussionMedia: string[];
}

interface YearInBricks {
  updatedAt: Date | string;
  uuid: string;
  user: {
    userName: string;
    avatar: string;
    uuid: string;
    isBuilder: number;
  };
  numbers?: {
    addedToList?: number;
    collectionsCreated?: number;
    setsBuilt: number;
    piecesBuilt: number;
    global: GlobalStats;
    byMonth: {
      date: string;
      setCount: number;
      pieceCount: number;
    }[];
    setValue?: {
      currency: string;
      countryCode: string;
      vendorSets: number;
      totalPrice: number;
    };
    byDayHour?: {
      topHour12: string;
      topHour24: string;
      topDayOfWeek: string;
      count: number;
    };
    buildTime?: {
      max: number;
      sum: number;
      avg: number;
      total: number;
    };
  };
  streak?: {
    longestStreak: number;
    startDate: Date | string;
    endDate: Date | string;
  };
  places?: {
    count: number;
    locations: {
      name: string;
      address: string | null;
      isOnline: number;
      url: string | null;
      count: number;
    }[];
  };
  themes?: {
    totalThemeCount: number;
    topTheme: {
      name: string;
      count: number;
      sets: {
        name: string;
        image: string;
      }[];
    };
    topThemes: {
      name: string;
      count: number;
      sets: {
        name: string;
        image: string;
      }[];
    }[];
  };
  minifigures?: {
    count: number;
    exclusiveCount: number;
    images: string[];
  };
  wishlist?: {
    setsInWishList: number;
    setsAcquired: number;
  };
  engagement?: {
    topPost: YIBActivity | null;
    likes: number;
    comments: number;
    views: number;
    followers: number;
  };
  discussions?: {
    count: number;
    topPost: YIBDiscussion | null;
    likes: number;
    comments: number;
    views: number;
  };
  media?: {
    count: number;
    views: number;
    topPosts: {
      url: string;
      count: number;
    }[];
  };
  badges?: {
    count: number;
    badgeImageUrls: string[];
    topLevels: {
      name: string;
      level: string;
      imageUrl: string;
    }[];
  };
  summary?: {
    setsBuilt: number;
    piecesBuilt: number;
    topThemes: {
      name: string;
      count: number;
    }[];
    topLevels: {
      name: string;
      level: string;
      imageUrl: string;
    }[];
  };
}

export interface GlobalStats {
  totalPieces: number;
  totalUsers: number;
  totalSets: number;
  totalDistinctSets: number;
}

const redis = new Redis({
  url: process.env.UPSTASH_REDIS_REST_URL || "",
  token: process.env.UPSTASH_REDIS_REST_TOKEN || "",
});

const upstash = {
  get: async (key: string) => {
    return await redis.get(key);
  },
  set: async (key: string, data: any, opts?: SetCommandOptions) => {
    return await redis.set(key, data, opts);
  },
  del: async (key: string) => {
    return await redis.del(key);
  },
  smismember: async (key: string, members: string[]) => {
    return await redis.smismember(key, members);
  },
};

const getCloudFrontSetImage = (
  setNumber: string,
  customImageUrl: string | null,
  imageUrl: string,
) => {
  if (!customImageUrl) {
    return imageUrl;
  }

  return `https://d1vkkzx0dvroko.cloudfront.net/${setNumber}/main.jpg`;
};

export const chunk = (arr: Array<any>, chunkSize: number) => {
  const chunks = [];
  for (let i = 0; i < arr.length; i += chunkSize) {
    const chunk = arr.slice(i, i + chunkSize);
    chunks.push(chunk);
  }

  return chunks;
};

const getYearInBricksReview = async ({
  userId,
  start,
  end,
  stats,
}: {
  userId: number;
  start: string;
  end: string;
  stats: GlobalStats;
}): Promise<YearInBricks> => {
  dayjs.extend(utc);
  dayjs.extend(timezone);

  const timeZone = await prisma.brickd_User.findFirst({
    select: {
      timeZone: true,
    },
    where: {
      id: userId,
    },
  });

  if (!timeZone) {
    throw new Error("User Not Found");
  }

  const userStartTime = DateTime.fromISO(start, { zone: "utc" }).setZone(
    timeZone.timeZone || "Etc/GMT",
    { keepLocalTime: true },
  );
  const userEndTime = DateTime.fromISO(end, { zone: "utc" }).setZone(
    timeZone.timeZone || "Etc/GMT",
    { keepLocalTime: true },
  );

  console.log(
    `User Local Start Time: ${userStartTime.toFormat(
      "yyyy-MM-dd HH:mm:ss ZZZZ",
    )}`,
  );
  console.log(
    `User Local End Time: ${userEndTime.toFormat("yyyy-MM-dd HH:mm:ss ZZZZ")}`,
  );

  const startDate = userStartTime.toJSDate();
  const endDate = userEndTime.toJSDate();

  console.log("Prisma Start Date (UTC):", startDate);
  console.log("Prisma End Date (UTC):", endDate);

  const user = await prisma.brickd_User.findFirst({
    select: {
      uuid: true,
      name: true,
      userName: true,
      avatar: true,
      isBuilder: true,
      createdAt: true,
    },
    where: {
      id: userId,
    },
  });

  if (!user) {
    throw new Error("Invalid User");
  }

  let yearinBricks: YearInBricks = {
    uuid: "",
    updatedAt: new Date(),
    user: {
      userName: user.userName,
      uuid: user.uuid,
      avatar: user.avatar,
      isBuilder: user.isBuilder,
    },
  };

  const globalStats = stats;

  // Numbers
  const bigNumbers = await prisma.$queryRawTyped(
    yibBigNumbersByUser(userId, startDate, endDate),
  );

  if (bigNumbers.length !== 0) {
    const item = bigNumbers[0];

    if (item.total_sets_added !== 0) {
      const bigNumbersByMonth = await prisma.$queryRawTyped(
        yibGetSetsAndPieceCountByMonth(userId, startDate, endDate),
      );

      const setValue = await prisma.$queryRawTyped(
        yibTotalSetRetailValue(userId, startDate, endDate),
      );

      const topDayHour = await prisma.$queryRawTyped(
        yibTopUserHourDay(userId, startDate, endDate),
      );

      const buildTime = await prisma.$queryRawTyped(
        yibTotalDuration(userId, startDate, endDate),
      );

      yearinBricks.numbers = {
        addedToList: Number(item.total_sets_added),

        byMonth: bigNumbersByMonth.map((subItem) => {
          return {
            date: subItem.month,
            setCount: Number(subItem.set_count),
            pieceCount: Number(subItem.parts_sum),
          };
        }),
        ...(item.total_collections_created !== 0 && {
          collectionsCreated: Number(item.total_collections_created),
        }),
        ...(item.total_sets_built !== 0 && {
          setsBuilt: Number(item.total_sets_built),
        }),
        piecesBuilt: Number(item.total_parts_built),
        global: globalStats,
        ...(setValue.length !== 0 && {
          setValue: {
            vendorSets: Number(setValue[0].vendorSets),
            currency: setValue[0].currency,
            countryCode: setValue[0].countryCode,
            totalPrice: Number(setValue[0].totalPrice),
          },
        }),
        ...(topDayHour.length !== 0 && {
          byDayHour: {
            topDayOfWeek: topDayHour[0].top_day_of_week,
            count: Number(topDayHour[0].hour_activity_count),
            topHour12: topDayHour[0].hour_range_12,
            topHour24: topDayHour[0].hour_range_24,
          },
        }),
        ...(buildTime.length !== 0 && {
          buildTime: {
            max: Number(buildTime[0].maxDuration),
            sum: Number(buildTime[0].totalDurationSum),
            avg: Number(buildTime[0].avgDuration),
            total: Number(buildTime[0].itemsWithDuration),
          },
        }),
      };
    }
  }

  // Streak
  const streak = await prisma.$queryRawTyped(
    yibLongestStreak(userId, startDate, endDate),
  );

  if (streak.length !== 0) {
    const item = streak[0];

    if (Number(item.longestStreak) >= 10) {
      yearinBricks.streak = {
        longestStreak: Number(item.longestStreak),
        startDate: item.longestStreakStart,
        endDate: item.longestStreakEnd,
      };
    }
  }

  // places
  const places = await prisma.$queryRawTyped(
    yibUserTopLocations(userId, startDate, endDate, 10),
  );

  if (places.length !== 0 && Number(places[0].total_unique_locations) >= 1) {
    yearinBricks.places = {
      count: Number(places[0].total_unique_locations),
      locations: (places[0].locations as Prisma.JsonArray).map((subItem) => {
        return {
          name: subItem["name"] as string,
          count: subItem["count"] as number,
          isOnline: subItem["isOnline"] as number,
          url: subItem["url"] ? (subItem["url"] as string) : null,
          address: subItem["fullAddress"]
            ? (subItem["fullAddress"] as string)
            : null,
        };
      }),
    };
  }
  // Themes
  const themes = await prisma.$queryRawTyped(
    yibGetUserTopThemes(userId, startDate, endDate, 10),
  );

  if (themes.length > 1) {
    yearinBricks.themes = {
      totalThemeCount: 0,
      topTheme: {
        name: themes[0].name,
        count: Number(themes[0].totalCount),
        sets: (themes[0].images as Prisma.JsonArray).map((image) => {
          return {
            image: getCloudFrontSetImage(
              image["setNumber"] as string,
              image["customImageUrl"],
              image["setImageUrl"],
            ),
            name: image["name"],
          };
        }),
      },
      topThemes: themes.map((subItem) => {
        return {
          name: subItem.name,
          count: Number(subItem.totalCount),
          sets: (subItem.images as Prisma.JsonArray).map((image) => {
            return {
              image: getCloudFrontSetImage(
                image["setNumber"] as string,
                image["customImageUrl"],
                image["setImageUrl"],
              ),
              name: image["name"],
            };
          }),
        };
      }),
    };
  }

  const minifigures = await prisma.$queryRawTyped(
    yibMinifiguresByUser(userId, startDate, endDate),
  );

  if (minifigures.length !== 0 && minifigures[0].unique_minifigs_added >= 1) {
    const medias = minifigures[0].image_urls as Prisma.JsonArray;

    yearinBricks.minifigures = {
      count: Number(minifigures[0].unique_minifigs_added),
      exclusiveCount: Number(minifigures[0].exclusive_minifigs_added),
      images: medias.map((subItem) => {
        return subItem as string;
      }),
    };
  }

  const wishlist = await prisma.$queryRawTyped(
    yibWishListAdds(userId, startDate, endDate),
  );

  if (wishlist.length !== 0 && wishlist[0].total_wishlist_added >= 1) {
    yearinBricks.wishlist = {
      setsAcquired: Number(wishlist[0].total_deleted_count),
      setsInWishList: Number(wishlist[0].total_wishlist_added),
    };
  }

  let yibActivity: YIBActivity | null = null;
  const engagement = await prisma.$queryRawTyped(
    yibOverallEngagement(userId, startDate, endDate),
  );

  if (engagement.length !== 0 && engagement[0].top_activity_id) {
    const data = await prisma.brickd_UserActivity.findFirst({
      select: {
        _count: {
          select: {
            likes: {
              where: {
                createdAt: {
                  gte: startDate,
                  lte: endDate,
                },
              },
            },
            activityViews: {
              where: {
                createdAt: {
                  gte: startDate,
                  lte: endDate,
                },
              },
            },
            comments: {
              where: {
                createdAt: {
                  gte: startDate,
                  lte: endDate,
                },
              },
            },
          },
        },
        uuid: true,
        shortTag: true,
        createdAt: true,
        currentMedia: {
          select: {
            uuid: true,
            mediaKey: true,
            mediaType: true,
            mediaUrl: true,
            mediaThumbnailKey: true,
            mediaSource: true,
            mediaAltKey: true,
            createdAt: true,
          },
        },
        currentBuildNote: {
          select: {
            uuid: true,
            status: true,
            createdAt: true,
            duration: true,
            bagNumber: true,
            notes: true,
            shortTag: true,
            media: {
              select: {
                uuid: true,
                mediaKey: true,
                mediaType: true,
                mediaThumbnailKey: true,
                mediaSource: true,
                mediaUrl: true,
                mediaAltKey: true,
                createdAt: true,
              },
              orderBy: [{ position: "asc" }, { createdAt: "desc" }],
              take: 10,
            },
          },
        },
        parentMedia: {
          select: {
            medias: {
              select: {
                media: {
                  select: {
                    uuid: true,
                    mediaKey: true,
                    mediaSource: true,
                    mediaType: true,
                    mediaThumbnailKey: true,
                    mediaUrl: true,
                    mediaAltKey: true,
                    createdAt: true,
                  },
                },
              },
            },
          },
        },
        collectionItem: {
          select: {
            notes: true,
            set: {
              select: {
                uuid: true,
                customSetImageUrl: true,
                name: true,
                setNumber: true,
                setImageUrl: true,
                isRetired: true,
                numberOfParts: true,
                year: true,
                theme: {
                  select: { id: true, name: true },
                },
              },
            },
          },
        },
        collectionMinifig: {
          select: {
            uuid: true,
            createdAt: true,
            shortTag: true,
            quantity: true,
            notes: true,
            addedAt: true,
            minifig: {
              select: {
                uuid: true,
                name: true,
                slug: true,
                shortName: true,
                description: true,
                figureImageUrl: true,
                figureNumber: true,
              },
            },
          },
        },
      },
      where: {
        id: engagement[0].top_activity_id,
      },
    });

    if (data) {
      const temp = data;
      const countData = temp._count;

      const { _count, ...b } = data;

      let parentMedia: CollectionMedia[] | null = null;

      if (data.parentMedia) {
        parentMedia = data.parentMedia.medias.map((subItem) => {
          return subItem.media;
        });
      }

      yibActivity = {
        ...b,
        parentMedia,
        collectionItem: temp.collectionItem || null,
        collectionMinifig: temp.collectionMinifig,
        likes: countData.likes,
        comments: countData.comments,
        views: countData.activityViews,
      };
    }
  }

  if (engagement.length !== 0) {
    yearinBricks.engagement = {
      topPost: yibActivity,
      comments: Number(engagement[0].comments_received),
      likes: Number(engagement[0].likes_received),
      followers: Number(engagement[0].followers_gain),
      views: Number(engagement[0].views_received),
    };
  }

  let yibDiscussion: YIBDiscussion | null = null;
  const discussions = await prisma.$queryRawTyped(
    yibDiscussionEngagement(userId, startDate, endDate),
  );

  if (discussions.length !== 0 && discussions[0].top_discussion_id) {
    const data = await prisma.brickd_Discussion.findFirst({
      select: {
        _count: {
          select: {
            discussionLike: {
              where: {
                createdAt: {
                  gte: startDate,
                  lte: endDate,
                },
              },
            },
            discussionViews: {
              where: {
                createdAt: {
                  gte: startDate,
                  lte: endDate,
                },
              },
            },
            discussionMessages: {
              where: {
                createdAt: {
                  gte: startDate,
                  lte: endDate,
                },
              },
            },
          },
        },
        title: true,
        link: true,
        updatedAt: true,
        imageUri: true,
        mediaAltKey: true,
        uuid: true,
        shortTag: true,
        createdAt: true,
        category: {
          select: {
            uuid: true,
            name: true,
            bgColor: true,
          },
        },
        message: true,
        discussionType: true,
        discussionMedia: {
          select: {
            mediaAltKey: true,
          },
          orderBy: {
            position: "asc",
          },
        },
      },
      where: {
        id: discussions[0].top_discussion_id,
      },
    });

    if (data) {
      const temp = data;
      const countData = temp._count;

      const { _count, ...b } = data;

      yibDiscussion = {
        ...b,
        discussionMedia: b.discussionMedia.map((subItem) => {
          return `https://d3g3b82j64lfzs.cloudfront.net/${subItem.mediaAltKey}`;
        }),
        likes: countData.discussionLike,
        comments: countData.discussionMessages,
        views: countData.discussionViews,
      };
    }
  }

  if (discussions.length !== 0) {
    yearinBricks.discussions = {
      topPost: yibDiscussion,
      count: Number(discussions[0].discussions_created),
      comments: Number(discussions[0].comments_on_your_discussions),
      likes: Number(discussions[0].likes_received_total),
      views: Number(discussions[0].discussion_views_received),
    };
  }

  const media = await prisma.$queryRawTyped(
    yibUserTotalMedia(userId, startDate, endDate),
  );

  if (media.length !== 0) {
    const medias = media[0].top_media as Prisma.JsonArray;

    if (medias.length !== 0) {
      yearinBricks.media = {
        topPosts: medias.map((subItem) => {
          return {
            url: `https://d3g3b82j64lfzs.cloudfront.net/${
              subItem["mediaAltKey"] as string
            }`,
            count: subItem["views"] as number,
          };
        }),
        count: Number(media[0].total_media),
        views: Number(media[0].total_media_views),
      };
    }
  }

  const badges = await prisma.$queryRawTyped(
    yibUserBadges(userId, startDate, endDate),
  );

  if (badges.length !== 0 && Number(badges[0].users_earned) !== 0) {
    const topBadges = badges[0].top_challenges as JsonArray;
    const badgeArtwork = badges[0].last_25_badge_image_urls as JsonArray;

    if (topBadges.length !== 0) {
      yearinBricks.badges = {
        topLevels: topBadges.map((subItem) => {
          return {
            name: subItem["name"] as string,
            level: subItem["levels_earned"] as string,
            imageUrl: subItem["imageUrl"] as string,
          };
        }),
        count: Number(badges[0].users_earned),
        badgeImageUrls: badgeArtwork.map((subItem) => {
          return subItem as string;
        }),
      };
    }
  }

  return yearinBricks;
};

const getUserRecaps = async ({
  userId,
  start,
  end,
  stats,
  mediaCount,
}: {
  userId: number;
  start: string;
  end: string;
  stats: GlobalStats;
  mediaCount: number;
}): Promise<any> => {
  dayjs.extend(utc);
  dayjs.extend(timezone);

  const timeZoneData = await prisma.brickd_User.findFirst({
    select: {
      timeZone: true,
    },
    where: {
      id: userId,
    },
  });

  if (!timeZoneData) {
    throw new Error("User Not Found");
  }

  const userTimeZone = timeZoneData.timeZone || "Etc/GMT";
  const userStartTime = DateTime.fromISO(start, { zone: "utc" }).setZone(
    userTimeZone,
    { keepLocalTime: true },
  );
  const userEndTime = DateTime.fromISO(end, { zone: "utc" }).setZone(
    userTimeZone,
    { keepLocalTime: true },
  );

  const startDate = userStartTime.toJSDate();
  const endDate = userEndTime.toJSDate();

  const reportDate = dayjs.utc(start).format("YYYY-MM-DD");

  const user = await prisma.brickd_User.findFirst({
    select: {
      uuid: true,
      name: true,
      userName: true,
      avatar: true,
      isBuilder: true,
      createdAt: true,
    },
    where: {
      id: userId,
    },
  });

  //console.log(`brickd_User.findFirst: ${new Date().toISOString()}`);

  if (!user) {
    throw new Error("Invalid User");
  }

  const globalStats = stats;

  // Stats

  const collectionSetImages = await prisma.brickd_UserCollectionItem.findMany({
    select: {
      set: {
        select: {
          setImageUrl: true,
          customSetImageUrl: true,
        },
      },
    },
    orderBy: {
      createdAt: "desc",
    },
    take: 50,
    where: {
      userId,
      collection: {
        isTestingCollection: 0,
      },
      createdAt: {
        gte: startDate,
        lte: endDate,
      },
    },
  });

  /*console.log(
    `brickd_UserCollectionItem.findMany: ${new Date().toISOString()}`
  );*/

  // Total Sets Added
  const totalCollectionsCreated = await prisma.brickd_UserCollection.count({
    where: {
      userId,
      isTestingCollection: 0,
      createdAt: {
        gte: startDate,
        lte: endDate,
      },
    },
  });

  // console.log(`brickd_UserCollection.count: ${new Date().toISOString()}`);

  const totalCollectionTypes = await prisma.brickd_UserCollection.groupBy({
    by: "collectionType",
    _count: {
      id: true,
    },
    where: {
      userId,
      isTestingCollection: 0,
      createdAt: {
        gte: startDate,
        lte: endDate,
      },
    },
  });

  // console.log(`brickd_UserCollection.groupBy: ${new Date().toISOString()}`);

  // Minifigs

  const totalMinfigsQuanities =
    await prisma.brickd_UserCollectionMinifigItem.count({
      where: {
        userId,
      },
    });

  // console.log(
  //   `brickd_UserCollectionMinifigItem.count: ${new Date().toISOString()}`
  // );

  const totalMinifigsAdded =
    await prisma.brickd_UserCollectionMinifigItem.count({
      where: {
        userId,
        collection: {
          isTestingCollection: 0,
          isWishList: 0,
          collectionType: "MINIFIG",
        },
        createdAt: {
          gte: startDate,
          lte: endDate,
        },
      },
    });

  // console.log(
  //   `brickd_UserCollectionMinifigItem.count (total): ${new Date().toISOString()}`
  // );

  // Total Sets Added
  const totalSetsAdded = await prisma.brickd_UserCollectionItem.count({
    where: {
      userId,
      collection: {
        isTestingCollection: 0,
        isWishList: 0,
        collectionType: "SETS",
      },
      createdAt: {
        gte: startDate,
        lte: endDate,
      },
    },
  });

  // console.log(
  //   `brickd_UserCollectionItem.count (added): ${new Date().toISOString()}`
  // );

  // Total Sets Built
  const totalSetsBuilt = await prisma.brickd_UserCollectionItem.count({
    where: {
      buildStatus: "BUILT",
      userId,
      collection: {
        isTestingCollection: 0,
        isWishList: 0,
        collectionType: "SETS",
      },
      builtDate: {
        gte: startDate,
        lte: endDate,
      },
    },
  });

  // console.log(
  //   `brickd_UserCollectionItem.count (built): ${new Date().toISOString()}`
  // );

  const userStreak = await prisma.$queryRawTyped(
    getUserStreakThisMonth(userId, startDate, endDate),
  );

  // console.log(`userStreak.custom: ${new Date().toISOString()}`);

  const builtSets = await prisma.brickd_UserCollectionItem.findMany({
    select: {
      uuid: true,
      builtDate: true,
      createdAt: true,
      notes: true,
      buildStatus: true,
      quantity: true,
      user: {
        select: {
          uuid: true,
          userName: true,
          avatar: true,
        },
      },
      set: {
        select: {
          name: true,
          uuid: true,
          setNumber: true,
          setImageUrl: true,
          customSetImageUrl: true,
          isRetired: true,
          numberOfParts: true,
          year: true,
          theme: {
            select: { id: true, name: true },
          },
        },
      },
    },
    where: {
      userId,
      createdAt: {
        gte: startDate,
        lte: endDate,
      },
      collection: {
        isTestingCollection: 0,
      },
      buildStatus: "BUILT",
    },
    orderBy: [
      {
        builtDate: "desc",
      },
      {
        createdAt: "desc",
      },
    ],
    take: 5,
  });

  // console.log(
  //   `brickd_UserCollectionItem.findMany: ${new Date().toISOString()}`
  // );

  const sets = builtSets.map((subItem) => {
    subItem.set.setImageUrl = getCloudFrontSetImage(
      subItem.set.setNumber,
      subItem.set.customSetImageUrl,
      subItem.set.setImageUrl,
    );

    return subItem;
  });

  // Locations

  const locationCounts = await prisma.$queryRawTyped(
    getUnqiueLocationCountForUser(userId, startDate, endDate),
  );

  // console.log(
  //   `getUnqiueLocationCountForUser.custom: ${new Date().toISOString()}`
  // );

  // const totalLocationsUnique = await prisma.brickd_UserCollectionItem.findMany({
  //   where: {
  //     userId,
  //     collection: {
  //       isTestingCollection: 0,
  //     },
  //     createdAt: {
  //       gte: startDate,
  //       lte: endDate,
  //     },
  //     locationId: { not: null },
  //   },
  //   distinct: ["locationId"],
  // });

  // const totalLocations = await prisma.brickd_UserCollectionItem.count({
  //   where: {
  //     userId,
  //     collection: {
  //       isTestingCollection: 0,
  //     },
  //     createdAt: {
  //       gte: startDate,
  //       lte: endDate,
  //     },
  //     locationId: { not: null },
  //   },
  // });

  const topLocations = await prisma.$queryRawTyped(
    getUserTopLocations(userId, startDate, endDate, 5),
  );

  // console.log(`getUserTopLocations.custom: ${new Date().toISOString()}`);

  // Total Sets Built

  const totalPieceCount = await prisma.$queryRawTyped(
    getTotalPieceCountForUserWithRange(startDate, endDate, userId),
  );

  // console.log(
  //   `getTotalPieceCountForUserWithRange.custom: ${new Date().toISOString()}`
  // );

  // const totalPieceCount = await prisma.brickd_Set.aggregate({
  //   _sum: {
  //     numberOfParts: true,
  //   },
  //   where: {
  //     collectionItems: {
  //       some: {
  //         collection: {
  //           isTestingCollection: 0,
  //         },
  //         buildStatus: "BUILT",
  //         userId,
  //         builtDate: {
  //           gte: startDate,
  //           lte: endDate,
  //         },
  //       },
  //     },
  //   },
  // });

  // Wish List

  const totalWishListCollectionsCreated =
    await prisma.brickd_UserCollection.count({
      where: {
        userId,
        isWishList: 1,
        isTestingCollection: 0,
        createdAt: {
          gte: startDate,
          lte: endDate,
        },
      },
    });

  // console.log(
  //   `brickd_UserCollection.count (wishlist): ${new Date().toISOString()}`
  // );

  const totalWishListAdded = await prisma.brickd_UserCollectionItem.count({
    where: {
      userId,
      collection: {
        isWishList: 1,
        isTestingCollection: 0,
      },
      createdAt: {
        gte: startDate,
        lte: endDate,
      },
    },
  });

  // console.log(
  //   `brickd_UserCollectionItem.count (wishlist added): ${new Date().toISOString()}`
  // );

  const totalWishListMoved = await prisma.brickd_DeleteCollectionItemLog.count({
    where: {
      userId,
      reason: "WISHLIST",
      createdAt: {
        gte: startDate,
        lte: endDate,
      },
    },
  });

  // console.log(
  //   `brickd_DeleteCollectionItemLog.count: ${new Date().toISOString()}`
  // );

  const countData = await prisma.$queryRawTyped(
    getUserRecapStandardStats(userId, startDate, endDate),
  );

  // console.log(`getUserRecapStandardStats.custom: ${new Date().toISOString()}`);

  const totalActivities =
    countData.length !== 0 ? Number(countData[0].user_activity_count || 0) : 0;

  const totalActivityLikes =
    countData.length !== 0 ? Number(countData[0].user_like_count || 0) : 0;

  const totalCommentLikes =
    countData.length !== 0
      ? Number(countData[0].user_comment_like_count || 0)
      : 0;

  const totalComments =
    countData.length !== 0 ? Number(countData[0].user_comment_count || 0) : 0;

  const totalBuildNotes =
    countData.length !== 0
      ? Number(countData[0].user_collection_item_note_count || 0)
      : 0;

  const totalMediaUploaded =
    countData.length !== 0
      ? Number(countData[0].user_collection_item_media_count || 0)
      : 0;

  const globalTotalMediaUploaded = mediaCount;

  const mediaList = await prisma.brickd_UserCollectionItemMedia.findMany({
    where: {
      collectionItem: {
        userId,
        collection: {
          isTestingCollection: 0,
        },
      },
      createdAt: {
        gte: startDate,
        lte: endDate,
      },
    },
    orderBy: {
      createdAt: "desc",
    },
    take: 50,
  });

  const totalActivityType = await prisma.$queryRawTyped(
    getUserTopActivityTypesByDate(userId, startDate, endDate),
  );

  // console.log(
  //   `getUserTopActivityTypesByDate.custom: ${new Date().toISOString()}`
  // );

  const totalMediaTypes = await prisma.$queryRawTyped(
    getUserTopMediaTypesByDates(userId, startDate, endDate),
  );

  // console.log(
  //   `getUserTopMediaTypesByDates.custom: ${new Date().toISOString()}`
  // );

  // top 5 themes

  const topThemes = await prisma.$queryRawTyped(
    getUserTopThemes(userId, startDate, endDate, 5),
  );

  // console.log(
  //   `getUserTopMediaTypesByDates.custom: ${new Date().toISOString()}`
  // );

  const topThemeTotalCount = await prisma.$queryRawTyped(
    getUserTopThemeCount(userId, startDate, endDate),
  );

  // console.log(`getUserTopThemeCount.custom: ${new Date().toISOString()}`);

  const totalSetsPerUser = globalStats.totalSets / globalStats.totalUsers;
  // top 5 viewed sets

  let activity: any | null = null;

  const topActivity = await prisma.$queryRawTyped(
    getTopUserActivity(userId, startDate, endDate, 1),
  );

  // console.log(`getTopUserActivity.custom: ${new Date().toISOString()}`);

  if (topActivity.length !== 0) {
    const data = await prisma.brickd_UserActivity.findFirst({
      select: {
        uuid: true,
        createdAt: true,
        activityType: true,
        collectionItem: {
          select: {
            media: {
              select: {
                mediaKey: true,
                mediaUrl: true,
                mediaType: true,
                mediaAltKey: true,
                mediaSource: true,
                mediaThumbnailKey: true,
              },
              orderBy: {
                createdAt: "desc",
              },
              take: 1,
            },
            set: {
              select: {
                uuid: true,
                setImageUrl: true,
                customSetImageUrl: true,
                name: true,
                slug: true,
                setNumber: true,
                numberOfParts: true,
                year: true,
                theme: {
                  select: {
                    name: true,
                    id: true,
                  },
                },
              },
            },
          },
        },
      },
      where: {
        id: topActivity[0].id,
      },
    });

    // console.log(`brickd_UserActivity.findFirst: ${new Date().toISOString()}`);

    if (data) {
      if (data.collectionItem) {
        data.collectionItem.set.setImageUrl = getCloudFrontSetImage(
          data.collectionItem.set.setNumber,
          data.collectionItem.set.customSetImageUrl,
          data.collectionItem.set.setImageUrl,
        );
      }

      activity = {
        ...data,
        totalViews: Number(topActivity[0].totalViews),
        totalCommentLikes: Number(topActivity[0].totalCommentLikes),
        totalLikes: Number(topActivity[0].totalLikes),
        totalComments: Number(topActivity[0].totalComments),
      };
    }
  }

  const activityTypes = totalActivityType.map((item) => {
    return {
      name: item.activityType,
      count: Number(item.totalCount),
    };
  });

  const mediaTypes = totalMediaTypes.map((item) => {
    return {
      name: item.mediaType,
      count: Number(item.totalCount),
    };
  });

  const totalPieceCountValue: number =
    totalPieceCount.length !== 0
      ? Number(totalPieceCount[0].totalPieceCount)
      : 0;

  const totalMinifigQuantityValue: number = totalMinfigsQuanities;

  const recap = {
    reportDate,
    user,
    dates: {
      start: startDate,
      end: endDate,
    },
    stories: {
      global: {
        totalPiecesBuilt: globalStats.totalPieces,
        totalSetsBuilt: globalStats.totalSets,
        userPercentile: parseFloat(
          ((totalPieceCountValue / globalStats.totalPieces) * 100).toFixed(2),
        ),
      },
      streaks: {
        longestStreak:
          userStreak.length !== 0
            ? Number(userStreak[0].longest_streak_length || 0)
            : 0,
        longestStreakDates:
          userStreak.length !== 0 &&
          userStreak[0].longest_streak_start &&
          userStreak[0].longest_streak_end
            ? {
                start: userStreak[0].longest_streak_start,
                end: userStreak[0].longest_streak_end,
              }
            : null,
      },
      location: {
        uniqueTotalLocations:
          locationCounts.length !== 0
            ? Number(locationCounts[0].totalDistinctCount)
            : 0,
        totalLocations:
          locationCounts.length !== 0
            ? Number(locationCounts[0].totalCount)
            : 0,
        topLocations: topLocations.map((subItem) => {
          return {
            uuid: subItem.uuid,
            name: subItem.name,
            isOnline: subItem.isOnline,
            imageUrl: subItem.imageUrl,
            city: subItem.city,
            region: subItem.region,
            fullAddress: subItem.fullAddress,
            url: subItem.url,
            country: {
              name: subItem.countryName,
              codeShort: subItem.codeShort,
            },
            totalCount: Number(subItem.totalCount),
          };
        }),
      },
      collections: {
        totalWishListCollectionsCreated,
        totalCollectionsCreated,
        collectionTypes: totalCollectionTypes.map((subItem) => {
          return {
            name: subItem.collectionType,
            count: subItem._count.id || 0,
          };
        }),
        collectionImages: collectionSetImages.map((subItem) => {
          return subItem.set.customSetImageUrl || subItem.set.setImageUrl;
        }),
      },
      themes: {
        totalThemes: Number(topThemeTotalCount[0].totalCount),
        topThemes: topThemes.map((subItem) => {
          return {
            name: subItem.name,
            count: Number(subItem.totalCount),
          };
        }),
      },
      sets: {
        totalSetsPerUser,
        totalSetsAdded,
        totalSetsBuilt,
        builtSets: sets,
        totalPieceCount: totalPieceCountValue,
        totalWeight:
          totalPieceCountValue === 0 ? null : totalPieceCountValue / 400,
      },
      minifigs: {
        totalMinifigsAdded,
        totalQuantity: totalMinifigQuantityValue,
      },
      wishlist: {
        totalAdded: totalWishListMoved + totalWishListAdded,
        totalMoved: totalWishListMoved,
      },
      media: {
        globalTotalMediaUploaded,
        totalMedia: totalMediaUploaded,
        topMediaType: mediaTypes,
        mediaList: mediaList.map((item) => {
          return {
            mediaKey: item.mediaKey,
            mediaUrl: item.mediaUrl,
            mediaType: item.mediaType,
            mediaAltKey: item.mediaAltKey,
            mediaSource: item.mediaSource,
            mediaThumbnailKey: item.mediaThumbnailKey,
          };
        }),
      },
      activities: {
        totalActivities,
        topActivityTypes: activityTypes,
        totalComments,
        totalLikes: totalActivityLikes + totalCommentLikes,
        topActivity: activity || null,
      },
      buildNotes: {
        totalBuildNotes,
        averagePerDay: totalBuildNotes / 365,
      },
    },
  };

  return {
    recap,
    timeRange: {
      timeZone: userTimeZone,
      userLocalStart: userStartTime.toISO(),
      userLocalEnd: userEndTime.toISO(),
      prismaUtcStart: startDate.toISOString(),
      prismaUtcEnd: endDate.toISOString(),
    },
  };
};

const getMonthlyStats = async ({
  startDate,
  endDate,
}: {
  startDate: Date;
  endDate: Date;
}): Promise<GlobalStats> => {
  const cachedData = await upstash.get("global-yib-stats");

  if (cachedData) {
    return <GlobalStats>cachedData;
  }

  const data = await prisma.$queryRawTyped(
    getGlobalBuiltStats(startDate, endDate),
  );

  if (data.length === 0) {
    throw new Error("Empty Global");
  }

  const values = {
    totalUsers: Number(data[0].totalUsers),
    totalDistinctSets: Number(data[0].totalDistinctSets),
    totalPieces: Number(data[0].totalPieces),
    totalSets: Number(data[0].totalSets),
  };

  await upstash.set(`global-yib-stats`, values);

  return values;
};

// Leave room for other callers on the Loops team's 20 requests/second limit.
const loopsSendIntervalMs = Math.ceil(1000 / 15);
const loopsSendScheduleKey = "brickd-recaps:loops:next-send";
const reserveLoopsSend = `
  local clock = redis.call('TIME')
  local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
  local scheduled = math.max(now, tonumber(redis.call('GET', KEYS[1])) or now)
  local interval = tonumber(ARGV[1])
  local wait = scheduled - now
  redis.call('SET', KEYS[1], scheduled + interval, 'PX', wait + interval)
  return wait
`;
const loopsRateLimitRetries = 3;

export const sendLoopsEvent = async ({
  userId,
  eventName,
  properties,
}: {
  userId: string;
  eventName: string;
  properties?: Record<string, string | number>;
}) => {
  const loops = new LoopsClient(process.env.LOOPS_API_KEY || "");

  for (let attempt = 0; ; attempt++) {
    const waitMs = await redis.eval<[number], number>(
      reserveLoopsSend,
      [loopsSendScheduleKey],
      [loopsSendIntervalMs],
    );
    if (waitMs > 0) await sleep(waitMs);

    try {
      return await loops.sendEvent({
        userId,
        eventName,
        eventProperties: properties,
      });
    } catch (error) {
      if (
        !(error instanceof RateLimitExceededError) ||
        attempt >= loopsRateLimitRetries
      ) {
        throw error;
      }

      const retryInMs = 1000 * 2 ** attempt + Math.floor(Math.random() * 250);
      console.warn(
        JSON.stringify({
          event: "loops_send_rate_limited",
          eventName,
          retry: attempt + 1,
          retryInMs,
        }),
      );
      await sleep(retryInMs);
    }
  }
};

const sendYearInBricksEmailEvent = (userId: string, year: number) =>
  sendLoopsEvent({
    userId,
    eventName: `yib-${year}`,
    properties: {
      url: `https://getbrickd.com/year-in-bricks/${year}`,
    },
  });

const getMissingMonthlyRecapAudience = async ({
  reportId,
  userIds,
}: {
  reportId: number;
  userIds?: number[];
}) => {
  const userIdFilter =
    userIds && userIds.length > 0
      ? Prisma.sql`AND a."userId" IN (${Prisma.join(userIds)})`
      : Prisma.empty;

  return prisma.$queryRaw<MonthlyRecapAudienceUser[]>(Prisma.sql`
    SELECT DISTINCT ON (a."userId")
      a."id",
      a."uuid",
      a."userId",
      a."totalSets",
      a."totalMinifigs",
      u."userName"
    FROM
      "brickd"."brickd_UserRecapReportAudience" AS a
      INNER JOIN "brickd"."brickd_User" AS u ON u.id = a."userId"
      LEFT JOIN "brickd"."brickd_UserRecap" AS ur ON ur."userId" = a."userId"
        AND ur."reportId" = a."reportId"
    WHERE
      a."reportId" = ${reportId}
      AND ur."id" IS NULL
      ${userIdFilter}
    ORDER BY
      a."userId" ASC,
      a."id" ASC
  `);
};

export const kickOffMissingUserRecaps = async ({
  reportId,
}: {
  reportId: number;
}) => {
  dayjs.extend(utc);

  const data = await prisma.brickd_UserRecapReport.findFirst({
    where: { id: reportId },
  });

  if (!data) {
    throw new Error(`Invalid Report found for ${reportId}`);
  }

  if (data.isYIB === 1) {
    throw new Error("Missing-only reruns are only supported for user recaps");
  }

  const runStartedAt = new Date();
  const results = await getMissingMonthlyRecapAudience({ reportId });

  console.log(`Missing User Recaps: ${results.length}`);

  await prisma.brickd_UserRecapReport.update({
    data: {
      startTime: runStartedAt,
      updatedAt: new Date(),
      status: results.length === 0 ? "COMPLETE" : "RUNNING",
      ...(results.length === 0 && {
        endTime: new Date(),
      }),
    },
    where: {
      id: reportId,
    },
  });

  if (results.length === 0) {
    return;
  }

  const userIdChunks = chunk(
    results.map((user) => user.userId),
    USER_RECAP_BATCH_SIZE,
  );

  console.log(`=== Missing User Recap Pages: ${userIdChunks.length} ===`);

  for await (const [item, userIdChunk] of userIdChunks.entries()) {
    const offset = item * USER_RECAP_BATCH_SIZE;
    const log = await prisma.brickd_UserRecapReportLog.create({
      data: {
        createdAt: new Date(),
        updatedAt: new Date(),
        startTime: new Date(),
        status: "QUEUED",
        offset,
        totalUsers: userIdChunk.length,
        reportId,
      },
    });

    console.log(
      `Requested Missing User Recap Offset: ${offset} - Page ${item}`,
    );

    try {
      const payload = {
        userIds: userIdChunk,
        missingRecaps: true,
        runStartedAt: runStartedAt.toISOString(),
        offset,
        reportId,
        logId: log.id,
        batch: true,
        isYIB: data.isYIB,
        ...(data.yibYear && {
          yibYear: data.yibYear,
        }),
      };

      const command = new SendMessageCommand({
        QueueUrl: USER_RECAP_QUEUE_URL,
        MessageBody: JSON.stringify(payload),
      });

      const results = await sqs.send(command);

      await prisma.brickd_UserRecapReportLog.update({
        data: {
          sqsIngestedAt: new Date(),
          sqsMessageId: results.MessageId,
        },
        where: {
          id: log.id,
        },
      });
    } catch (err: any) {
      console.error(err);

      await prisma.brickd_UserRecapReportLog.update({
        data: {
          updatedAt: new Date(),
          endTime: new Date(),
          status: "ERROR",
          error: err.message,
        },
        where: {
          id: log.id,
        },
      });
    }
  }
};

export const kickOffTasks = async ({
  reportId,
  rebuild,
}: {
  reportId: number;
  rebuild?: boolean;
}) => {
  dayjs.extend(utc);

  const data = await prisma.brickd_UserRecapReport.findFirst({
    where: { id: reportId },
  });

  console.log("=== DATA ===");

  console.log(JSON.stringify(data));

  if (!data) {
    throw new Error(`Invalid Report found for ${reportId}`);
  }

  if (data.isYIB === 1 && data.yibYear === yib2026Year) {
    await kickOffYearInBricks2026(data, rebuild);
    return;
  }

  let startDate = dayjs.utc(data.reportDate).startOf("month");
  let endDate = dayjs.utc(data.reportDate).endOf("month");

  if (data.isYIB === 1) {
    startDate = dayjs.utc().startOf("year");
    endDate = dayjs.utc().endOf("year");
  }

  const { isYIB, yibYear } = data;

  console.log(
    `Starting for ${startDate.toISOString()} to ${endDate.toISOString()}`,
  );

  await prisma.brickd_UserRecapReport.update({
    data: {
      startTime: new Date(),
      updatedAt: new Date(),
      status: "RUNNING",
    },
    where: {
      id: reportId,
    },
  });

  const results = await prisma.$queryRawTyped(
    getAudienceCount(startDate.toDate(), endDate.toDate()),
  );

  if (isYIB === 1) {
    console.log(`=== Year in Bricks for ${yibYear} ===`);
  }

  console.log(`Total Users: ${results.length}`);

  await prisma.brickd_UserRecapReport.update({
    data: {
      totalUsers: results.length,
      updatedAt: new Date(),
    },
    where: {
      id: reportId,
    },
  });

  const dataInsert = results.map((subItem) => {
    return {
      reportId,
      createdAt: new Date(),
      userId: subItem.id,
      totalSets: Number(subItem.totalSets),
      totalMinifigs: Number(subItem.totalMinifigs),
    };
  });

  const chunks = chunk(dataInsert, 300);

  for await (const [index, dataChunk] of chunks.entries()) {
    const insertResult = await prisma.brickd_UserRecapReportAudience.createMany(
      {
        data: dataChunk,
      },
    );

    console.log(
      `Inserted audience chunk ${index + 1}/${chunks.length}: ${insertResult.count} records`,
    );
  }

  // 100 Per Job, that's Fine 🤷‍♂️
  const offsetKey = 100;

  const totalPages = Math.ceil(results.length / offsetKey);

  const pagesArray: number[] = [];

  for (let i = 0; i < totalPages; i++) {
    pagesArray.push(i);
  }

  console.log(`=== Total Pages: ${pagesArray.length} ===`);

  for await (const item of pagesArray) {
    const offset = item * offsetKey;
    const data = await prisma.brickd_UserRecapReportLog.create({
      data: {
        createdAt: new Date(),
        updatedAt: new Date(),
        startTime: new Date(),
        status: "QUEUED",
        offset,
        reportId,
      },
    });

    console.log(`Requested Offset: ${offset} - Page ${item}`);

    try {
      const payload = {
        offset,
        reportId,
        logId: data.id,
        batch: true,
        ...(rebuild && {
          rebuild: true,
        }),
        isYIB,
        ...(yibYear && {
          yibYear,
        }),
      };

      const command = new SendMessageCommand({
        QueueUrl: USER_RECAP_QUEUE_URL,
        MessageBody: JSON.stringify(payload),
      });

      const results = await sqs.send(command);

      await prisma.brickd_UserRecapReportLog.update({
        data: {
          sqsIngestedAt: new Date(),
          sqsMessageId: results.MessageId,
        },
        where: {
          id: data.id,
        },
      });

      console.log(`Lambda for ${offset} - ${JSON.stringify(payload)}`);
    } catch (err) {
      console.log(`🔴 Error`);
      console.error(err);
    }
  }
};

export const kickOffEmails = async ({ reportId }: { reportId: number }) => {
  dayjs.extend(utc);

  const data = await prisma.brickd_UserRecapReport.findFirst({
    where: { id: reportId },
  });

  if (!data) {
    throw new Error(`Invalid Report found for ${reportId}`);
  }

  let startDate = dayjs.utc(data.reportDate).startOf("month");
  let endDate = dayjs.utc(data.reportDate).endOf("month");

  if (data.isYIB === 1) {
    startDate = dayjs.utc().startOf("year");
    endDate = dayjs.utc().endOf("year");
  }

  const { isYIB, yibYear } = data;

  console.log(
    `Starting for ${startDate.toISOString()} to ${endDate.toISOString()}`,
  );

  await prisma.brickd_UserRecapReport.update({
    data: {
      startTime: new Date(),
      updatedAt: new Date(),
      status: "RUNNING",
      isSendingEmail: 1,
    },
    where: {
      id: reportId,
    },
  });

  const results =
    isYIB === 1
      ? await prisma.$queryRawTyped(getAudienceCountForYearInBricks(reportId))
      : await prisma.$queryRawTyped(getAudienceCountForUserRecaps(reportId));

  if (isYIB === 1) {
    console.log(`=== Year in Bricks for ${yibYear} ===`);
  }

  const totalUsers = Number(results[0].totalCount);

  console.log(`Total Users: ${totalUsers}`);

  // 100 Per Job, that's Fine 🤷‍♂️
  const offsetKey = 100;

  const totalPages = Math.ceil(totalUsers / offsetKey);

  const pagesArray: number[] = [];

  for (let i = 0; i < totalPages; i++) {
    pagesArray.push(i);
  }

  console.log(`=== Total Pages: ${pagesArray.length} ===`);

  for await (const item of pagesArray) {
    const offset = item * offsetKey;
    const data = await prisma.brickd_UserRecapReportEmailLog.create({
      data: {
        createdAt: new Date(),
        updatedAt: new Date(),
        startTime: new Date(),
        status: "QUEUED",
        offset,
        reportId,
      },
    });

    console.log(`Requested Offset: ${offset} - Page ${item}`);

    try {
      const payload = {
        emails: true,
        offset,
        logId: data.id,
        reportId,
      };

      const command = new SendMessageCommand({
        QueueUrl: USER_RECAP_QUEUE_URL,
        MessageBody: JSON.stringify(payload),
      });

      const results = await sqs.send(command);

      await prisma.brickd_UserRecapReportEmailLog.update({
        data: {
          sqsIngestedAt: new Date(),
          sqsMessageId: results.MessageId,
        },
        where: {
          id: data.id,
        },
      });

      console.log(`SQS for ${offset} - ${JSON.stringify(payload)}`);
    } catch (err) {
      console.log(`🔴 Error`);
      console.error(err);
    }
  }
};

export const kickOffSingleUserEmails = async ({
  reportId,
  userId,
}: {
  reportId: number;
  userId: number;
}) => {
  dayjs.extend(utc);

  const data = await prisma.brickd_UserRecapReport.findFirst({
    where: { id: reportId },
  });

  if (!data) {
    throw new Error(`Invalid Report found for ${reportId}`);
  }

  let startDate = dayjs.utc(data.reportDate).startOf("month");
  let endDate = dayjs.utc(data.reportDate).endOf("month");

  if (data.isYIB === 1) {
    startDate = dayjs.utc().startOf("year");
    endDate = dayjs.utc().endOf("year");
  }

  const { isYIB, yibYear } = data;

  console.log(
    `Starting for ${startDate.toISOString()} to ${endDate.toISOString()}`,
  );

  await prisma.brickd_UserRecapReport.update({
    data: {
      startTime: new Date(),
      updatedAt: new Date(),
      status: "RUNNING",
      isSendingEmail: 1,
    },
    where: {
      id: reportId,
    },
  });

  if (isYIB === 1) {
    console.log(`=== Year in Bricks for ${yibYear} ===`);
  }

  const totalUsers = 1;

  console.log(`Total Users: ${totalUsers}`);

  // 100 Per Job, that's Fine 🤷‍♂️
  const offsetKey = 100;

  const totalPages = Math.ceil(totalUsers / offsetKey);

  const pagesArray: number[] = [];

  for (let i = 0; i < totalPages; i++) {
    pagesArray.push(i);
  }

  console.log(`=== Total Pages: ${pagesArray.length} ===`);

  for await (const item of pagesArray) {
    const offset = item * offsetKey;
    const data = await prisma.brickd_UserRecapReportEmailLog.create({
      data: {
        createdAt: new Date(),
        updatedAt: new Date(),
        startTime: new Date(),
        status: "QUEUED",
        isTest: 1,
        offset,
        reportId,
      },
    });

    console.log(`Requested Offset: ${offset} - Page ${item}`);

    try {
      const payload = {
        emails: true,
        userId,
        logId: data.id,
        reportId,
      };

      console.log(payload);

      const command = new SendMessageCommand({
        QueueUrl: USER_RECAP_QUEUE_URL,
        MessageBody: JSON.stringify(payload),
      });

      const results = await sqs.send(command);

      await prisma.brickd_UserRecapReportEmailLog.update({
        data: {
          sqsIngestedAt: new Date(),
          sqsMessageId: results.MessageId,
        },
        where: {
          id: data.id,
        },
      });

      console.log(`SQS for ${offset} - ${JSON.stringify(payload)}`);
    } catch (err) {
      console.log(`🔴 Error`);
      console.error(err);
    }
  }
};

export const getUserRecapS3 = async ({
  key,
}: {
  key: string;
}): Promise<{
  status: number;
  data: any | null;
  date: Date | string | null;
}> => {
  const fileName: string = key;

  const getParams = {
    Bucket: "brickd-user-recaps",
    Key: fileName,
  };

  const response = await s3.send(new GetObjectCommand(getParams));

  if (response && response.Body && response.LastModified) {
    const str = await response.Body.transformToString();
    return { status: 200, data: JSON.parse(str), date: response.LastModified };
  } else {
    return { status: 404, data: null, date: null };
  }
};

export const sendEmails = async ({
  reportId,
  offset,
  logId,
  logName,
}: {
  reportId: number;
  offset: number;
  logId: number;
  logName?: string | null;
}) => {
  dayjs.extend(utc);
  const data = await prisma.brickd_UserRecapReport.findFirst({
    where: { id: reportId },
  });

  if (!data) {
    throw new Error(`Invalid Report found for ${reportId}`);
  }

  const { isYIB } = data;
  const emailYear = data.yibYear ?? new Date().getUTCFullYear();

  await prisma.brickd_UserRecapReport.update({
    data: {
      status: "RUNNING",
      isSendingEmail: 1,
      updatedAt: new Date(),
    },
    where: {
      id: reportId,
    },
  });

  const users =
    isYIB === 1
      ? await prisma.$queryRawTyped(
          getAudienceForEmailForYib(reportId, offset, 100),
        )
      : await prisma.$queryRawTyped(
          getAudienceForEmailForUserRecap(reportId, offset, 100),
        );

  let currentOffset = offset;

  console.log(`Size: ${users.length}`);

  await prisma.brickd_UserRecapReportEmailLog.update({
    data: {
      ...(logName && {
        logName,
      }),
      status: "RUNNING",
      totalUsers: users.length,
      updatedAt: new Date(),
    },
    where: {
      id: logId,
    },
  });

  let mainStartTime: number, mainEndTime: number;

  mainStartTime = performance.now();

  for await (const user of users) {
    console.log(`Starting with ${user.userName || "Unknown"}`);

    const now = performance.now();

    try {
      if (isYIB === 1) {
        await prisma.brickd_YearInBrickUser.updateMany({
          data: {
            status: "RUNNING",
            updatedAt: new Date(),
          },
          where: {
            reportId,
            userId: user.id,
          },
        });
      } else {
        await prisma.brickd_UserRecap.updateMany({
          data: {
            status: "RUNNING",
            statusDate: new Date(),
          },
          where: {
            reportId,
            userId: user.id,
          },
        });
      }

      if (user.enableCommunicationEmails === 0) {
        if (isYIB === 1) {
          await prisma.brickd_YearInBrickUser.updateMany({
            data: {
              status: "COMPLETE",
              emailResponse: JSON.stringify({ skipped: true }),
              updatedAt: new Date(),
            },
            where: {
              reportId,
              userId: user.id,
            },
          });
        } else {
          await prisma.brickd_UserRecap.updateMany({
            data: {
              status: "COMPLETE",
              emailResponse: JSON.stringify({ skipped: true }),
              statusDate: new Date(),
            },
            where: {
              reportId,
              userId: user.id,
            },
          });
        }
      } else {
        if (isYIB === 1) {
          const results = await sendYearInBricksEmailEvent(
            user.uuid,
            emailYear,
          );

          if (results && results.success) {
            await prisma.brickd_YearInBrickUser.updateMany({
              data: {
                status: "COMPLETE",
                emailResponse: JSON.stringify(results),
                updatedAt: new Date(),
                emailSentAt: new Date(),
              },
              where: {
                reportId,
                userId: user.id,
              },
            });
          } else {
            await prisma.brickd_YearInBrickUser.updateMany({
              data: {
                status: "ERROR",
                emailResponse: JSON.stringify(results),
                updatedAt: new Date(),
                emailSentAt: new Date(),
              },
              where: {
                reportId,
                userId: user.id,
              },
            });
          }
        } else {
          const dataUrls = await prisma.brickd_UserRecap.findFirst({
            select: {
              dataUrl: true,
            },
            where: {
              reportId,
              userId: user.id,
            },
          });

          if (!dataUrls) {
            return;
          } else {
            const recap = await getUserRecapS3({
              key: dataUrls.dataUrl,
            });

            if (recap.data) {
              const results = await sendLoopsEvent({
                userId: user.uuid,
                eventName: "monthly-recaps",
                properties: {
                  totalSets: recap.data?.stories.sets.totalSetsAdded,
                  dateHeader: dayjs
                    .utc(recap.data?.reportDate)
                    .format("MMMM YYYY"),
                  piecesBuilt: recap.data.stories.sets.totalPieceCount,
                  totalMinifigures:
                    recap.data.stories.minifigs.totalMinifigsAdded,
                  setsBuilt: recap.data?.stories.sets.totalSetsBuilt,
                  recapUrl: `https://getbrickd.com/user-recaps/${user.reportUuid}?utm_source=email`,
                },
              });

              if (results) {
                if (results.success) {
                  const end = performance.now();

                  await prisma.brickd_UserRecap.updateMany({
                    data: {
                      status: "COMPLETE",
                      emailResponse: JSON.stringify(results),
                      emailTimeTaken: end - now,
                      emailSentAt: new Date(),
                    },
                    where: {
                      reportId,
                      userId: user.id,
                    },
                  });
                } else {
                  await prisma.brickd_UserRecap.update({
                    data: {
                      status: "ERROR",
                      emailResponse: JSON.stringify(results),
                      emailSentAt: new Date(),
                    },
                    where: {
                      id: user.id,
                    },
                  });
                }
              } else {
                await prisma.brickd_UserRecap.updateMany({
                  data: {
                    status: "ERROR",
                    emailResponse: "Unknown Error (Empty Response)",
                    emailSentAt: new Date(),
                  },
                  where: {
                    reportId,
                    userId: user.id,
                  },
                });
              }
            } else {
              await prisma.brickd_UserRecap.updateMany({
                data: {
                  status: "ERROR",
                  emailResponse: "invaid user or recap.data",
                  statusDate: new Date(),
                },
                where: {
                  reportId,
                  userId: user.id,
                },
              });
            }
          }
        }
      }
    } catch (err: any) {
      console.log(err);

      if (isYIB === 1) {
        await prisma.brickd_YearInBrickUser.updateMany({
          data: {
            status: "ERROR",
            emailResponse: err.message,
            updatedAt: new Date(),
          },
          where: {
            reportId,
            userId: user.id,
          },
        });
      } else {
        await prisma.brickd_UserRecap.updateMany({
          data: {
            status: "ERROR",
            emailResponse: err.message,
            statusDate: new Date(),
          },
          where: {
            reportId,
            userId: user.id,
          },
        });
      }
    }

    const end = performance.now();
    console.log(`Time: ${(end - now).toFixed(2)}ms`);
    console.log(`Done with ${user.userName}`);

    await prisma.brickd_UserRecapReportEmailLog.update({
      data: {
        currentOffset,
      },
      where: {
        id: logId,
      },
    });

    currentOffset++;
  }

  mainEndTime = performance.now();

  await prisma.brickd_UserRecapReportEmailLog.update({
    data: {
      status: "JOBCOMPLETE",
      timeTaken: mainEndTime - mainStartTime,
      currentOffset: offset + 100,
    },
    where: {
      id: logId,
    },
  });

  const count = await prisma.brickd_UserRecapReportEmailLog.count({
    where: {
      reportId,
      status: { not: "JOBCOMPLETE" },
    },
  });

  if (count === 0) {
    await prisma.brickd_UserRecapReport.update({
      data: {
        status: "JOBCOMPLETE",
        isSendingEmail: 0,
        endTime: new Date(),
        updatedAt: new Date(),
      },
      where: {
        id: reportId,
      },
    });
  }
};

export const sendSingleEmails = async ({
  reportId,
  userId,
  logId,
  logName,
}: {
  reportId: number;
  userId: number;
  logId: number;
  logName?: string | null;
}) => {
  dayjs.extend(utc);
  const data = await prisma.brickd_UserRecapReport.findFirst({
    where: { id: reportId },
  });

  if (!data) {
    throw new Error(`Invalid Report found for ${reportId}`);
  }

  const { isYIB } = data;
  const emailYear = data.yibYear ?? new Date().getUTCFullYear();

  await prisma.brickd_UserRecapReport.update({
    data: {
      status: "RUNNING",
      isSendingEmail: 1,
      updatedAt: new Date(),
    },
    where: {
      id: reportId,
    },
  });

  const users =
    isYIB === 1
      ? await prisma.$queryRawTyped(
          getAudienceForEmailSingleUserYIB(reportId, userId),
        )
      : await prisma.$queryRawTyped(
          getAudienceForEmailSingleUser(reportId, userId),
        );

  console.log(`Size: ${users.length}`);

  await prisma.brickd_UserRecapReportEmailLog.update({
    data: {
      ...(logName && {
        logName,
      }),
      totalUsers: users.length,
      updatedAt: new Date(),
    },
    where: {
      id: logId,
    },
  });

  let mainStartTime: number, mainEndTime: number;

  mainStartTime = performance.now();

  for await (const user of users) {
    console.log(`Starting with ${user.userName || "Unknown"}`);

    const now = performance.now();

    try {
      if (isYIB === 1) {
        await prisma.brickd_YearInBrickUser.updateMany({
          data: {
            status: "RUNNING",
            updatedAt: new Date(),
          },
          where: {
            reportId,
            userId: user.id,
          },
        });
      } else {
        await prisma.brickd_UserRecap.updateMany({
          data: {
            status: "RUNNING",
            statusDate: new Date(),
          },
          where: {
            userId: user.id,
            reportId,
          },
        });
      }

      if (user.enableCommunicationEmails === 0) {
        if (isYIB === 1) {
          await prisma.brickd_YearInBrickUser.updateMany({
            data: {
              status: "COMPLETE",
              emailResponse: JSON.stringify({ skipped: true }),
              updatedAt: new Date(),
            },
            where: {
              reportId,
              userId: user.id,
            },
          });
        } else {
          await prisma.brickd_UserRecap.updateMany({
            data: {
              status: "COMPLETE",
              emailResponse: JSON.stringify({ skipped: true }),
              statusDate: new Date(),
            },
            where: {
              reportId,
              userId: user.id,
            },
          });
        }
      } else {
        if (isYIB === 1) {
          const results = await sendYearInBricksEmailEvent(
            user.uuid,
            emailYear,
          );

          if (results && results.success) {
            await prisma.brickd_YearInBrickUser.updateMany({
              data: {
                status: "COMPLETE",
                emailResponse: JSON.stringify(results),
                updatedAt: new Date(),
                emailSentAt: new Date(),
              },
              where: {
                reportId,
                userId: user.id,
              },
            });
          } else {
            await prisma.brickd_YearInBrickUser.updateMany({
              data: {
                status: "ERROR",
                emailResponse: JSON.stringify(results),
                updatedAt: new Date(),
                emailSentAt: new Date(),
              },
              where: {
                reportId,
                userId: user.id,
              },
            });
          }
        } else {
          const dataUrls = await prisma.brickd_UserRecap.findFirst({
            select: {
              dataUrl: true,
            },
            where: {
              reportId,
              userId: user.id,
            },
          });

          if (!dataUrls) {
            return;
          } else {
            const recap = await getUserRecapS3({
              key: dataUrls.dataUrl,
            });

            if (recap.data) {
              const results = await sendLoopsEvent({
                userId: user.uuid,
                eventName: "monthly-recaps",
                properties: {
                  totalSets: recap.data?.stories.sets.totalSetsAdded,
                  dateHeader: dayjs
                    .utc(recap.data?.reportDate)
                    .format("MMMM YYYY"),
                  piecesBuilt: recap.data.stories.sets.totalPieceCount,
                  totalMinifigures:
                    recap.data.stories.minifigs.totalMinifigsAdded,
                  setsBuilt: recap.data?.stories.sets.totalSetsBuilt,
                  recapUrl: `https://getbrickd.com/user-recaps/${user.reportUuid}?utm_source=email`,
                },
              });

              if (results) {
                if (results.success) {
                  const end = performance.now();

                  await prisma.brickd_UserRecap.updateMany({
                    data: {
                      status: "COMPLETE",
                      emailResponse: JSON.stringify(results),
                      emailTimeTaken: end - now,
                      emailSentAt: new Date(),
                    },
                    where: {
                      reportId,
                      userId: user.id,
                    },
                  });
                } else {
                  await prisma.brickd_UserRecap.updateMany({
                    data: {
                      status: "ERROR",
                      emailResponse: JSON.stringify(results),
                      emailSentAt: new Date(),
                    },
                    where: {
                      reportId,
                      userId: user.id,
                    },
                  });
                }
              } else {
                await prisma.brickd_UserRecap.update({
                  data: {
                    status: "ERROR",
                    emailResponse: "Unknown Error (Empty Response)",
                    emailSentAt: new Date(),
                  },
                  where: {
                    id: user.id,
                  },
                });
              }
            } else {
              await prisma.brickd_UserRecap.updateMany({
                data: {
                  status: "ERROR",
                  emailResponse: "invaid user or recap.data",
                  statusDate: new Date(),
                },
                where: {
                  reportId,
                  userId: user.id,
                },
              });
            }
          }
        }
      }
    } catch (err: any) {
      console.log(err);

      if (isYIB === 1) {
        await prisma.brickd_YearInBrickUser.updateMany({
          data: {
            status: "ERROR",
            emailResponse: err.message,
            updatedAt: new Date(),
          },
          where: {
            reportId,
            userId: user.id,
          },
        });
      } else {
        await prisma.brickd_UserRecap.updateMany({
          data: {
            status: "ERROR",
            emailResponse: err.message,
            statusDate: new Date(),
          },
          where: {
            reportId,
            userId: user.id,
          },
        });
      }
    }

    const end = performance.now();
    console.log(`Time: ${(end - now).toFixed(2)}ms`);
    console.log(`Done with ${user.userName}`);

    await prisma.brickd_UserRecapReportEmailLog.update({
      data: {
        currentOffset: 0,
      },
      where: {
        id: logId,
      },
    });
  }

  mainEndTime = performance.now();

  await prisma.brickd_UserRecapReportEmailLog.update({
    data: {
      status: "JOBCOMPLETE",
      timeTaken: mainEndTime - mainStartTime,
      currentOffset: 1,
    },
    where: {
      id: logId,
    },
  });

  await prisma.brickd_UserRecapReport.update({
    data: {
      status: "COMPLETE",
      isSendingEmail: 0,
      endTime: new Date(),
      updatedAt: new Date(),
    },
    where: {
      id: reportId,
    },
  });
};

export const sendSingleEmail = async ({
  userId,
  recapId,
}: {
  userId: number;
  recapId: number;
}) => {
  const user = await prisma.brickd_UserRecap.findFirst({
    select: {
      id: true,
      uuid: true,
      dataUrl: true,
      reportDate: true,
      user: {
        select: {
          userName: true,
          uuid: true,
        },
      },
    },
    where: {
      status: "QUEUED",
      user: {
        enableCommunicationEmails: 1,
      },
      emailResponse: null,
      userId,
      id: recapId,
    },
  });

  if (!user) {
    console.log(`Invalid Recap [EMAIL] ${userId} - RecapId: ${recapId}`);
  }

  const now = performance.now();

  try {
    await prisma.brickd_UserRecap.update({
      data: {
        status: "RUNNING",
        statusDate: new Date(),
      },
      where: {
        id: user.id,
        uuid: user.uuid,
      },
    });

    const recap = await getUserRecapS3({
      key: user.dataUrl,
    });

    if (user.user && recap.data) {
      const results = await sendLoopsEvent({
        userId: user.user.uuid,
        eventName: "monthly-recaps",
        properties: {
          totalSets: recap.data?.stories.sets.totalSetsAdded,
          dateHeader: dayjs.utc(recap.data?.reportDate).format("MMMM YYYY"),
          piecesBuilt: recap.data.stories.sets.totalPieceCount,
          totalMinifigures: recap.data.stories.minifigs.totalMinifigsAdded,
          setsBuilt: recap.data?.stories.sets.totalSetsBuilt,
          recapUrl: `https://getbrickd.com/user-recaps/${user.uuid}`,
        },
      });

      if (results) {
        if (results.success) {
          const end = performance.now();

          await prisma.brickd_UserRecap.update({
            data: {
              status: "COMPLETE",
              emailResponse: JSON.stringify(results),
              emailTimeTaken: end - now,
              emailSentAt: new Date(),
            },
            where: {
              id: user.id,
            },
          });
        } else {
          await prisma.brickd_UserRecap.update({
            data: {
              status: "ERROR",
              emailResponse: JSON.stringify(results),
              emailSentAt: new Date(),
            },
            where: {
              id: user.id,
            },
          });
        }
      } else {
        await prisma.brickd_UserRecap.update({
          data: {
            status: "ERROR",
            emailResponse: "Unknown Error (Empty Response)",
            emailSentAt: new Date(),
          },
          where: {
            id: user.id,
          },
        });
      }
    } else {
      await prisma.brickd_UserRecap.update({
        data: {
          status: "ERROR",
          emailResponse: "invaid user or recap.data",
          statusDate: new Date(),
        },
        where: {
          id: user.id,
        },
      });
    }
  } catch (err: any) {
    console.log(err);

    await prisma.brickd_UserRecap.update({
      data: {
        status: "ERROR",
        emailResponse: err.message,
        statusDate: new Date(),
      },
      where: {
        id: user.id,
      },
    });
  } finally {
    const end = performance.now();
    console.log(`Time: ${(end - now).toFixed(2)}ms`);
    console.log(`Done with Email for ${user.user?.userName || "Unknown"}`);
  }
};

export const createRecapReport = async ({
  reportDate,
  isYIB,
  yibYear,
  loopsId,
}: {
  reportDate: Date | string;
  isYIB: number;
  yibYear: number | null;
  loopsId: string;
}) => {
  await prisma.brickd_UserRecapReport.create({
    data: {
      createdAt: new Date(),
      reportDate,
      isYIB,
      yibYear,
      loopsId,
      status: "QUEUED",
    },
  });
};

export const getMostRecentRecapReport = async () => {
  const data = await prisma.brickd_UserRecapReport.findFirst({
    orderBy: {
      createdAt: "desc",
    },
    take: 1,
  });

  if (!data) {
    return null;
  }

  return { id: data.id, isYIB: data.isYIB };
};

export const getReportMedataData = async ({
  reportId,
}: {
  reportId: number;
}) => {
  const data = await prisma.brickd_UserRecapReport.findFirst({
    where: {
      id: reportId,
    },
  });

  if (!data) {
    return null;
  }

  return { id: data.id, isYIB: data.isYIB };
};

export const getReportMetadataFromId = async ({
  reportId,
}: {
  reportId: number;
}) => {
  const data = await prisma.brickd_UserRecapReport.findFirst({
    where: {
      id: reportId,
    },
  });

  if (!data) {
    return null;
  }

  return { id: data.id, isYIB: data.isYIB };
};

export const processRecap = async ({
  userId,
  userIds,
  offset,
  logId,
  sendEmail,
  reportId,
  rebuild,
  logName,
  missingRecaps,
  runStartedAt,
}: {
  userId?: number;
  userIds?: number[];
  offset?: number | null;
  logId: number | null;
  sendEmail?: boolean;
  reportId: number;
  rebuild?: boolean;
  logName?: string | null;
  missingRecaps?: boolean;
  runStartedAt?: string;
}) => {
  const data = await prisma.brickd_UserRecapReport.findFirst({
    where: { id: reportId },
  });

  if (!data) {
    throw new Error(`Invalid Report found for ${reportId}`);
  }

  const { reportDate } = data;

  console.log(`
    Report Date: ${reportDate.toISOString()}
    `);

  dayjs.extend(utc);

  const startDate = dayjs.utc(reportDate).startOf("month");
  const endDate = dayjs.utc(reportDate).endOf("month");

  console.log(
    `Starting for ${startDate.toISOString()} to ${endDate.toISOString()}`,
  );

  const normalizedOffset = offset ?? null;
  const hasOffset = normalizedOffset !== null;

  if (userId) {
    console.log(`== TEST RUN for ${userId}===`);
  }

  if (userIds && userIds.length > 0) {
    console.log(`== USER ID RUN for ${userIds.length} users ===`);
  }

  if (missingRecaps) {
    console.log("== MISSING USER RECAPS ONLY ===");
  }

  if (hasOffset) {
    console.log(`== OFFSET RUN for ${offset}===`);
  }

  if (logId) {
    await prisma.brickd_UserRecapReportLog.update({
      data: {
        updatedAt: new Date(),
        ...(logName && {
          logName,
        }),
        lambdaStartedAt: new Date(),
        status: "RUNNING",
      },
      where: {
        id: logId,
      },
    });
  }

  if (!userId && !userIds?.length && !hasOffset) {
    console.log("Missing UserId, UserIds, or Offset");
    return;
  }

  let results: MonthlyRecapAudienceUser[] = [];

  if (userIds && userIds.length > 0) {
    results = await getMissingMonthlyRecapAudience({ reportId, userIds });
  } else if (hasOffset) {
    results = await prisma.$queryRawTyped(
      getAudienceForMonthlyRecapsWithOffset(reportId, normalizedOffset!, 100),
    );
  } else {
    results = await prisma.$queryRawTyped(
      getAudienceForMonthlyRecapTest(
        startDate.toDate(),
        endDate.toDate(),
        reportId,
        userId,
      ),
    );

    if (missingRecaps && userId) {
      const existingRecap = await prisma.brickd_UserRecap.findFirst({
        where: {
          userId,
          reportId,
        },
      });

      if (existingRecap) {
        console.log(
          `Skipping ${userId}; user already has recap ${existingRecap.id}`,
        );
        results = [];
      }
    }
  }

  const globalStats = await getMonthlyStats({
    startDate: startDate.toDate(),
    endDate: endDate.toDate(),
  });

  const globalTotalMediaUploaded =
    await prisma.brickd_UserCollectionItemMedia.count({
      where: {
        createdAt: {
          gte: startDate.toDate(),
          lte: endDate.toDate(),
        },
      },
    });

  console.log(`Global Stats`);
  console.log(JSON.stringify(globalStats));

  console.log(`Global Media Count:`);
  console.log(JSON.stringify(globalTotalMediaUploaded));

  if (logId) {
    await prisma.brickd_UserRecapReportLog.update({
      data: {
        updatedAt: new Date(),
        totalUsers: results.length,
      },
      where: {
        id: logId,
      },
    });
  }

  const dateKey = startDate.format("MM_YY");
  const batchStartOffset = normalizedOffset;
  const batchEndOffset =
    normalizedOffset !== null
      ? normalizedOffset + Math.max(results.length - 1, 0)
      : null;

  console.log(`REPORT DATE: ${dateKey}`);

  for await (const [userIndex, user] of results.entries()) {
    const startedAt = new Date();
    const startedAtMs = performance.now();
    const userOffset =
      normalizedOffset !== null ? normalizedOffset + userIndex : null;

    const { recap: recapData, timeRange } = await getUserRecaps({
      userId: user.userId,
      start: startDate.toISOString(),
      end: endDate.toISOString(),
      stats: globalStats,
      mediaCount: globalTotalMediaUploaded,
    });

    const mediaKey = `${dateKey}/${user.uuid}.json`;

    await uploadUserRecaps({
      data: JSON.stringify(recapData),
      key: mediaKey,
      isYIB: 0,
    });

    const processingDurationMs = performance.now() - startedAtMs;

    let recapId: number | null = null;

    const id = await prisma.brickd_UserRecap.findFirst({
      where: {
        userId: user.userId,
        reportDate: startDate.toDate(),
      },
    });

    if (id && missingRecaps) {
      console.log(`Skipping ${user.userId}; recap ${id.id} already exists`);
      continue;
    }

    if (!id) {
      const response = await prisma.brickd_UserRecap.create({
        data: {
          userId: user.userId,
          reportDate: startDate.toDate(),
          reportId,
          timeTaken: processingDurationMs,
          createdAt: new Date(),
          updatedAt: new Date(),
          dataUrl: mediaKey,
        },
      });

      recapId = response.id;
    } else {
      recapId = id.id;
      await prisma.brickd_UserRecap.updateMany({
        data: {
          updatedAt: new Date(),
          dataUrl: mediaKey,
          timeTaken: processingDurationMs,
        },
        where: {
          id: id.id,
          userId: user.userId,
        },
      });
    }

    if (sendEmail) {
      await sendSingleEmail({ userId: user.userId, recapId });
    }

    if (logId && userOffset !== null) {
      await prisma.brickd_UserRecapReportLog.update({
        data: {
          updatedAt: new Date(),
          currentOffset: userOffset,
        },
        where: {
          id: logId,
        },
      });
    }

    const completedAt = new Date();

    console.log(
      JSON.stringify({
        event: "monthly_recap_user_complete",
        reportId,
        logId,
        batchStartOffset,
        batchEndOffset,
        userOffset,
        userId: user.userId,
        userName: user.userName || null,
        totalSets: Number(user.totalSets),
        durationMs: Number((performance.now() - startedAtMs).toFixed(3)),
        startedAt: startedAt.toISOString(),
        completedAt: completedAt.toISOString(),
        ...timeRange,
      }),
    );
  }

  if (logId) {
    await prisma.brickd_UserRecapReportLog.update({
      data: {
        updatedAt: new Date(),
        endTime: new Date(),
        status: "JOBCOMPLETE",
      },
      where: {
        id: logId,
      },
    });

    if (missingRecaps && runStartedAt) {
      const count = await prisma.brickd_UserRecapReportLog.count({
        where: {
          reportId,
          createdAt: {
            gte: new Date(runStartedAt),
          },
          status: {
            in: ["QUEUED", "RUNNING"],
          },
        },
      });

      if (count === 0) {
        await prisma.brickd_UserRecapReport.update({
          data: {
            status: "COMPLETE",
            endTime: new Date(),
            updatedAt: new Date(),
          },
          where: {
            id: reportId,
          },
        });
      }
    } else if (hasOffset) {
      const count = await prisma.brickd_UserRecapReportLog.count({
        where: {
          reportId,
          offset: { gt: normalizedOffset! },
        },
      });

      if (count === 0) {
        await prisma.brickd_UserRecapReport.update({
          data: {
            status: "COMPLETE",
            endTime: new Date(),
            updatedAt: new Date(),
          },
          where: {
            id: reportId,
          },
        });
      }
    }
  }
};

export const processYearInBricks = async ({
  userId,
  offset,
  logId,
  sendEmail,
  reportId,
  rebuild,
  logName,
}: {
  userId?: number;
  offset?: number;
  logId: number | null;
  sendEmail?: boolean;
  reportId: number;
  rebuild?: boolean;
  logName?: string | null;
}) => {
  const data = await prisma.brickd_UserRecapReport.findFirst({
    where: { id: reportId },
  });

  if (!data) {
    throw new Error(`Invalid Report found for ${reportId}`);
  }

  if (data.isYIB === 1 && data.yibYear === yib2026Year) {
    return processYearInBricks2026(data, { userId, offset, logId, logName });
  }

  const { yibYear } = data;

  if (logId) {
    await prisma.brickd_UserRecapReportLog.update({
      data: {
        updatedAt: new Date(),
        ...(logName && {
          logName,
        }),
        lambdaStartedAt: new Date(),
        status: "RUNNING",
      },
      where: {
        id: logId,
      },
    });
  }

  console.log(`Year In Bricks Report: ${yibYear}`);

  dayjs.extend(utc);

  const startDate = dayjs.utc().startOf("year");
  const endDate = dayjs.utc().endOf("year");

  console.log(
    `Starting for ${startDate.toISOString()} to ${endDate.toISOString()}`,
  );

  const hasOffset = offset !== null && offset !== undefined;

  if (userId) {
    console.log(`== TEST RUN for ${userId}===`);
  }

  if (hasOffset) {
    console.log(`== OFFSET RUN for ${offset}===`);
  }

  if (!hasOffset && !userId) {
    console.log(`Missing Offset or UserId`);
    return null;
  }

  const results = hasOffset
    ? await prisma.$queryRawTyped(
        yibGetAudienceWithOffset(reportId, offset!, 100),
      )
    : await prisma.$queryRawTyped(
        yibGetAudienceTest(
          startDate.toDate(),
          endDate.toDate(),
          reportId,
          userId,
        ),
      );

  const globalStats = await getMonthlyStats({
    startDate: startDate.toDate(),
    endDate: endDate.toDate(),
  });

  if (logId) {
    await prisma.brickd_UserRecapReportLog.update({
      data: {
        updatedAt: new Date(),
        totalUsers: results.length,
      },
      where: {
        id: logId,
      },
    });
  }

  console.log(`Global Stats`);
  console.log(JSON.stringify(globalStats));

  let masterTime: number, masterEndTime: number;

  masterTime = performance.now();

  for await (const [userIndex, user] of results.entries()) {
    const now = performance.now();
    const userOffset = hasOffset ? offset! + userIndex : null;

    console.log(
      `=== [${user.userId}] Starting with ${user.userName} - ${user.totalSets} (YIB) ===`,
    );

    const start = performance.now();

    let recapId: number | null = null;
    let recapUuid: string | null = null;

    const id = await prisma.brickd_YearInBrickUser.findFirst({
      where: {
        userId: user.userId,
        reportId,
      },
    });

    if (!id) {
      console.log(`🟢 NEW RECORD in brickd_YearInBrickUser`);
      const response = await prisma.brickd_YearInBrickUser.create({
        data: {
          userId: Number(user.userId),
          reportId,
          itemCount: Number(user.totalSets),
          updatedAt: new Date(),
          createdAt: new Date(),
          collectionCount: 0,
          dataUrlStatus: 0,
          dataUrl: "",
        },
      });

      recapId = response.id;
      recapUuid = response.uuid;
    } else {
      recapId = id.id;
      recapUuid = id.uuid;
    }

    const data = await getYearInBricksReview({
      userId: user.userId,
      start: startDate.toISOString(),
      end: endDate.toISOString(),
      stats: globalStats,
    });

    const mediaKey = `${yibYear}/${user.uuid}.json`;

    data.uuid = recapUuid;

    console.log(`Done with Query: ${new Date().toISOString()}`);

    const end = performance.now();

    console.log(`Time: ${end - start}ms`);

    await uploadUserRecaps({
      data: JSON.stringify(data),
      key: mediaKey,
      isYIB: 1,
    });

    console.log(`S3 Upload Complete: ${new Date().toISOString()}`);

    const later = performance.now();

    const timeDiff = (later - now).toFixed(3);

    console.log(`Full Time: ${timeDiff}ms`);

    console.log(`🟡 UPDATE RECORD in brickd_YearInBrickUser`);
    await prisma.brickd_YearInBrickUser.updateMany({
      data: {
        updatedAt: new Date(),
        itemCount: Number(user.totalSets),
        dataUrl: `https://brickd-yib.s3.amazonaws.com/${mediaKey}`,
        timeTaken: parseFloat(timeDiff),
      },
      where: {
        id: recapId,
        userId: user.userId,
      },
    });

    if (logId && userOffset !== null) {
      await prisma.brickd_UserRecapReportLog.update({
        data: {
          updatedAt: new Date(),
          currentOffset: userOffset,
        },
        where: {
          id: logId,
        },
      });
    }
  }

  masterEndTime = performance.now();

  if (logId) {
    console.log(`Log Completed for ${offset}`);

    const timeDiff = (masterEndTime - masterTime).toFixed(3);

    console.log(`Time: ${timeDiff}`);

    await prisma.brickd_UserRecapReportLog.update({
      data: {
        updatedAt: new Date(),
        endTime: new Date(),
        status: "JOBCOMPLETE",
        timeTaken: parseFloat(timeDiff),
      },
      where: {
        id: logId,
      },
    });
  }

  if (hasOffset) {
    const count = await prisma.brickd_UserRecapReportLog.count({
      where: {
        reportId,
        status: { not: "JOBCOMPLETE" },
      },
    });

    if (count === 0) {
      await prisma.brickd_UserRecapReport.update({
        data: {
          status: "COMPLETE",
          endTime: new Date(),
          updatedAt: new Date(),
        },
        where: {
          id: reportId,
        },
      });
    }
  }

  if (logId && hasOffset) {
    console.log(`${offset} 🟢 Complete`);
  }
};

/** ---------- Type guards ---------- */
const isSqsEvent = (event: any): event is { Records: SQSRecord[] } =>
  Array.isArray(event?.Records) &&
  event.Records.length > 0 &&
  event.Records[0].eventSource === "aws:sqs";

const parseApiPayload = (event: any) => {
  // Accept: direct invoke with object, Function URL/API GW with JSON body string
  if (typeof event === "string") return JSON.parse(event);
  if (event?.body && typeof event.body === "string") {
    try {
      return JSON.parse(event.body);
    } catch {
      /* fallthrough */
    }
  }
  return event ?? {};
};

export const runOne = async (event: any, context?: Context) => {
  console.log(`🚧 [DEBUG] 🟢 - Getting Started`);

  console.log(`Event: ${JSON.stringify(event, null, 2)}`);
  console.log(`Context: ${JSON.stringify(context, null, 2)}`);

  let logStreamName: string | null = null;

  if (context && context.logGroupName) {
    logStreamName = context.logStreamName;
  }

  const {
    userId,
    userIds,
    batch,
    offset,
    emails,
    startEmails,
    logId,
    rebuild,
    missingRecaps,
    runStartedAt,
    reportDate,
    incremental,
    reportId,
    isYIB,
    yibYear,
    loopsId,
  }: {
    userId?: number;
    userIds?: number[];
    incremental?: boolean;
    batch?: boolean;
    emails?: boolean;
    startEmails?: boolean;
    offset?: number | null;
    rebuild?: boolean;
    missingRecaps?: boolean;
    runStartedAt?: string;
    reportDate?: string;
    reportId?: number;
    logId?: number;
    isYIB?: number;
    yibYear?: number;
    loopsId: string;
  } = event;

  console.log(`This is batch: ${batch}`);

  if (reportDate) {
    await createRecapReport({
      reportDate,
      isYIB: isYIB || 0,
      yibYear: yibYear || null,
      loopsId,
    });
  } else if (userId && !startEmails && !emails) {
    console.log(`== SINGLE ${userId} ===`);

    console.log(`Passed Report ID: ${reportId || "NOT_PASSED"}`);

    const reportData = reportId
      ? await getReportMedataData({ reportId })
      : await getMostRecentRecapReport();

    if (!reportData) {
      throw new Error("Unable to find Report ID");
    }

    if (reportData.isYIB === 1) {
      await processYearInBricks({
        userId: event.userId,
        reportId: reportData.id,
        logId: null,
        logName: logStreamName,
      });
    } else {
      await processRecap({
        userId: event.userId,
        reportId: reportData.id,
        logId: null,
        missingRecaps,
        logName: logStreamName,
      });
    }
  } else if (batch && !emails) {
    if (!logId || !reportId) {
      throw new Error("Missing LogId / ReportId");
    }

    if (offset === null || offset === undefined) {
      throw new Error("Missing Offset");
    }

    const data = await getReportMetadataFromId({ reportId });

    if (!data) {
      throw new Error("Invalid Report ID");
    } else {
      console.log(`== BATCH ${offset} ===`);

      if (data.isYIB === 1) {
        if (missingRecaps) {
          throw new Error(
            "Missing-only reruns are only supported for user recaps",
          );
        }

        await processYearInBricks({
          reportId,
          logId,
          rebuild,
          offset,
          logName: logStreamName,
        });
      } else {
        await processRecap({
          userIds,
          offset,
          logId,
          reportId,
          rebuild,
          missingRecaps,
          runStartedAt,
          logName: logStreamName,
        });
      }
    }
  } else if (incremental) {
    if (!reportId) {
      throw new Error("Missing ReportId");
    }

    const data = await getReportMetadataFromId({ reportId });

    if (!data) {
      throw new Error("Invalid Report ID");
    } else {
      if (data.isYIB === 1) {
        const report = await prisma.brickd_UserRecapReport.findUniqueOrThrow({
          where: { id: reportId },
        });
        if (report.yibYear === yib2026Year) {
          await kickOffYearInBricks2026(report);
        } else {
          await processYearInBricks({ reportId, logId: null });
        }
      } else {
        await processRecap({ reportId, logId: null });
      }
    }
  } else if (missingRecaps) {
    if (!reportId) {
      console.error(`Missing Report ID`);
    } else {
      console.log("== KICK OFF MISSING USER RECAPS ===");
      await kickOffMissingUserRecaps({ reportId });
    }
  } else if (emails) {
    if (!reportId) {
      throw new Error("Missing ReportId");
    }

    if (userId) {
      console.log(`== Email Single ${userId} ===`);
      await sendSingleEmails({
        reportId,
        userId,
        logId,
        logName: logStreamName,
      });
    } else {
      if (offset === null || offset === undefined) {
        throw new Error("Offset Missing");
      }

      console.log("== Email ===");
      await sendEmails({ reportId, offset, logName: logStreamName, logId });
    }
  } else if (startEmails) {
    if (!reportId) {
      console.error(`Missing Report ID`);
    } else {
      console.log("== KICK OFF TASKS (EMAIL) ===");

      if (userId) {
        console.log(`== Single User: ${userId} ===`);
        await kickOffSingleUserEmails({ reportId, userId });
      } else {
        await kickOffEmails({ reportId });
      }
    }
  } else {
    if (!reportId) {
      console.error(`Missing Report ID`);
    } else {
      console.log("== KICK OFF TASKS ===");
      await kickOffTasks({ reportId, rebuild });
    }
  }
};

export const handler = async (event: any, context?: Context): Promise<any> => {
  console.log("🚧 [DEBUG] 🟢 - Start");
  console.log(`Event: ${JSON.stringify(event, null, 2)}`);
  console.log(`Context: ${JSON.stringify(context, null, 2)}`);

  if (isSqsEvent(event)) {
    console.log(`SQS EVENT`);

    let reportId: number | null = null;
    // SQS path: iterate records and return partial failures
    const failures: { itemIdentifier: string }[] = [];

    for (const rec of event.Records) {
      try {
        const body = safeParse(rec.body);
        reportId = body.reportId;
        await runOne(body, context); // runs one at a time, logs in order
      } catch (err) {
        console.error("Record failed:", rec.messageId, err);
        failures.push({ itemIdentifier: rec.messageId });
      }
    }

    const resp: SQSBatchResponse = { batchItemFailures: failures };
    console.log(`SQS result: ${JSON.stringify(resp)}`);

    if (failures.length !== 0 && reportId) {
      await prisma.brickd_UserRecapReport.update({
        data: {
          status: "ERROR",
          isSendingEmail: 0,
          error: "SEE_LOGS",
          updatedAt: new Date(),
        },
        where: {
          id: reportId,
        },
      });
    }
    return resp;
  } else {
    console.log("manual EVENT");
    // API / manual path
    const payload = parseApiPayload(event);
    try {
      const result = await runOne(payload, context);
      return result; // direct invoke
    } catch (err: any) {
      console.error(err);

      if (payload.reportId) {
        await prisma.brickd_UserRecapReport.update({
          data: {
            status: "ERROR",
            isSendingEmail: 0,
            error: err.message,
            updatedAt: new Date(),
          },
          where: {
            id: payload.reportId,
          },
        });
      }

      throw err; // let direct invoke surface the error
    }
  }
};

function safeParse(s: string) {
  try {
    return JSON.parse(s);
  } catch {
    return {};
  }
}
