# Badges Earned

Read the top-level `badges` object in the 2026 Year in Bricks JSON report.
Add it as an optional field to the client’s `schemaVersion: 1` parser so it
can also read snapshots from before this story was added.

## JSON shape

```json
{
  "schemaVersion": 1,
  "year": 2026,
  "badges": {
    "count": 2,
    "challengeCount": 1,
    "recentBadges": [
      {
        "uuid": "73d3aedf-6d00-406d-8da8-481e3cf6b9df",
        "name": "10 Sets Built",
        "challengeName": "Set Builder",
        "imageUrl": "https://example.com/badges/10-sets-built.png"
      },
      {
        "uuid": "c8deb36f-8e82-4a31-b88a-d673baf7f287",
        "name": "5 Sets Built",
        "challengeName": "Set Builder",
        "imageUrl": "https://example.com/badges/5-sets-built.png"
      }
    ]
  }
}
```

| Field            | Type                | Meaning                                                                                                                                                             |
| ---------------- | ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `count`          | Nonnegative integer | Number of distinct badge levels earned during the user’s local 2026 reporting window.                                                                               |
| `challengeCount` | Nonnegative integer | Number of distinct challenges those badge levels belong to.                                                                                                         |
| `recentBadges`   | Array               | Up to six of the earned levels, ordered from newest to oldest. Each entry has a badge level `uuid`, `name`, and `challengeName`. The `imageUrl` string is optional. |

Each level counts once, using the latest award for that level during the window
to determine its position. The totals include every qualifying level and
challenge. Artwork comes from the level when available, then from its parent
challenge.

## Display

- Show a headline such as **You earned 2 badges across 1 challenge.**
- Use the supplied order for the badge artwork. Feature a single earned badge
  on its own and use the badge name when its artwork is unavailable.
- Skip the story when `badges` is absent or `count` is zero. A report with no
  earned badges sends `{ "count": 0, "challengeCount": 0, "recentBadges": [] }`.
