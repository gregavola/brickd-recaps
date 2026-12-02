# brickd-recaps

A job that generates User Recaps on a Monthly Basis for Users

## 2026 Year in Bricks

With the generated Prisma client, `DATABASE_URL`, `UPSTASH_REDIS_REST_URL`,
and `UPSTASH_REDIS_REST_TOKEN` configured, generate one user's report locally.
The CLI saves `year-in-bricks-2026-123.json` in the current directory, prints
the same JSON to stdout, and logs when each query starts, finishes, or fails
on stderr. Finished and failed queries include the elapsed time. The CLI also
logs Redis cache hits and the saved file path. It only reads PostgreSQL and
fills Redis when the community snapshot is missing or explicitly refreshed.
If the Prisma client was built for Lambda, regenerate it locally with
`npm run prisma:generate`.

```sh
npm run --silent yib:2026 -- --user-id 123
npm run --silent yib:2026 -- --user-id 123 --output ./preview.json
```

`numbers.builtSets` lists up to 10 distinct catalog sets with usable artwork,
ordered by their latest qualifying completion in the user's reporting window.
`themes.topThemes` groups distinct sets completed in the reporting window by
`brickd_ParentTheme` through `brickd_ParentThemeItems`. Each set counts once
per mapped parent, and each entry uses the parent theme's name.
`media.topPosts` ranks public uploads created in the user's reporting window
by their lifetime non-bot views.
See the [build timeline contract](docs/year-in-bricks-2026-build-timeline.md) for
the `buildTimeline` story.
See the [badges contract](docs/year-in-bricks-2026-badges.md) for the
`badges` story.

### Publishing with Lambda

Pass Lambda the ID of an existing `brickd_UserRecapReport` with `isYIB = 1`
and `yibYear = 2026` to queue the batch.

```json
{ "reportId": 456 }
```

The SQS worker publishes to `brickd-yib/2026/<user-uuid>.json` and records the
URL in `brickd_YearInBrickUser`. The batch includes active users with at least
two set entries or five minifig entries in their local 2026 reporting window.
Repeat the same invocation to resume a partial queue submission. Set
`"rebuild": true` in the event to start a fresh run for the saved audience,
including when a previous attempt still shows as running.

Per-user Lambda logs include `userTimeZone`, `userLocalStart`, and
`userLocalEndExclusive` with UTC offsets. `prismaUtcStart` and
`prismaUtcEndExclusive` show the corresponding database query bounds.

### Community placement

The first request computes community totals and placement and saves them in
Redis at `global-yib-stats:2026:v1`. CLI and Lambda runs share that snapshot.
If you generated a preview during the year, refresh community placement before
publishing the final batch, after the reporting window has closed in all time zones.

```sh
npm run yib:2026 -- --refresh-community
```
