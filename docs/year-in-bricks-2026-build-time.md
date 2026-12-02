# Build Time Placement

Read `numbers.buildTime.placement` to show where a user's total logged build
time ranks. The fields are optional for clients reading older
`schemaVersion: 1` reports.

```json
{
  "numbers": {
    "buildTime": {
      "sum": 184220,
      "total": 14,
      "placement": {
        "rank": 23,
        "tiedBuilders": 2,
        "totalBuilders": 1200,
        "rankedSeconds": 184200,
        "topPercent": 2
      }
    }
  }
}
```

`sum` is total elapsed seconds and `total` is the number of completed builds
that contributed time. `rankedSeconds` sums individual durations from 60 seconds
through 72 hours, inclusive. The displayed personal totals include all positive
logged durations. Builders with any qualifying time participate, including
builders who do not receive a recap. Each user's total uses their local
reporting window.

The longest total ranks first. Builders with the same total share a rank, and
`tiedBuilders` includes the report's user. `topPercent` includes everyone at
or above that total, rounded up using
`Math.ceil(100 * (rank - 1 + tiedBuilders) / totalBuilders)`.

Show **Top 2% for logged build time** for the example above. Show the logged
time on its own when `placement` is absent. Placement can be absent when a user
has zero qualifying time or their qualifying total has changed since the
community snapshot.
