# Minifigures Added

Read the top-level `minifigures` object in the 2026 Year in Bricks report.
Treat it as optional in the `schemaVersion: 1` parser so older reports
still load.

## JSON shape

```json
{
  "minifigures": {
    "totalAdded": 12,
    "uniqueAdded": 8,
    "exclusiveAdded": 2,
    "recentMinifigures": [
      {
        "uuid": "b5ca4a96-fc4d-4d1e-b0a1-c7bad10058f7",
        "figureNumber": "fig-001234",
        "name": "Space Explorer",
        "quantityAdded": 3,
        "figureImageUrl": "https://example.com/minifigures/fig-001234.png"
      }
    ]
  }
}
```

| Field                                | Meaning                                                                                    |
| ------------------------------------ | ------------------------------------------------------------------------------------------ |
| `totalAdded`                         | Total copies across qualifying collection entries, including duplicates.                   |
| `uniqueAdded`                        | Number of distinct catalog minifigures across those entries.                               |
| `exclusiveAdded`                     | Number of those distinct minifigures listed in exactly one catalog set.                    |
| `recentMinifigures`                  | Up to six distinct minifigures, ordered by their latest qualifying addition, newest first. |
| `recentMinifigures[].quantityAdded`  | Total copies of that minifigure across its qualifying entries.                             |
| `recentMinifigures[].figureImageUrl` | Optional artwork URL.                                                                      |

Each count is a nonnegative integer. The reporting window uses the user's
time zone. The query uses each entry's `addedAt` when available, then
`createdAt`. It sums current quantities on qualifying entries in owned
minifigure collections. Wishlist entries, test collections, and lists
are excluded.

## Display

Lead with **You added 12 minifigures, including 8 unique figures.** If
`exclusiveAdded` is positive, show how many appeared in only one catalog set.
Use the supplied order for the recent additions. Skip the story when
`minifigures` is absent or `totalAdded` is zero. A report with no qualifying
entries sends three zero counts and an empty `recentMinifigures` array.
