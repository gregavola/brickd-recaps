# Your builds by release year

The 2026 Year in Bricks report includes an optional top-level `buildTimeline`
object in `schemaVersion: 1`. Add the field to the client’s report parser and
use it to render the story. Skip the story when the field is absent.

## JSON shape

```json
{
  "schemaVersion": 1,
  "year": 2026,
  "buildTimeline": {
    "oldestReleaseYear": 2009,
    "newestReleaseYear": 2026,
    "builtSetCount": 50,
    "currentYearBuiltSetCount": 41,
    "oldestSet": {
      "uuid": "4681179a-feee-4419-8d18-e01336ed65df",
      "setNumber": "21004-1",
      "name": "Solomon R. Guggenheim Museum",
      "setImageUrl": "https://cdn.rebrickable.com/media/sets/21004-1/15192.jpg"
    }
  }
}
```

| Field                      | Type                | Meaning                                                                                                                                                                             |
| -------------------------- | ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `oldestReleaseYear`        | Integer             | Earliest catalog release year among the sets built.                                                                                                                                 |
| `newestReleaseYear`        | Integer             | Latest catalog release year among the sets built.                                                                                                                                   |
| `builtSetCount`            | Positive integer    | Number of distinct catalog sets built with a known release year through 2026.                                                                                                       |
| `currentYearBuiltSetCount` | Nonnegative integer | How many of those sets were released in the report year.                                                                                                                            |
| `oldestSet`                | Optional object     | One built set from `oldestReleaseYear`, chosen by lowest catalog ID when several qualify. Its `uuid`, `setNumber`, and `name` are strings. `setImageUrl` is an optional URL string. |

The report counts sets completed during the user’s local 2026 reporting window.
Multiple copies and rebuilds of the same catalog edition count once. Sets
without a completion, sets with unknown release years, and sets released after
2026 are excluded. The report emits `buildTimeline` when at least one set
qualifies.

## Display

- Subtract `oldestReleaseYear` from `newestReleaseYear` for the headline span.
  The example reads **You built across 17 years of LEGO releases, from 2009 to 2026.** When both years match, show the number of sets built from that release
  year instead.
- Use `oldestSet.name` and `oldestSet.setImageUrl` for the oldest-build
  spotlight. Keep the year span visible when the set details or image are absent.
- Calculate the current-year share with
  `Math.round(100 * currentYearBuiltSetCount / builtSetCount)`. The example
  reads **41 of your 50 sets were 2026 releases (82%).**
