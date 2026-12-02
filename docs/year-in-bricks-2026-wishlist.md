# Wishlist Additions and Acquisitions

Read `wishlist.addedSets` in the 2026 Year in Bricks report. Treat the field
as optional in the `schemaVersion: 1` parser so older reports still load.

## JSON shape

```json
{
  "wishlist": {
    "setsAdded": 3,
    "setsAcquired": 1,
    "addedSets": [
      {
        "uuid": "3f3c266c-0f5e-4b5b-94c0-c8208e25637e",
        "setNumber": "910049-1",
        "name": "Adventure in Transylvania",
        "setImageUrl": "https://d1vkkzx0dvroko.cloudfront.net/910049-1/main.jpg",
        "isPending": true
      }
    ]
  }
}
```

`addedSets` uses the same artwork fields as `numbers.builtSets`. It contains up
to 10 distinct catalog sets with usable artwork from wishlist additions and
acquisitions in the user's local reporting window. Sets are ordered by their
latest qualifying wishlist event. A set added and acquired in the same year
appears once.

`isPending` is `true` when the user still has an entry for that set on a
wishlist when the report is generated. A set can become pending again if
the user adds it after acquiring it. Treat the flag as optional for older
reports and show the Pending label only when it is `true`.

Use `setsAdded` and `setsAcquired` as the totals. The card list is capped at 10
and requires a matching catalog set with artwork. For older acquisition logs
that only store a deleted item ID, the report can infer a match from an owned
collection entry or collection-add activity for the same user within 10 seconds.
Logs with zero or multiple candidate sets contribute to `setsAcquired` only.
When the field is missing or empty, the client can display the counts on their own.
