# Wishlist Additions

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
        "setImageUrl": "https://d1vkkzx0dvroko.cloudfront.net/910049-1/main.jpg"
      }
    ]
  }
}
```

`addedSets` uses the same card fields as `numbers.builtSets`. It contains up
to 10 distinct catalog sets with usable artwork, ordered by their latest
qualifying wishlist addition in the user's local reporting window. The list
includes sets added directly to a wishlist and sets moved into one.

Use `setsAdded` and `setsAcquired` as the totals. The card list can be shorter
because the report shows one card per catalog set, requires artwork, and caps
the list at 10. When the field is missing or empty, the client can display
the counts on their own.
