# photos

Upload a picture; a job in the queue `thumbnails` makes a 256 px thumbnail.

| Route | What it does |
|---|---|
| `POST /api/photos` `{"name": "cat.jpg", "image_base64": "…"}` | keeps the original, queues the thumbnail |
| `GET /api/photos` | every photo and its status |
| `GET /api/photos/:id/thumbnail` | a link to the thumbnail, valid 10 minutes |

A Python worker on iii's `storage`, `queue` and `state` workers. Run it with `iii compose --up`.
