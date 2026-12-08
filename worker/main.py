"""photos: originals and thumbnails in two buckets, the thumbnail job in a queue, each photo in state."""

import base64
import binascii
import io
import os
import signal
import threading
import uuid

from iii import CallAction, register_worker
from PIL import Image

iii = register_worker(os.environ["III_URL"])
MAX_BYTES = 5_000_000


def reply(status_code, body):
    return {"status_code": status_code, "body": body}


async def call(function_id, payload):
    return await iii.call_async({"function_id": function_id, "payload": payload})


async def upload(request):
    body = request.get("body") or {}
    data = body.get("image_base64")
    if not isinstance(data, str):
        return reply(400, {"error": 'send {"name": "cat.jpg", "image_base64": "..."}'})
    try:
        raw = base64.b64decode(data, validate=True)
    except binascii.Error:
        return reply(400, {"error": "image_base64 is not base64"})
    if len(raw) > MAX_BYTES:
        return reply(413, {"error": "pictures are 5 MB at most"})
    photo_id = uuid.uuid4().hex
    await call(
        "storage::putObject",
        {"bucket": "originals", "key": photo_id, "body_base64": data, "content_type": "application/octet-stream"},
    )
    photo = {"id": photo_id, "name": body.get("name") or photo_id, "status": "queued"}
    await call("state::set", {"scope": "photos", "key": photo_id, "value": photo})
    await iii.call_async(
        {
            "function_id": "photos::thumbnail",
            "payload": {"id": photo_id},
            "action": CallAction.Enqueue(queue="thumbnails"),
        }
    )
    return reply(202, photo)


async def thumbnail(job):
    photo_id = job["id"]
    original = await call("storage::getObject", {"bucket": "originals", "key": photo_id})
    image = Image.open(io.BytesIO(base64.b64decode(original["body_base64"])))
    image.thumbnail((256, 256))
    out = io.BytesIO()
    image.convert("RGB").save(out, format="JPEG", quality=85)
    await call(
        "storage::putObject",
        {
            "bucket": "thumbs",
            "key": f"{photo_id}.jpg",
            "body_base64": base64.b64encode(out.getvalue()).decode(),
            "content_type": "image/jpeg",
        },
    )
    photo = await call("state::get", {"scope": "photos", "key": photo_id}) or {"id": photo_id}
    photo.update({"status": "ready", "width": image.width, "height": image.height})
    await call("state::set", {"scope": "photos", "key": photo_id, "value": photo})
    return photo


async def list_photos(_request):
    return reply(200, {"photos": await call("state::list", {"scope": "photos"}) or []})


async def thumbnail_url(request):
    photo_id = (request.get("path_params") or {}).get("id")
    photo = await call("state::get", {"scope": "photos", "key": photo_id})
    if not photo or photo.get("status") != "ready":
        return reply(404, {"error": "no thumbnail yet"})
    signed = await call(
        "storage::presignUrl",
        {"bucket": "thumbs", "key": f"{photo_id}.jpg", "method": "GET", "expires_in_seconds": 600},
    )
    return reply(200, signed)


iii.register_function("photos::upload", upload)
iii.register_function("photos::thumbnail", thumbnail)
iii.register_function("photos::list", list_photos)
iii.register_function("photos::thumbnail-url", thumbnail_url)

for method, path, target in [
    ("POST", "/photos", "photos::upload"),
    ("GET", "/photos", "photos::list"),
    ("GET", "/photos/:id/thumbnail", "photos::thumbnail-url"),
]:
    iii.observe({"function_id": "http::on-request", "args": {"method": method, "path": path}}, target)

stop = threading.Event()
signal.signal(signal.SIGTERM, lambda *_: stop.set())
print("photos worker ready", flush=True)
stop.wait()
iii.shutdown()
