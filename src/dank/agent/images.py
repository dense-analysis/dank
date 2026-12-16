"""Decode a single raster frame and remove metadata before model input."""

import base64
import binascii
from io import BytesIO
from pathlib import Path

from PIL import Image, ImageOps

from dank.errors import InvalidInput
from dank.thumbnails import MAX_THUMBNAIL_PIXELS

# Low-detail vision inputs fit in a single small tile at this size.
# https://developers.openai.com/api/docs/guides/images-vision
IMAGE_EDGE = 512
MAX_ASSET_BYTES = 20 * 1024 * 1024
MAX_UPLOAD_CHARS = 800_000


def thumbnail(source: BytesIO | Path) -> str:
    try:
        with Image.open(
            source, formats=("JPEG", "PNG", "WEBP", "GIF", "AVIF"),
        ) as im:
            if im.width * im.height > MAX_THUMBNAIL_PIXELS:
                raise InvalidInput("The image dimensions are too large.")

            im.thumbnail((IMAGE_EDGE, IMAGE_EDGE), Image.Resampling.LANCZOS)
            rgb = ImageOps.exif_transpose(im).convert("RGB")
            buffer = BytesIO()
            rgb.save(buffer, format="JPEG", quality=65)
    except InvalidInput:
        raise
    except (Image.DecompressionBombError, OSError, ValueError):
        raise InvalidInput(
            "Use a readable JPEG, PNG, WebP, GIF or AVIF image.",
        ) from None

    return "data:image/jpeg;base64," + base64.b64encode(
        buffer.getvalue(),
    ).decode("ascii")


def uploaded_image(encoded: str) -> str:
    if len(encoded) > MAX_UPLOAD_CHARS:
        raise InvalidInput("The image attachment is too large.")

    try:
        data = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError):
        raise InvalidInput("The image attachment is invalid.") from None

    return thumbnail(BytesIO(data))
