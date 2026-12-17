"""Shared attachment types and limits for upload storage and Pi delivery."""

IMAGE_SUFFIXES = {"image/png": ".png", "image/jpeg": ".jpg", "image/webp": ".webp", "image/gif": ".gif"}
TEXT_SUFFIXES = dict.fromkeys(
    ".txt .json .yaml .yml .toml .log .diff .patch .star .py .rs .ts .js .sql .csv".split(),
    "text/plain",
) | dict.fromkeys((".md", ".markdown"), "text/markdown")
MAX_ATTACHMENTS = 4
MAX_IMAGE_BYTES = 8 << 20
MAX_IMAGE_TOTAL_BYTES = 16 << 20
MAX_TEXT_BYTES = 512 << 10
IMAGE_SIZE_ERROR = "images must be non-empty and at most 8 MiB each and 16 MiB total"
TEXT_SIZE_ERROR = "text attachments must be at most 512 KiB each"


def decode_text(data: bytes) -> str:
    if len(data) > MAX_TEXT_BYTES:
        raise ValueError(TEXT_SIZE_ERROR)
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("text attachments must contain valid UTF-8 text") from exc
    # NUL and other binary control bytes can be valid UTF-8 too. Allow ordinary text whitespace.
    if any((ord(char) < 32 and char not in "\t\n\r\f") or 127 <= ord(char) <= 159 for char in text):
        raise ValueError("text attachments must contain valid UTF-8 text, not binary data")
    return text
