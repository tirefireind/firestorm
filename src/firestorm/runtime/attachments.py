"""Shared attachment types and limits for upload storage and Pi delivery."""

import base64
import json
import re
from typing import Any
from uuid import uuid4

IMAGE_SUFFIXES = {"image/png": ".png", "image/jpeg": ".jpg", "image/webp": ".webp", "image/gif": ".gif"}
TEXT_SUFFIXES = dict.fromkeys(
    ".txt .json .yaml .yml .toml .log .diff .patch .star .py .rs .ts .js .sql .csv".split(),
    "text/plain",
) | dict.fromkeys((".md", ".markdown"), "text/markdown")
MAX_ATTACHMENTS = 4
MAX_IMAGE_BYTES = 8 << 20
MAX_IMAGE_TOTAL_BYTES = 16 << 20
MAX_TEXT_BYTES = 512 << 10
IMAGE_ONLY_PROMPT = "See attached images."
IMAGE_SIZE_ERROR = "images must be non-empty and at most 8 MiB each and 16 MiB total"
TEXT_SIZE_ERROR = "text attachments must be at most 512 KiB each"
ATTACHMENT_DELIVERY = re.compile(r"\n<!-- firestorm-delivery: [0-9a-f]{32}(?::([A-Za-z0-9_-]{1,8192}))? -->", re.ASCII)
ATTACHED_FILE_END = "\n</attached_file>"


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


def attachment_refs(refs: object) -> list[dict[str, object]]:
    """Saved attachments a launch hands its first prompt: each a content-addressed artifact, by reference."""
    if not isinstance(refs, list) or len(refs) > MAX_ATTACHMENTS:
        raise ValueError(f"attach up to {MAX_ATTACHMENTS} files")
    checked = []
    for ref in refs:
        if not isinstance(ref, dict) or set(ref) != {"id", "name", "mime_type", "size", "sha256"}:
            raise ValueError("an attachment is an id, name, mime_type, size and sha256")
        mime, digest, name, size = ref["mime_type"], ref["sha256"], ref["name"], ref["size"]
        if not isinstance(ref["id"], str):
            raise ValueError("an attachment names a saved artifact by its content hash")
        suffix = IMAGE_SUFFIXES.get(mime) if isinstance(mime, str) else None
        if suffix is None and isinstance(mime, str):
            suffix = next(
                (key for key, value in TEXT_SUFFIXES.items() if value == mime and ref["id"].endswith(key)), None
            )
        if (
            suffix is None
            or not isinstance(digest, str)
            or len(digest) != 64
            or any(c not in "0123456789abcdef" for c in digest)
            or ref["id"] != digest + suffix
            or not isinstance(name, str)
            or not 0 < len(name) <= 180
            or type(size) is not int
            or not 0 <= size <= MAX_IMAGE_BYTES
        ):
            raise ValueError("an attachment names a saved artifact by its content hash")
        checked.append(dict(ref))
    return checked


def prompt_with_attachment_refs(prompt: str, visible: str, refs: list[dict[str, Any]]) -> str:
    """Carry references (not bytes or arbitrary URLs) through Pi's own saved user message."""
    assert prompt.startswith(visible)
    payload = [len(visible), [{key: value for key, value in ref.items() if key != "url"} for ref in refs]]
    encoded = base64.urlsafe_b64encode(json.dumps(payload, ensure_ascii=False).encode()).decode().rstrip("=")
    return f"{prompt}\n<!-- firestorm-delivery: {uuid4().hex}:{encoded} -->"


def attached_prompt(text: str) -> tuple[str, list[dict[str, Any]]] | None:
    # Pi may add a resize hint past the marker; the outer marker is the last one.
    matches = list(ATTACHMENT_DELIVERY.finditer(text))
    if not matches or (encoded := matches[-1][1]) is None:
        return None
    marker = matches[-1]
    try:
        visible_end, refs = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
        if type(visible_end) is not int or not 0 <= visible_end <= marker.start():
            return None
        refs = attachment_refs(refs)
    except (ValueError, TypeError, RecursionError):
        return None
    if not refs:
        return None
    return text[:visible_end], [{**ref, "url": f"/api/artifacts/{ref['id']}"} for ref in refs]
