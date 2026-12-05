"""Optional, restartable owner-attention delivery from the dispatcher."""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from urllib import error, request
from urllib.parse import urlsplit

from firestorm.store import Store


def validate_notification_url(value: str, *, console: bool = False) -> str:
    if not isinstance(value, str) or len(value) > 2048:
        raise ValueError("notification URL must be bounded text")
    parsed = urlsplit(value)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.fragment
    ):
        raise ValueError("notification URL must be an HTTP(S) URL without credentials or a fragment")
    if console and (parsed.query or parsed.path not in {"", "/"}):
        raise ValueError("notification console URL must be an origin")
    return value.rstrip("/") if console else value


class _NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class NotificationDelivery:
    """Send frozen webhook payloads with a stable ID and bounded retry delay."""

    def __init__(self, store: Store, *, webhook_url: str, console_url: str, job_ids: tuple[str, ...] = ()) -> None:
        self.store = store
        self.webhook_url = validate_notification_url(webhook_url)
        self.console_url = validate_notification_url(console_url, console=True)
        self.job_ids = job_ids
        destination = json.dumps([self.webhook_url, self.console_url], separators=(",", ":"))
        self.channel = "webhook:" + hashlib.sha256(destination.encode()).hexdigest()[:16]

    def _post(self, payload: str, notification_id: str) -> None:
        outgoing = request.Request(
            self.webhook_url,
            data=payload.encode(),
            method="POST",
            headers={"Content-Type": "application/json", "Idempotency-Key": notification_id},
        )
        with request.build_opener(_NoRedirect()).open(outgoing, timeout=5) as response:
            if not 200 <= response.status < 300:
                raise RuntimeError(f"http_{response.status}")
            response.read(1)

    async def run_once(self, *, now: int | None = None) -> list[dict[str, str | int]]:
        now = int(time.time()) if now is None else now
        job_ids = self.job_ids or tuple(row["id"] for row in self.store.jobs(include_conversations=True))
        self.store.enqueue_external_questions(channel=self.channel, console_url=self.console_url, job_ids=job_ids)
        self.store.enqueue_external_incidents(channel=self.channel, console_url=self.console_url, job_ids=job_ids)
        rows = self.store.pending_external_notifications(channel=self.channel, job_ids=job_ids, now=now, limit=4)

        async def send(row) -> str | None:
            try:
                await asyncio.to_thread(self._post, row["payload"], row["id"])
            except error.HTTPError as exc:
                return f"http_{exc.code}"
            except (error.URLError, OSError, TimeoutError, RuntimeError) as exc:
                return type(exc).__name__
            return None

        outcomes = await asyncio.gather(*(send(row) for row in rows))
        results = []
        for row, reason in zip(rows, outcomes, strict=True):
            if reason is None:
                self.store.record_external_notification_attempt(row["id"], delivered=True)
                results.append({"notification_id": row["id"], "state": "delivered"})
                continue
            delay = min(3600, 30 * (2 ** min(row["attempts"], 7)))
            self.store.record_external_notification_attempt(
                row["id"], delivered=False, next_attempt_at=now + delay, error=reason
            )
            results.append({"notification_id": row["id"], "state": "retry", "retry_seconds": delay})
        return results
