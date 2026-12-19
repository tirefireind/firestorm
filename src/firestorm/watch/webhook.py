"""Project-scoped webhook ingress, ending at a durable event receipt."""

from __future__ import annotations

import hashlib
import hmac
import os
import re
import sqlite3
from pathlib import Path
from typing import TYPE_CHECKING, Any

from starlette.concurrency import run_in_threadpool
from starlette.datastructures import Headers
from starlette.requests import Request
from starlette.responses import JSONResponse

from firestorm.bundles.manifest import Bundle
from firestorm.bundles.reconcile import project_clone_id, reconcile_status
from firestorm.bundles.webhooks import WebhookBinding, find_webhook, read_pinned_bundle
from firestorm.watch import commands
from firestorm.watch.config import resolve_credential

if TYPE_CHECKING:
    from firestorm.store import Store

MAX_BODY_BYTES = 1024 * 1024
_EVENT_HEADER = re.compile(r"[a-zA-Z0-9_.-]{1,80}")


def _event_headers(headers: Headers) -> dict[str, str]:
    """Persist bounded event names only, never credentials or arbitrary HTTP headers."""
    found = {}
    for key in ("x-forgejo-event", "x-gitea-event", "x-github-event"):
        values = headers.getlist(key)
        if len(values) == 1 and _EVENT_HEADER.fullmatch(values[0]):
            found[key] = values[0]
    return found


def _reconciled_bundle(instance: Path, project: dict[str, Any]) -> Bundle | None:
    """Read this project's trusted snapshot, never a globally named active flowset pointer."""
    if project.get("error") or not project.get("stormfile_path"):
        return None
    state = reconcile_status(instance).get(project["name"], {})
    if (
        not isinstance(state, dict)
        or state.get("status") != "installed"
        or state.get("stormfile_path") != project["stormfile_path"]
        or state.get("forge") != project["forge"].rstrip("/")
        or state.get("clone_id") != project_clone_id(project)
        or state.get("trusted_ref") != project["trusted_ref"]
        or not isinstance(manifest_id := state.get("manifest_id"), str)
    ):
        return None
    return read_pinned_bundle(instance, manifest_id)


async def receive(request: Request, store: Store, instance: Path | None) -> JSONResponse:
    if instance is not None and (project := store.project(request.path_params["project"])) is not None:
        try:
            bundle = _reconciled_bundle(instance, project)
            found = (
                find_webhook(
                    bundle,
                    project=project["name"],
                    forge=project["forge"].rstrip("/"),
                    name=request.path_params["name"],
                )
                if bundle
                else None
            )
        except (OSError, ValueError, KeyError, TypeError):
            return JSONResponse({"error": "webhook policy unavailable"}, status_code=503)
        if found is not None:
            return await accept(request, store, instance, found[0])
    return JSONResponse({"error": "unknown webhook"}, status_code=404)


def authorized(mode: str, secret: str, body: bytes, headers: Headers) -> bool:
    """Check only the declared mode; no missing-secret or alternate-mode fallback."""
    if not secret:
        return False
    key = secret.encode()
    if mode == "bearer":
        values = headers.getlist("authorization")
        if len(values) != 1:
            return False
        scheme, _, token = values[0].partition(" ")
        return scheme.lower() == "bearer" and hmac.compare_digest(token.encode("latin-1"), key)
    if mode == "hmac_sha256":
        expected = hmac.new(key, body, hashlib.sha256).hexdigest().encode("ascii")
        # Forgejo sends all three aliases together. Every supplied alias must verify
        # in its own wire format; repeated values for a single header are ambiguous.
        seen = False
        for name, prefix in (
            ("x-hub-signature-256", b"sha256="),
            ("x-forgejo-signature", b""),
            ("x-gitea-signature", b""),
        ):
            values = headers.getlist(name)
            if values:
                if len(values) != 1 or not hmac.compare_digest(values[0].encode("latin-1"), prefix + expected):
                    return False
                seen = True
        return seen
    return False


async def accept(request: Request, store: Store, instance: Path, bound: WebhookBinding) -> JSONResponse:
    """Authenticate bytes against the resolved binding, then commit before signaling the dispatcher."""
    payload = bytearray()
    async for chunk in request.stream():
        if len(payload) + len(chunk) > MAX_BODY_BYTES:
            return JSONResponse({"error": "webhook payload too large"}, status_code=413)
        payload.extend(chunk)
    body = bytes(payload)
    try:
        secret = await run_in_threadpool(resolve_credential, bound.credential, os.environ)
    except ValueError:
        return JSONResponse({"error": "webhook credential unavailable"}, status_code=503)
    if not authorized(bound.verify, secret, body, request.headers):
        return JSONResponse({"error": "webhook authentication failed"}, status_code=401)
    try:
        event_id = store.record_ingress_event(
            project=bound.project,
            forge=bound.forge,
            source=bound.source,
            manifest_id=bound.manifest_id,
            payload=body,
            headers=_event_headers(request.headers),
        )
    except sqlite3.Error:
        return JSONResponse({"error": "webhook receipt unavailable"}, status_code=503)
    commands.wake_dispatcher(instance)
    return JSONResponse({"event_id": event_id}, status_code=202)
