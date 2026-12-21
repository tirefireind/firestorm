"""Synchronous, host-bound effects for digest-pinned workflow coroutines."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Callable, Iterator, Mapping, Sequence
from collections.abc import Set as AbstractSet
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Protocol

from firestorm._watch_queries import Queries

from firestorm.plugins.documents import (
    DocumentStore,
    canonical_json,
    utc_timestamp,
    validate_json,
)
from firestorm.plugins.embeddings import EmbeddingCache, text_sha256
from firestorm.plugins.protocol import MAX_COROUTINE_FUTURES, HostAccess
from firestorm.plugins.registry import PLUGINS
from firestorm.plugins.values import valid_key
from firestorm.plugins.vectors import unit_vector

_DOC_METHODS = {"docs_put": "put", "docs_get": "get", "docs_query": "query", "docs_patch": "patch"}
WORKFLOW_HOST_GRANTS = frozenset(PLUGINS.signatures[name].grant for name in (*_DOC_METHODS, "embed"))
SYNC_REPLAY_LIMIT = MAX_COROUTINE_FUTURES + 1


def _unavailable() -> dict:
    return {"status": "unavailable", "embedding_space": None, "vectors": []}


class EmbeddingBackend(Protocol):
    @property
    def space(self) -> str: ...

    def embed(self, texts: Sequence[str]) -> list[tuple[float, ...]] | None: ...


class WorkflowHostEffects:
    """SQL operations and their receipts commit together on an idle dispatch connection.

    HTTP cannot participate in a SQLite commit. Reserve its key durably before the
    first possible call; an interrupted reservation settles unavailable instead of
    making a second call. No actor/publication authority is carried by this runner.
    """

    def __init__(
        self,
        db: sqlite3.Connection,
        access: HostAccess,
        run_id: str,
        now: datetime,
        embedding_backend: Callable[[], EmbeddingBackend | None],
    ) -> None:
        self.db, self.q, self.access = db, Queries(db), access
        self.run_id, self.clock, self.now = run_id, now, utc_timestamp(now)
        self._backend = embedding_backend
        self._cache = EmbeddingCache(db)

    def _bind(self, *, write: bool = False) -> None:
        if not self.access.storm_id:
            raise PermissionError("workflow host effects require a host-bound storm")
        row = self.q.bind_workflow_host_run(run_id=self.run_id, storm_id=self.access.storm_id)
        if row is None:
            raise PermissionError("workflow host effects require a run owned by the bound storm")
        if write and row.state not in ("running", "held"):
            raise PermissionError("terminal workflow runs cannot execute host effects")

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        if self.db.in_transaction:
            raise RuntimeError("workflow host effects require an idle dispatch connection")
        with self.db:
            self.q.begin_workflow_host_write()
            self._bind(write=True)
            yield

    def _fingerprint(self, key: str, request: dict) -> tuple[str, str]:
        if not valid_key(key) or not isinstance(request, dict) or request.keys() != {"effect", "args"}:
            raise ValueError("invalid workflow host effect request")
        name, args = request["effect"], request["args"]
        if name not in _DOC_METHODS and name != "embed":
            raise ValueError("unsupported workflow host effect")
        signature = PLUGINS.signatures[name]
        signature.check_access(self.access)
        if not isinstance(args, dict) or args.keys() != set(signature.inputs):
            raise ValueError(f"invalid inputs for {name}")
        validate_json(args, max_depth=40)
        return name, hashlib.sha256(canonical_json(request).encode()).hexdigest()

    @staticmethod
    def _verify(row: Any, key: str, name: str, digest: str) -> None:
        if (row.effect_name, row.request_hash) != (name, digest):
            raise ValueError(f"flow reused host future {key} with different inputs")

    def advance(self, plan: Mapping, settled: dict, *, actor_keys: AbstractSet[str] = frozenset()) -> None:
        """Verify the requested prefix before doing any new work; fill synchronous results in place."""
        self._bind()
        journal = {row.future_key: row for row in self.q.host_effect_fingerprints(run_id=self.run_id)}
        requests = plan.get("host_effects", {})
        if (actor_keys | plan["actors"].keys()) & (journal.keys() | requests.keys()):
            raise ValueError("actor and host effects cannot share a future key")
        fingerprints = {key: self._fingerprint(key, request) for key, request in requests.items()}
        omitted = journal.keys() - requests.keys()
        if requests.keys() - journal.keys():
            if omitted:
                raise ValueError("flow replay omitted a previously declared host future before requesting a new one")
            if actor_keys - plan["actors"].keys():
                raise ValueError(
                    "flow replay omitted a previously declared actor future before requesting a host effect"
                )
        for key, (name, digest) in fingerprints.items():
            if key in journal:
                self._verify(journal[key], key, name, digest)
        for key, (name, digest) in fingerprints.items():
            if key not in settled:
                row = self._row(key) if key in journal else None
                settled[key] = self._settle(key, name, digest, requests[key]["args"], row)

    def require_complete_prefix(self, plan: Mapping) -> None:
        self._bind()
        if any(
            row.future_key not in plan.get("host_effects", {})
            for row in self.q.host_effect_fingerprints(run_id=self.run_id)
        ):
            raise ValueError("flow replay omitted a previously declared host future")

    def _insert(self, key: str, name: str, digest: str, receipt_json: str | None) -> None:
        self.q.insert_host_effect_receipt(
            run_id=self.run_id,
            future_key=key,
            effect_name=name,
            request_hash=digest,
            receipt_json=receipt_json,
            settled_at=self.now if receipt_json is not None else None,
        )

    def _record_receipt(self, key: str, name: str, digest: str, receipt: dict) -> dict:
        encoded = canonical_json(receipt)
        self._insert(key, name, digest, encoded)
        return self._decode_receipt(name, encoded)

    def _row(self, key: str) -> Any:
        return self.q.host_effect_receipt(run_id=self.run_id, future_key=key)

    def _decode_receipt(self, name: str, receipt_json: str) -> dict:
        # Starlark observes dict order, so even the first settlement must decode
        # the same canonical JSON used on replay.
        receipt = json.loads(receipt_json)
        if name != "embed" or receipt["status"] != "ok":
            return receipt
        space = receipt["embedding_space"]
        vectors = []
        for text_hash in receipt["text_hashes"]:
            vector = self._cache.get(space, text_hash)
            if vector is None:
                raise ValueError("settled embedding receipt references a missing cache vector")
            vectors.append(list(vector))
        return {"status": "ok", "embedding_space": space, "vectors": vectors}

    def _settle(self, key: str, name: str, digest: str, args: dict, row: Any) -> dict:
        if row is not None and row.status == "settled":
            return self._decode_receipt(name, row.receipt_json)
        if name == "embed":
            return self._embed(key, digest, **args)
        with self._transaction():
            row = self._row(key)
            if row is not None:
                self._verify(row, key, name, digest)
                return self._decode_receipt(name, row.receipt_json)
            docs = DocumentStore(self.q, self.access, self.run_id, self.clock)
            receipt = getattr(docs, _DOC_METHODS[name])(**args)
            return self._record_receipt(key, name, digest, receipt)

    def _finish_embed(self, key: str, receipt: dict) -> dict:
        encoded = canonical_json(receipt)
        if (
            self.q.settle_host_effect_receipt(run_id=self.run_id, future_key=key, receipt_json=encoded, now=self.now)
            != 1
        ):
            raise RuntimeError("embedding reservation was not pending")
        return self._decode_receipt("embed", encoded)

    def _embed(self, key: str, digest: str, texts: list[str], profile: str) -> dict:
        if profile != "default":
            raise ValueError("embed supports only the host's default profile")
        if (
            not isinstance(texts, list)
            or len(texts) > 128
            or any(not isinstance(text, str) for text in texts)
            or sum(len(text.encode()) for text in texts) > 1024 * 1024
        ):
            raise ValueError("embed requires at most 128 strings totaling at most 1 MiB")
        with self._transaction():
            row = self._row(key)
            if row is not None:
                self._verify(row, key, "embed", digest)
                if row.status == "pending":
                    return self._finish_embed(key, _unavailable())
                return self._decode_receipt("embed", row.receipt_json)
            if not texts:
                receipt = {"status": "ok", "embedding_space": None, "text_hashes": []}
                return self._record_receipt(key, "embed", digest, receipt)
            backend = self._backend()
            if backend is None:
                return self._record_receipt(key, "embed", digest, _unavailable())
            self._insert(key, "embed", digest, None)

        # Only the creator of the reservation can call the backend. The database
        # is unlocked while waiting for it; any concurrent recovery wins with an
        # unavailable receipt, never with a repeated call or a changed result.
        space = backend.space
        hashes = [text_sha256(text) for text in texts]
        seen = dict(zip(hashes, texts, strict=True))
        hits, misses = {}, {}
        for text_hash, text in seen.items():
            vector = self._cache.get(space, text_hash)
            if vector is None:
                misses[text_hash] = text
            else:
                hits[text_hash] = vector
        fetched = backend.embed(list(misses.values())) if misses else []
        try:
            if fetched is None or len(fetched) != len(misses):
                raise ValueError("embedding backend returned no usable batch")
            # Validate the full reply before writing any BLOBs.
            for vector in fetched:
                unit_vector(vector)
            if len({len(vector) for vector in (*hits.values(), *fetched)}) != 1:
                raise ValueError("embedding dimensions do not match")
        except (TypeError, ValueError):
            fetched = None

        with self._transaction():
            row = self._row(key)
            self._verify(row, key, "embed", digest)
            if row.status == "settled":
                return self._decode_receipt("embed", row.receipt_json)
            if fetched is None:
                return self._finish_embed(key, _unavailable())
            candidates = hits | dict(zip(misses, fetched, strict=True))
            # Another run may have populated a miss while the host was waiting.
            # Verify the winning dimensions before touching or inserting any rows.
            stored = {text_hash: self._cache.get(space, text_hash) for text_hash in candidates}
            if len({len(stored[text_hash] or vector) for text_hash, vector in candidates.items()}) != 1:
                return self._finish_embed(key, _unavailable())
            for text_hash, vector in candidates.items():
                if stored[text_hash] is None:
                    self._cache.put(space, text_hash, vector, now=self.clock)
                else:
                    self._cache.get(space, text_hash, now=self.clock)
            # Fresh BLOBs are all pinned by this receipt. Pruning unreferenced
            # vectors belongs to offline maintenance, not the request path.
            return self._finish_embed(key, {"status": "ok", "embedding_space": space, "text_hashes": hashes})
