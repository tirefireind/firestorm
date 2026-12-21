"""Bound JSON document operations. The caller owns the SQLite transaction."""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import UTC, datetime
from typing import Any

from firestorm._watch_queries import Queries

from firestorm.plugins.protocol import HostAccess

MAX_BATCH = 128
MAX_DOCUMENT_BYTES = 64 * 1024
MAX_QUERY_LIMIT = 256

_PATH = re.compile(r"[a-zA-Z_][a-zA-Z_0-9]*(\.[a-zA-Z_][a-zA-Z_0-9]*){0,15}")
_ORDER = {"$gt", "$gte", "$lt", "$lte"}
_OPERATORS = _ORDER | {"$eq", "$ne", "$in", "$nin", "$exists", "$prefix"}


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def validate_json(value: Any, depth: int = 0, *, max_depth: int = 32) -> None:
    if depth > max_depth:
        raise ValueError("document JSON exceeds the nesting limit")
    if isinstance(value, dict):
        for key, child in value.items():
            if not isinstance(key, str) or "\0" in key:
                raise ValueError("JSON object keys must be strings without NULs")
            validate_json(child, depth + 1, max_depth=max_depth)
    elif isinstance(value, list):
        for child in value:
            validate_json(child, depth + 1, max_depth=max_depth)
    elif not (
        value is None
        or type(value) in (str, bool)
        or (type(value) is int and -(2**63) <= value < 2**63)
        or (type(value) is float and math.isfinite(value))
    ):
        raise ValueError("expected a JSON value with finite numbers and signed 64-bit integers")


def _document(value: Any) -> str:
    if not isinstance(value, dict):
        raise TypeError("document and merge-patch bodies must be JSON objects")
    validate_json(value)
    encoded = canonical_json(value)
    if len(encoded.encode()) > MAX_DOCUMENT_BYTES:
        raise ValueError("document exceeds 64 KiB")
    return encoded


def _key(value: Any, label: str, *, empty: bool = False) -> str:
    if not isinstance(value, str) or (not value and not empty) or "\0" in value or len(value.encode()) > 256:
        raise ValueError(f"invalid document {label}")
    return value


def _positive(value: Any, label: str, maximum: int = 2**31 - 1) -> int:
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError(f"{label} must be an integer between 1 and {maximum}")
    return value


def utc_timestamp(value: datetime) -> str:
    if value.utcoffset() is None:
        raise ValueError("document timestamps must be timezone-aware")
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def _expiry(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError("expires_at must be an ISO 8601 timestamp with timezone")
    return utc_timestamp(datetime.fromisoformat(value))


def _predicates(where: Any) -> str:
    if not isinstance(where, dict):
        raise TypeError("where must be a map of dotted paths")
    result = []
    for path, condition in where.items():
        if not isinstance(path, str) or len(path) > 256 or not _PATH.fullmatch(path):
            raise ValueError("where requires bounded dotted identifier paths")
        operators = condition if isinstance(condition, dict) else {"$eq": condition}
        if not operators or operators.keys() - _OPERATORS:
            raise ValueError("unsupported where operator")
        for op, value in operators.items():
            if op in ("$in", "$nin"):
                if not isinstance(value, list) or len(value) > 128:
                    raise ValueError(f"{op} requires a list of at most 128 scalars")
                args = value
            else:
                args = [value]
            if op == "$exists" and type(value) is not bool:
                raise ValueError("$exists requires a boolean")
            if op == "$prefix" and not isinstance(value, str):
                raise ValueError("$prefix requires a string")
            if op in _ORDER and type(value) not in (int, float, str):
                raise ValueError("ordered predicates require a number or string")
            for arg in args:
                if isinstance(arg, (dict, list)):
                    raise TypeError("where operands must be JSON scalars")
                validate_json(arg)
            # The path and operands are data in one SQL bind, never SQL syntax.
            result.append({"path": "$." + path, "op": op, "args": args})
            if len(result) > 32:
                raise ValueError("where supports at most 32 predicates")
    encoded = canonical_json(result)
    if len(encoded.encode()) > MAX_DOCUMENT_BYTES:
        raise ValueError("where exceeds 64 KiB")
    return encoded


def _merge(doc: dict, patch: dict) -> dict:
    result = dict(doc)
    for key, value in patch.items():
        if value is None:
            result.pop(key, None)
        elif isinstance(value, dict):
            original = result.get(key)
            result[key] = _merge(original if isinstance(original, dict) else {}, value)
        else:
            result[key] = value
    return result


def _public(row: Any) -> dict[str, Any]:
    return {
        "doc_id": row.doc_id,
        "partition_key": row.partition_key,
        "sort_key": row.sort_key,
        "schema_ver": row.schema_ver,
        "rev": row.rev,
        "run_id": row.run_id,
        "doc": json.loads(row.doc_json),
        "created_at": row.created_at,
        "updated_at": row.updated_at,
        "expires_at": row.expires_at,
    }


class DocumentStore:
    def __init__(self, queries: Queries, access: HostAccess, run_id: str, now: datetime) -> None:
        if not access.storm_id:
            raise PermissionError("document operations require a host-bound storm")
        self.q, self.storm_id, self.run_id, self.now = queries, access.storm_id, run_id, utc_timestamp(now)

    def _scope(self, collection: str, doc_id: str) -> dict[str, str]:
        return {
            "storm_id": self.storm_id,
            "collection": _key(collection, "collection"),
            "doc_id": _key(doc_id, "ID"),
        }

    def _live(self, row: Any) -> bool:
        return row is not None and (row.expires_at is None or row.expires_at > self.now)

    def _put(
        self,
        collection: str,
        doc_id: str,
        doc: dict,
        *,
        partition_key: str = "",
        sort_key: str = "",
        schema_ver: int = 1,
        expires_at: str | None = None,
    ) -> dict:
        scope = self._scope(collection, doc_id)
        encoded = _document(doc)
        changed = self.q.write_storm_document(
            **scope,
            partition_key=_key(partition_key, "partition key", empty=True),
            sort_key=_key(sort_key, "sort key", empty=True),
            schema_ver=_positive(schema_ver, "schema_ver"),
            expires_at=_expiry(expires_at),
            now=self.now,
            run_id=self.run_id,
            doc_json=encoded,
            doc_sha256=hashlib.sha256(encoded.encode()).hexdigest(),
        )
        row = self.q.storm_document(**scope)
        return {"doc_id": doc_id, "rev": row.rev, "changed": bool(changed)}

    def put(self, collection: str, documents: list[dict]) -> dict:
        _key(collection, "collection")
        if not isinstance(documents, list) or len(documents) > MAX_BATCH:
            raise ValueError("put_many requires at most 128 documents")
        seen = set()
        written = []
        for item in documents:
            if (
                not isinstance(item, dict)
                or not {"doc_id", "doc"} <= item.keys()
                or item.keys()
                - {
                    "doc_id",
                    "doc",
                    "partition_key",
                    "sort_key",
                    "schema_ver",
                    "expires_at",
                }
            ):
                raise ValueError("invalid put_many document envelope")
            doc_id = _key(item["doc_id"], "ID")
            if doc_id in seen:
                raise ValueError("duplicate document ID in put_many")
            seen.add(doc_id)
            written.append(self._put(collection, **item))
        return {"status": "ok", "documents": written}

    def get(self, collection: str, doc_id: str) -> dict:
        row = self.q.storm_document(**self._scope(collection, doc_id))
        if not self._live(row):
            return {"status": "not_found", "document": None}
        return {"status": "ok", "document": _public(row)}

    def query(
        self,
        collection: str,
        *,
        partition_key: str | None,
        sort_prefix: str | None,
        sort_gt: str | None,
        sort_gte: str | None,
        sort_lt: str | None,
        sort_lte: str | None,
        where: dict,
        limit: int,
    ) -> dict:
        bounds = {
            "partition_key": partition_key,
            "sort_prefix": sort_prefix,
            "sort_gt": sort_gt,
            "sort_gte": sort_gte,
            "sort_lt": sort_lt,
            "sort_lte": sort_lte,
        }
        rows = self.q.query_storm_documents(
            storm_id=self.storm_id,
            collection=_key(collection, "collection"),
            now=self.now,
            **{key: _key(value, key, empty=True) if value is not None else None for key, value in bounds.items()},
            predicates=_predicates(where),
            limit=_positive(limit, "limit", MAX_QUERY_LIMIT),
        ).fetchall()
        return {"status": "ok", "documents": [_public(row) for row in rows]}

    def patch(self, collection: str, doc_id: str, patch: dict, expected_rev: int | None) -> dict:
        _document(patch)
        if expected_rev is not None:
            _positive(expected_rev, "expected_rev", 2**63 - 1)
        row = self.q.storm_document(**self._scope(collection, doc_id))
        if not self._live(row):
            return {"status": "not_found", "doc_id": doc_id}
        if expected_rev is not None and expected_rev != row.rev:
            return {"status": "conflict", "doc_id": doc_id, "rev": row.rev}
        written = self._put(
            collection,
            doc_id,
            _merge(json.loads(row.doc_json), patch),
            partition_key=row.partition_key,
            sort_key=row.sort_key,
            schema_ver=row.schema_ver,
            expires_at=row.expires_at,
        )
        return {"status": "ok", **written}
