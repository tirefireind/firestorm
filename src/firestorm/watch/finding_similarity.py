"""Semantic comparison of the blocking findings in published PR reviews."""

from __future__ import annotations

import hashlib
import json
import logging
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from http.client import HTTPException
from urllib.request import Request, urlopen

log = logging.getLogger(__name__)

_BOILERPLATE = re.compile(
    r"^\s*(?:#{1,6}\s+)?[*_]*(?:Checks|Reviewer coverage)(?:[*_:\s]*$|[*_]*:)|"
    r"^\s*(?:#{1,6}\s+)?[*_]*(?:Non[- ]blocking|Unverified)\b",
    re.IGNORECASE,
)
_FOOTER = re.compile(r"<sub\b|<!--\s*firestorm-workflow:", re.IGNORECASE)
_BULLET = re.compile(r"^(?:[ \t]*)(?:[-*+]|\d+[.)])\s+(\S.*)$")
_PRIORITY = re.compile(r"^[*_\[]*P[01]\b[*_\]]*\s*[:.)—–-]?\s*", re.IGNORECASE)
_LOCATION = r"(?::L?\d+(?:(?:-|:)L?\d+)?|#L\d+(?:-L\d+)?)"
_PATH = r"(?:\./)?[\w@.+-]+(?:/[\w@.+-]+)*"
_CITED = re.compile(
    rf"`(?P<code>{_PATH})(?P<code_line>{_LOCATION})?`|\]\((?P<link>{_PATH}){_LOCATION}?\)|"
    rf"(?<![\w`/])(?P<plain>{_PATH})(?={_LOCATION})",
)
_LEADING_CITATION = re.compile(rf"^`{_PATH}{_LOCATION}?`\s*(?:[:—–-]\s*)?")
_LENS_SUFFIX = re.compile(r"\s+\(`[^`]+`(?:,\s*`[^`]+`)*\)$")


@dataclass(frozen=True)
class Finding:
    headline: str
    body_text: str
    files: tuple[str, ...]

    @property
    def embedding_text(self) -> str:
        return "\n".join(part for part in (self.headline, self.body_text) if part)


def extract_findings(body: str) -> list[Finding]:
    """Read P0/P1 bullets and their indented evidence, not review sections or signatures."""
    findings = []
    start, continuation = "", []
    indent = 0

    def flush() -> None:
        if not start:
            return
        text = "\n".join(continuation).strip()
        files = set()
        for match in _CITED.finditer(f"{start}\n{text}"):
            path = (match["code"] or match["link"] or match["plain"]).removeprefix("./")
            if match["link"] or match["code_line"] or "/" in path or "." in path or path.isupper():
                files.add(path)
        headline = _LENS_SUFFIX.sub("", _LEADING_CITATION.sub("", start)).strip(" *_")
        findings.append(Finding(headline or start, text, tuple(sorted(files))))

    for line in _FOOTER.split(body, maxsplit=1)[0].splitlines():
        if _BOILERPLATE.match(line):
            break
        bullet = _BULLET.match(line)
        expanded = line.expandtabs()
        width = len(expanded) - len(expanded.lstrip())
        if bullet and (not start or width <= indent):
            flush()
            text = bullet[1]
            priority = _PRIORITY.match(text)
            start = text[priority.end() :].strip() if priority else ""
            indent, continuation = width, []
        elif start and (not line.strip() or width > indent):
            continuation.append(line.strip())
        elif line.strip():
            flush()
            start = ""
    flush()
    return findings


@dataclass(frozen=True)
class PriorFinding:
    finding: Finding
    review_id: int
    head_sha: str
    vector: tuple[float, ...]


@dataclass(frozen=True)
class FindingMatch:
    candidate: Finding
    prior: Finding
    prior_review_id: int
    prior_head_sha: str
    similarity: float
    shared_files: tuple[str, ...]


def _vector(value: object) -> tuple[float, ...]:
    if not isinstance(value, list) or not value or any(type(item) not in (int, float) for item in value):
        raise ValueError("expected a nonempty numeric embedding")
    vector = tuple(float(item) for item in value)
    if not 0 < math.hypot(*vector) < math.inf:
        raise ValueError("expected a finite nonzero embedding")
    return vector


def cosine(left: Sequence[float], right: Sequence[float]) -> float | None:
    if len(left) != len(right):
        return None
    lhs, rhs = math.hypot(*left), math.hypot(*right)
    if not (0 < lhs < math.inf and 0 < rhs < math.inf):
        return None
    return max(-1.0, min(1.0, math.fsum((a / lhs) * (b / rhs) for a, b in zip(left, right, strict=True))))


def _threshold(env: Mapping[str, str], key: str, default: float) -> float:
    try:
        value = float(env.get(key, str(default)))
        if 0 <= value <= 1:
            return value
    except ValueError:
        pass
    log.warning("Invalid %s; using %s", key, default)
    return default


@dataclass(frozen=True)
class FindingEmbeddings:
    url: str
    model: str
    api_key: str = field(repr=False)
    threshold: float = 0.80
    shared_file_threshold: float = 0.75

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> FindingEmbeddings | None:
        url = env.get("FIRESTORM_EMBEDDING_URL", "").strip().rstrip("/")
        if not url:
            return None
        return cls(
            url if url.endswith("/embeddings") else f"{url}/embeddings",
            env.get("FIRESTORM_EMBEDDING_MODEL") or "qwen3-embedding:latest",
            env.get("FIRESTORM_EMBEDDING_API_KEY", ""),
            _threshold(env, "FIRESTORM_EMBEDDING_THRESHOLD", 0.80),
            _threshold(env, "FIRESTORM_EMBEDDING_SHARED_FILE_THRESHOLD", 0.75),
        )

    @property
    def space(self) -> str:
        # Never compare embeddings from different deployments/models, even at the same dimension.
        return hashlib.sha256(f"{self.url}\n{self.model}".encode()).hexdigest()

    def embed(self, findings: Sequence[Finding]) -> list[tuple[float, ...]] | None:
        payload = json.dumps({"model": self.model, "input": [f.embedding_text for f in findings]}).encode()
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        try:
            if not self.url.startswith(("http://", "https://")):
                raise ValueError("expected an HTTP(S) embedding URL")
            with urlopen(Request(self.url, data=payload, headers=headers), timeout=2) as response:
                data = json.loads(response.read(8 * 1024 * 1024))["data"]
            if not isinstance(data, list) or len(data) != len(findings):
                raise ValueError("expected one embedding per input")
            ordered = sorted(data, key=lambda item: item["index"])
            if [item["index"] for item in ordered] != list(range(len(findings))):
                raise ValueError("embedding response indices did not match inputs")
            vectors = [_vector(item["embedding"]) for item in ordered]
            if len({len(vector) for vector in vectors}) > 1:
                raise ValueError("inconsistent embedding dimensions")
        except (OSError, HTTPException, TypeError, ValueError, KeyError, OverflowError) as exc:
            # No URLs, credentials, response bodies, or unpublished findings in operator logs.
            log.warning("Review finding embeddings unavailable (%s); skipping similarity check", type(exc).__name__)
            return None
        return vectors

    def best_match(
        self, findings: Sequence[Finding], vectors: Sequence[tuple[float, ...]], history: Sequence[PriorFinding]
    ) -> FindingMatch | None:
        best = None
        for candidate, vector in zip(findings, vectors, strict=True):
            for prior in history:
                shared = tuple(sorted(set(candidate.files).intersection(prior.finding.files)))
                score = cosine(vector, prior.vector)
                threshold = min(self.threshold, self.shared_file_threshold) if shared else self.threshold
                if score is not None and score >= threshold and (best is None or score > best.similarity):
                    best = FindingMatch(candidate, prior.finding, prior.review_id, prior.head_sha, score, shared)
        return best
