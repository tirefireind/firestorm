"""Semantic comparison of the blocking findings in published PR reviews."""

from __future__ import annotations

import logging
import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field

from firestorm.plugins import embeddings

log = logging.getLogger(__name__)

cosine = embeddings.cosine

_BOILERPLATE = re.compile(
    r"^\s*(?:#{1,6}\s+)?[*_]*(?:Checks|Reviewer coverage)(?:[*_:\s]*$|[*_]*:)|"
    r"^\s*(?:#{1,6}\s+)?[*_]*(?:Non[- ]blocking|Unverified)\b",
    re.IGNORECASE,
)
_FOOTER = re.compile(r"<sub\b|<!--\s*firestorm-(?:workflow|critic):", re.IGNORECASE)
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
        client = embeddings.EmbeddingClient.from_env(env)
        if client is None:
            return None
        return cls(
            client.url,
            client.model,
            client.api_key,
            _threshold(env, "FIRESTORM_EMBEDDING_THRESHOLD", 0.80),
            _threshold(env, "FIRESTORM_EMBEDDING_SHARED_FILE_THRESHOLD", 0.75),
        )

    @property
    def _client(self) -> embeddings.EmbeddingClient:
        return embeddings.EmbeddingClient(self.url, self.model, self.api_key)

    @property
    def space(self) -> str:
        return self._client.space

    def embed(self, findings: Sequence[Finding]) -> list[tuple[float, ...]] | None:
        return self._client.embed([finding.embedding_text for finding in findings])

    def compare(
        self, findings: Sequence[Finding], vectors: Sequence[tuple[float, ...]], history: Sequence[PriorFinding]
    ) -> Iterator[FindingMatch]:
        for candidate, vector in zip(findings, vectors, strict=True):
            for prior in history:
                score = cosine(vector, prior.vector)
                if score is not None:
                    shared = tuple(sorted(set(candidate.files).intersection(prior.finding.files)))
                    yield FindingMatch(candidate, prior.finding, prior.review_id, prior.head_sha, score, shared)
