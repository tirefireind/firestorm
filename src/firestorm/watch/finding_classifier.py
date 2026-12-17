"""Offline evidence of contrived blocking findings; never a review verdict."""

from __future__ import annotations

import math
import os
import re
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from itertools import groupby

from firestorm.labels import BINARY_FINDING_LABELS, NEGATIVE_LABEL, POSITIVE_LABEL
from firestorm.watch.finding_similarity import Finding, FindingEmbeddings, cosine, extract_findings

# Bump when changing signals, anchors, score calibration, or the default operating point.
CLASSIFIER_VERSION = "2"
DEFAULT_THRESHOLD = 0.62
_MIN_STRUCTURAL_SCORE = 1.0

CONTRIVED_ANCHORS = (
    (
        "Suppose an operation completes remotely, but a transient timeout hides its success. "
        "If a retry races reconciliation before the original result is visible, both results could be applied."
    ),
    (
        "Suppose the process crashes in the milliseconds between two local writes, then restarts before cleanup "
        "and retries while the first write is still visible. Only then could the two results disagree."
    ),
    (
        "An append-only branch would have to be rolled back by a force-push just after another worker observes the tip "
        "and before that worker records its progress. A subsequent append could then be skipped."
    ),
    (
        "Suppose two identical requests are queued while a worker is busy. If both are admitted after it frees up "
        "but before either records its claim, they could collide."
    ),
)
GENUINE_ANCHORS = (
    (
        "The reader closes the stream before returning it. Every caller of read_next on the returned stream fails, "
        "including the standard path in the import command."
    ),
    (
        "The retry is not idempotent: one lost response causes the next attempt to append the same record a second time. "
        "The append path needs a stable operation ID to recognize the already committed write."
    ),
)
_ANCHORS = CONTRIVED_ANCHORS + GENUINE_ANCHORS
EmbedFn = Callable[[Sequence[str]], Sequence[Sequence[float]] | None]

# Count independent kinds of failure, not repetitions (e.g. timeout, timeout, timeout).
_FAULTS = (
    ("rollback", re.compile(r"\b(?:rolls? back|rolling back|rollbacks?|rolled back)\b", re.IGNORECASE)),
    ("timeout", re.compile(r"\b(?:times? out|timed out|timing out|timeouts?)\b", re.IGNORECASE)),
    ("transient state", re.compile(r"\b(?:transiently|intermittently|temporarily)\b", re.IGNORECASE)),
    ("disappearance", re.compile(r"\b(?:disappears?|vanishes?|is evicted)\b", re.IGNORECASE)),
    (
        "failure/restart",
        re.compile(r"\b(?:crash(?:es|ed)?|restarts?|failover|los(?:t|es) (?:its |the )?reply)\b", re.IGNORECASE),
    ),
)
_HYPOTHETICAL = re.compile(
    r"\b(?:suppose|imagine|hypothetically|consider (?:the case|a scenario)|would have to)\b", re.IGNORECASE
)
_CLAUSE = re.compile(r"\b(?:if|when|then|while|before|after|until|unless|during|only once)\b", re.IGNORECASE)
_CODE = re.compile(r"`[^`\n]*`")


@dataclass(frozen=True)
class FindingScore:
    structural_score: float
    embedding_margin: float | None
    combined_score: float
    flagged: bool
    classifier_version: str
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class EvalSample:
    ref: str
    text: str
    label: str


@dataclass(frozen=True)
class EvalItem:
    ref: str
    label: str
    score: FindingScore


@dataclass(frozen=True)
class EvalReport:
    classifier_version: str
    threshold: float
    roc_auc: float | None
    precision: float | None
    recall: float | None
    true_positives: int
    false_positives: int
    true_negatives: int
    false_negatives: int
    ignored: int
    items: tuple[EvalItem, ...]


def split_blocking_findings(body: str) -> list[str]:
    """Read the critic protocol's P0/P1 bullets with their indented evidence."""
    return [finding.embedding_text for finding in extract_findings(body)]


def _structural(text: str) -> tuple[float, tuple[str, ...]]:
    # A bounded scan keeps the heuristic cheap even on long or malformed input. Don't
    # count tokens in backticked code, such as functions named rollback or restart.
    text = _CODE.sub(" ", text[:4096])
    faults = [name for name, pattern in _FAULTS if pattern.search(text)]
    hypothetical = bool(_HYPOTHETICAL.search(text))
    clauses = sum(1 for _ in _CLAUSE.finditer(text))
    score = min(0.40, 0.12 * len(faults)) + min(0.26, 0.065 * max(0, clauses - 1))
    reasons = []
    if hypothetical:
        score += 0.20
        reasons.append("hypothetical setup")
    if faults:
        reasons.append("fault cues: " + ", ".join(faults))
    if clauses >= 2:
        reasons.append(f"{clauses} temporal/conditional cues")
    if len(faults) >= 2 and clauses >= 2:
        score += 0.22
        reasons.append("distinct faults chained across clauses")
    if hypothetical and faults and clauses >= 3:
        score += 0.18
        reasons.append("hypothetical path depends on sequenced events")
    return min(1.0, score), tuple(reasons)


def structural_contrived_score(text: str) -> float:
    return _structural(text)[0]


def _environment_embedder() -> EmbedFn:
    client = FindingEmbeddings.from_env(os.environ)
    anchors = None

    def embed(texts: Sequence[str]) -> Sequence[Sequence[float]] | None:
        nonlocal anchors, client
        if client is None:
            return None
        # First call embeds finding and anchors in one request; reuse the anchors for
        # this run only. After an outage fall back for the rest of the run, not N timeouts.
        vectors = client.embed([Finding(text, "", ()) for text in (texts if anchors is None else texts[:1])])
        if vectors is None:
            client = None
            return None
        if anchors is None:
            anchors = vectors[1:]
        elif len(vectors[0]) != len(anchors[0]):
            client = None
            return None
        return [vectors[0], *anchors]

    return embed


def _embedding_margin(text: str, embed_fn: EmbedFn) -> float | None:
    try:
        vectors = embed_fn((text, *_ANCHORS))
        if vectors is None or len(vectors) != 1 + len(_ANCHORS):
            return None
        scores = [cosine(vectors[0], anchor) for anchor in vectors[1:]]
        if any(score is None or not math.isfinite(score) for score in scores):
            return None
        boundary = len(CONTRIVED_ANCHORS)
        return math.fsum(scores[:boundary]) / boundary - math.fsum(scores[boundary:]) / len(GENUINE_ANCHORS)
    except Exception:  # noqa: BLE001 -- optional external/injected adapter must fail open
        return None


def _score(text: str, embed_fn: EmbedFn, threshold: float) -> FindingScore:
    structural, reasons = _structural(text)
    margin = _embedding_margin(text, embed_fn)
    if margin is None:
        combined = structural
        reasons += ("structural only (no usable embeddings)",)
    else:
        combined = max(0.0, min(1.0, structural + 0.25 * math.tanh(margin / 0.25)))
        reasons += ("prototype cosine margin (contrived minus genuine)",)
    # Calibration on 699 historical findings (258 pre_firestorm, 289 fs_archive, 152 fs_live)
    # isolated the fault-chain cluster with this gate: 1.6%, 0.0%, and 9.2% flagged respectively.
    # Topic similarity alone (e.g. rebase summaries) is not evidence of a fault chain.
    flagged = structural >= _MIN_STRUCTURAL_SCORE and combined >= threshold
    return FindingScore(structural, margin, combined, flagged, CLASSIFIER_VERSION, reasons)


def score_finding(text: str, *, embed_fn: EmbedFn | None = None) -> FindingScore:
    """Score one finding. An injected embedder receives the text followed by the anchors."""
    return _score(text, embed_fn if embed_fn is not None else _environment_embedder(), DEFAULT_THRESHOLD)


def _auc(items: Sequence[EvalItem], positives: int, negatives: int) -> float | None:
    if not positives or not negatives:
        return None
    # Walk scores in ascending order; each positive beats the negatives below it and
    # earns half a win for each negative tied with it.
    wins = negatives_below = 0
    for _, tied in groupby(reversed(items), key=lambda item: item.score.combined_score):
        labels = [item.label for item in tied]
        positive = labels.count(POSITIVE_LABEL)
        negative = len(labels) - positive
        wins += positive * (2 * negatives_below + negative)
        negatives_below += negative
    return wins / (2 * positives * negatives)


def evaluate_corpus(
    samples: Iterable[EvalSample], *, threshold: float = DEFAULT_THRESHOLD, embed_fn: EmbedFn | None = None
) -> EvalReport:
    """Evaluate only binary ground truth; collapse repeat votes and reject conflicting ones."""
    if not 0 <= threshold <= 1:
        raise ValueError("threshold must be between 0 and 1")
    unique: dict[str, EvalSample] = {}
    ignored = 0
    for sample in samples:
        if sample.label not in BINARY_FINDING_LABELS:
            ignored += 1
            continue
        if not sample.ref.strip() or not sample.text.strip():
            raise ValueError(f"binary sample {sample.ref!r} needs a reference and finding text")
        prior = unique.setdefault(sample.ref, sample)
        if prior != sample:
            raise ValueError(f"conflicting binary samples for {sample.ref!r}")
    embed_fn = embed_fn if embed_fn is not None else _environment_embedder()
    items = tuple(
        sorted(
            (EvalItem(s.ref, s.label, _score(s.text, embed_fn, threshold)) for s in unique.values()),
            key=lambda item: (-item.score.combined_score, item.ref),
        )
    )
    tp = sum(item.label == POSITIVE_LABEL and item.score.flagged for item in items)
    fp = sum(item.label == NEGATIVE_LABEL and item.score.flagged for item in items)
    positives = sum(item.label == POSITIVE_LABEL for item in items)
    negatives = len(items) - positives
    return EvalReport(
        CLASSIFIER_VERSION,
        threshold,
        _auc(items, positives, negatives),
        tp / (tp + fp) if tp + fp else None,
        tp / positives if positives else None,
        tp,
        fp,
        negatives - fp,
        positives - tp,
        ignored,
        items,
    )
