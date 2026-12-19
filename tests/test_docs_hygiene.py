"""Documentation hygiene gates for projects/firestorm."""

from __future__ import annotations

import os
import re
from pathlib import Path

# In Bazel, discover only declared data, not the checkout behind symlinked runfiles.
if "TEST_SRCDIR" in os.environ:
    ROOT = Path(os.environ["TEST_SRCDIR"], os.environ["TEST_WORKSPACE"], "projects/firestorm")
else:
    ROOT = Path(__file__).absolute().parents[1]
README = ROOT / "README.md"
DOCS_DIR = ROOT / "docs"
DOCS_INDEX = DOCS_DIR / "index.md"

README_MAX_LINES = 90
README_MAX_BYTES = 5_500
DOC_MAX_LINES = 360
DOC_MAX_BYTES = 32_000

FORBIDDEN_SLOP_MARKERS = (
    "pilot-2026",
    "PR1089 ledger hash",
)
# Regex form avoids Fledge EXPORT.star's literal LAN-IP redaction turning this into 127.0.0.1.
FORBIDDEN_LAN_IP_RE = re.compile(r"\b10\.0\.0\.\d{1,3}\b")

INLINE_LINK_RE = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")
REF_LINK_RE = re.compile(r"^\s*\[[^\]]+\]:\s*<?([^>\s]+)>?", re.MULTILINE)
HTML_ATTR_RE = re.compile(r"<(?:img|a)\b[^>]*?\b(?:src|href)=[\"']([^\"']+)[\"']", re.IGNORECASE)
HEADING_RE = re.compile(r"^\s{0,3}#{1,6}\s+(.+?)\s*#*\s*$")


def _strip_fenced_code(text: str) -> str:
    out: list[str] = []
    in_fence = False
    for line in text.splitlines():
        if line.lstrip().startswith("```"):
            in_fence = not in_fence
            continue
        if not in_fence:
            out.append(line)
    return "\n".join(out)


def _github_slug(heading: str) -> str:
    cleaned = re.sub(r"`([^`]*)`", r"\1", heading)
    cleaned = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", cleaned)
    cleaned = cleaned.strip().lower()
    cleaned = re.sub(r"[^\w\s-]", "", cleaned)
    return cleaned.replace(" ", "-")


def _heading_anchors(path: Path) -> set[str]:
    anchors: set[str] = set()
    counts: dict[str, int] = {}
    for line in _strip_fenced_code(path.read_text(encoding="utf-8")).splitlines():
        match = HEADING_RE.match(line)
        if not match:
            continue
        base = _github_slug(match.group(1))
        seen = counts.get(base, 0)
        anchors.add(base if seen == 0 else f"{base}-{seen}")
        counts[base] = seen + 1
    return anchors


def _iter_doc_files() -> list[Path]:
    return sorted(DOCS_DIR.glob("*.md"))


def _checked_markdown_files() -> list[Path]:
    files = [README, *_iter_doc_files()]
    for extra in (ROOT / "storms" / "README.md", ROOT / "pi" / "README.md"):
        if extra.is_file():
            files.append(extra)
    return files


def test_readme_stays_concise_and_points_to_docs_index() -> None:
    text = README.read_text(encoding="utf-8")
    lines = text.splitlines()
    assert len(lines) <= README_MAX_LINES, (
        f"README.md grew to {len(lines)} lines (limit {README_MAX_LINES}); "
        "keep README.md as a single-page pitch with pointers into docs/index.md"
    )
    assert len(text.encode("utf-8")) <= README_MAX_BYTES, (
        f"README.md grew to {len(text.encode('utf-8'))} bytes (limit {README_MAX_BYTES})"
    )
    assert "(docs/index.md)" in text, "README.md must link to docs/index.md"


def test_docs_index_covers_every_doc_without_orphans() -> None:
    assert DOCS_INDEX.is_file(), "projects/firestorm/docs/index.md must exist"
    index_text = _strip_fenced_code(DOCS_INDEX.read_text(encoding="utf-8"))
    linked_targets = {
        target.split("#", 1)[0]
        for target in INLINE_LINK_RE.findall(index_text)
        if not target.startswith(("http://", "https://", "mailto:", "/"))
    }
    orphans = [
        doc.name
        for doc in _iter_doc_files()
        if doc != DOCS_INDEX and doc.name not in linked_targets
    ]
    assert not orphans, f"Orphan docs not linked from docs/index.md: {orphans}"


def test_docs_stay_focused_and_free_of_diary_slop() -> None:
    for doc in [README, *_iter_doc_files()]:
        text = doc.read_text(encoding="utf-8")
        lines = text.splitlines()
        rel = doc.relative_to(ROOT)
        assert len(lines) <= DOC_MAX_LINES, (
            f"{rel} has {len(lines)} lines (limit {DOC_MAX_LINES}); split into focused docs"
        )
        size = len(text.encode("utf-8"))
        assert size <= DOC_MAX_BYTES, (
            f"{rel} is {size} bytes (limit {DOC_MAX_BYTES}); trim or split into focused docs"
        )
        for marker in FORBIDDEN_SLOP_MARKERS:
            assert marker not in text, f"{rel} contains forbidden diary/host marker {marker!r}"
        lan_match = FORBIDDEN_LAN_IP_RE.search(text)
        assert lan_match is None, f"{rel} contains hardcoded LAN IP {lan_match.group(0)!r}"


def test_internal_markdown_links_and_anchors_resolve() -> None:
    anchor_cache: dict[Path, set[str]] = {}
    broken: list[str] = []
    for src in _checked_markdown_files():
        text = _strip_fenced_code(src.read_text(encoding="utf-8"))
        raw_targets = (
            INLINE_LINK_RE.findall(text)
            + REF_LINK_RE.findall(text)
            + HTML_ATTR_RE.findall(text)
        )
        for raw_target in raw_targets:
            target = raw_target.strip().split()[0]
            if target.startswith(("http://", "https://", "mailto:", "/")):
                continue
            path_part, _, anchor = target.partition("#")
            # Collapse `..` without following runfile symlinks into the checkout.
            dest = src if not path_part else Path(os.path.normpath(src.parent / path_part))
            try:
                dest.relative_to(ROOT)
            except ValueError:
                continue
            if not dest.exists():
                broken.append(f"{src.relative_to(ROOT)} -> {raw_target} (missing target)")
                continue
            if anchor and dest.is_file() and dest.suffix == ".md":
                anchors = anchor_cache.setdefault(dest, _heading_anchors(dest))
                if anchor not in anchors:
                    broken.append(
                        f"{src.relative_to(ROOT)} -> {raw_target} (missing anchor #{anchor})"
                    )
    assert not broken, "Broken documentation links:\n" + "\n".join(broken)
