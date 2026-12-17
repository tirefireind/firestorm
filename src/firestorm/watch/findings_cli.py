"""Operator CLI for collecting finding labels and evaluating a checked-in score."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
from collections.abc import Iterable
from contextlib import closing
from dataclasses import asdict
from pathlib import Path
from typing import TextIO

from firestorm._queries import Queries
from firestorm._watch_web_queries import Queries as WatchQueries

from firestorm.labels import FINDING_QUALITY_NAMESPACE, label_filters, label_record
from firestorm.store import Store
from firestorm.watch.finding_classifier import DEFAULT_THRESHOLD, EvalSample, evaluate_corpus
from firestorm.watch.findings_driver import AGENT_NAMESPACE, label_historical_reviews


def _readonly(path: Path) -> sqlite3.Connection:
    # Inspecting historical data must not create state, run migrations, or take a write lock.
    db = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    return db


def _db_rows(path: Path, namespace: str) -> list[dict]:
    filters = label_filters(subject_kind="review_finding", namespace=namespace)
    with closing(_readonly(path)) as db:
        rows = []
        for record in Queries(db).list_labels(**filters):
            row = label_record(record)
            rows.append({**row, "ref": row["subject_ref"], "text": row["metadata"].get("text", "")})
        return rows


def _fixture(source: TextIO) -> Iterable[dict]:
    for number, line in enumerate(source, 1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError("expected a JSON object per line")  # noqa: TRY004 -- fixture validation
            _sample(row)
            yield row
        except ValueError as exc:
            raise ValueError(f"JSONL line {number}: {exc}") from exc


def _sample(row: dict) -> EvalSample:
    if any(not isinstance(row.get(field), str) for field in ("ref", "text", "label")):
        raise ValueError("expected string ref, text, and label")
    return EvalSample(row["ref"], row["text"], row["label"])


def _namespace(command: argparse.ArgumentParser) -> None:
    command.add_argument("--namespace", default=FINDING_QUALITY_NAMESPACE)


def _operator_path(value: str) -> Path:
    # `bazel run` starts in runfiles, not the operator's working directory.
    return Path(os.environ.get("BUILD_WORKING_DIRECTORY") or Path.cwd()) / value


def _parse(argv: list[str] | None) -> tuple[argparse.ArgumentParser, argparse.Namespace]:
    parser = argparse.ArgumentParser(prog="firestorm-findings", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    evaluate = commands.add_parser("eval", help="score labels from SQLite or a JSONL fixture")
    source = evaluate.add_mutually_exclusive_group(required=True)
    source.add_argument("--db", type=_operator_path)
    source.add_argument("--jsonl", type=_operator_path)
    _namespace(evaluate)
    evaluate.add_argument("--no-embeddings", action="store_true")
    evaluate.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD)
    export = commands.add_parser("export", help="export labeled findings as eval-compatible JSONL")
    export.add_argument("--db", type=_operator_path, required=True)
    export.add_argument("--out", type=_operator_path, help="output path; defaults to stdout")
    _namespace(export)
    label = commands.add_parser("label", help="attach an operator label")
    label.add_argument("--db", type=_operator_path, required=True)
    label.add_argument("--subject-kind", default="review_finding")
    label.add_argument("--subject-ref", required=True)
    label.add_argument("--session-id")
    label.add_argument("--job-id")
    _namespace(label)
    label.add_argument("--label", required=True)
    label.add_argument("--note", default="")
    label.add_argument("--text", help="finding text for an external or manually identified finding")
    label.add_argument("--labeled-by", default="operator")
    reviews = commands.add_parser("reviews", help="list historical blocking submissions and their command IDs")
    reviews.add_argument("--db", type=_operator_path, required=True)
    reviews.add_argument("--job-id")
    reviews.add_argument("--pr", type=int)
    reviews.add_argument("--limit", type=int, default=20)
    agent = commands.add_parser("agent-label", help="request provisional labels for historical review submissions")
    agent.add_argument("--db", type=_operator_path, required=True, help="local database used by the running console")
    agent.add_argument("--url", required=True, help="running Firestorm console origin")
    agent.add_argument("--review-id", action="append", required=True, help="submission command ID; repeat for a batch")
    agent.add_argument("--model", help="Pi provider/model override (thinking off)")
    agent.add_argument("--timeout", type=float, default=300, help="maximum wait for each conversation, in seconds")
    return parser, parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    parser, args = _parse(argv)
    try:
        if args.command == "eval":
            if args.jsonl is not None:
                with args.jsonl.open(encoding="utf-8") as source:
                    rows = list(_fixture(source))
            else:
                rows = _db_rows(args.db, args.namespace)
            report = evaluate_corpus(
                map(_sample, rows), threshold=args.threshold, embed_fn=(lambda _: None) if args.no_embeddings else None
            )
            print(json.dumps(asdict(report), indent=2))
        elif args.command == "export":
            rows = _db_rows(args.db, args.namespace)
            lines = "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows)
            if args.out is None:
                print(lines, end="")
            else:
                if args.out.exists() and args.out.samefile(args.db):
                    raise ValueError("output must not overwrite the state database")
                args.out.write_text(lines, encoding="utf-8")
        elif args.command == "reviews":
            if not 1 <= args.limit <= 1000 or (args.pr is not None and not 1 <= args.pr <= 2**63 - 1):
                raise ValueError("limit must be 1 to 1000 and PR must be a positive SQLite integer")
            with closing(_readonly(args.db)) as db:
                reviews = WatchQueries(db).historical_blocking_reviews(job_id=args.job_id, pr=args.pr, limit=args.limit)
                print(json.dumps([asdict(row) for row in reviews], indent=2))
        else:
            if not args.db.is_file():
                raise ValueError("--db must name an existing Firestorm state database")
            store = Store(args.db)
            with closing(store.db):
                if args.command == "label":
                    result = store.add_label(
                        subject_kind=args.subject_kind,
                        subject_ref=args.subject_ref,
                        session_id=args.session_id,
                        job_id=args.job_id,
                        namespace=args.namespace,
                        label=args.label,
                        note=args.note,
                        metadata={"text": args.text} if args.text is not None else None,
                        labeled_by=args.labeled_by,
                    )
                else:
                    result = {
                        "namespace": AGENT_NAMESPACE,
                        "reviews": label_historical_reviews(
                            store, args.url, args.review_id, model=args.model, timeout=args.timeout
                        ),
                    }
                print(json.dumps(result, indent=2))
    except (ValueError, OSError, RuntimeError, sqlite3.Error) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
