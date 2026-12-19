"""Prepare both Firestorm databases before a managed web or dispatch process starts."""

from __future__ import annotations

import argparse
import fcntl
from pathlib import Path

from firestorm._health_queries import Queries as HealthQueries

from firestorm.driver.scheduler import DispatchStore
from firestorm.store import Store


def migrate_databases(instance_root: Path, web_state: Path, *, verify_integrity: bool = False) -> None:
    instance_root = instance_root.expanduser().resolve()
    web_state = web_state.expanduser().resolve()
    instance_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_path = instance_root / "schema.lock"
    if lock_path.is_symlink():
        raise ValueError("schema lock path must not be a symlink")
    with lock_path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for path, open_store in (
            (web_state, lambda: Store(web_state, seed_demo=False)),
            (instance_root / "dispatch.sqlite3", lambda: DispatchStore(instance_root / "dispatch.sqlite3")),
        ):
            store = open_store()
            try:
                health = HealthQueries(store.db)
                health.schema_version()
                if verify_integrity:
                    result = health.quick_check().quick_check
                    if result != "ok":
                        raise RuntimeError(f"Firestorm database failed quick_check: {path}: {result}")
            finally:
                store.db.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--instance-root", required=True, type=Path)
    parser.add_argument("--web-state", required=True, type=Path)
    parser.add_argument("--quick-check", action="store_true", help="also scan both databases for integrity errors")
    args = parser.parse_args()
    migrate_databases(args.instance_root, args.web_state, verify_integrity=args.quick_check)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
