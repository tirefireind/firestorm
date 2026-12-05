"""Bringing a database's schema up to what its anosqlc query files declare.

A store's tables are declared once, in the `migration_*` blocks of its `.sql` files, and anosqlc
compiles them into the module's `SCHEMA`. On open a store that may migrate reconciles the live
database to it: missing tables are created and missing columns added, and nothing is dropped,
renamed or narrowed. A service whose schema a separate migration step manages only checks, and
refuses a database that step has not yet brought up to date, naming what is missing.
"""

from __future__ import annotations

import sqlite3

from anosqlc_migrate import reconcile
from anosqlc_migrate.introspect import reflect, target_schema


def missing(conn: sqlite3.Connection, schema: str) -> list[str]:
    """The tables and columns `schema` declares that the live database lacks."""
    live, declared = reflect(conn), target_schema(schema)
    out = []
    for table, columns in declared.items():
        if table not in live:
            out.append(table)
            continue
        out.extend(f"{table}.{column}" for column in columns if column not in live[table])
    return out


def prepare(conn: sqlite3.Connection, schema: str, *, migrate: bool, store: str) -> None:
    """Reconcile the database to `schema`, or, when it may not migrate, refuse it if it lags."""
    if migrate:
        reconcile(conn, schema)
        return
    lacking = missing(conn, schema)
    if lacking:
        raise RuntimeError(
            f"Firestorm {store} schema is not prepared: it lacks {', '.join(lacking[:12])}"
            f"{' and more' if len(lacking) > 12 else ''}; run the migration first"
        )
