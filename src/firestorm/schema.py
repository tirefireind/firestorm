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
from firestorm._queries import Queries

from firestorm.plugins.agent import GOAL_SESSION_ROUTING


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


def upgrade_repair_dispatch(queries: Queries) -> None:
    """Re-key legacy web repair receipts before additive reconciliation."""
    legacy = ("repo", "pr_number", "publication")
    with queries.transaction(mode="IMMEDIATE") as tx:
        columns = tx.repair_dispatch_columns().fetchall()
        names = tuple(column.name for column in columns)
        if not columns or "attempt_key" in names:
            return
        if names != legacy or tuple(column.pk for column in columns) != (1, 2, 3):
            raise RuntimeError("unexpected legacy pr_repair_dispatch schema")
        # Run one statement at a time so the schema check and rebuild share the write lock.
        tx.rename_legacy_repair_dispatch()
        tx.create_rekeyed_repair_dispatch()
        tx.copy_legacy_repair_dispatch()
        tx.drop_legacy_repair_dispatch()


def prepare_session_classes(queries: Queries, *, migrate: bool) -> bool:
    """Prepare class storage atomically; return False only before the console table is created."""
    if queries.session_class_bridge_ready():
        return True
    if not migrate:
        raise RuntimeError(
            "Firestorm web schema is not prepared: it lacks the session class bridge; run the migration first"
        )
    with queries.transaction(mode="IMMEDIATE") as tx:
        if tx.session_class_bridge_ready():
            return True
        columns = {column.name for column in tx.agent_session_columns()}
        if not columns:
            return False
        if "session_class" not in columns:
            tx.add_session_class()
        tx.backfill_session_classes()
        tx.mirror_session_class()
    return True


def prepare_goal_session_routing(queries: Queries, *, migrate: bool) -> None:
    """Install the versioned view definitions and their trusted policy together."""
    expected = {key: (facts.receiver, facts.lane, facts.storm_authority) for key, facts in GOAL_SESSION_ROUTING.items()}

    def ready(tx: Queries) -> bool:
        if not tx.goal_session_routing_installed():
            return False
        actual = {
            row.session_class: (row.receiver, row.lane, row.storm_authority)
            for row in tx.goal_session_routing_facts()
        }
        # Schema-only reconciliation can leave an empty table; that is not a receipt.
        if actual and actual != expected:
            raise RuntimeError("Firestorm web schema has a goal-session routing policy different from this release")
        return actual == expected

    if ready(queries):
        return
    if not migrate:
        raise RuntimeError("Firestorm web schema lacks goal-session routing; run the migration first")

    # Reconciliation does not replace existing views. Keep the generated DDL and
    # policy seed under the same write lock so neither can be observed on its own.
    with queries.transaction(mode="IMMEDIATE") as tx:
        if ready(tx):
            return  # Another opener finished while we waited for the write lock.
        tx.create_goal_session_routing()
        tx.drop_parked_conversation_reply_view()
        tx.create_parked_conversation_reply_view()
        tx.drop_consultation_goal_receiver_view()
        tx.create_consultation_goal_receiver_view()
        for key, (receiver, lane, authority) in expected.items():
            tx.seed_goal_session_routing(
                session_class=key, receiver=receiver, lane=lane, storm_authority=authority
            )


def prepare_saved_revisions(queries: Queries, *, migrate: bool) -> None:
    """Backfill saved revisions and install the rolling-restart bridge exactly once."""
    if queries.saved_revision_bridge_ready():
        return
    if not migrate:
        raise RuntimeError(
            "Firestorm web schema is not prepared: it lacks the saved revision bridge; run the migration first"
        )
    with queries.transaction(mode="IMMEDIATE") as tx:
        if tx.saved_revision_bridge_ready():
            return  # Another opener may have migrated while we waited for the write lock.
        tx.copy_saved_actors()
        tx.copy_saved_graphs()
        tx.mirror_actors_to_current()
        tx.mirror_actors_to_previous()
        tx.mirror_graphs_to_current()
        tx.mirror_graphs_to_previous()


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
