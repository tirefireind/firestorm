# Firestorm Operator & Apex Crib Sheet

Minimal high-signal invariants for ad-hoc apex/operator diagnostics against a live Firestorm instance (e.g. `firestorm-review` at `http://127.0.0.1:8766`).

## Paths & Services
- **Instance root:** `~/.cache/firestorm-review/` (`state.sqlite3`, `dispatch.sqlite3`, `releases/`, `config.json`).
- **Env & grants:** `~/.config/firestorm/firestorm-review.env`, `~/.config/firestorm/firestorm-review.landing.env`.
- **Systemd user units:** `firestorm-web@firestorm-review`, `firestorm-dispatch@firestorm-review`, `firestorm-autodeploy@firestorm-review`, `firestorm-tmux@firestorm-review`.

## Two-Database Split & Common Schema Gotchas
- **`state.sqlite3`** (web/durable state):
  - `job`, `conversation`, `pr_ownership`, `model_call`, `supervisor_command`, `owner_incident`.
  - `agent_session`: column is `status` (not `state`).
  - `consultation`: ordered by `rowid` (no `created_at` column).
  - `agent_notification`: unread rows have `read_at IS NULL` (no `state` column).
- **`dispatch.sqlite3`** (scheduler/watch state):
  - `watch`, `watch_sweep_event`, `watch_observation`, `watch_case`, `supervisor_task`, `supervisor_head`, `supervisor_event`, `efficacy_finding`, `watchdog_audit`.
  - `decision_chart_trace`: timestamp column is `observed_at` (not `at`).

## HTTP API Quirks
- `POST /api/consultations/{id}/reply`: requires `expected_revision` (integer) and `idempotency_key` (string), plus `option_id` for a structured choice and/or `message` for free text (`message` may accompany `option_id`; `note` is ignored).
- `POST /api/jobs/{id}/goal`: body `{"goal": "..."}`.
- `POST /api/projects/reconcile`: reloads mounted `.firestorm/` bundles from trusted refs.
- `POST /api/notifications/{id}/read`: marks an `agent_notification` read.

## Landing Grant Invariants
- Never add new `FIRESTORM_LANDING_GRANT` fields to `firestorm-review.landing.env` until the release supporting them is activated and running — `LandingGrant._parse` rejects unknown/unmatched formats and disables landing for the whole env.
- **Replace** (never append alongside) an overlapping repo entry in `FIRESTORM_LANDING_GRANT`; `matching_from_env` requires an exact single match.
