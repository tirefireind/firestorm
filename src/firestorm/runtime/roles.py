"""Runner-only roles, not eligible for a storm source or persona bundle."""

from firestorm.bundles.personas import WATCH_ROLES

TANK_READER = "tank-reader"
TANK_WRITER = "tank-writer"
TANK_ROLES = (TANK_READER, TANK_WRITER)
TANK_CONTEXT_FILE = "room-context.jsonl"
RUNNER_ROLES = WATCH_ROLES + TANK_ROLES
