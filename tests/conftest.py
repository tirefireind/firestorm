"""Defaults for a test run outside Bazel, as in Firestorm's exported repo.

Bazel gives each test the pinned Node and tattle's files through its `env`
(BUILD.bazel), and never ships this file into a test's runfiles, so a Bazel run
is untouched. Outside it, Node comes from PATH and tattle from a checkout beside
this one, which is where Firestorm itself looks for it (`trackers/tattle.py`).
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
_TATTLE = _ROOT.parent / "tattle"

if node := shutil.which("node"):
    os.environ.setdefault("TATTLE_NODE", node)
    os.environ.setdefault("FIRESTORM_TEST_NODE", node)
os.environ.setdefault("TATTLE_CLI", str(_TATTLE / "ctl" / "tattlectl.ts"))
os.environ.setdefault("TATTLE_SCHEMA", str(_TATTLE / "schema" / "state.v1.schema.json"))
os.environ.setdefault("TATTLE_WRITER", str(_ROOT / "writer" / "src" / "main.ts"))
