# Importing Firestorm Starlark in pytest

Use `storm_test` to test a shipped definition, pure decision function, or flow entrypoint without translating Starlark into Python. The wrapper configures a pytest plugin before collection, so module-level imports work. The importer resolves `load()` labels with Firestorm's Stormfile resolver, captures those sources in a test bundle, and evaluates function exports through the pinned historical function decoder. No running storm, credentials, or local checkout lookup is needed.

```starlark
load("//tools/storm:defs.bzl", "storm_test")

storm_test(
    name = "test_review_policy",
    srcs = ["test_review_policy.py"],
    storm_modules = {"review_turn": "@firestorm//defs:review_turn.star"},
)
```

```python
from firestorm.bundles.runtime import record
from storm_modules.review_turn import scope


def test_pull_below_floor():
    decision = scope(record(number=41), record(min_pr=42), record(circuit_paused=False, legacy=False))
    assert decision["turn"] == "out_of_scope"
    assert decision["dispatch"] is False
```

Run the target with `bazel test //path/to/package:test_review_policy`. To run the wrapper's own examples and isolation tests, use `bazel test //projects/firestorm/starlark/testing/...`.

- `storm_modules` maps Python aliases to Firestorm load labels. Only those aliases are importable from Python; their transitive loads are available inside Starlark. Firestorm's shipped `@firestorm//defs:` and `//projects/firestorm/defs:` labels are already provided. For any other entry or transitive load, declare the files in `storm_library` targets and pass those targets to the test's `storm_deps`. A library can list other libraries in `deps`; see `example` and `example_helper` in the [test BUILD file](BUILD.bazel). As in a production Stormfile, `:file.star` is relative to the entry package (here, the test's Bazel package); `//package:file.star` and bare repo-relative paths resolve from the workspace root.
- Import public Starlark exports. Calling an imported function directly uses the historical function ABI: ordinary dicts stay dicts; `record(...)` supplies Starlark attribute access. Importing a function does not run it. Use the `storm_flow` pytest fixture to observe effects from flow entrypoints without wiring live integrations. See the existing decision harness at `//projects/firestorm:test_starlark_decision_harness` for applied charts.
- The wrapper passes the aliases and package as pytest options. The plugin installs `storm_modules` before collection and removes it at session teardown. It does not handle ordinary Python imports or search for `.star` files on `sys.path`.

## Replay an imported flow

Add the [scenario log library](log/README.md) (`//projects/firestorm/starlark/testing/log`) to the `storm_test` dependencies. For local policies, use a `storm_library` in `storm_deps`, and give each entry module an alias in `storm_modules`.

Import the public entrypoint, then pass the function **without calling it** to `storm_flow`. Each call returns a fresh coroutine evaluator bound to the importer's captured bundle. Supply the attributes and resources the flow expects; the fixture pins code, not target configuration.

```python
from firestorm.testing.scenario_log import assert_effects, replay
from storm_modules.receipt import complete


def test_receipt(storm_flow):
    # complete(ctx) calls ctx.actions.done(ctx.event["receipt"]).
    inputs = [
        {"kind": "clock", "now": 100},
        {"kind": "facts", "event": {"receipt": "accepted"}},
        {"kind": "clock", "now": 101},
    ]
    expected = [[], [{"kind": "completion", "result": "accepted"}], []]
    assert_effects(replay(storm_flow(complete), inputs, attrs={}), expected)
```

The [shipped review panel scenario](../../tests/test_starlark_flow_harness.py) runs the same log through `@firestorm//defs:review.star` and a Stormfile-bound host reopened by `ReviewWorkflow`. Its alternate policy is a `storm_library` fixture, not a historical Stormfile. Use the applied path to check that a target selects the intended implementation and binds its actors and resources. Keep adapter tests for live checks and writes.

The [review, recovery and delivery scenarios](scenarios) reopen captured pins and compare ordered decisions on the same observations. At the first changed request, stop or supply a new simulated history; never feed a counterfactual the old request's receipt. An asserted request is not proof of a Git push, Forgejo write, actor launch or Midden report.

```sh
# Run the shipped review scenario and the pinned flow checks in its target.
bazel test //projects/firestorm:test_starlark_flow_harness

# Run the policy scenarios, the importer and log tests, and the native host suite.
bazel test //projects/firestorm/starlark/...
```
