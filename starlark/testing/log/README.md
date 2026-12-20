# Pinned flow scenario logs

This test-only package drives a pinned coroutine evaluator without running any actors or
publishing anything. Keep the input log and expected effect steps in separate
lists; expected effects never enter the evaluator.

Each input row is a map:

| Kind | Fields | Meaning |
| --- | --- | --- |
| `facts` | `event`: map | Start evaluation on the first facts row. Shallowly update the event on later facts rows. A nested value is replaced, not merged. |
| `clock` | `now`: integer Unix seconds | Set `ctx.event["now"]` without using real time. Clock rows before the first facts row seed the clock without starting the flow. |
| `reply` | `key`: string, `result`: value | Settle a previously offered actor future exactly once, with the supplied result. |

Bind `HistoricalRules.replay` to the saved implementation reference from an applied Stormfile or use `storm_flow(imported_function)`
under [`storm_test`](../README.md). Pass the target's attributes and any captured
resources to `replay(evaluate, inputs, attrs=attrs, resources=resources)`. It yields one ordered
list of effects per input row, even when the list is empty. An actor request is
new only on its first appearance; a replay that omits a previously declared
future or changes its request is an error. Completion and publication are
terminal: subsequent clock and fact rows emit no effects.

Use `assert_effects(replay(...), expected_steps)` to report the first differing
input row and effect. Request and effect comparisons use canonical JSON: map
key order is irrelevant, but `false` and `0` are distinct. For a restart, open
a fresh evaluator from the same bundle and feed the saved input prefix before the
new rows. Compare the entire replay to the same expectations, or consume the
prefix and compare only the suffix. Never feed earlier plans or effects into
replay. For an alternate policy, use the same input log with a separate set of
expectations. Comparing it to the original expectations can also locate its
first changed effect.

Time and facts are explicit scenario inputs, not a simulated scheduler.
The historical runtime still evaluates the bundled Starlark and enforces its contract.
The harness does not manufacture replies, apply retry or deadline policy, or
stand in for production integration or authorization checks. See
`test_scenario_log.py` for a multi-step example using a real bundle rebuilt from
its persisted layers after the source changes.

## Running the tests

```sh
# Run one host harness directly by its original label.
bazel test //projects/firestorm:test_starlark_flow_harness

# Run the action, decision, and flow host harnesses together.
bazel test //projects/firestorm/starlark:pinned_host_tests

# Run all Starlark tests, including the scenario-log runner's own tests.
bazel test //projects/firestorm/starlark/...
```

The native suite includes the three existing Firestorm test targets. The
[importer-backed review scenario](../README.md#replay-an-imported-flow) keeps
its original executable label in the parent package. Both that label and
recursive discovery select the same test; the suite does not build a copy.
