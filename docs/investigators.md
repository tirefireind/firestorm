# Trusted-base investigators

A prime can start a classical investigator even when all its writers or PR
slots are occupied. Its Starlark action calls
`ctx.incidents.investigate(pr = pr, label = label)`. Declare the action on
the prime along with `investigator = storm.function(":policy.star", "decide")`
and `midden_resource = "contact-light-ktf"`. The function receives job,
repository (repo), trusted_ref, manifest, pr, head, sha (base), label,
failed check names (failures), and attempts so far. Return `"run"` to measure
one more time, `"report"` to request a verified report, or `"finish"` to stop.
For example, after checking scope and the failing CI context:

```python
def decide(obs):
    if "Bazel Test / Test (pull_request)" not in obs.failures:
        return "finish"
    if len(obs.attempts) < 5:
        return "run"
    return "report" if "failed" in obs.attempts else "finish"
```

The dispatcher accepts one owned open PR failing CI against the repository's
trusted branch and one exact target. The prime identifies the failing label
from the failed run; the host establishes the failure independently on trunk.
It allows up to five serial executions per request, not a suite. It refuses
reports for a changed head/base, an unverified run, or an all-pass series.
The result comes back as a supervisor event. The dispatcher keeps the request,
pinned manifest, attempts and evidence below `investigations/<job>/`.
An inconclusive measurement can be requested again. No PR write, change to
Bazel routing, span closure, approval or CI override is conferred by this action.

## Provisioning

The operator installs a resource descriptor outside all actor mounts at
`<instance>/resources/midden/contact-light-ktf.json`. Example:

```json
{
  "repo": "https://git.tirefireind.us/contact-light/source",
  "trusted_ref": "trunk",
  "job": "sv-ktf",
  "url": "https://midden.tirefireind.us",
  "forge": "tirefire",
  "token": "op://vault/item/field",
  "account": "dispatch-op-service-account"
}
```

Supply the named service account through the dispatcher unit's systemd
credentials directory. Only the short-lived `op read` subprocess receives
the account; the bound Midden client receives the returned token. Neither
is passed to Bazel, the prime, the manifest or the evidence files. Do not
grant the service account to actor roles. No fallback to a shared Midden
environment variable. Remove the resource to revoke future reports.
