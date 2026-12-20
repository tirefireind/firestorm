# Trusted-base investigators

A prime can start a classical investigator even when all its writers or PR
slots are occupied. Its Starlark action calls
`ctx.incidents.investigate(pr = pr, label = label)`. Declare the action on
the prime along with `investigator = storm.function(":policy.star", "decide")`
and `midden_resource = "contact-light-ktf"`. Set `investigator_abi = "v2"`
on the same prime to use the structured protocol below. The pinned function
receives a record with `job`, `repo`, `trusted_ref`, `manifest`, `policy` (the function
reference), `pr`, `head`, `sha` (base), and `label`. It receives these
observations as well:

- `wip`, `ci`, and `checks` are the draft/WIP flag, aggregate Forgejo CI
  status, and the newest status for each check context. Each check includes
  `context`, `status`, and the Forgejo status `id` (a string, empty when
  unavailable). The host refreshes these facts for each new decision. On
  restart, it reuses completed decisions with their recorded observations.
  The host does not require a red check or filter out WIP.

- `phase` is `"request"` on an explicit request, `"outcome"` after a probe or
  report, and `"publication"` after the Midden lookup when a POST would be
  needed. Only `"publication"` has `proposed_report`, the prior `report`
  decision (including its evidence ordinal and reason).
- `attempts` is the ordered list of host probe packets for this request. Each
  includes `status` (`"passed"`, `"failed"`, or `"inconclusive"`), `sha`, `label`,
  `detail`, and the two evidence digests (empty if unavailable). An interrupted
  probe without a recorded packet counts as an inconclusive attempt.
- `report` is `None` until attempted, then a receipt with `status`: `"reported"`,
  `"existing"`, `"unconfirmed"`, `"interrupted"`, or `"withdrawn"`. The first two
  include the confirmed `span_id`. `"unconfirmed"` and `"interrupted"` do not
  mean no span was opened. `"withdrawn"` retains the terminal publication
  `decision`; no POST was sent and there is no further outcome decision.
- `previous` is `None` when there is no earlier queued request under the same
  pins. Otherwise it contains that request's `intake`, `attempts`, `report`,
  terminal `decision` (or `None`), and `refusal` (a host refusal reason or
  `None`). An unavailable Forgejo authority check uses the fixed refusal
  `could not verify investigation authority`, not the remote error text.
  `authority_changed` compares the current and earlier grants without exposing
  grant contents or credentials.

Return a dictionary with `action` and a short, printable `reason` (at most
600 characters). On a request, `run` starts a probe and `finish` declines. On
an outcome, `run` measures once more, `finish` closes the request, `retry`
ends the request and permits a later explicit request, and `report` requests
a verified Midden report. At publication, `report` authorizes the POST and
may replace the nominated packet and reason; `finish` or `retry` withdraws
it and ends the request. `report` always requires `evidence`, the one-based
ordinal of a failing packet **from the current request**, not a packet or SHA
supplied by policy. The final report reason is sent to Midden.

```python
def decide(obs):
    failed = [check["context"] for check in obs.checks if check["status"] == "failure"]
    if obs.wip or "Bazel Test / Test (pull_request)" not in failed:
        return {"action": "finish", "reason": "Outside the test campaign"}
    if obs.phase == "publication":
        return obs.proposed_report
    if obs.report != None:
        if obs.report["status"] in ("unconfirmed", "interrupted"):
            return {"action": "retry", "reason": "Midden did not confirm the report"}
        return {"action": "finish", "reason": "Midden confirmed an effective span"}
    for i, attempt in enumerate(obs.attempts):
        if attempt["status"] == "failed":
            return {"action": "report", "evidence": i + 1, "reason": "Reproduced on trusted base"}
    if len(obs.attempts) < 3:
        return {"action": "run", "reason": "Measure again before drawing a conclusion"}
    return {"action": "finish", "reason": "No verified failure in three measurements"}
```

The dispatcher accepts one owned, open PR aimed at the current trusted
branch of the same repository and one exact target. The prime supplies the
label; the host independently measures the trusted base. Host
ceilings are five serial probes and one report attempt per explicit request.
The dispatcher refuses mismatched evidence, unverified failures, changed pins,
and missing or changed authority. Midden publication is idempotent: an
already-effective span needs no write, and a restart does not blindly repeat
an interrupted publication. An explicit request with changed CI, WIP, or grant
observations goes back to policy with the previous outcome. So does a new
request whose authority checks pass after a queued effect was refused because
its authority changed or could not be verified. The refused attempt is not
resumed. Otherwise, with identical observations and authority, the host returns
the last receipt instead of repeating effects unless policy explicitly permitted
a retry. A request-time decline takes no slot and does not block a later explicit
intake.
No PR write, change to Bazel routing, span closure, approval, or CI override is
conferred by this action.

The supervisor receives a result event. Under `investigations/<job>/<key>/`,
`receipt.json` summarizes the last queued request and its decision or host
refusal. Each request directory (including a decline) retains `decision-*.json`
with the exact observations and decisions. A queued run also retains
`evidence-*.json` and the probe artifacts, and (if requested) `report.json`.
To replay a decision, load the bundle by `observation.manifest`, and call
`observation.policy` against `record(**observation)` using the bundle’s `PinnedRules.policy` binding.
The same observation can be replayed against an alternate bundled policy
without running Bazel or contacting Midden.

## Existing pins and receipts

A manifest without `investigator_abi` keeps the v1 contract; it does not need
rebuilding or repinning. V1 receives `job`, `repo`, `trusted_ref`, `manifest`,
`pr`, `head`, `sha`, `label`, sorted `failures` (failed CI context names), and
`attempts` (probe statuses). It returns `"run"`, `"finish"`, or `"report"`.
V1 still requires a non-draft PR with failing CI and pins the failed contexts.
An inconclusive probe ends a v1 request without calling the pin again or
reporting. A new explicit request starts fresh. In v2, the policy decides what
to do with inconclusive evidence.
`"report"` names the first failed packet and ends the request after a single
report attempt. The host still verifies authority and evidence before any probe
or report write. The host selects the ABI from the trusted manifest, never by
trying another protocol after a policy error. For v1 decision replay, the
function reference is in the trace's top-level `policy` field.

Already completed v1 receipts still deduplicate the same request; reposting a
CI status under a new ID does not change the v1 facts. A completed receipt left
with a pending marker is delivered unchanged. The original pending
format did not record the grant fingerprint or a report-in-progress marker. An
unfinished request in that format is recorded as refused without running a
probe or repeating a possible POST. Its original evidence stays in place.
If it already saved probe evidence, a POST may have happened. A retryable old
receipt ending in `action: "report"` without a confirmed report is also
uncertain. For either case, a fresh explicit request for the same pins first
checks for an effective span at the pinned SHA and label under the current
grant. Only a definite absence allows the pin to choose another measurement.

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
