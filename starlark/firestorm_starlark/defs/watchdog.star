"""Typed scorecard and alarm policy over observed run data."""

def _score(facts):
    card = dict(facts.card)
    thresholds = facts.thresholds
    holding = [
        token for token in facts.held
        if token["turn"] != "director" and not (token["pr"] != None and token["turn"] in ("review", "settling"))
    ]
    used = len(holding) if facts.used_tokens == None else facts.used_tokens
    running = len([token for token in facts.held if token["running"]])
    workers = card["tokens"] - facts.child_tokens
    worker_used = used - facts.child_tokens
    full = facts.slots != None and running >= min(facts.slots, max(1, workers - 1))
    starved = workers > 0 and not full and 10 * worker_used >= 7 * workers and 2 * running <= worker_used
    idle = [
        {key: token[key] for key in ("task", "turn", "reason", "since")}
        for token in holding
        if not token["running"] and token["turn"] not in ("review", "mender") and
        token["age_seconds"] >= 3600 * thresholds["max_idle_token_hours"]
    ]
    thrash = [
        {"item": item, "events": count}
        for item, count in sorted(facts.counts.items())
        if count >= thresholds["max_item_events"] and item in facts.live
    ]
    parked = [
        {key: token[key] for key in ("task", "pr", "reason")}
        for token in facts.held
        if token["turn"] == "director" and "ready for the merge queue" not in token["reason"] and
        token["age_seconds"] >= 60 * thresholds["starvation_minutes"]
    ]
    parked_pulls = sorted({entry["pr"]: True for entry in parked if entry["pr"] != None})
    card.update(
        held = used, running = running, starved = starved, idle = idle, thrash = thrash,
        director_parked = parked_pulls, parked_tasks = parked,
    )
    card["alarms"] = _score_alarms(card, facts, full)
    return card

def _score_alarms(card, facts, full):
    alarms = []
    thresholds = facts.thresholds
    dry_tasks, dry_hours = len(card["dry_tasks"]), card["dry_hours"]
    since = facts.since_display
    if card["ledger_reduction_since_last_merge"] <= 0 and (
        dry_tasks >= thresholds["dry_spin_tasks"] or dry_hours >= thresholds["dry_spin_hours"]
    ):
        alarms.append({
            "name": "dry_spin",
            "detail": (
                "%d tasks ended without a pull request and %s hours passed with nothing merged and " +
                "no tracked ledger row retired since %s"
            ) % (dry_tasks, dry_hours, since),
        })
    idle = card["idle"]
    lasted = card["starved"] and facts.starved_seconds >= 60 * thresholds["starvation_minutes"]
    if (idle and not full) or lasted:
        detail = (
            "; tasks %s hold tokens with nothing running or pending" % ", ".join([str(token["task"]) for token in idle])
            if idle else "; starved since %s" % facts.starved_display
        )
        alarms.append({
            "name": "token_starvation",
            "detail": "%d of %d tokens held, %d running%s" % (card["held"], card["tokens"], card["running"], detail),
        })
    thrash, plan_events = card["thrash"], card["plan_events"]
    if thrash or plan_events >= thresholds["max_plan_events"]:
        detail = "; churning without being integrated: " + ", ".join([
            "%s (%s)" % (item["item"], item["events"]) for item in thrash
        ]) if thrash else ""
        alarms.append({"name": "plan_thrash", "detail": "%d plan events since %s%s" % (plan_events, since, detail)})
    fake = card["fake_closures"]
    if fake:
        alarms.append({
            "name": "fake_closure",
            "detail": "integrated at a commit not landed on the working branch: " + ", ".join([
                "%s at %s" % (entry["item"], (entry["sha"] or "no commit")[:10]) for entry in fake
            ]),
        })
    zero_delta = card["zero_delta_merges"]
    if zero_delta >= thresholds["zero_delta_merges"]:
        alarms.append({
            "name": "zero_delta_drift",
            "detail": "the last %d merges onto the working branch retired no row of any tracked debt ledger" % zero_delta,
        })
    parked, expired = card["parked_tasks"], card["expired_consultations"]
    if expired >= thresholds["expired_consultations"] or len(parked) >= thresholds["director_parked"]:
        tasks = ", ".join([
            "task %s%s" % (token["task"], " (#%s)" % token["pr"] if token["pr"] else "") for token in parked
        ]) or "none"
        alarms.append({
            "name": "escalation_churn",
            "detail": (
                "%d questions to the director expired or were ignored; tasks parked on the director's turn: %s"
            ) % (expired, tasks),
        })
    debt = card["unaccounted_rows"]
    if debt > 0 and card["running"] == 0 and card["last_grade"] == "verified_wait":
        breakdown = ", ".join([
            "%s: %d" % (name, count) for name, count in sorted(facts.unaccounted_ledgers.items()) if count > 0
        ]) or "%d rows" % debt
        alarms.append({
            "name": "premature_victory_stall",
            "detail": "last grade is verified_wait with 0 running workers while %d unaccounted debt row(s) remain (%s)" % (debt, breakdown),
        })
    return alarms

def _cause(card, alarm):
    name = alarm["name"]
    if name == "priority_stall":
        return alarm["target"], alarm["recommendation"]
    if name == "premature_victory_stall":
        return (
            "unaccounted-debt",
            "Dispatch implementers for the remaining unaccounted debt rows or record owner-answered " +
            "exempt_ledger_rows before waiting.",
        )
    if name == "token_starvation":
        tasks = ", ".join([str(task) for task in sorted({token["task"]: True for token in card["idle"]})])
        return (
            tasks or "held-capacity",
            "Reassign or stop idle tasks %s." % tasks if tasks else
            "Check queued assignments and free a token for a follow-up.",
        )
    if name == "escalation_churn":
        pulls = ["#%s" % pr for pr in sorted({pr: True for pr in card["director_parked"]})]
        tasks = ["task %s" % row["task"] for row in card["parked_tasks"] if not row["pr"]]
        target = ", ".join(pulls + tasks)
        return target or "expired-questions", (
            "Review %s, reassign any remaining work, and close obsolete pull requests." % target if target else
            "Review expired questions and send the decision that still blocks work."
        )
    if name in ("plan_thrash", "fake_closure"):
        rows = card["thrash"] if name == "plan_thrash" else card["fake_closures"]
        items = ", ".join(sorted({item["item"]: True for item in rows}))
        return items or "plan", (
            "Consolidate overlapping plan items: %s." % items if items and name == "plan_thrash" else
            "Reopen %s and attach the landed commit." % items if items else
            "Consolidate repeated plan items around the work that can land."
        )
    if name == "zero_delta_drift":
        return (
            "zero-delta-drift",
            "Avoid PR dust: bundle prerequisites with actual ledger row or tag retirement in a substantive logical batch. " +
            "Split out refactor or setup PRs only when they are substantial and enable a concrete logical change.",
        )
    if name == "dry_spin":
        tasks = ", ".join([str(task) for task in sorted(card["dry_tasks"])])
        dispatch = "Review the outcomes of tasks %s and dispatch" % tasks if tasks else "Dispatch"
        return tasks or "no-landing", (
            "%s a substantive logical batch (or a substantial enabling refactor) tied to the current debt ledger." % dispatch
        )
    return "", "Choose work that retires rows on the smallest tracked ledger."

def _wake(card, recent):
    causes, alarms = {}, []
    for alarm in card["alarms"]:
        target, recommendation = _cause(card, alarm)
        alarm = dict(alarm, target = target, recommendation = recommendation)
        alarms.append(alarm)
        causes[alarm["name"] + ":" + target] = alarm
    known = {key: True for key in recent}
    fresh = sorted([key for key in causes if key not in known])
    return {
        "alarms": alarms,
        "fresh": [causes[key] for key in fresh],
        "keys": fresh or sorted(causes),
    }


def _initial_severity(alarms, has_auditor):
    # A configured auditor decides whether the director needs to act.
    if has_auditor or all([alarm["name"] == "priority_stall" for alarm in alarms]):
        return "warning"
    return "needs_director"


def _cooldown_seconds():
    return 7200


def _priority_stall(facts):
    if not facts["lapsed"] or not facts["other_work_started"]:
        return None
    name, stranded = facts["ledger"], facts["stranded"]
    return {
        "name": "priority_stall",
        "target": "%s, #%d" % (name, stranded) if stranded else name,
        "detail": (
            "%s has %d rows and has gone %s h without a row reduction, a pending task, " +
            "or a mergeable PR in CI while other work started."
        ) % (name, facts["rows"], facts["elapsed_hours"]),
        "recommendation": (
            "Assign a restack or CI attribution task for #%d on %s, or close it if obsolete." % (stranded, name)
            if stranded else "Assign a task to retire the next row in %s." % name
        ),
    }

_Dict = storm.provider("dict")
_List = storm.provider("list")

score = storm.rule(
    name = "score",
    arguments = [storm.provider("struct")],
    graph = {"run": storm.node(_score, _Dict)},
)
cooldown_seconds = storm.rule(
    name = "cooldown_seconds",
    arguments = [],
    graph = {"run": storm.node(_cooldown_seconds, storm.provider("int"))},
)
wake = storm.rule(
    name = "wake",
    arguments = [_Dict, _List],
    graph = {
        # Only a fresh cause can request an actor; only the host can admit one.
        "run": storm.node(_wake, _Dict, handoffs = {"audit": "launch"}),
        "launch": storm.effect("spawn_actor"),
    },
)
initial_severity = storm.rule(
    name = "initial_severity",
    arguments = [_List, storm.provider("bool")],
    graph = {"run": storm.node(_initial_severity, storm.provider("string"))},
)
priority_stall = storm.rule(
    name = "priority_stall",
    arguments = [_Dict],
    graph = {"run": storm.node(_priority_stall, storm.provider("dict", nullable = True))},
)
