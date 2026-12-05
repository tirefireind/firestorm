def _wrap(v):
    if type(v) == "dict":
        return struct(**{k: _wrap(val) for k, val in v.items()})
    if type(v) == "list":
        return [_wrap(x) for x in v]
    return v

def _record(**defaults):
    def _build(data = None, **overrides):
        if type(data) == "struct":
            raw = {k: getattr(data, k) for k in dir(data)}
        elif data != None:
            raw = dict(data)
        else:
            raw = {}
        raw.update(overrides)
        for key in raw:
            if key not in defaults:
                fail("unknown field %r (expected one of %s)" % (key, ", ".join(sorted(defaults.keys()))))
        merged = dict(defaults)
        merged.update(raw)
        return struct(**{k: _wrap(v) for k, v in merged.items()})
    return _build

def _machine(name, entry, entries = None, args = None, decision = False):
    return struct(
        name = name,
        decision = decision,
        entry = entry,
        entries = entries if entries != None else [entry],
        args = args if args != None else [],
    )

def _step_wait(turn = "", reason = "", tier = "classical", **extra):
    return dict({"_exit": "wait", "turn": turn, "reason": reason, "tier": tier, "dispatch": False}, **extra)

def _step_classical(turn = "", reason = "", **extra):
    return dict({"_exit": "active", "turn": turn, "reason": reason, "tier": "classical", "dispatch": False}, **extra)

def _step_dispatch(turn = "", reason = "", tier = "workhorse", **extra):
    return dict({"_exit": "active", "turn": turn, "reason": reason, "tier": tier, "dispatch": True}, **extra)

def _step_done(turn = "director", reason = "", tier = "classical", **extra):
    return dict({"_exit": "terminal", "turn": turn, "reason": reason, "tier": tier, "dispatch": False}, **extra)

def _step_escalate(reason = "", turn = "director", tier = "classical", **extra):
    return dict({"_exit": "escalated", "turn": turn, "reason": reason, "tier": tier, "dispatch": False}, **extra)

def _step_out_of_scope(reason = ""):
    return {"_exit": "out_of_scope", "turn": "out_of_scope", "reason": reason, "tier": "classical", "dispatch": False}

def _step_terminal():
    return {"_exit": "terminal", "turn": "director", "reason": "", "tier": "classical", "dispatch": False}

def _step_reject(event):
    return {"_exit": "reject", "event": event}

storm = struct(record = _record, machine = _machine, wrap = _wrap)
step = struct(
    wait = _step_wait,
    classical = _step_classical,
    dispatch = _step_dispatch,
    done = _step_done,
    escalate = _step_escalate,
    out_of_scope = _step_out_of_scope,
    terminal = _step_terminal,
    reject = _step_reject,
)
