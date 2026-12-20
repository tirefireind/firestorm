# Stormfile constructors for typed flow targets, actions, references, and statecharts.

def _attr(type_name, mandatory, default, **extra):
    return dict({"type": type_name, "mandatory": mandatory, "default": default}, **extra)

def _repo(mandatory = False, default = None):
    return _attr("git_repo", mandatory, default)

def _actor_bundle(mandatory = False, default = None):
    return _attr("actor_bundle", mandatory, default)

def _identity(mandatory = False, default = None):
    return _attr("forge_identity", mandatory, default)

def _prompt(mandatory = False, default = None):
    return _attr("prompt", mandatory, default)

def _review_panel(mandatory = False, default = None):
    return _attr("review_panel", mandatory, default)

def _mount_list(mandatory = False, default = []):
    return _attr("mount_list", mandatory, default)

def _int(mandatory = False, default = 0, doc = "", min = None, max = None, kind = None, tunable = False):
    return _attr("int", mandatory, default, doc = doc, min = min, max = max, kind = kind, **({"tunable": True} if tunable else {}))

def _float(mandatory = False, default = 0.0, doc = "", min = None, max = None, tunable = False):
    return _attr("float", mandatory, default, doc = doc, min = min, max = max, tunable = tunable)

def _bool(mandatory = False, default = False, doc = "", tunable = False):
    return _attr("bool", mandatory, default, doc = doc, **({"tunable": True} if tunable else {}))

def _string(
        mandatory = False,
        default = "",
        values = [],
        doc = "",
        min_len = None,
        max_len = None,
        pattern = None,
        kind = None,
        strip = False,
        tunable = False):
    """A string. `pattern` is a regular expression the whole value (stripped, with `strip`) must match;
    the host checks it, since Starlark has none. `kind` names it in a refusal."""
    return _attr(
        "string",
        mandatory,
        default,
        values = values,
        doc = doc,
        min_len = min_len,
        max_len = max_len,
        pattern = pattern,
        kind = kind,
        strip = strip,
        **({"tunable": True} if tunable else {})
    )

def _string_list(mandatory = False, default = [], doc = "", min_len = None, max_len = None, pattern = None, kind = None):
    """A list of strings: its length within min_len..max_len, and each matching `pattern`."""
    return _attr(
        "string_list",
        mandatory,
        default,
        doc = doc,
        min_len = min_len,
        max_len = max_len,
        pattern = pattern,
        kind = kind,
    )

def _object(mandatory = False, default = None, doc = "", check = None, kind = None):
    """An object serialized as JSON. A host check can constrain its shape."""
    return _attr("object", mandatory, default, doc = doc, check = check, kind = kind)

def _duration(mandatory = False, default = None):
    return _attr("duration", mandatory, default)

def _ref(rule, mandatory = False, default = None):
    return _attr("ref", mandatory, default, rule = rule)

def _ref_list(rule, mandatory = False, default = []):
    return _attr("ref_list", mandatory, default, rule = rule)

def _allocation(mandatory = False, default = None):
    return _attr("allocation", mandatory, default)

def _workflow(mandatory = False, default = None):
    return _attr("workflow", mandatory, default)

def _function(mandatory = False, default = None):
    return _attr("function", mandatory, default)

attr = struct(
    repo = _repo,
    function = _function,
    actor_bundle = _actor_bundle,
    identity = _identity,
    mount_list = _mount_list,
    prompt = _prompt,
    review_panel = _review_panel,
    int = _int,
    float = _float,
    bool = _bool,
    string = _string,
    string_list = _string_list,
    object = _object,
    duration = _duration,
    ref = _ref,
    ref_list = _ref_list,
    allocation = _allocation,
    workflow = _workflow,
)

# Attr types whose values are built by a host constructor, by the kind that constructor stamps.
_KINDS = {
    "git_repo": "git_repo",
    "function": "function",
    "actor_bundle": "actor_bundle",
    "forge_identity": "forge_identity",
    "duration": "duration",
    "allocation": "allocation",
    "prompt": "prompt",
}

def _kind_of(value):
    return value.get("kind") if type(value) == "dict" else None

def _is_actor(value):
    return (
        _kind_of(value) == "actor_bundle" and
        type(value.get("name")) == "string" and value["name"] and
        type(value.get("role")) == "string" and value["role"] and
        _kind_of(value.get("template")) == "prompt" and
        _kind_of(value.get("model")) in ["model", "storm_param"] and
        type(value.get("env")) == "dict"
    )

def _wire(value):
    """Preserve the distinction between a record and a dictionary in the JSON manifest."""
    if type(value) == "struct":
        return {"kind": "starlark_struct", "fields": {k: _wire(getattr(value, k)) for k in dir(value)}}
    if type(value) == "list":
        return [_wire(x) for x in value]
    if type(value) == "dict":
        if [k for k in value if type(k) != "string"]:
            fail("manifest dictionaries need string keys")
        fields = {k: _wire(x) for k, x in value.items()}
        if len(value) == 2 and "fields" in value and value.get("kind") in ("starlark_struct", "starlark_dict"):
            return {"kind": "starlark_dict", "fields": fields}
        return fields
    return value

def _checked_panel(value, where):
    if type(value) != "struct" or dir(value) != ["reviewers"]:
        fail("%s must be struct(reviewers = [...])" % where)
    if type(value.reviewers) != "list" or not value.reviewers or len(value.reviewers) > 32:
        fail("%s.reviewers must contain 1 to 32 reviewer records" % where)
    reviewers = []
    names = {}
    for reviewer in value.reviewers:
        if type(reviewer) != "struct" or [k for k in dir(reviewer) if k not in [
            "name", "actor", "globs", "required", "instructions", "deadline", "retry",
        ]]:
            fail("%s.reviewers requires reviewer structs with name, actor, and optional globs, required, instructions" % where)
        name = getattr(reviewer, "name", None)
        actor = getattr(reviewer, "actor", None)
        globs = getattr(reviewer, "globs", [])
        required = getattr(reviewer, "required", True)
        instructions = getattr(reviewer, "instructions", "")
        deadline = getattr(reviewer, "deadline", None)
        retry = getattr(reviewer, "retry", None)
        if not valid_key(name) or name in names:
            fail("%s: reviewer name %r must be unique and use 1 to 80 letters, digits, dots, underscores or hyphens" % (where, name))
        if not _is_actor(actor):
            fail("%s.%s: actor must be an actor_bundle" % (where, name))
        if type(globs) != "list" or [g for g in globs if type(g) != "string" or not g or g.startswith("/")]:
            fail("%s.%s: globs must be nonempty repository-relative glob strings" % (where, name))
        if type(required) != "bool" or type(instructions) != "string":
            fail("%s.%s: required must be a bool and instructions must be a string" % (where, name))
        if deadline != None and not _duration_between(deadline, 1, 2592000):
            fail("%s.%s: deadline must be a positive duration up to 30 days" % (where, name))
        if retry != None:
            _check_panel_retry(retry, "%s.%s" % (where, name))
        names[name] = True
        fields = dict(name = name, actor = actor, globs = globs, required = required, instructions = instructions)
        if deadline != None:
            fields["deadline"] = deadline
        if retry != None:
            fields["retry"] = retry
        reviewers.append(struct(**fields))
    return _wire(struct(reviewers = reviewers))

def _duration_between(value, minimum, maximum):
    if _kind_of(value) != "duration":
        return False
    seconds = value.get("seconds")
    return type(seconds) == "int" and seconds >= minimum and seconds <= maximum

def _check_panel_retry(retry, where):
    if type(retry) != "struct" or [name for name in dir(retry) if name not in ["attempts", "initial", "cap"]]:
        fail("%s: retry must be a struct with attempts and optional initial and cap durations" % where)
    attempts = getattr(retry, "attempts", None)
    if type(attempts) != "int" or attempts < 1 or attempts > 32:
        fail("%s: retry.attempts must be between 1 and 32" % where)
    for name in ("initial", "cap"):
        if hasattr(retry, name) and not _duration_between(getattr(retry, name), 0, 2592000):
            fail("%s: retry.%s must be a nonnegative duration up to 30 days" % (where, name))
    if hasattr(retry, "initial") and hasattr(retry, "cap") and retry.cap["seconds"] < retry.initial["seconds"]:
        fail("%s: retry cap must cover the initial delay" % where)

def _checked(target, rule, field, spec, value, legacy = False):
    if legacy:
        return _checked_static(target, rule, field, spec, value, legacy = True)
    if _kind_of(value) == "storm_param":
        where = "%s (%s): %s" % (target, rule, field)
        if not spec.get("tunable") or value["schema"]["kind"] != spec["type"]:
            fail("%s does not accept this dynamic parameter" % where)
        if spec.get("min_len") != None or spec.get("max_len") != None or spec.get("pattern") != None or spec.get("strip"):
            fail("%s: dynamic strings use allowed values, not length, strip or pattern constraints" % where)
        _checked_static(target, rule, field, spec, value["default"])
        return value
    return _checked_static(target, rule, field, spec, value)

def _checked_static(target, rule, field, spec, value, legacy = False):
    """The value an attr holds in the built target, or a failure naming what is wrong with it."""
    kind = spec["type"]
    where = "%s (%s): %s" % (target, rule, field)
    if value == None:
        if spec["mandatory"]:
            fail("%s (%s) needs %s" % (target, rule, field))
        return None
    if kind in _KINDS:
        if kind == "function" and _kind_of(value) == "graph_ref":
            return value
        if _kind_of(value) != _KINDS[kind] or (kind == "actor_bundle" and not legacy and not _is_actor(value)):
            fail("%s must be a %s" % (where, _KINDS[kind]))
    elif kind == "ref":
        if _kind_of(value) != "flow" or value["rule"] != spec["rule"]:
            fail("%s must be a %s target" % (where, spec["rule"]))
        return {"ref": value["name"]}
    elif kind == "ref_list":
        if type(value) != "list" or [t for t in value if _kind_of(t) != "flow" or t["rule"] != spec["rule"]]:
            fail("%s must be a list of %s targets" % (where, spec["rule"]))
        return [{"ref": t["name"]} for t in value]
    elif kind == "mount_list":
        if type(value) != "list" or [m for m in value if _kind_of(m) != "host_mount"]:
            fail("%s must be a list of host_mount" % where)
    elif kind == "string_list":
        if type(value) != "list" or [s for s in value if type(s) != "string"]:
            fail("%s must be a list of strings" % where)
    elif kind == "string":
        if type(value) != "string" or (spec["values"] and value not in spec["values"]):
            fail("%s must be one of %s" % (where, spec["values"]) if spec["values"] else "%s must be a string" % where)
        if spec.get("max_len") != None and len(value) > spec["max_len"]:
            fail("%s must be at most %d characters" % (where, spec["max_len"]))
    elif kind in ("int", "float"):
        if type(value) != kind and not (kind == "float" and type(value) == "int"):
            fail("%s must be a %s" % (where, kind))
        if (spec.get("min") != None and value < spec["min"]) or (spec.get("max") != None and value > spec["max"]):
            fail("%s must be within %s..%s" % (where, spec.get("min"), spec.get("max")))
    elif kind == "object":
        if type(value) not in ("dict", "struct"):
            fail("%s must be an object" % where)
        return value if legacy else _wire(value)
    elif kind == "review_panel":
        return _checked_panel(value, where)
    elif kind == "workflow":
        if legacy:
            if type(value) != "function" or str(value).split(".")[-1].startswith("_"):
                fail("%s must be a public Starlark function" % where)
            return str(value)
        if _kind_of(value) not in ("function", "graph_ref"):
            fail("%s must be a storm.function or storm.graph_ref reference" % where)
    elif type(value) != kind:
        fail("%s must be a %s" % (where, kind))
    return value

def _action_spec(name, implementation, args, doc, aliases):
    for field, spec in args.items():
        if type(spec) != "dict" or "type" not in spec:
            fail("action %s: %s must be an attr" % (name, field))
    return {
        "kind": "action",
        "name": name,
        "doc": doc,
        "args": args,
        "aliases": aliases,
        "implementation": implementation,
    }

def action(implementation, args = {}, doc = "", aliases = [], name = None):
    """Declare an action using its public function reference and argument schema."""
    if _kind_of(implementation) != "function":
        fail("action implementation must be a storm.function reference")
    return _action_spec(name or implementation["name"], implementation, args, doc, aliases)

def _runtime_action(name, implementation, args = {}, doc = "", aliases = []):
    return _action_spec(name, implementation, args, doc, aliases)

def action_manifest(actions):
    """Each action's doc, aliases and args, for the agent's tool schema."""
    return {a["name"]: {"doc": a["doc"], "aliases": a["aliases"], "args": a["args"]} for a in actions}

def _own_actions(where, actions, legacy = False):
    own = {}
    for a in actions:
        if _kind_of(a) != "action":
            fail("%s: actions takes a list of storm.action(...)" % where)
        implementation = a["implementation"]
        if legacy:
            implementation = str(implementation)
            if implementation.split(".")[-1].startswith("_"):
                fail("%s: action %s requires a public implementation" % (where, a["name"]))
        elif _kind_of(implementation) != "function":
            fail("%s: actions takes a list of storm.action(...)" % where)
        if a["name"] in own:
            fail("%s: two actions are named %s" % (where, a["name"]))
        own[a["name"]] = {"doc": a["doc"], "aliases": a["aliases"], "args": a["args"], "implementation": implementation}
    return own

def _target_attrs(name, rule, attrs, kwargs, legacy = False):
    unknown = sorted([field for field in kwargs if field not in attrs])
    if unknown:
        fail("%s (%s) takes no %s" % (name, rule, ", ".join(unknown)))
    values = {}
    for field, spec in attrs.items():
        if field not in kwargs and spec["mandatory"]:
            fail("%s (%s) needs %s" % (name, rule, field))
        value = kwargs[field] if field in kwargs else spec["default"]
        values[field] = _checked(name, rule, field, spec, value, legacy = legacy)
    return values

def flow_rule(
        name,
        attrs = None,
        implementation = None,
        adapter = None,
        resources = {},
        inputs = {},
        key = None,
        supersedes = None,
        decisions = {},
        roles = {},
        attachments = {},
        template = False,
        require_one_of = [],
        actions = [],
        graph = None,
        arguments = [],
        entry = "run",
        entries = [],
        decision = False):
    """Build an applied target. A public entrypoint runs by replay or a named host adapter consumes
    the declaration. Function and resource references stay in the bundle, along with their sources."""
    rule = name
    rule_actions = list(actions)
    if not valid_key(rule):
        fail("rule name must use 1 to 80 letters, digits, dots, underscores or hyphens")
    if graph != None:
        if attrs != None or adapter != None or implementation != None:
            fail("%s: a graph is a rule implementation, not a target adapter" % rule)
        return struct(kind = "rule_graph", name = name, nodes = graph, arguments = arguments,
                      entry = entry, entries = entries or [entry], decision = decision)
    if attrs == None:
        fail("%s: a target rule needs an attribute schema" % rule)
    if (adapter == None) == (implementation == None):
        fail("%s: rule needs exactly one implementation or adapter" % rule)
    entries = list(resources.items()) + [("implementation", implementation), ("key", key), ("supersedes", supersedes)]
    for field, reference in entries:
        if reference != None and _kind_of(reference) != "function" and not (
                field in ["implementation", "key", "supersedes"] and _kind_of(reference) == "graph_ref"):
            fail("%s: invalid %s reference" % (rule, field))
    for field, reference in decisions.items():
        if _kind_of(reference) not in ["function", "machine_ref", "graph_ref"]:
            fail("%s: decision %s must be a rule graph, function, or machine reference" % (rule, field))
    for path in inputs:
        field = path.split(".")[0]
        if field not in attrs or attrs[field]["type"] not in ["actor_bundle", "review_panel", "object"]:
            fail("%s: inputs names %s, which is not an actor bundle attr path" % (rule, path))
    for role, path in roles.items():
        if type(path) != "list" or not path or [field for field in path if type(field) != "string"] or path[0] not in attrs:
            fail("%s: role %s must point through a list of target fields" % (rule, role))
    for field in attachments:
        if field not in attrs or attrs[field]["type"] != "ref":
            fail("%s: attachment %s must be a target reference attr" % (rule, field))

    decision_defaults = decisions

    def instantiate(name, actions = [], decisions = {}, **kwargs):
        for slot, ref in decisions.items():
            default_kind = _kind_of(decision_defaults.get(slot))
            override_kind = _kind_of(ref)
            if default_kind == None or override_kind == None or (override_kind != default_kind and
                    sorted([default_kind, override_kind]) not in [["graph_ref", "machine_ref"], ["function", "graph_ref"]]):
                fail("%s (%s): invalid decision override for %s" % (name, rule, slot))
        values = _target_attrs(name, rule, attrs, kwargs)
        for alternatives in require_one_of:
            if not [field for field in alternatives if values.get(field) != None]:
                fail("%s (%s) needs one of %s" % (name, rule, ", ".join(alternatives)))
        built = {
            "kind": "flow",
            "rule": rule,
            "name": name,
            "attr": values,
            "inputs": inputs,
            "adapter": adapter,
            "implementation": implementation,
            "key": key,
            "supersedes": supersedes,
            "resources": resources,
            "decisions": dict(decision_defaults, **decisions),
            "roles": roles,
            "attachments": attachments,
            "template": template,
        }
        param_attrs = {
            field: {
                "min": attrs[field].get("min"),
                "max": attrs[field].get("max"),
                "allowed": attrs[field].get("values") or None,
            }
            for field, value in values.items()
            if _kind_of(value) == "storm_param"
        }
        if param_attrs:
            built["param_attrs"] = param_attrs
        if rule_actions or actions:
            built["actions"] = _own_actions(name, rule_actions + actions)
        return built

    return instantiate

def _assemble_bundle(name, flows, triggers, views, pipeline, legacy = False):
    built = []
    for flow in flows:
        for transform in pipeline:
            flow = transform(flow)
        built.append(flow)
    names = [flow["name"] for flow in built]
    if not legacy and len({flow_name: True for flow_name in names}) != len(names):
        fail("%s: flow target names must be unique" % name)
    for flow in built:
        for field, value in flow["attr"].items():
            for ref in (value if type(value) == "list" else [value]):
                if type(ref) == "dict" and "ref" in ref and ref["ref"] not in names:
                    fail("%s: %s refers to %s, which is not in bundle %s" % (flow["name"], field, ref["ref"], name))
    for trigger in triggers:
        if trigger["target"] not in names:
            fail("a trigger targets %s, which is not in bundle %s" % (trigger["target"], name))
    result = {
        "kind": "flowset",
        "name": name,
        "flows": built,
        "triggers": triggers,
        "views": views,
    }
    if legacy:
        result["pipeline"] = [_legacy_rule_name(transform) for transform in pipeline]
    return result

def flowset(name, flows, triggers = [], views = [], pipeline = []):
    """The flows applied together, each run through the pipeline's transforms in order."""
    return _assemble_bundle(name, flows, triggers, views, pipeline)

def apply(flowsets):
    """What the instance runs: the Stormfile's one terminal declaration."""
    _apply(flowsets)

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

def _provider(kind = None, record = None, nullable = False):
    """The boundary type of a graph argument or result. A record also normalizes its facts."""
    if (kind == None) == (record == None):
        fail("a provider declares exactly one kind or record")
    kinds = kind if type(kind) == "list" else [kind]
    if kind != None and (not kinds or [k for k in kinds if k not in ["dict", "struct", "list", "string", "int", "float", "bool"]]):
        fail("unknown provider kind: %r" % kind)
    if record != None and type(record) != "function":
        fail("a record provider requires a record constructor")
    return struct(kind = kind or "dict", record = record, nullable = nullable)

def _node(run, returns, next = [], handoffs = {}):
    return struct(kind = "compute", run = run, returns = returns, next = next, handoffs = handoffs)

def _select(argument, cases):
    return struct(kind = "select", argument = argument, cases = cases)

def _effect(name):
    # Host-owned inputs only. A declared effect names a handoff, not a capability.
    return struct(kind = "effect", effect = name)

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

# Only the saved-library loader exposes these spellings to manifests without a prelude layer.
def _legacy_rule_name(implementation):
    name = str(implementation).split(".")[-1]
    if name.startswith("_"):
        name = name[1:]
    if name.endswith("_impl"):
        name = name[:-len("_impl")]
    return name

def _legacy_action(implementation, args = {}, doc = "", aliases = []):
    return _action_spec(_legacy_rule_name(implementation), implementation, args, doc, aliases)

def _legacy_rule(implementation, attrs, resources = {}, inputs = {}, key = None, supersedes = None, actions = []):
    rule = _legacy_rule_name(implementation)
    rule_actions = list(actions)
    for field in inputs:
        if field not in attrs or attrs[field]["type"] != "actor_bundle":
            fail("%s: inputs names %s, which is not an actor_bundle attr" % (rule, field))

    def instantiate(name, actions = [], **kwargs):
        built = {
            "kind": "flow",
            "rule": rule,
            "name": name,
            "attr": _target_attrs(name, rule, attrs, kwargs, legacy = True),
            "inputs": inputs,
            "resources": sorted(resources.keys()),
        }
        if rule_actions or actions:
            built["actions"] = _own_actions(name, rule_actions + actions, legacy = True)
        return built

    return instantiate

def _legacy_flowset(name, flows, triggers = [], views = [], pipeline = []):
    return _assemble_bundle(name, flows, triggers, views, pipeline, legacy = True)
