# The Stormfile prelude: evaluated into every Stormfile and every rule library before its own text.
# What holds a function lives here, in Starlark: a rule's implementation, its resource and key
# lambdas, a pipeline's transforms. Only data crosses to the host, through apply().

def _attr(type_name, mandatory, default, **extra):
    return dict({"type": type_name, "mandatory": mandatory, "default": default}, **extra)

def _repo(mandatory = False, default = None):
    return _attr("git_repo", mandatory, default)

def _actor_bundle(mandatory = False, default = None):
    return _attr("actor_bundle", mandatory, default)

def _identity(mandatory = False, default = None):
    return _attr("forge_identity", mandatory, default)

def _mount_list(mandatory = False, default = []):
    return _attr("mount_list", mandatory, default)

def _int(mandatory = False, default = 0, doc = "", min = None, max = None, kind = None):
    return _attr("int", mandatory, default, doc = doc, min = min, max = max, kind = kind)

def _bool(mandatory = False, default = False, doc = ""):
    return _attr("bool", mandatory, default, doc = doc)

def _string(
        mandatory = False,
        default = "",
        values = [],
        doc = "",
        min_len = None,
        max_len = None,
        pattern = None,
        kind = None,
        strip = False):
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

attr = struct(
    repo = _repo,
    actor_bundle = _actor_bundle,
    identity = _identity,
    mount_list = _mount_list,
    int = _int,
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
    "actor_bundle": "actor_bundle",
    "forge_identity": "forge_identity",
    "duration": "duration",
    "allocation": "allocation",
}

def _kind_of(value):
    return value.get("kind") if type(value) == "dict" else None

def _checked(target, rule, field, spec, value):
    """The value an attr holds in the built target, or a failure naming what is wrong with it."""
    kind = spec["type"]
    where = "%s (%s): %s" % (target, rule, field)
    if value == None:
        return None
    if kind in _KINDS:
        if _kind_of(value) != _KINDS[kind]:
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
    elif kind == "int":
        if type(value) != "int":
            fail("%s must be a int" % where)
        if (spec.get("min") != None and value < spec["min"]) or (spec.get("max") != None and value > spec["max"]):
            fail("%s must be within %s..%s" % (where, spec.get("min"), spec.get("max")))
    elif kind == "object":
        if type(value) not in ("dict", "struct"):
            fail("%s must be an object" % where)
    elif kind == "workflow":
        if type(value) != "function" or str(value).split(".")[-1].startswith("_"):
            fail("%s must be a public Starlark function" % where)
        return str(value)
    elif type(value) != kind:
        fail("%s must be a %s" % (where, kind))
    return value

def _rule_name(implementation):
    """`lib.star._review_minion_impl` names the rule review_minion."""
    name = str(implementation).split(".")[-1]
    if name.startswith("_"):
        name = name[1:]
    if name.endswith("_impl"):
        name = name[:-len("_impl")]
    return name

def action(implementation, args = {}, doc = "", aliases = []):
    """Something an agent asks the host to do, named for its implementation (`_close_pull_impl` is
    close_pull). The host checks the call against `args`, then runs `implementation(ctx, **args)`, which
    acts only through the harness bindings on `ctx` (`ctx.pulls.close(...)`, ...)."""
    name = _rule_name(implementation)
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

def action_manifest(actions):
    """What an agent's tool says of `actions`: each one's doc, aliases and args, with no implementation."""
    return {a["name"]: {"doc": a["doc"], "aliases": a["aliases"], "args": a["args"]} for a in actions}

def _own_actions(where, actions):
    """A target's own actions as its bundle records them: each one's manifest, and the function a dispatcher
    loads from the target's library to carry it out, by label (`:lib.star.retire_pull_impl`)."""
    own = {}
    for a in actions:
        if type(a) != "dict" or a.get("kind") != "action":
            fail("%s: actions takes a list of action(...)" % where)
        implementation = str(a["implementation"])
        if implementation.split(".")[-1].startswith("_"):
            fail(("%s: action %s is implemented by %s, which is private; a dispatcher loads it from its library, " +
                  "so name it without a leading underscore") % (where, a["name"], implementation))
        if a["name"] in own:
            fail("%s: two actions are named %s" % (where, a["name"]))
        own[a["name"]] = {"doc": a["doc"], "aliases": a["aliases"], "args": a["args"], "implementation": implementation}
    return own

def flow_rule(implementation, attrs, resources = {}, inputs = {}, key = None, supersedes = None, actions = []):
    """A rule. Calling what this returns, in a Stormfile, validates the attrs and returns a target;
    the implementation runs only in the host, by replay. `actions` are what every target of the rule may
    ask the host to do beyond what every prime may; a target may add its own (`actions = [...]`)."""
    rule_actions = list(actions)
    rule = _rule_name(implementation)
    for field in inputs:
        if field not in attrs or attrs[field]["type"] != "actor_bundle":
            fail("%s: inputs names %s, which is not an actor_bundle attr" % (rule, field))

    def instantiate(name, actions = [], **kwargs):
        unknown = sorted([field for field in kwargs if field not in attrs])
        if unknown:
            fail("%s (%s) takes no %s" % (name, rule, ", ".join(unknown)))
        values = {}
        for field, spec in attrs.items():
            if field in kwargs:
                values[field] = _checked(name, rule, field, spec, kwargs[field])
            elif spec["mandatory"]:
                fail("%s (%s) needs %s" % (name, rule, field))
            else:
                values[field] = _checked(name, rule, field, spec, spec["default"])
        built = {
            "kind": "flow",
            "rule": rule,
            "name": name,
            "attr": values,
            "inputs": inputs,
            "resources": sorted(resources.keys()),
        }
        if rule_actions or actions:
            built["actions"] = _own_actions(name, rule_actions + actions)
        return built

    return instantiate

def flowset(name, flows, triggers = [], views = [], pipeline = []):
    """The flows applied together, each run through the pipeline's transforms in order."""
    built = []
    for flow in flows:
        for transform in pipeline:
            flow = transform(flow)
        built.append(flow)
    names = [flow["name"] for flow in built]
    for flow in built:
        for field, value in flow["attr"].items():
            for ref in (value if type(value) == "list" else [value]):
                if type(ref) == "dict" and "ref" in ref and ref["ref"] not in names:
                    fail("%s: %s refers to %s, which is not in flowset %s" % (flow["name"], field, ref["ref"], name))
    for trigger in triggers:
        if trigger["target"] not in names:
            fail("a trigger targets %s, which is not in flowset %s" % (trigger["target"], name))
    return {
        "kind": "flowset",
        "name": name,
        "flows": built,
        "triggers": triggers,
        "views": views,
        "pipeline": [_rule_name(transform) for transform in pipeline],
    }

def apply(flowsets):
    """What the instance runs: the Stormfile's one terminal declaration."""
    _apply(flowsets)
