"""Types and resolution for Stormfile-declared runtime parameters."""

from __future__ import annotations

import math
import re
from typing import Any

MARKER = "storm_param"
KINDS = {"model", "int", "float", "bool", "string"}
NUMERIC = {"int", "float"}
EFFORTS = ("off", "minimal", "low", "medium", "high", "xhigh", "max")
_MODEL_REF = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}/[A-Za-z0-9][A-Za-z0-9._/:@-]{0,199}")


def _model_value(value: Any, *, selector: bool = False) -> dict[str, str]:
    if selector and isinstance(value, str):
        value = {"ref": value}
    if isinstance(value, dict) and value.get("kind") == "model" and selector:
        value = model_value(value)
    if not isinstance(value, dict) or value.keys() - {"ref", "thinking"}:
        raise ValueError("expected a model selection with ref and thinking")
    ref = value.get("ref")
    if not isinstance(ref, str) or not _MODEL_REF.fullmatch(ref):
        raise ValueError("model ref must be provider/model")
    if "thinking" in value or not selector:
        thinking = value.get("thinking", "off")
        if thinking not in EFFORTS:
            raise ValueError(f"model thinking must be one of {', '.join(EFFORTS)}")
        return {"ref": ref, "thinking": thinking}
    return {"ref": ref}


def model_value(model: dict[str, Any]) -> dict[str, str]:
    """Only the model ref and effort are tunable, not tier or provider parameters."""
    return {"ref": f"{model['provider']}/{model['model']}", "thinking": model.get("thinking") or "off"}


def _typed(kind: str, value: Any) -> Any:
    if kind == "model":
        return _model_value(value)
    if kind == "float" and type(value) in (int, float):
        try:
            if math.isfinite(float(value)):
                return float(value)
        except OverflowError:
            pass
    if (
        (kind == "int" and type(value) is int)
        or (kind == "bool" and type(value) is bool)
        or (kind == "string" and isinstance(value, str))
    ):
        return value
    article = "an" if kind == "int" else "a"
    raise ValueError(f"expected {article} {kind}")


def validate(schema: dict[str, Any], value: Any) -> Any:
    """Validate a new override (or a declaration's default), never silently clamping a write."""
    kind = schema["kind"]
    value = _typed(kind, value)
    for key, outside in (("min", lambda bound: value < bound), ("max", lambda bound: value > bound)):
        if schema[key] is not None and outside(schema[key]):
            raise ValueError(f"value is outside {key} {schema[key]}")
    allowed = schema["allowed"]
    if allowed is not None:
        matches = (
            any(all(value[key] == expected for key, expected in option.items()) for option in allowed)
            if kind == "model"
            else value in allowed
        )
        if not matches:
            raise ValueError("value is not in the declared allowed set")
    return value


def declare(name: str, kind: str, default: Any, minimum: Any, maximum: Any, allowed: Any, doc: str) -> dict[str, Any]:
    if not isinstance(kind, str) or kind not in KINDS:
        raise ValueError(f"{name}: kind must be one of {', '.join(sorted(KINDS))}")
    if not isinstance(doc, str):
        raise TypeError(f"{name}: doc must be a string")
    if kind not in NUMERIC and (minimum is not None or maximum is not None):
        raise ValueError(f"{name}: only numeric parameters take min or max")
    if allowed is not None and (kind not in {"string", "model"} or not isinstance(allowed, list) or not allowed):
        raise ValueError(f"{name}: allowed must be a nonempty list for a string or model parameter")
    try:
        minimum = None if minimum is None else _typed(kind, minimum)
        maximum = None if maximum is None else _typed(kind, maximum)
        if minimum is not None and maximum is not None and minimum > maximum:
            raise ValueError("min must not exceed max")
        if kind == "model":
            if not isinstance(default, dict) or default.get("kind") != "model":
                raise ValueError("model default must be a storm.model(...) value")
            default = model_value(default)
        if allowed is not None:
            allowed = [
                (_model_value(item, selector=True) if kind == "model" else _typed(kind, item)) for item in allowed
            ]
        schema = {"name": name, "kind": kind, "min": minimum, "max": maximum, "allowed": allowed, "doc": doc}
        return {**schema, "default": validate(schema, default)}
    except (ValueError, KeyError) as exc:
        raise ValueError(f"{name}: {exc}") from exc


def constrain(schema: dict[str, Any], limits: dict[str, Any]) -> dict[str, Any]:
    """A reused parameter must satisfy the field constraints of every use."""
    result = dict(schema)
    for key, tightest in (("min", max), ("max", min)):
        if limits.get(key) is not None:
            bound = result[key]
            result[key] = limits[key] if bound is None else tightest(bound, limits[key])
    if (allowed := limits.get("allowed")) is not None:
        result["allowed"] = allowed if result["allowed"] is None else [v for v in result["allowed"] if v in allowed]
    validate(result, result["default"])
    return result


def states(schemas: dict[str, Any], overrides: dict[str, Any]) -> dict[str, Any]:
    """Resolve active rows only. Keep the original value so loosening bounds can restore it."""
    result = {}
    for name in sorted(schemas.keys() | overrides.keys()):
        schema, override = schemas.get(name), overrides.get(name)
        effective = schema["default"] if schema else None
        status = "default" if schema else "orphaned"
        if schema and override:
            status = "active"
            try:
                effective = validate(schema, override["value"])
            except ValueError:
                status = "clamped"
                if schema["kind"] in NUMERIC:
                    try:
                        effective = _typed(schema["kind"], override["value"])
                    except ValueError:
                        pass  # Kind changed: keep the default.
                    else:
                        if schema["min"] is not None:
                            effective = max(effective, schema["min"])
                        if schema["max"] is not None:
                            effective = min(effective, schema["max"])
        result[name] = {"schema": schema, "override": override, "effective": effective, "status": status}
    return result
