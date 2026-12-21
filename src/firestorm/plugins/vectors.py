"""Pure, bounded numeric operations for the Starlark vector namespace."""

import math

MAX_DIMENSION = 8192
MAX_MATRIX_CELLS = 16384


def _components(value: object) -> tuple[float, ...]:
    if not isinstance(value, (list, tuple)) or not 1 <= len(value) <= MAX_DIMENSION:
        raise ValueError(f"expected a list or tuple with 1 to {MAX_DIMENSION} vector components")
    if any(type(item) not in (int, float) for item in value):
        raise ValueError("expected numeric vector components")
    try:
        result = tuple(map(float, value))
    except OverflowError as exc:
        raise ValueError("expected finite vector components") from exc
    if not all(map(math.isfinite, result)):
        raise ValueError("expected finite vector components")
    return result


def _finite(value: float) -> float:
    if not math.isfinite(value):
        raise ValueError("vector result is not finite")
    return value


def _same_dimension(a: tuple[float, ...], b: tuple[float, ...]) -> None:
    if len(a) != len(b):
        raise ValueError("vector dimensions must match")


def _unit(v: tuple[float, ...]) -> tuple[float, ...]:
    scale = max(map(abs, v))
    if scale == 0:
        raise ValueError("expected a nonzero vector")
    # Scale first: even a vector whose norm overflows can have a finite direction.
    scaled = tuple(item / scale for item in v)
    length = math.hypot(*scaled)
    return tuple(item / length for item in scaled)


def unit_vector(value: object) -> tuple[float, ...]:
    """Validate and normalize a nonzero vector for storage or cosine similarity."""
    return _unit(_components(value))


def norm(v: object) -> float:
    return _finite(math.hypot(*_components(v)))


def dot(a: object, b: object) -> float:
    lhs, rhs = _components(a), _components(b)
    _same_dimension(lhs, rhs)
    return _finite(math.sumprod(lhs, rhs))


def _unit_cosine(a: tuple[float, ...], b: tuple[float, ...]) -> float:
    return max(-1.0, min(1.0, math.sumprod(a, b)))


def cosine(a: object, b: object) -> float:
    lhs, rhs = unit_vector(a), unit_vector(b)
    _same_dimension(lhs, rhs)
    return _unit_cosine(lhs, rhs)


def cosine_distance(a: object, b: object) -> float:
    return 1.0 - cosine(a, b)


def pairwise_cosine(left: object, right: object) -> list[list[float]]:
    """Return the row-major cross-product, normalizing each input only once."""
    if not isinstance(left, (list, tuple)) or not isinstance(right, (list, tuple)):
        raise TypeError("expected two lists or tuples of vectors")
    if max(1, len(left)) * max(1, len(right)) > MAX_MATRIX_CELLS:
        raise ValueError(f"pairwise cosine is limited to {MAX_MATRIX_CELLS} cells")
    lhs = [unit_vector(v) for v in left]
    rhs = [unit_vector(v) for v in right]
    if len({len(v) for side in (lhs, rhs) for v in side}) > 1:
        raise ValueError("vector dimensions must match")
    return [[_unit_cosine(a, b) for b in rhs] for a in lhs]
