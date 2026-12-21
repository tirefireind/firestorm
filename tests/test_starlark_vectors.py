"""Vector operations are part of the same pure stdlib in live and pinned evaluations."""

import pytest
import starlark as sl

from firestorm.bundles.history import HistoricalRules
from firestorm.bundles.manifest import Bundle, digest
from firestorm.bundles.stormfile import PRELUDE, STARLARK_DIALECT, STARLARK_GLOBALS, new_starlark_module


def evaluate(source):
    return sl.eval(new_starlark_module(), sl.parse("test.star", source, dialect=STARLARK_DIALECT), STARLARK_GLOBALS)


def test_vector_operations_and_pairwise_shape():
    assert evaluate("vector.norm([3, -4])") == 5.0
    assert evaluate("vector.norm([0])") == 0.0
    assert evaluate("vector.dot([3, 4], (2.0, -3))") == -6.0
    assert evaluate("vector.cosine([1, 0], [2, 2])") == pytest.approx(2**-0.5)
    assert evaluate("vector.cosine([1e308, 1e308], [1e-308, 1e-308])") == pytest.approx(1)
    assert evaluate("vector.cosine_distance([0, 1], [0, -2])") == 2.0
    assert evaluate("vector.pairwise_cosine([[1, 0], [0, 1]], [[0, 2], [-2, 0], [3, 0]])") == [
        [0.0, -1.0, 1.0],
        [1.0, 0.0, 0.0],
    ]
    assert evaluate("vector.pairwise_cosine([], [[1]])") == []
    assert evaluate("vector.pairwise_cosine([[1], [2]], [])") == [[], []]


def test_exact_bounds_are_accepted():
    assert evaluate("vector.norm([1] * 8192)") == pytest.approx(8192**0.5)
    assert evaluate("vector.pairwise_cosine([[1]] * 128, [[-1]] * 128)") == [[-1.0] * 128] * 128


@pytest.mark.parametrize(
    ("source", "error"),
    [
        ("vector.norm([])", "8192 vector components"),
        ("vector.norm([1] * 8193)", "8192 vector components"),
        ("vector.norm([True])", "numeric vector components"),
        ('vector.norm([float("inf")])', "vector components"),
        ("vector.dot([1, 2], [1])", "dimensions must match"),
        ("vector.cosine([0, 0], [1, 0])", "nonzero vector"),
        ("vector.pairwise_cosine([[1], [1, 2]], [[1]])", "dimensions must match"),
        ("vector.pairwise_cosine([[1]] * 129, [[1]] * 128)", "limited to 16384 cells"),
        ("vector.pairwise_cosine([[1]] * 16385, [])", "limited to 16384 cells"),
    ],
)
def test_invalid_starlark_inputs_are_rejected(source, error):
    with pytest.raises(sl.StarlarkError, match=error):
        evaluate(source)


def test_pinned_library_can_resolve_and_call_vector():
    source = "def distance(a, b):\n    return vector.cosine_distance(a, b)\n"
    label = ":vectors_consumer.star"
    layers = {digest(text): text for text in (PRELUDE, source)}
    bundle = Bundle({"layers": sorted(layers), "prelude": digest(PRELUDE), "modules": {label: digest(source)}}, layers)
    history = HistoricalRules(bundle, bundle.manifest_id)
    assert history.call({"kind": "function", "label": label, "name": "distance"}, [1, 0], [0, 1]) == 1.0
