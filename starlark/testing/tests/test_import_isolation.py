import importlib

import pytest
from firestorm_starlark_testing.importer import _installed

from firestorm.bundles.stormfile import StormfileError


def test_separate_scopes_load_the_same_labels_without_sharing_modules(tmp_path):
    modules = []

    for key in ("first", "second"):
        workspace = tmp_path / key
        workspace.mkdir()
        (workspace / "policy.star").write_text('load(":helper.star", "result")\ndef answer():\n    return result()\n')
        helper = workspace / "helper.star"
        helper.write_text(f'def result():\n    return "{key}"\n')

        with _installed(workspace, "", {"json": ":policy.star"}):
            helper.unlink()  # Imports use captured bundle sources, not the filesystem.
            imported = importlib.import_module("storm_modules.json")
            assert imported.answer() == key
            assert importlib.import_module("json").loads("42") == 42
            modules.append(imported)

        with pytest.raises(ModuleNotFoundError, match="storm_modules"):
            importlib.import_module("storm_modules.json")

    assert modules[0] is not modules[1]


def test_missing_transitive_load_does_not_install_importer(tmp_path):
    (tmp_path / "policy.star").write_text('load(":missing.star", "result")\n')

    with (
        pytest.raises(StormfileError, match="cannot load :missing.star"),
        _installed(tmp_path, "", {"policy": ":policy.star"}),
    ):
        pytest.fail("the missing dependency should fail setup")

    with pytest.raises(ModuleNotFoundError, match="storm_modules"):
        importlib.import_module("storm_modules.policy")
