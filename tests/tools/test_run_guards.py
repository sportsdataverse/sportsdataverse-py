"""The fast guard suite cannot silently omit a marked test module."""

import shutil

import pytest

from tools.hooks.run_guards import ROOT, guard_inputs


def test_guard_discovery_rejects_a_misplaced_module(tmp_path):
    module = ROOT / "tests/test_fixture_privacy.py"
    target = tmp_path / module.name
    shutil.copyfile(module, target)
    assert guard_inputs(tmp_path) == [str(target)]
    nested = tmp_path / "tools"
    nested.mkdir()
    target.rename(nested / module.name)
    with pytest.raises(SystemExit, match="test_fixture_privacy.py.*move guard"):
        guard_inputs(tmp_path)


def test_current_guard_inputs_match_the_fast_collection():
    tests = ROOT / "tests"
    assert guard_inputs(tests) == sorted(str(path) for path in tests.glob("test_*.py"))
