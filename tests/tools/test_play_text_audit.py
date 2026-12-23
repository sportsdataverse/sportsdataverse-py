"""The play-text audit tools check themselves; this runs those checks in CI."""

import importlib
import sys
from pathlib import Path

import pytest

AUDIT = Path(__file__).resolve().parents[2] / "tools" / "play_text_audit"


@pytest.mark.parametrize("module", ["extract", "clauses", "form_table"])
def test_self_test(module, monkeypatch):
    monkeypatch.syspath_prepend(str(AUDIT))
    monkeypatch.delitem(sys.modules, module, raising=False)
    mod = importlib.import_module(module)
    mod._selftest()
    monkeypatch.delitem(sys.modules, module, raising=False)
