"""Distinguish absence, a changed section and an unexpected operational failure."""

import json
from pathlib import Path

import pytest

from sportsdataverse.cricket.cricket_espn_parsers import _build_cricket_header
from sportsdataverse.errors import SchemaDriftWarning
from sportsdataverse.soccer.soccer_espn_parsers import _build_header


@pytest.mark.parametrize("fixture,build", [("soccer/eng.1", _build_header), ("cricket/8048", _build_cricket_header)])
def test_header_failure_modes(fixture, build, monkeypatch):
    path = Path(__file__).parent / "fixtures/espn" / fixture / "site-v2/summary.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert build(payload).height == 1
    without_header = payload.copy()
    del without_header["header"]
    assert build(without_header).is_empty()
    with pytest.warns(SchemaDriftWarning, match="header"):
        assert build({**payload, "header": [payload["header"]]}).is_empty()

    def unavailable(*args, **kwargs):
        raise RuntimeError("worker unavailable")

    with monkeypatch.context() as patch:
        patch.setattr("polars.DataFrame", unavailable)
        with pytest.raises(RuntimeError, match="worker unavailable"):
            build(payload)
