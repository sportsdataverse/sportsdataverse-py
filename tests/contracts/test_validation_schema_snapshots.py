"""Replay the checked-in column contracts through the validation loader."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tools.validation import registry


def test_schema_snapshots_keep_every_column_and_label():
    paths = sorted(registry._SCHEMAS_DIR.glob("*.json"))
    assert paths
    for path in paths:
        recorded = json.loads(path.read_text(encoding="utf-8"))
        assert list(registry.load_schema(path.stem).items()) == list(recorded.items())


def test_schema_format_errors_identify_the_file(tmp_path: Path, monkeypatch):
    path = registry._SCHEMAS_DIR / "mbb_espn_pbp.json"
    text = path.read_text(encoding="utf-8").strip()
    source = json.loads(text)
    name, dtype = next(iter(source.items()))
    column = json.dumps(name)
    copies = [
        text[:-1],
        json.dumps(list(source)),
        json.dumps({}),
        json.dumps({" ": dtype}),
        json.dumps({name: " "}),
        json.dumps({name: [dtype]}),
        text[:-1] + f", {column}: {json.dumps(dtype)}}}",
    ]
    monkeypatch.setattr(registry, "_SCHEMAS_DIR", tmp_path)
    with pytest.raises(FileNotFoundError, match=path.name):
        registry.load_schema(path.stem)
    for copy in copies:
        (tmp_path / path.name).write_text(copy, encoding="utf-8")
        with pytest.raises(ValueError, match=path.name):
            registry.load_schema(path.stem)
