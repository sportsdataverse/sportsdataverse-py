"""A flat-API ``deprecated:`` block is checked the way the ESPN families' is (spec.load_flat_api)."""

from __future__ import annotations

import pytest
import yaml

from tools.codegen import spec


def _load(tmp_path, deprecated: dict, *, also_dead: bool = False):
    eps = [
        {"short": "old", "summary": "Old route.", "path": "/v1/old", "deprecated": deprecated},
        {"short": "new", "summary": "New route.", "path": "/v1/new"},
    ]
    if also_dead:
        eps[1]["deprecated"] = {"note": "gone too"}
    doc = {
        "api": "demo",
        "host": "https://example.test",
        "name_pattern": "demo_{short}",
        "module": "demo",
        "endpoints": eps,
    }
    path = tmp_path / "demo.yaml"
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    return spec.load_flat_api(path, {})


def test_a_valid_block_loads(tmp_path):
    api = _load(tmp_path, {"replacement": "new", "note": "404 (2026-12-15)"})
    assert api.endpoints[0].deprecated["replacement"] == "new"


@pytest.mark.parametrize(
    ("deprecated", "also_dead", "message"),
    [
        ({"replacment": "new", "note": "typo"}, False, "deprecated takes only replacement / note"),
        ({"replacement": "nope"}, False, "deprecated replacement 'nope' is no endpoint"),
        ({"replacement": "new"}, True, "deprecated replacement 'new' is deprecated too"),
        # an empty block would load as "not deprecated": the wrapper would ship with no warning
        ({}, False, "deprecated needs a note or a replacement"),
        ({"note": ""}, False, "deprecated needs a note or a replacement"),
        ({"replacement": " "}, False, "deprecated needs a note or a replacement"),
        (None, False, "deprecated must map replacement / note to text"),  # a bare ``deprecated:``
        ({"note": 42}, False, "deprecated must map replacement / note to text"),
    ],
    ids=[
        "misspelled-key",
        "unknown-replacement",
        "dead-replacement",
        "empty",
        "blank-note",
        "blank-replacement",
        "bare",
        "note-not-text",
    ],
)
def test_a_bad_block_is_refused(tmp_path, deprecated, also_dead, message):
    with pytest.raises(spec.SpecError, match=message):
        _load(tmp_path, deprecated, also_dead=also_dead)
