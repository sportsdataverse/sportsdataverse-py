"""Offline tests for the On3 Recruit Database codegen generator (``gen_on3.py``).

Exercise the pure helpers (path->short, usable filter) without touching the
network or the real spec file, plus an idempotence check on ``main()``.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

from tools.codegen.gen_soccer_common import refs_root


_GEN = Path(__file__).resolve().parents[2] / "tools" / "codegen" / "gen_on3.py"


def _load_gen():
    # gen_on3 imports its sibling ``openapi_params`` (the shared ``_query_params``), as it does
    # when run as a script from tools/codegen/. The path entry goes again once the module has
    # loaded, so it cannot leak into the tests that run after this file (R858-3).
    codegen = str(_GEN.parent)
    added = codegen not in sys.path
    if added:
        sys.path.insert(0, codegen)
    try:
        spec = importlib.util.spec_from_file_location("gen_on3", _GEN)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        if added:
            sys.path.remove(codegen)
    return mod


def test_loading_the_generator_leaves_sys_path_alone(monkeypatch):
    """R858-3: loading the generator must not leave tools/codegen on ``sys.path``."""
    monkeypatch.setattr(sys, "path", [p for p in sys.path if p != str(_GEN.parent)])
    before = list(sys.path)
    _load_gen()
    assert sys.path == before


def test_short_from_path():
    gen = _load_gen()
    assert gen._short_from_path("/rdb/v1/team-ranking/{sport}-{year}/team-rankings") == "team_ranking_team_rankings"
    assert gen._short_from_path("/rdb/v2/nil-100") == "nil_100_v2"
    assert gen._short_from_path("/rdb/v1/players/industry-comparision") == "players_industry_comparision"
    assert gen._short_from_path("/rdb/v1/person-sport-rankings") == "person_sport_rankings"
    assert gen._short_from_path("/rdb/v1/player/{personKey}/profile") == "player_profile"


def test_usable_drops_non200():
    gen = _load_gen()
    # dict-form live-status (plan contract) and bare-int form (real spec) both drop 400/404
    assert gen._usable({"x-live-status": {"status": 404}}) is False
    assert gen._usable({"x-live-status": {"status": 400}}) is False
    assert gen._usable({"x-live-status": 404}) is False
    assert gen._usable({"x-live-status": 400}) is False
    # 204 (empty body) and unflagged / validated ops are kept
    assert gen._usable({"x-live-status": 204}) is True
    assert gen._usable({"x-live-validated": True}) is True
    assert gen._usable({}) is True


_SPEC = refs_root() / "on3" / "on3-recruit-database.openapi.yaml"


@pytest.mark.skipif(not _SPEC.exists(), reason="on3 spec not present ($SDV_REFS_REPO unset; local-only source)")
def test_idempotent(tmp_path, monkeypatch):
    """Two consecutive ``main()`` runs produce byte-identical endpoint YAML."""
    gen = _load_gen()
    root = tmp_path
    (root / "tools/codegen/endpoints").mkdir(parents=True)
    monkeypatch.setattr(gen, "ROOT", root)
    gen.main()
    first = (root / "tools/codegen/endpoints/on3.yaml").read_bytes()
    gen.main()
    second = (root / "tools/codegen/endpoints/on3.yaml").read_bytes()
    assert first == second
    assert b"api.on3.com/public/rdb/v1" in first
    assert first == (_GEN.parent / "endpoints/on3.yaml").read_bytes()


def test_every_on3_public_example_has_a_matching_request_receipt(monkeypatch):
    """Compare the rendered URL and the actual wrapper request with independent public GET receipts."""
    import json
    from urllib.parse import urlencode

    from sportsdataverse.cfb import on3
    from tools.codegen import generate, spec

    root = _GEN.parents[2]
    recorded = json.loads((root / "tests/fixtures/reader_replay/on3_examples.json").read_bytes())["examples"]
    api = spec.load_flat_api(generate.ENDPOINTS / "on3.yaml", {})
    views = generate._flat_views(api, league_prefix="cfb")
    assert {view.fn_name for view in views} == {"on3_" + short for short in recorded}
    assert len(views) == len(recorded) == 78

    def observe(url, *, params):
        wire = {k: v for k, v in params.items() if v is not None}
        return url + ("?" + urlencode(wire) if wire else "")

    monkeypatch.setattr(on3, "_get", observe)
    for view in views:
        receipt = recorded[view.fn_name.removeprefix("on3_")]
        expected = "https://api.on3.com/public/rdb/" + receipt["request"]
        actual = getattr(on3, view.fn_name)(return_parsed=False, **view.example_args)
        assert actual == view.valid_url == expected, view.fn_name
        assert expected in view.docstring, view.fn_name
        assert receipt.get("status") in {200, 204, 400, 404}, view.fn_name
        if receipt["status"] == 200:
            assert type(receipt.get("rows")) is int and receipt["rows"] >= 0, view.fn_name
        else:
            assert "rows" not in receipt, view.fn_name

    # Make regressions in observed responses visible when refreshing request receipts.
    assert sum(r["status"] == 200 for r in recorded.values()) >= 72
    assert sum(r.get("rows", 0) > 0 for r in recorded.values()) >= 67
