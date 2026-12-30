"""Replay recorded provider envelopes through the real HTTP decoders."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from sportsdataverse.errors import AssetFetchError
from sportsdataverse.mbb import torvik_runtime
from sportsdataverse.mlb import mlb_api_extra
from sportsdataverse.nhl import nhl_records_extra
from tests.codegen.test_runtime_errors import _serve

_FIX = Path(__file__).parent / "fixtures"


@pytest.mark.parametrize(
    ("start", "name", "ids"), [(0, "first", [111, 1310, 1098]), (3, "second", [10, 51, 127]), (3000, "last", [])]
)
def test_record_pages_keep_order_and_total(monkeypatch, start, name, ids):
    page = (_FIX / "nhl_records" / f"{name}.json").read_text(encoding="utf-8")
    _serve(monkeypatch, 200, page)
    result = nhl_records_extra.nhl_records_coach_milestone_wins(100, start=start, limit=3)
    assert result["total"] == 365
    assert [row["coachId"] for row in result["data"]] == ids

    truncated = json.loads(page)
    truncated.pop("data")
    _serve(monkeypatch, 200, json.dumps(truncated))
    with pytest.raises(AssetFetchError, match="data array"):
        nhl_records_extra.nhl_records_coach_milestone_wins(100, start=start, limit=3)


@pytest.mark.parametrize(("end", "name"), [("20240929_193638", "diff"), ("20240929_193623", "empty"), (None, "single")])
def test_live_patch_preserves_both_response_families(monkeypatch, end, name):
    body = (_FIX / "mlb_api" / f"patch_{name}_745282.json").read_text(encoding="utf-8")
    start = "20240929_193623"
    calls = _serve(monkeypatch, 200, body)
    assert mlb_api_extra.mlb_pbp_diff(745282, start, end) == json.loads(body)
    query = f"startTimecode={start}" + (f"&endTimecode={end}" if end else "")
    assert calls == [f"https://statsapi.mlb.com/api/v1.1/game/745282/feed/live/diffPatch?{query}"]


@pytest.mark.parametrize("status", [204, 205])
def test_no_content_has_no_records_envelope(monkeypatch, status):
    _serve(monkeypatch, status)
    assert nhl_records_extra.nhl_records_coach_milestone_wins(100) == {}


def test_patch_is_not_a_schedule(monkeypatch):
    body = (_FIX / "mlb_api" / "patch_empty_745282.json").read_text(encoding="utf-8")
    _serve(monkeypatch, 200, body)
    with pytest.raises(AssetFetchError, match="MLB Stats API object"):
        mlb_api_extra.mlb_schedule(date="2024-09-29")


def test_torvik_incomplete_json_does_not_fall_back_to_text(monkeypatch):
    url = "https://barttorvik.com/2025_super_sked.json"
    body = (_FIX / "torvik" / "2025_super_sked_head.json").read_text(encoding="utf-8")
    _serve(monkeypatch, 200, body)
    assert torvik_runtime._get(url) == json.loads(body)
    _serve(monkeypatch, 200, body.rstrip()[:-1])
    with pytest.raises(AssetFetchError, match="non-JSON"):
        torvik_runtime._get(url)
