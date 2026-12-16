"""The NHL flat-API routes re-pointed or re-documented on 2026-12-15 request the URLs the live sites use.

``_get`` is stubbed, so no network: each test pins the exact URL a wrapper builds.
"""

from __future__ import annotations

import pytest
import yaml

from tools.codegen.generate import ENDPOINTS


def _capture(monkeypatch, module) -> list:
    calls: list = []
    monkeypatch.setattr(module, "_get", lambda url, *a, **k: calls.append(url) or [])
    return calls


def test_skater_career_stats_reads_the_live_career_route(monkeypatch):
    """records.nhl.com 404s /skater-career-statistics; the records site's career table is this route."""
    from sportsdataverse.nhl import nhl_records

    calls = _capture(monkeypatch, nhl_records)
    nhl_records.nhl_records_skater_career_stats(return_parsed=False)
    assert calls == ["https://records.nhl.com/site/api/skater-career-scoring-regular-season"]


#: The URL nhl.com/nhl-edge requested for each board on 2026-12-15 (browser network log, season 20262027).
_EDGE_LIVE = {
    "skater_shot_location_top_10": "skater-shot-location-top-10/all/sog/all/20262027/2",
    "team_shot_location_top_10": "team-shot-location-top-10/all/sog/all/20262027/2",
    "goalie_shot_location_top_10": "goalie-shot-location-top-10/save-pctg/all/20262027/2",
    "goalie_edge_save_pctg_top_10": "goalie-edge-save-pctg-top-10/games/20262027/2",
}


@pytest.mark.parametrize("short", sorted(_EDGE_LIVE))
def test_edge_board_examples_build_the_url_nhl_com_requests(monkeypatch, short):
    """The documented example values are the ones the EDGE site sends, so the example is a working call."""
    from sportsdataverse.nhl import nhl_edge

    examples = {
        e["short"]: e.get("example_args") or {}
        for e in yaml.safe_load((ENDPOINTS / "nhl_edge.yaml").read_text(encoding="utf-8"))["endpoints"]
    }
    calls = _capture(monkeypatch, nhl_edge)
    getattr(nhl_edge, f"nhl_edge_{short}")(**examples[short], season=20262027, return_parsed=False)
    assert calls == [f"https://api-web.nhle.com/v1/edge/{_EDGE_LIVE[short]}"]
