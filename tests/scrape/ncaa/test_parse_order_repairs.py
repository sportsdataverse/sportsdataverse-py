"""``parse_bundle(order_repairs=True)`` (stage-03 ``--order-repairs``) reaches the pbp parse."""

from __future__ import annotations

from pathlib import Path

import pytest

from sportsdataverse.scrape.ncaa.parse import parse_bundle

PAGE = Path(__file__).resolve().parents[2] / "fixtures" / "ncaa" / "order_repairs" / "pbp_239656.html"


def _bundle(season: str) -> dict:
    return {"contest_id": "239656", "season": season, "pages": {"play_by_play": PAGE.read_text(encoding="utf-8")}}


# The wbb branch reads the page with the season's period model: 2015 is the halves era, as on this page.
@pytest.mark.parametrize(("league", "season"), [("mbb", "2016"), ("wbb", "2015")])
def test_parse_bundle_threads_order_repairs(tmp_path: Path, league: str, season: str) -> None:
    on = parse_bundle(_bundle(season), league=league, root=tmp_path, order_repairs=True)
    off = parse_bundle(_bundle(season), league=league, root=tmp_path)
    assert {r["score_source"] for r in on["pbp"]} == {"rebuilt"}
    assert (on["pbp"][-1]["home_running_score"], on["pbp"][-1]["away_running_score"]) == (82, 81)
    assert "score_source" not in off["pbp"][0]
    assert len(on["pbp"]) == len(off["pbp"])
