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
    assert (on["pbp"][-1]["home_score_rebuilt"], on["pbp"][-1]["away_score_rebuilt"]) == (82, 81)
    # flagged: the 4 subs at 40:00 posting the half-time score, and 3 rows that sort ahead of their tick's basket
    assert sum(r["score_rebuilt_flag"] for r in on["pbp"]) == 7
    assert "score_source" not in off["pbp"][0]
    assert "score_rebuilt_flag" not in off["pbp"][0]
    assert len(on["pbp"]) == len(off["pbp"])


def test_parse_bundle_leaves_the_rebuilt_score_null_on_a_page_with_no_parsed_shot(tmp_path: Path) -> None:
    # 1113049 (MBB 2009-10 layout, tests/fixtures/ncaa/descriptors): no row parses a shot, so a rebuild would read
    # 0-0 all game; the rebuilt pair and its flag are null instead, and P6 carries the posted score.
    import gzip

    page = PAGE.parents[1] / "descriptors" / "pbp_1113049.html.gz"
    html = gzip.decompress(page.read_bytes()).decode("utf-8", errors="replace")
    bundle = {"contest_id": "1113049", "season": "2010", "pages": {"play_by_play": html}}
    pbp = parse_bundle(bundle, league="mbb", root=tmp_path, order_repairs=True)["pbp"]
    assert len(pbp) == 476
    assert all(r[c] is None for r in pbp for c in ("home_score_rebuilt", "away_score_rebuilt", "score_rebuilt_flag"))
    assert {r["score_source"] for r in pbp} == {"ncaa"}
    assert (pbp[-1]["home_running_score"], pbp[-1]["away_running_score"]) == (81, 48)
