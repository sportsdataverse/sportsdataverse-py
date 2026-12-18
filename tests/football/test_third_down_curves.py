"""Which third-down curve a season reads, and what each bundled file says it was fitted on (offline)."""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

import sportsdataverse
from sportsdataverse.football.tendencies import tendencies
from sportsdataverse.football.usage_box import create_usage_box, load_third_down_curve
from sportsdataverse.nfl import NFLPlayProcess

PKG = Path(sportsdataverse.__file__).parent
FIX = Path(__file__).parent.parent / "nfl" / "fixtures"
CURVES = {
    "nfl/models/nfl_third_down_conversion_2002_2014": (2002, 2014),
    "nfl/models/nfl_third_down_conversion": (2015, 2025),
    "cfb/models/cfb_third_down_conversion": (2022, 2025),
}


@functools.cache
def _game(game_id: int) -> tuple[pl.DataFrame, dict]:
    with gzip.open(next(FIX.rglob(f"summary_{game_id}*.json.gz")), "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = NFLPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    box = proc.run_processing_pipeline()["advBoxScore"]
    return proc.plays_frame, box


def test_each_nfl_season_reads_its_own_curve():
    old, new = (pl.read_parquet(PKG / f"{stem}.parquet") for stem in list(CURVES)[:2])
    assert not old.equals(new)
    for season in (1999, 2002, 2014):
        assert_frame_equal(load_third_down_curve("nfl", season), old)
    for season in (2015, 2025, 2030, None):
        assert_frame_equal(load_third_down_curve("nfl", season), new)
    for season in (2004, 2014, 2026, None):
        assert_frame_equal(load_third_down_curve("cfb", season), load_third_down_curve("cfb"))


@pytest.mark.parametrize("stem", CURVES)
def test_each_file_names_its_data(stem):
    curve = pl.read_parquet(PKG / f"{stem}.parquet")
    meta = json.loads((PKG / f"{stem}.meta.json").read_text(encoding="utf-8"))
    first, last = CURVES[stem]
    assert curve["distance"].to_list() == list(range(1, 26))
    assert (curve["rate"].diff().drop_nulls() <= 1e-12).all()
    assert meta["seasons"] == list(range(first, last + 1)) == [int(s) for s in meta["n_by_season"]]
    assert meta["n"] == sum(meta["n_by_season"].values())
    assert len(meta["sha256"]) == len(meta["seasons"]) and all(len(h) == 64 for h in meta["sha256"].values())
    assert meta["data"] and len(meta["code_commit"]) == 40 and set(meta["versions"]) == {"polars", "scipy"}
    assert ("accepted" in meta) == stem.endswith("2002_2014")


@pytest.mark.parametrize("game_id", [231221029, 401873055])  # 2003 and 2026
def test_the_box_reads_the_curve_of_its_season(game_id):
    plays, box = _game(game_id)
    season = plays["season"][0]
    with_its_own = create_usage_box(plays, None, league="nfl", third_down_curve=load_third_down_curve("nfl", season))
    expected = [r["third_down_expected"] for r in with_its_own["team_usage"]]
    assert [r["third_down_expected"] for r in box["team_usage"]] == pytest.approx(expected) and min(expected) > 1
    other = load_third_down_curve("nfl", 2026 if season < 2015 else 2003)
    wrong = create_usage_box(plays, None, league="nfl", third_down_curve=other)["team_usage"]
    assert [r["third_down_expected"] for r in wrong] != pytest.approx(expected)


def test_seasons_side_by_side_equal_the_seasons_alone():
    frames = [_game(g)[0] for g in (231221029, 401873055)]
    both = pl.concat(frames, how="diagonal_relaxed")
    # Read each oracle curve explicitly. Calling the default loader for both sides would let the same
    # wrong season choice on the combined frame and the individual frames pass.
    alone = pl.concat(
        [tendencies(f, league="nfl", third_down_curve=load_third_down_curve("nfl", f["season"][0])) for f in frames],
        how="diagonal_relaxed",
    )
    key = ["season", "pos_team"]
    cols = [*key, "third_down_opportunities", "third_down_expected"]
    assert_frame_equal(tendencies(both, league="nfl").select(cols).sort(key), alone.select(cols).sort(key))


def test_an_unknown_season_reads_the_newest_curve_and_loses_no_play():
    plays = _game(401873055)[0]
    known = tendencies(plays, league="nfl", group_cols=("pos_team",), def_group_cols=("def_pos_team",))
    for unknown in (plays.with_columns(season=pl.lit(None, dtype=pl.Int64)), plays.drop("season")):
        got = tendencies(unknown, league="nfl", group_cols=("pos_team",), def_group_cols=("def_pos_team",))
        for col in ("plays", "third_down_expected"):
            assert got.sort("pos_team")[col].to_list() == known.sort("pos_team")[col].to_list()


def test_a_curve_the_caller_passes_is_read_for_every_season():
    both = pl.concat([_game(g)[0] for g in (231221029, 401873055)], how="diagonal_relaxed")
    curve = load_third_down_curve("nfl", 2003)
    got = tendencies(both, league="nfl", third_down_curve=curve)
    keys = ["season", "pos_team"]
    modern = both.filter(pl.col("season") == 2026)
    expected = tendencies(modern, league="nfl", third_down_curve=curve)
    col = "third_down_expected"
    actual = got.filter(pl.col("season") == 2026).sort(keys)[col]
    assert got.height == 4 and actual.to_list() == pytest.approx(expected.sort(keys)[col].to_list())
    assert actual.to_list() != pytest.approx(tendencies(modern, league="nfl").sort(keys)[col].to_list())


def test_nfl_kneel_adds_only_a_team_attempt():
    # ESPN 401326467, Colts 4-15 on third down, including Wentz kneeling with 28 seconds left.
    plays, box = _game(401326467)
    kneel = pl.col("id").cast(pl.String) == "4013264674187"
    row = plays.filter(kneel).row(0, named=True)
    assert row["kneel_down"] and not row["scrimmage_play"] and row["start.down"] == 3
    without = create_usage_box(plays.filter(~kneel), league="nfl")

    def team(result):
        return next(t for t in result["team_usage"] if t["pos_team"] == row["pos_team"])

    got, before = team(box), team(without)
    assert (got["third_down_conversions"], got["third_down_opportunities"]) == (4, 15)
    assert got["third_down_rate"] == pytest.approx(4 / 15)
    assert before["third_down_opportunities"] == 14
    for key in ("plays", "third_down_conversions", "third_down_expected", "third_down_over_expected"):
        assert got[key] == pytest.approx(before[key])
