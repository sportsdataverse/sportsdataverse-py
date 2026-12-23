"""The seasons ESPN's team box does not cover: NCAA box fill and final-score ratings, on real captures.

Fixtures: ``tests/fixtures/ncaa_box_ratings/README.md``.
"""

from __future__ import annotations

import importlib
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.errors import InsufficientInputError
from sportsdataverse.mbb import mbb_rating_sources as src

mtr = importlib.import_module("sportsdataverse.mbb.mbb_team_ratings")  # the package exports the function by this name
FIX = Path(__file__).resolve().parents[1] / "fixtures" / "ncaa_box_ratings"
COUNTS = ["field_goals_attempted", "offensive_rebounds", "turnovers", "free_throws_attempted"]


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"{name}.parquet")


@pytest.fixture
def ncaa(monkeypatch):
    """Serve the NCAA loaders from the fixtures."""

    def loaders(league):
        p = "wbb" if league == "womens" else "mbb"
        return (
            lambda seasons: _read(f"ncaa_{p}_team_box_{seasons[0]}"),
            lambda seasons: _read(f"ncaa_{p}_schedule_{seasons[0]}"),
        )

    monkeypatch.setattr(src, "_ncaa_loaders", loaders)


def _games(box: pl.DataFrame, team_id: int) -> int:
    return box.filter(pl.col("team_id").cast(pl.Int64) == team_id)["game_id"].n_unique()


def test_eastern_washington_gets_its_32_division_one_games():
    # 34 finals, no ESPN box for any; Linfield and Providence (MT) are not Division I
    schedule = _read("mbb_schedule_2017")
    assert (schedule.height, _read("mbb_team_box_2017").height) == (34, 0)
    games = src.division_one_games(schedule)
    rows = src.ncaa_box_rows(games, _read("ncaa_mbb_team_box_2017"), _read("ncaa_mbb_schedule_2017"))
    assert games.height == 32
    assert (rows.height, _games(rows, 331)) == (64, 32)
    # ESPN's own final, 2017-02-04 Portland State at Eastern Washington, 130-124 in overtime
    final = rows.filter(pl.col("team_score").is_in([130.0, 124.0])).sort("team_score", descending=True)
    assert final.select("team_id", "team_score", *COUNTS).rows() == [
        ("331", 130.0, 78.0, 14.0, 21.0, 43.0),
        ("2502", 124.0, 84.0, 9.0, 13.0, 36.0),
    ]


def test_a_division_one_team_espn_gives_no_conference_is_kept():
    # Texas A&M-Corpus Christi (357): no conference id on any 2009-10 row, 35 games against teams that have one
    schedule = _read("wbb_schedule_2010_no_conference")
    home = pl.col("home_id").cast(pl.Int64) == 357
    own = pl.when(home).then(pl.col("home_conference_id")).otherwise(pl.col("away_conference_id"))
    assert schedule.select(own.null_count()).item() == schedule.height == 35
    assert src.division_one_games(schedule).height == 35
    # with too few such games it is an opponent from outside Division I
    assert src.division_one_games(schedule.head(19)).height == 0
    # a game repeated in the frame counts once
    assert src.division_one_games(pl.concat([schedule.head(19)] * 2)).height == 0


@pytest.mark.parametrize("season", [2012, 2014])
def test_a_team_without_an_id_and_a_renumbered_team_both_match(season):
    # Albany has no ESPN id in the NCAA files; LIU has today's (112358), ESPN's schedule the old one (2341)
    ncaa_box = _read(f"ncaa_wbb_team_box_{season}")
    assert ncaa_box.filter(pl.col("team") == "UAlbany")["team_espn_team_id"].null_count() > 25
    assert set(ncaa_box.filter(pl.col("team") == "LIU")["team_espn_team_id"]) == {"112358"}
    schedule = _read(f"wbb_schedule_{season}")
    rows = src.ncaa_box_rows(schedule, ncaa_box, _read(f"ncaa_wbb_schedule_{season}"))
    assert rows["game_id"].n_unique() == schedule.height == 63
    assert _games(rows, 399) == 33
    assert set(rows["team_id"]) <= set(schedule["home_id"].cast(pl.Utf8)) | set(schedule["away_id"].cast(pl.Utf8))


def test_a_different_opponent_or_a_later_date_never_matches():
    schedule, box, dates = (_read(f"{n}_2014") for n in ("wbb_schedule", "ncaa_wbb_team_box", "ncaa_wbb_schedule"))
    late = schedule.with_columns(pl.col("game_date") + pl.duration(days=2))
    assert src.ncaa_box_rows(late, box, dates).is_empty()
    # every opponent swapped for a known team that played none of these games
    other = schedule.with_columns(
        pl.when(pl.col("home_id").cast(pl.Int64) == 2341).then(2509).otherwise(pl.col("home_id")).alias("home_id"),
        pl.when(pl.col("away_id").cast(pl.Int64) == 2341).then(2509).otherwise(pl.col("away_id")).alias("away_id"),
    )
    assert _games(src.ncaa_box_rows(other, box, dates), 2509) == 0


def test_2014_keeps_espns_lines_and_2012_takes_the_ncaa_ones(ncaa):
    for season, replaced in ((2014, False), (2012, True)):
        espn, schedule = _read(f"wbb_team_box_{season}"), _read(f"wbb_schedule_{season}")
        out = src.fill_from_ncaa_box(espn, schedule, league="womens")
        assert out["game_id"].n_unique() == 63 and out.height == 126
        assert out.schema == espn.schema
        both = espn.join(out, on=["game_id", "team_id"], suffix="_out")
        assert both.height == espn.height
        same = both.select((pl.col("offensive_rebounds") == pl.col("offensive_rebounds_out")).mean()).item()
        assert same < 0.5 if replaced else same == 1.0
        # ESPN's total rebounds hold what its 2012 offensive count leaves out
        assert both["total_rebounds_out"].null_count() == (both.height if replaced else 0)


def test_a_season_outside_the_list_is_untouched(monkeypatch):
    monkeypatch.setattr(src, "_ncaa_loaders", lambda league: pytest.fail("the NCAA files were read"))
    box = _read("wbb_team_box_2014")
    later = _read("wbb_schedule_2014").with_columns(pl.lit(2024, dtype=pl.Int32).alias("season"))
    assert src.fill_from_ncaa_box(box, later, league="womens") is box
    assert src.fill_from_ncaa_box(box, _read("wbb_schedule_2014"), league="mens") is box


def test_an_ncaa_file_that_matches_nothing_raises(monkeypatch):
    empty = _read("ncaa_wbb_team_box_2014").clear(), _read("ncaa_wbb_schedule_2014").clear()
    monkeypatch.setattr(src, "_ncaa_loaders", lambda league: (lambda s: empty[0], lambda s: empty[1]))
    with pytest.raises(InsufficientInputError, match="2014"):
        src.fill_from_ncaa_box(_read("wbb_team_box_2014"), _read("wbb_schedule_2014"), league="womens")


def _serve(monkeypatch, schedules):
    """The ratings on fixture seasons, with no season before them (no preseason prior)."""

    def schedule(seasons):
        frames = [schedules[s] for s in seasons if s in schedules]
        return pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame()

    def no_box(seasons):
        return pl.DataFrame()

    monkeypatch.setattr(mtr, "_league_loaders", lambda league: (schedule, no_box))


def test_a_score_only_season_rates_the_margin_and_leaves_the_rest_null(monkeypatch):
    schedule = _read("wbb_schedule_2010")
    _serve(monkeypatch, {2010: schedule})
    out = mtr.mbb_team_ratings(2010, league="womens")
    assert out.height == 9  # America East, conference games
    assert out["games"].sum() == 2 * schedule.height
    for c in ("adj_o", "adj_d", "adj_tempo", "raw_o", "raw_d", "adj_o_blend", "adj_d_blend"):
        assert out[c].null_count() == out.height
    for c in ("adj_em", "adj_em_z", "adj_em_blend", "rank", "rank_blend", "prior_games"):
        assert out[c].null_count() == 0
    # it orders teams as their average margin does: a near-complete double round robin
    sides = [
        schedule.select(
            pl.col(f"{a}_id").cast(pl.Utf8).alias("team_id"), (pl.col(f"{a}_score") - pl.col(f"{b}_score")).alias("m")
        )
        for a, b in (("home", "away"), ("away", "home"))
    ]
    margin = pl.concat(sides).group_by("team_id").agg(pl.col("m").mean())
    joined = out.join(margin, on="team_id")
    assert joined.height == 9
    assert joined.select(pl.corr("adj_em", "m")).item() > 0.99


def test_the_season_after_a_score_only_one_takes_its_prior_from_scores(monkeypatch):
    schedule = _read("wbb_schedule_2010")
    after = schedule.with_columns(
        pl.lit(2011, dtype=schedule.schema["season"]).alias("season"), pl.col("game_date").dt.offset_by("1y")
    )
    unboxed = _read("wbb_team_box_2014")  # any frame: the 2010 box must not be read for the prior
    monkeypatch.setattr(mtr, "_league_loaders", lambda league: (lambda s: schedule, lambda s: unboxed))
    prior = mtr.load_preseason_prior(2011, after, league="womens")
    assert prior.height == 9
    assert prior.select(pl.all().is_null().sum()).row(0)[0] == 0
