"""``nhl_player_projection`` on real boxscores: the constants are the fit's, and they beat the simple alternatives."""

import sys
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.nhl import nhl_player_projection
from sportsdataverse.nhl.nhl_player_projection import ages, project_skaters, scheduled_games, skater_seasons
from tools.fit_nhl_player_projection import (
    CLEAN,
    HOLD,
    TUNE,
    fit,
    fit_games,
    games_of,
    pairs,
    score,
    score_games,
    shipped,
    terms,
)

FIXTURES = Path(__file__).parents[1] / "fixtures" / "nhl_player_projection"


@pytest.fixture(scope="module")
def boxscores() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "skater_boxscores_sample.parquet")


@pytest.fixture(scope="module")
def seasons() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "skater_seasons_2010_2027.parquet").with_columns(pl.col("season").cast(pl.Int64))


@pytest.fixture(scope="module")
def births(seasons) -> pl.DataFrame:
    """The fixture holds ages in whole years, not birth dates: October 1 of the year that gives each age."""
    known = seasons.select("player_id", "age_2010").unique()
    return known.select("player_id", birth_date=pl.date(2009 - pl.col("age_2010"), 10, 1))


def test_the_constants_are_what_the_tuning_seasons_give(seasons, births):
    games = fit_games(pl.concat(terms(seasons, births, season) for season in TUNE))
    assert fit(pairs(seasons, TUNE)) | {(group, "games"): c for group, c in games.items()} == shipped()


def test_games_beat_the_first_version_on_unseen_seasons(seasons, births, capsys):
    """Observed 2026-12-26, typical miss in games of 82: 20.05 against 21.53 on 2026-27 up to December 22, and 19.82
    against 21.65 (forwards) and 19.53 against 21.24 (defensemen) on 2022-23 to 2025-26."""
    assert score_games(terms(seasons, births, CLEAN), "clean", each_position=False)
    assert score_games(pl.concat(terms(seasons, births, season) for season in HOLD), "held", each_position=True)
    assert capsys.readouterr().out.count("first version") == 6


def test_the_fit_reads_what_the_projection_reads(seasons, births):
    """``terms`` lays the inputs out for the fit; the projection builds them itself, and the two have to agree."""
    rows = terms(seasons, births, 2026)
    ours = project_skaters(seasons, 2026, ages(births, 2026), season_games=1).select("player_id", "games")
    both = rows.with_columns(fitted=pl.Series(games_of(rows, {g: shipped()[g, "games"] for g in "FD"}))).join(
        ours, on="player_id"
    )
    assert both.height == ours.height == rows.height
    assert (both["fitted"] - both["games"]).abs().max() < 1e-12


def test_every_line_beats_the_simple_alternatives_on_unseen_seasons(seasons, births, capsys):
    """Observed 2026-12-26: forward goals 0.0885 against 0.1802, 0.1251 and 0.1521; every line is ``ok``."""
    assert score(seasons, births, HOLD)
    lines = [line for line in capsys.readouterr().out.splitlines() if not line.startswith("--")]
    assert len(lines) == 16 and all(line.startswith("ok") for line in lines)


def test_seasons_count_regular_season_games_only(boxscores):
    rows = skater_seasons(boxscores)
    assert rows.height == 72  # two games of 36 skaters; the playoff game is left out
    nazar = rows.row(by_predicate=pl.col("player_id") == 8483493, named=True)
    assert (nazar["season"], nazar["team_abbrev"], nazar["position_group"]) == (2026, "CHI", "F")
    assert (nazar["gp"], nazar["goals"], nazar["assists"], nazar["share"]) == (1, 1, 1, 1)
    assert nazar["hours"] == pytest.approx((20 * 60 + 14) / 3600)


def test_the_team_is_the_one_of_the_last_game_played(boxscores):
    """The same skaters in both games for two clubs, and the game with the lower id put off until April."""
    first = boxscores.filter(pl.col("game_id") == 2025020001).with_columns(team_abbrev=pl.lit("AAA"))
    second = first.with_columns(game_id=pl.lit(2025020002).cast(first.schema["game_id"]), team_abbrev=pl.lit("BBB"))
    put_off = first.with_columns(game_date=pl.lit("2026-04-16").cast(first.schema["game_date"]))
    assert set(skater_seasons(pl.concat([first, second]))["team_abbrev"]) == {"BBB"}
    assert set(skater_seasons(pl.concat([put_off, second]))["team_abbrev"]) == {"AAA"}


def test_a_season_without_a_single_hit_projects_none(boxscores, births):
    soft = boxscores.with_columns(hits=pl.lit(0).cast(boxscores.schema["hits"]))
    projection = nhl_player_projection(2027, boxscores=soft, births=births)
    assert projection.height == 72 and (projection["hits"] == 0).all()


def test_the_end_of_a_season_is_its_last_30_days(boxscores):
    """The sample's two games moved: one on the last day, one 30 days before it, which is just outside."""
    day = pl.when(pl.col("game_id") == 2025020001).then(pl.lit("2026-03-17")).otherwise(pl.lit("2026-04-16"))
    rows = skater_seasons(boxscores.with_columns(game_date=day.cast(boxscores.schema["game_date"])))
    late = boxscores.filter(pl.col("game_id") == 2025020002)["player_id"]
    assert set(rows.filter(pl.col("late") == 1)["player_id"]) == set(late)
    assert rows.filter(pl.col("late") == 0).height == 36


def test_each_season_has_its_own_end(boxscores):
    """The same games again a season earlier: their last month is their own, not the later season's."""
    earlier = boxscores.with_columns(
        pl.col("game_id") - 1_000_000,
        season=pl.lit(20242025).cast(boxscores.schema["season"]),
        game_date=pl.col("game_date").cast(pl.String).str.replace("2025-", "2024-").cast(boxscores.schema["game_date"]),
    )
    rows = skater_seasons(pl.concat([boxscores, earlier]))
    assert rows["season"].unique().sort().to_list() == [2025, 2026] and (rows["late"] == 1).all()


def test_ages_are_whole_years_on_october_1():
    births = pl.DataFrame({"player_id": [1, 2, 3], "birth_date": ["2000-10-01", "2000-10-02", "2000-01-31"]})
    assert ages(births.with_columns(pl.col("birth_date").str.to_date()), 2027)["age"].to_list() == [26, 25, 26]


def test_age_and_the_lineup_move_games(seasons, births):
    """The same record two ways: ten years older plays less, and an unknown age counts as 26."""
    known = ages(births, 2026)
    base = project_skaters(seasons, 2026, known).select("player_id", "games", "goals_per_60")
    older = project_skaters(seasons, 2026, known.with_columns(pl.col("age") + 10))
    both = base.join(older, on="player_id", suffix="_older")
    assert (both["games_older"] < both["games"]).all() and both["goals_per_60"].equals(both["goals_per_60_older"])
    unknown = project_skaters(seasons, 2026, known.clear()).sort("player_id")
    assert unknown.equals(project_skaters(seasons, 2026, known.with_columns(age=pl.lit(26))).sort("player_id"))


def test_one_skater_by_hand(seasons, births):
    """Connor McDavid's 2025-26 goals, from his three seasons before it and the league's forward rates."""
    forwards = seasons.filter(pl.col("position_group") == "F")
    top = bottom = 10.0
    for season, weight in ((2025, 1.0), (2024, 0.7), (2023, 0.5)):
        league = (
            forwards.filter(pl.col("season") == season).select(pl.col("goals").sum() / pl.col("hours").sum()).item()
        )
        his = seasons.row(by_predicate=(pl.col("season") == season) & (pl.col("player_id") == 8478402), named=True)
        top += weight * his["goals"] / league
        bottom += weight * his["hours"]
        if season == 2025:
            last = league
    row = project_skaters(seasons, 2026, ages(births, 2026)).row(
        by_predicate=pl.col("player_id") == 8478402, named=True
    )
    # a few skaters changed position, which moves the league rate in the fourth decimal
    assert row["goals_per_60"] == pytest.approx(last * top / bottom, rel=2e-3)
    assert row["goals"] == pytest.approx(row["goals_per_60"] * row["games"] * row["toi_per_game"] / 60)
    assert row["points"] == pytest.approx(row["goals"] + row["assists"])


def test_later_seasons_are_never_read(seasons, births):
    known = ages(births, 2023)
    before = seasons.filter(pl.col("season") < 2023)
    assert project_skaters(seasons, 2023, known).equals(project_skaters(before, 2023, known))


def test_who_gets_a_row_and_how_many_games(seasons, births):
    known = ages(births, 2026)
    projection = project_skaters(seasons, 2026, known)
    seen = seasons.filter(pl.col("season").is_between(2023, 2025))["player_id"].unique()
    assert set(projection["player_id"]) == set(seen) and projection["player_id"].is_unique().all()
    assert projection.null_count().sum_horizontal().item() == 0
    assert projection["games"].is_between(0, 82).all()
    longer = project_skaters(seasons, 2026, known, season_games=84)
    assert longer["games"].sum() == pytest.approx(projection["games"].sum() * 84 / 82)
    assert [scheduled_games(s) for s in (2013, 2021, 2026, 2027)] == [48, 56, 82, 84]


def test_the_public_function(boxscores, births, monkeypatch):
    projection = nhl_player_projection(2027, boxscores=boxscores, births=births)
    assert projection.height == 72 and projection["season"].unique().to_list() == [2027]
    assert projection["points"].is_sorted(descending=True)
    pandas = nhl_player_projection(2027, boxscores=boxscores, births=births, return_as_pandas=True)
    assert isinstance(pandas, pd.DataFrame) and list(pandas.columns) == projection.columns
    with pytest.raises(ValueError, match="2013 or later"):
        nhl_player_projection(2012, boxscores=boxscores)
    with pytest.raises(ValueError, match="no regular-season boxscores of 2025"):
        nhl_player_projection(2026, boxscores=boxscores)
    asked = []
    module = sys.modules["sportsdataverse.nhl.nhl_player_projection"]
    monkeypatch.setattr(module, "skater_bios", lambda first, last: asked.append((first, last)) or births)
    assert nhl_player_projection(2027, boxscores=boxscores).equals(projection) and asked == [(2024, 2026)]


def test_bios_are_read_a_page_at_a_time(monkeypatch):
    """The host refuses the parameters in any other order, and a page that is not full is the last."""
    calls = []

    def page(**params):
        calls.append(params)
        ids = range(params["start"], min(params["start"] + 100, 130))
        row = {"skater_full_name": "Skater", "position_code": "D", "birth_date": "2000-01-31"}
        return pl.DataFrame([{"player_id": i, **row} for i in ids])

    module = sys.modules["sportsdataverse.nhl.nhl_player_projection"]
    monkeypatch.setattr(module, "nhl_stats_rest_skater_report", page)
    bios = module.skater_bios(2024, 2026)
    assert bios["player_id"].to_list() == list(range(130)) and bios.schema["birth_date"] == pl.Date
    assert [list(c)[1:] for c in calls] == [["isAggregate", "isGame", "start", "limit", "sort", "cayenneExp"]] * 2
    assert calls[0]["cayenneExp"] == "gameTypeId=2 and seasonId<=20252026 and seasonId>=20232024"
