"""NBA projected box on the real first 24 days of 2026-27 (tests/fixtures/nba_projected_box/README.md)."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba import grade_projected_box, project_box
from sportsdataverse.nba.nba_projected_box import (
    _OUT_LAST_GAME,
    PROJECTED_BOX_GRADE_SCHEMA,
    PROJECTED_BOX_SCHEMA,
    _final_reports,
    _player_games,
    _regular_season,
)

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "nba_projected_box"
LOGS = pl.read_parquet(FIX / "game_logs.parquet")
PRIOR = pl.read_parquet(FIX / "prior_game_logs.parquet")
REPORT = pl.read_parquet(FIX / "injury_report.parquet")
PRIOR_REPORT = pl.read_parquet(FIX / "prior_injury_report.parquet")
STATS = ("pts", "reb", "ast", "fg3m", "stl", "tov")
LINE = ["play_prob", "proj_min", *(f"proj_{s}" for s in STATS), "proj_team_pts"]
MORNING = dt.date(2026, 11, 2)


def _day() -> pl.Expr:
    return pl.col("game_date").str.slice(0, 10).str.to_date()


def _schedule(day: dt.date) -> pl.DataFrame:
    """The real games of ``day`` as the schedule release lists them."""
    home = pl.col("matchup").str.contains("vs")
    return (
        LOGS.filter(_day() == day)
        .group_by("game_id", "game_date", maintain_order=True)
        .agg(
            pl.col("team_id").filter(home).first().alias("home_team_id"),
            pl.col("team_id").filter(~home).first().alias("away_team_id"),
        )
    )


def _before(day: dt.date, report: pl.DataFrame = REPORT) -> pl.DataFrame:
    """The projection of ``day``'s games made without them in the logs."""
    logs = LOGS.filter(_day() < day)
    return project_box(logs, PRIOR, report, PRIOR_REPORT, season=2027, schedule=_schedule(day), as_of=day).filter(
        pl.col("game_date") == day
    )


@pytest.fixture(scope="module")
def out() -> pl.DataFrame:
    return project_box(LOGS, PRIOR, REPORT, PRIOR_REPORT, season=2027)


@pytest.fixture(scope="module")
def morning() -> pl.DataFrame:
    """November 2 from the 10 AM ET report, when eight teams had not filed."""
    earlier = REPORT.filter(pl.col("game_date") < MORNING)
    return _before(MORNING, pl.concat([earlier, pl.read_parquet(FIX / "morning_report.parquet")]))


def test_matches_the_study(out: pl.DataFrame) -> None:
    """Every projected player and game of the scored study, to machine precision."""
    study = pl.read_parquet(FIX / "study.parquet").rename({"gid": "game_id", "team": "team_id", "pid": "player_id"})
    mine = out.drop_nulls("proj_min")
    assert mine.height == study.height == 3312
    j = mine.join(study, on=["game_id", "team_id", "player_id"], how="inner", validate="1:1")
    assert j.height == study.height
    for name, col in {"play_prob": "p", "proj_min": "x_min", **{f"proj_{s}": f"x_{s}" for s in STATS}}.items():
        np.testing.assert_allclose(j[name].to_numpy(), j[col].to_numpy(), rtol=0, atol=1e-9, err_msg=name)


def test_players_add_up_to_the_team(out: pl.DataFrame) -> None:
    teams = out.group_by("game_id", "team_id").agg(
        (pl.col("play_prob") * pl.col("proj_min")).sum().alias("minutes"),
        (pl.col("play_prob") * pl.col("proj_pts")).sum().alias("points"),
        pl.col("proj_team_pts").first(),
        pl.col("proj_team_pts").n_unique().alias("numbers"),
    )
    assert teams.height > 200
    assert (teams["minutes"] - 240).abs().max() < 1e-3
    assert (teams["points"] - teams["proj_team_pts"]).abs().max() < 1e-9
    assert teams["numbers"].to_list() == [1] * teams.height


def test_out_players_have_no_line(out: pl.DataFrame) -> None:
    listed_out = out.filter(pl.col("injury_status") == "Out")
    assert out.schema == PROJECTED_BOX_SCHEMA
    assert listed_out.height == out.height - 3312 > 0
    assert listed_out["play_prob"].unique().to_list() == [0.0]
    unknown = out.filter(pl.col("injury_status").is_null())
    assert unknown.height == 3118
    assert unknown["play_prob"].null_count() == 0
    assert unknown["play_prob"].min() > 0
    assert listed_out.select(pl.col("proj_min", *(f"proj_{s}" for s in STATS)).is_null().all()).row(0) == (True,) * 7
    assert out.filter(pl.col("injury_status").ne_missing("Out")).select(LINE).null_count().sum_horizontal().item() == 0


def test_a_game_projects_the_same_before_it_is_played(out: pl.DataFrame) -> None:
    """Tonight's games off the schedule give what the finished season gives: nothing of the game itself is read."""
    day = dt.date(2026, 11, 12)
    ahead, after = _before(day), out.filter(pl.col("game_date") == day)
    assert ahead.height == after.height > 0
    assert ahead.select(pl.exclude(LINE)).equals(after.select(pl.exclude(LINE)))
    for c in LINE:
        np.testing.assert_allclose(ahead[c].to_numpy(), after[c].to_numpy(), rtol=0, atol=1e-9, err_msg=c)


def test_only_a_teams_next_game_is_projected() -> None:
    first, second = dt.date(2026, 11, 11), dt.date(2026, 11, 12)
    schedule = pl.concat([_schedule(first), _schedule(second)])
    logs = LOGS.filter(_day() < first)
    ahead = project_box(logs, PRIOR, REPORT, PRIOR_REPORT, season=2027, schedule=schedule, as_of=first)
    tonight = set(_schedule(first).select(pl.concat_list("home_team_id", "away_team_id").explode()).to_series())
    later = ahead.filter(pl.col("game_date") == second)
    assert set(ahead.filter(pl.col("game_date") == first)["team_id"]) == tonight
    assert not tonight & (set(later["team_id"]) | set(later["opponent_team_id"]))


def test_a_postponed_game_stops_holding_a_team_back_once_it_plays() -> None:
    """November 8 without box scores: of those teams only Minnesota had no later game before November 12."""
    gone, day = dt.date(2026, 11, 8), dt.date(2026, 11, 12)
    logs = LOGS.filter(_day() < day, _day() != gone)
    schedule = pl.concat([_schedule(gone), _schedule(day)])
    ahead = project_box(logs, PRIOR, REPORT, PRIOR_REPORT, season=2027, schedule=schedule, as_of=day)
    minnesota = "0022600229"
    tonight = set(ahead.filter(pl.col("game_date") == day)["game_id"])
    assert tonight == set(_schedule(day)["game_id"]) - {minnesota}
    assert len(tonight) == 3


def test_unfiled_report_keeps_last_games_out_players_low(out: pl.DataFrame, morning: pl.DataFrame) -> None:
    """Not being listed means healthy only once the team has filed."""
    missed = (
        out.filter(pl.col("game_date") < MORNING)
        .sort("game_date")
        .group_by("team_id", "player_id")
        .agg(pl.col("injury_status").last(), pl.col("game_date").last())
        .filter(pl.col("game_date") == pl.col("game_date").max().over("team_id"), pl.col("injury_status") == "Out")
    )
    unfiled = morning.filter(~pl.col("report_submitted"))
    assert unfiled["team_id"].n_unique() == 8
    assert unfiled["injury_status"].null_count() == unfiled.height
    held = unfiled.join(missed, on=["team_id", "player_id"], how="semi")
    assert held.height >= 10
    assert set(held["play_prob"]) <= {chance for _, chance in _OUT_LAST_GAME}
    assert unfiled.join(missed, on=["team_id", "player_id"], how="anti")["play_prob"].mean() > 0.6
    minutes = morning.group_by("team_id").agg((pl.col("play_prob") * pl.col("proj_min")).sum())
    assert (minutes["play_prob"] - 240).abs().max() < 1e-3


def test_a_team_that_files_with_nobody_hurt_has_filed() -> None:
    """Milwaukee was "not yet submitted" at 5:00 PM the day before and has no rows in any later report."""
    reports = _final_reports(pl.read_parquet(FIX / "evening_report.parquet"))
    assert ("0022600166", 1610612749) in reports.not_submitted
    both = pl.concat([pl.read_parquet(FIX / f"{name}_report.parquet") for name in ("evening", "morning")])
    later = _final_reports(both).not_submitted
    assert ("0022600166", 1610612749) not in later
    assert len(later) == 8


def test_morning_report_time_is_shown(morning: pl.DataFrame) -> None:
    assert morning["report_datetime"].max() <= dt.datetime(2026, 11, 2, 10)
    assert morning["report_submitted"].any()


def test_tip_off_is_the_start_time_on_the_report(out: pl.DataFrame) -> None:
    """Portland at the Lakers, Tuesday 2026-10-27, is "11:00 (ET)" on the report: 11 p.m., not the morning."""
    late = out.filter(pl.col("game_id") == "0022600131")
    assert late["tip_off"].unique().to_list() == [dt.datetime(2026, 10, 27, 23)]
    assert (out["report_datetime"] < out["tip_off"]).all()
    assert (out["tip_off"].dt.date() == out["game_date"]).all()
    assert (
        out.group_by("game_id").agg(pl.col("tip_off").n_unique())["tip_off"].to_list()
        == [1] * out["game_id"].n_unique()
    )


def test_traded_player_does_not_miss_the_old_teams_game() -> None:
    """Corey Kispert's first game for Atlanta (2026-01-11) was on a day Washington also played."""
    prior = _regular_season(PRIOR)
    rows = _player_games(prior.filter(pl.col("day") <= dt.date(2026, 1, 20)), {}, _final_reports(PRIOR_REPORT), [])
    first = rows.filter(
        (pl.col("player_id") == 1630557)
        & (pl.col("team_id") == 1610612737)
        & (pl.col("game_date") > dt.date(2026, 1, 11))
    ).sort("game_date")
    assert first.select("nav", "share", "dnp", "missrun").row(0) == (1, 1.0, 0, 0)


def test_grade(out: pl.DataFrame) -> None:
    grade = grade_projected_box(out, LOGS)
    assert grade.schema == PROJECTED_BOX_GRADE_SCHEMA
    assert grade.height == 8 * out["game_date"].n_unique()

    def total(stat: str, col: str) -> float:
        g = grade.filter(pl.col("stat") == stat)
        return float((g[col] * g["n"]).sum() / g["n"].sum())

    j = out.drop_nulls("proj_min").join(LOGS.filter(pl.col("min") > 0), on=["game_id", "player_id"], how="left")
    played = j.drop_nulls("min")
    assert grade.filter(pl.col("stat") == "min")["n"].sum() == played.height
    assert total("min", "error") == pytest.approx((played["proj_min"] - played["min"]).abs().mean())
    assert total("pts", "avg_error") == pytest.approx((played["avg_pts"] - played["pts"]).abs().mean())
    brier = ((j["play_prob"] - j["min"].is_not_null().cast(pl.Float64)) ** 2).mean()
    assert total("play", "error") == pytest.approx(brier)
    assert total("min", "error") < total("min", "avg_error")


def test_needs_a_day_with_a_schedule() -> None:
    with pytest.raises(ValueError, match="as_of"):
        project_box(LOGS, PRIOR, REPORT, PRIOR_REPORT, season=2027, schedule=_schedule(MORNING))


def test_no_games_yet_is_an_empty_frame() -> None:
    empty = project_box(LOGS.clear(), PRIOR, REPORT, PRIOR_REPORT, season=2027)
    assert empty.height == 0
    assert empty.schema == PROJECTED_BOX_SCHEMA


def test_partial_box_grades_only_observed_values(out: pl.DataFrame) -> None:
    keys = ["game_id", "team_id", "player_id"]
    eligible = out.drop_nulls("proj_min")
    active = LOGS.filter(pl.col("min") > 0)
    day = eligible.join(active, on=keys, how="anti")["game_date"].min()
    slate = eligible.filter(pl.col("game_date") == day)
    actual = active.filter(_day() == day)
    played = slate.join(actual, on=keys)
    assert 1 < played.height < slate.height
    missing = played["player_id"][0]
    partial = actual.with_columns(
        pl.when(pl.col("player_id") != missing).then(pl.col("pts")).alias("pts"),
        pl.lit(None, dtype=pl.Float64).alias("reb"),
    )
    counted = played.filter(pl.col("player_id") != missing)
    grades = {r["stat"]: r for r in grade_projected_box(slate, partial).to_dicts()}
    assert grades["pts"]["n"] == counted.height
    assert grades["pts"]["error"] == pytest.approx((counted["proj_pts"] - counted["pts"]).abs().mean())
    assert grades["reb"]["n"] == 0 and grades["reb"]["error"] is None
    assert grades["min"]["n"] == played.height
    assert grades["play"]["n"] == slate.height
