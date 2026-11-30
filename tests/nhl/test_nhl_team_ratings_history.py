"""``nhl_team_ratings_history`` and the preloaded ``pbp=``/``schedule=`` inputs.

Runs on a real slice of 2023-24: the 175 regular-season games from 2023-10-10
to 2023-11-05 (27 game dates), cut from the release pbp and schedule (see
``tests/fixtures/nhl_prediction/README.md``). The history must equal the
per-date ``nhl_team_ratings(season, as_of_date=d)`` calls exactly.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

import sportsdataverse.nhl.nhl_loaders as loaders
from sportsdataverse.nhl.nhl_team_ratings import nhl_team_ratings, nhl_team_ratings_history

FIXTURES = Path(__file__).parent.parent / "fixtures" / "nhl_prediction"


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "ratings_slice_2024_pbp.parquet")


@pytest.fixture(scope="module")
def schedule() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "ratings_slice_2024_schedule.parquet")


@pytest.fixture
def counted_loaders(monkeypatch: pytest.MonkeyPatch, pbp: pl.DataFrame, schedule: pl.DataFrame) -> dict[str, int]:
    calls = {"pbp": 0, "schedule": 0}

    def fake_pbp(seasons: object) -> pl.DataFrame:
        calls["pbp"] += 1
        return pbp

    def fake_schedule(seasons: object) -> pl.DataFrame:
        calls["schedule"] += 1
        return schedule

    monkeypatch.setattr(loaders, "load_nhl_pbp_full", fake_pbp)
    monkeypatch.setattr(loaders, "load_nhl_schedules", fake_schedule)
    return calls


def _per_date(dates: list[dt.date]) -> pl.DataFrame:
    frames = []
    for d in dates:
        snap = nhl_team_ratings(2024, as_of_date=d)
        if snap.height:
            frames.append(snap.with_columns(pl.lit(d, dtype=pl.Date).alias("as_of_date")))
    return pl.concat(frames).select(
        "season", "as_of_date", *[c for c in frames[0].columns if c not in ("season", "as_of_date")]
    )


def test_history_equals_per_date_calls(counted_loaders: dict[str, int], schedule: pl.DataFrame) -> None:
    history = nhl_team_ratings_history(2024)
    assert counted_loaders == {"pbp": 1, "schedule": 1}

    game_dates = sorted(schedule["game_date"].str.strptime(pl.Date, "%Y-%m-%d").unique().to_list())
    assert len(game_dates) == 27
    # The first game date has no earlier game, so no snapshot.
    assert history["as_of_date"].unique().sort().to_list() == game_dates[1:]

    expected = _per_date(game_dates)
    assert counted_loaders == {"pbp": 1 + 27, "schedule": 1 + 27}
    assert_frame_equal(history, expected, check_exact=True)

    # Snapshots grow: every team has played by the last date, and games only accumulate.
    last = history.filter(pl.col("as_of_date") == game_dates[-1])
    assert last.height == 32
    games = history.group_by("team").agg(pl.col("games").diff().drop_nulls().min().alias("min_step"))
    assert (games["min_step"] >= 0).all()


def test_preloaded_frames_skip_the_loaders(
    monkeypatch: pytest.MonkeyPatch, pbp: pl.DataFrame, schedule: pl.DataFrame, counted_loaders: dict[str, int]
) -> None:
    from_loaders = nhl_team_ratings_history(2024)

    def no_download(seasons: object) -> pl.DataFrame:
        raise AssertionError("a preloaded frame was re-downloaded")

    monkeypatch.setattr(loaders, "load_nhl_pbp_full", no_download)
    monkeypatch.setattr(loaders, "load_nhl_schedules", no_download)

    preloaded = nhl_team_ratings_history(2024, pbp=pbp, schedule=schedule)
    assert_frame_equal(preloaded, from_loaders, check_exact=True)

    d = dt.date(2023, 10, 25)
    one = nhl_team_ratings(2024, as_of_date=d, pbp=pbp, schedule=schedule)
    assert_frame_equal(
        preloaded.filter(pl.col("as_of_date") == d).drop("as_of_date"),
        one,
        check_exact=True,
    )
    from_pandas_inputs = nhl_team_ratings(2024, as_of_date=d, pbp=pbp.to_pandas(), schedule=schedule.to_pandas())
    assert_frame_equal(from_pandas_inputs, one, check_exact=True)


def test_explicit_dates_and_other_seasons(pbp: pl.DataFrame, schedule: pl.DataFrame) -> None:
    dates = [dt.date(2023, 10, 10), dt.date(2023, 10, 20), dt.date(2023, 12, 1)]
    out = nhl_team_ratings_history(2024, as_of_dates=dates, pbp=pbp, schedule=schedule)
    # 2023-10-10 is opening night (no earlier game); 2023-12-01 sees every game in the slice.
    assert out["as_of_date"].unique().sort().to_list() == dates[1:]
    full = nhl_team_ratings(2024, pbp=pbp, schedule=schedule)
    assert_frame_equal(
        out.filter(pl.col("as_of_date") == dates[2]).drop("as_of_date"),
        full,
        check_exact=True,
    )

    # A season the preloaded schedule does not hold rates nothing.
    assert nhl_team_ratings_history(2023, pbp=pbp, schedule=schedule).height == 0
    assert nhl_team_ratings(2023, pbp=pbp, schedule=schedule).height == 0


def test_games_count_matches_the_schedule_directly(pbp: pl.DataFrame, schedule: pl.DataFrame) -> None:
    # Independent of the rating code: for every (as_of_date, team), ``games`` must be
    # the team's scheduled games dated strictly before as_of_date, counted here
    # straight from the schedule. A ``<=`` leak would count the day's own games.
    history = nhl_team_ratings_history(2024, pbp=pbp, schedule=schedule)
    sched = schedule.with_columns(pl.col("game_date").str.strptime(pl.Date, "%Y-%m-%d").alias("date"))
    team_games = pl.concat(
        [
            sched.select("date", pl.col("home_team_abbr").alias("team")),
            sched.select("date", pl.col("away_team_abbr").alias("team")),
        ]
    )
    rows = history.select("as_of_date", "team", "games").to_dicts()
    dates = team_games["date"].to_list()
    teams = team_games["team"].to_list()
    for r in rows:
        expected = sum(1 for d, t in zip(dates, teams, strict=True) if t == r["team"] and d < r["as_of_date"])
        assert r["games"] == expected, r
    assert (
        history.filter(pl.col("as_of_date") == history["as_of_date"].max())["games"].sum()
        == 2 * sched.filter(pl.col("date") < history["as_of_date"].max()).height
    )


def test_unplayed_games_are_not_rated(pbp: pl.DataFrame, schedule: pl.DataFrame) -> None:
    # Two scheduled games with no pbp: one inside the slice (a postponement) and two
    # dates after it (the rest of an in-progress season).
    extra = pl.DataFrame(
        {
            "game_id": [2023029998, 2023029999, 2023029997],
            "season": [2024, 2024, 2024],
            "game_type": ["R", "R", "R"],
            "game_date": ["2023-10-20", "2023-11-07", "2023-11-09"],
            "home_team_abbr": ["TOR", "TOR", "BOS"],
            "away_team_abbr": ["BOS", "MTL", "MTL"],
            "home_score": [0, 0, 0],
            "away_score": [0, 0, 0],
        },
        schema=schedule.schema,
    )
    with_unplayed = pl.concat([schedule, extra])
    base = nhl_team_ratings_history(2024, pbp=pbp, schedule=schedule)
    got = nhl_team_ratings_history(2024, pbp=pbp, schedule=with_unplayed)

    # The unplayed games change nothing on the played dates.
    assert_frame_equal(got.filter(pl.col("as_of_date") <= dt.date(2023, 11, 5)), base, check_exact=True)
    # The default dates stop at the first scheduled date after the last played game.
    assert got["as_of_date"].max() == dt.date(2023, 11, 7)
    full = nhl_team_ratings(2024, pbp=pbp, schedule=schedule)
    assert_frame_equal(
        got.filter(pl.col("as_of_date") == dt.date(2023, 11, 7)).drop("as_of_date"),
        full,
        check_exact=True,
    )


def test_empty_and_pandas_outputs(pbp: pl.DataFrame, schedule: pl.DataFrame) -> None:
    from sportsdataverse.nhl.nhl_team_ratings import _HISTORY_SCHEMA

    empty = nhl_team_ratings_history(2024, as_of_dates=[dt.date(2023, 10, 1)], pbp=pbp, schedule=schedule)
    assert empty.height == 0
    assert empty.schema == pl.Schema(_HISTORY_SCHEMA)
    pdf = nhl_team_ratings_history(
        2024,
        as_of_dates=[dt.date(2023, 10, 20)],
        pbp=pbp,
        schedule=schedule,
        return_as_pandas=True,
    )
    assert list(pdf.columns) == list(_HISTORY_SCHEMA)
    assert len(pdf) > 0
