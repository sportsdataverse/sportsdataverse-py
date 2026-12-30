"""``pwhl_upcoming_predictions`` on real schedules, ratings and the published predictions table.

The fixtures are described in ``tests/fixtures/pwhl_prediction/README.md`` (the ``upcoming_*`` files).
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.pwhl import pwhl_loaders, pwhl_market, pwhl_upcoming_predictions
from tests.conftest import skip_if_no_live

_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "pwhl_prediction"
_TODAY = dt.date(2026, 12, 29)
_METRICS = [c for c, t in pwhl_market._UPCOMING_SCHEMA.items() if t == pl.Float64]


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(_FIXTURES / f"upcoming_{name}.parquet")


def _schedule(season: int) -> pl.DataFrame:
    return _read("schedules").filter(pl.col("season") == season)


@pytest.fixture(autouse=True)
def rating_calls(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Any, dt.date]]:
    """Serve the published team names and the ratings captured for each cutoff, and record what was asked for."""
    # ``sportsdataverse.pwhl.pwhl_team_ratings`` the attribute is the function, so reach the module by name.
    import importlib

    calls: list[tuple[Any, dt.date]] = []

    def ratings(seasons: Any, *, as_of_date: dt.date) -> pl.DataFrame:
        calls.append((seasons, as_of_date))
        return _read("ratings").filter(pl.col("as_of_date") == as_of_date).drop("as_of_date")

    def names(seasons: list[int]) -> pl.DataFrame:
        return _read("team_names").filter(pl.col("season").is_in(seasons))

    monkeypatch.setattr(importlib.import_module("sportsdataverse.pwhl.pwhl_team_ratings"), "pwhl_team_ratings", ratings)
    monkeypatch.setattr(pwhl_loaders, "load_pwhl_schedules", names)
    return calls


def test_a_past_date_equals_the_published_table(rating_calls: list[tuple[Any, dt.date]]) -> None:
    day = dt.date(2026, 1, 28)
    out = pwhl_upcoming_predictions(2026, as_of_date=day, schedule=_schedule(2026), include_played=True)
    got = out.filter(pl.col("game_date") == day)
    want = _read("published").filter(pl.col("game_date") == day)
    assert got.height == want.height == 4
    assert got.schema == want.schema
    exact = [c for c in want.columns if c not in _METRICS]
    assert got.select(exact).equals(want.select(exact))
    assert got["market_edge"].null_count() == want["market_edge"].null_count() == 4
    for c in _METRICS:
        if c != "market_edge":
            assert got[c].to_list() == pytest.approx(want[c].to_list(), abs=1e-12), c
    # The published table rates a season on that season's games alone, up to the day before.
    assert rating_calls == [(2026, day)]


def test_only_games_still_to_be_played() -> None:
    schedule = _schedule(2027)
    out = pwhl_upcoming_predictions(2027, as_of_date=_TODAY, schedule=schedule)
    assert out.height == 143
    status = dict(schedule.select("game_id", "game_status").iter_rows())
    left = {status[i] for i in out["game_id"].to_list()}
    assert "TBD" in left
    assert all(s == "TBD" or " am " in s or " pm " in s for s in left)
    assert out["game_date"].min() == dt.date(2026, 12, 30)
    # No game is in both this table and the published one.
    assert not set(out["game_id"].to_list()) & set(_read("published")["game_id"].to_list())
    assert out.schema == pl.Schema(pwhl_market._UPCOMING_SCHEMA)
    assert out["game_id"].is_unique().all()
    assert out.select(c for c in _METRICS if c != "market_edge").null_count().sum_horizontal().item() == 0
    assert out["market_edge"].null_count() == out.height


def test_live_names_are_written_as_published() -> None:
    schedule = _schedule(2027)
    assert "Boston Fleet" in schedule["home_team"].to_list()
    out = pwhl_upcoming_predictions(2027, as_of_date=_TODAY, schedule=schedule)
    rated = _read("ratings").filter(pl.col("as_of_date") == _TODAY)["team"].to_list()
    assert set(out["home_team"].to_list()) == set(rated)


def test_postponed_and_suspended_games_are_left_out() -> None:
    # No PWHL game has been called off yet. These are real rows from two other leagues on the same feed.
    games = _read("called_off")
    assert set(games["game_status"].to_list()) == {"Postponed", "Suspended"}
    first = dt.date(2025, 9, 1)
    assert pwhl_market._games_to_forecast(games, first, False).is_empty()
    assert pwhl_market._games_to_forecast(games, first, True).is_empty()


@pytest.mark.parametrize(
    ("status", "upcoming"),
    [
        ("7:00 pm EST", True),
        ("1:00 PM MDT", True),
        ("TBD", True),
        ("", True),
        (None, True),
        ("00:00 2nd", False),
        ("12:41 1st", False),
        ("Final", False),
        ("Final OT", False),
        ("Final SO", False),
        ("Home Forfeit", False),
        ("Cancelled", False),
    ],
)
def test_status_labels(status: str | None, upcoming: bool) -> None:
    """The feed's own labels, set on one real row. "Cancelled" and a missing status have not been seen yet."""
    game = _schedule(2027).tail(1).with_columns(game_status=pl.lit(status, pl.String))
    assert pwhl_market._games_to_forecast(game, _TODAY, False).height == int(upcoming)


def test_a_neutral_site_column_drops_the_home_edge() -> None:
    schedule = _schedule(2027)
    home = pwhl_upcoming_predictions(2027, as_of_date=_TODAY, schedule=schedule)
    pick = home["game_id"][0]
    neutral = pwhl_upcoming_predictions(
        2027,
        as_of_date=_TODAY,
        schedule=schedule.with_columns(neutral_site=pl.when(pl.col("game_id") == pick).then(True)),
    )
    assert neutral["neutral_site"].to_list() == [i == pick for i in neutral["game_id"].to_list()]
    assert home["exp_margin"][0] - neutral["exp_margin"][0] == pytest.approx(0.15)
    assert home[1:].equals(neutral[1:])


def test_nothing_upcoming_is_an_empty_table(rating_calls: list[tuple[Any, dt.date]]) -> None:
    out = pwhl_upcoming_predictions(2026, as_of_date=_TODAY, schedule=_schedule(2026))
    assert out.is_empty()
    assert out.schema == pl.Schema(pwhl_market._UPCOMING_SCHEMA)
    assert pwhl_upcoming_predictions(2026, as_of_date=_TODAY, schedule=_schedule(2026).clear()).schema == out.schema
    assert rating_calls == []


def test_before_opening_day_the_games_are_listed_without_a_forecast() -> None:
    # No 2025-26 game had been played on opening day, so no team had a rating.
    opening = dt.date(2025, 11, 21)
    out = pwhl_upcoming_predictions(2026, as_of_date=opening, schedule=_schedule(2026), include_played=True)
    assert out.height == 133
    assert out["home_team"].null_count() == 0
    assert out["home_win_prob"].null_count() == out.height


def test_an_unrated_team_has_no_forecast_and_the_rest_do() -> None:
    day = dt.date(2025, 11, 22)  # four of the eight teams had played
    out = pwhl_upcoming_predictions(2026, as_of_date=day, schedule=_schedule(2026), include_played=True)
    rated = _read("ratings").filter(pl.col("as_of_date") == day)["team"].to_list()
    both = pl.col("home_team").is_in(rated) & pl.col("away_team").is_in(rated)
    assert 0 < out.filter(both).height < out.height
    assert out.filter(both)["home_win_prob"].null_count() == 0
    assert out.filter(~both)["home_win_prob"].null_count() == out.filter(~both).height


def test_dates_without_a_year_are_refused() -> None:
    published = pl.read_parquet(_FIXTURES / "montreal_2024_schedule.parquet")
    with pytest.raises(ValueError, match="full date"):
        pwhl_upcoming_predictions(2024, as_of_date=dt.date(2024, 1, 1), schedule=published)


def test_pandas_keeps_whole_number_ids() -> None:
    out = pwhl_upcoming_predictions(2027, as_of_date=_TODAY, schedule=_schedule(2027), return_as_pandas=True)
    assert str(out["game_id"].dtype) == "Int64"
    assert len(out) == 143


def test_the_season_schedule_leaves_the_preseason_out(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.pwhl import pwhl_api

    stages = pl.DataFrame(
        {
            "season_id": [7, 8, 9, 11],
            "season_yr": [2026, 2026, 2026, 2027],
            "game_type_label": ["preseason", "regular", "playoffs", "regular"],
        }
    )
    asked: list[int] = []

    def schedule(*, season_id: int) -> pl.DataFrame:
        asked.append(season_id)
        return _schedule(2026).head(1 if season_id == 8 else 0)

    monkeypatch.setattr(pwhl_api, "pwhl_season_id", lambda: stages)
    monkeypatch.setattr(pwhl_api, "pwhl_schedule", schedule)
    assert pwhl_market._season_schedule(2026).height == 1
    assert asked == [8, 9]
    with pytest.raises(ValueError, match="no PWHL season 2030"):
        pwhl_market._season_schedule(2030)


@skip_if_no_live
def test_live_replay_equals_the_published_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """Rebuild one published date from the release files and the live schedule, ratings included."""
    monkeypatch.undo()
    day = dt.date(2025, 2, 19)
    out = pwhl_upcoming_predictions(2025, as_of_date=day, include_played=True).filter(pl.col("game_date") == day)
    url = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_game_predictions/"
    from sportsdataverse._codegen_runtime import _fetch_release_parquet

    want = _fetch_release_parquet(url + "pwhl_game_predictions_2025.parquet").filter(pl.col("game_date") == day)
    assert out["game_id"].to_list() == want["game_id"].to_list()
    assert out["home_win_prob"].to_list() == pytest.approx(want["home_win_prob"].to_list(), abs=1e-9)
