"""Speed, absences and coaches for the box stat forecasts (``nba_stat_pace``), on real games.

Fixtures (README beside them): ``tests/fixtures/nba_stat_memory`` and ``nba_stat_role`` have 23 players' games of
2011-12 and 2012-13; ``tests/fixtures/nba_joint_impact_extras`` has the head coaches.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_stat_combine import combined_stat_line, fit_stat_combiner
from sportsdataverse.nba.nba_stat_memory import STAT_EXPOSURE, STAT_LINE_COLUMNS, stat_rate, stat_state
from sportsdataverse.nba.nba_stat_pace import NBA_PACE_DECAY, NBA_PACE_KALMAN, PaceInputs, league_on_day
from sportsdataverse.nba.nba_stat_role import RoleInputs

_FX = Path(__file__).resolve().parents[1] / "fixtures"
_MID = dt.date(2012, 12, 5)
_DAY = (_MID - dt.date(1970, 1, 1)).days


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(_FX / f"{name}.parquet")


@pytest.fixture(scope="module")
def games() -> pl.DataFrame:
    return _read("nba_stat_memory/games_2012_2013_slice")


@pytest.fixture(scope="module")
def bio() -> pl.DataFrame:
    now = _read("nba_stat_memory/bio_2013_slice").with_columns(season=pl.lit(2013))
    return pl.concat([now.with_columns(pl.col("age") - 1, season=pl.lit(2012)), now])


@pytest.fixture(scope="module")
def mix() -> pl.DataFrame:
    return _read("nba_stat_role/mix_2012_2013_slice")


@pytest.fixture(scope="module")
def coaches() -> pl.DataFrame:
    return _read("nba_joint_impact_extras/nba_head_coach_runs")


@pytest.fixture(scope="module")
def pace(games, bio, mix, coaches) -> PaceInputs:
    return PaceInputs(games, bio, mix, coaches, season=2013, first=2012)


def test_the_league_of_the_last_weeks_by_hand(games) -> None:
    got = league_on_day(games, days=20, pad_days=5)
    assert got.drop([f"{s}_x" for s in STAT_EXPOSURE]).equals(games.drop([f"{s}_x" for s in STAT_EXPOSURE]))
    for s in ("pf", "fg3_pct"):
        for i in range(0, games.height, 97):
            r = games.row(i, named=True)
            year = games.filter(pl.col("season") == r["season"])
            near = year.filter(
                (pl.col("game_date") <= r["game_date"]) & (pl.col("game_date") > r["game_date"] - dt.timedelta(days=20))
            )
            so_far = year.filter(pl.col("game_date") <= r["game_date"])
            pad = 5 * so_far[f"{s}_n"].sum() / so_far["game_date"].n_unique()
            made = (near[f"{s}_x"] + near[f"{s}_lg"] * near[f"{s}_n"]).sum()
            above = (made - r[f"{s}_lg"] * near[f"{s}_n"].sum()) / (near[f"{s}_n"].sum() + pad)
            assert got[f"{s}_x"][i] == pytest.approx(r[f"{s}_x"] - r[f"{s}_n"] * above, abs=1e-9)
    assert not got["pf_x"].equals(games["pf_x"])


def test_pace_adds_five_columns_and_changes_none(games, bio, mix, coaches, pace) -> None:
    plain = RoleInputs(games, bio, mix, season=2013, first=2012, decay=NBA_PACE_DECAY, kalman=NBA_PACE_KALMAN)
    seq = pace.seq
    rows = seq.last_before(_MID)
    a, b = plain.features(rows, _DAY, 2013), pace.features(rows, _DAY, 2013)
    days, coach = [], []
    for r in rows:
        own = games.filter((pl.col("player_id") == int(seq.pid[r])) & (pl.col("game_date") < _MID)).sort("game_date")
        days.append((_MID - own["game_date"][-1]).days)
        led = [_coach(coaches, g["team_id"], g["season"], g["game_date"]) for g in own.iter_rows(named=True)]
        now = _coach(coaches, own["team_id"][-1], 2013, _MID)
        coach.append((0 if now != led[-1] else led.count(now), now != led[-1]))
    assert 0 < sum(new for _, new in coach) < len(coach)
    for s in STAT_EXPOSURE:
        np.testing.assert_array_equal(b[s][:, :-5], a[s])
        fast, slow = (_rate(pace, s, rows, span) for span in (0.25, 3.0))
        own = a[s][:, 0]
        np.testing.assert_allclose(b[s][:, -5], fast - own, rtol=0, atol=1e-12)
        np.testing.assert_allclose(b[s][:, -4], (fast - own) - (own - slow), rtol=0, atol=1e-12)
        np.testing.assert_allclose(b[s][:, -3], np.log1p(days), rtol=1e-12)
        np.testing.assert_allclose(b[s][:, -2], np.log1p([n for n, _ in coach]), rtol=1e-12)
        assert b[s][:, -1].tolist() == [float(new) for _, new in coach]


def _rate(pace: PaceInputs, s: str, rows: np.ndarray, span: float) -> np.ndarray:
    m = dataclasses.replace(NBA_PACE_DECAY[s], half_life=NBA_PACE_DECAY[s].half_life * span)
    return stat_rate(pace.seq, stat_state(pace.seq, pace._x[s], pace._n[s], m), rows, _DAY, 2013, m)


def _coach(coaches: pl.DataFrame, team: int, season: int, day: dt.date) -> str:
    runs = coaches.filter((pl.col("team_id") == team) & (pl.col("season") == season)).sort("first_date")
    begun = runs.filter(pl.col("first_date").cast(pl.Utf8).str.slice(0, 10).str.to_date() <= day)
    return str((begun if begun.height else runs.head(1))["coach_id"][-1])


def test_pace_reads_nothing_from_the_day_on(games, bio, mix, coaches) -> None:
    before = games.filter(pl.col("game_date") < _MID)
    assert 0 < before.height < games.height

    def read(table: pl.DataFrame) -> dict[str, np.ndarray]:
        inputs = PaceInputs(table, bio, mix, coaches, season=2013, first=2012)
        return inputs.features(inputs.seq.last_before(_MID), _DAY, 2013)

    plain, past = read(games), read(before)
    league, league_past = read(league_on_day(games)), read(league_on_day(before))
    for s in STAT_EXPOSURE:
        np.testing.assert_allclose(plain[s], past[s], rtol=0, atol=1e-9, err_msg=s)
        np.testing.assert_allclose(league[s], league_past[s], rtol=0, atol=1e-9, err_msg=s)
    assert not np.array_equal(plain["pf"], league["pf"])


def test_a_combiner_with_pace(pace) -> None:
    combiner = fit_stat_combiner(pace, 2013, first=2012, min_seasons=1)
    line = combined_stat_line(pace, combiner, _MID, 2013)
    assert set(STAT_LINE_COLUMNS) < set(line.columns) and line["player_id"].is_unique().all()
    assert line.select(pl.col(pl.Float64).is_finite().all()).row(0) == (True,) * line.select(pl.col(pl.Float64)).width
    with pytest.raises(ValueError, match="too late for 2012"):
        fit_stat_combiner(pace, 2012, first=2012, min_seasons=1)
