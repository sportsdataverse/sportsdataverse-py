"""Per-stat memory (``nba_stat_memory``): the league-relative games, both filters, the as-of boundary.

Real inputs only (README in ``tests/fixtures/nba_stat_memory``): the first 100 games of 2012-13 for the steps
that read box lines and possessions, and 23 players' games of 2011-12 and 2012-13 for the season and
team-change terms.
"""

from __future__ import annotations

import datetime as dt
import math
from dataclasses import replace
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_box_prior import _RATES, BOX_PRIOR_FEATURES, box_prior_features, train_box_prior
from sportsdataverse.nba.nba_current_impact import current_impact_prior
from sportsdataverse.nba.nba_stat_memory import (
    NBA_STAT_MEMORY,
    STAT_EXPOSURE,
    STAT_LINE_COLUMNS,
    GameSequence,
    StatMemory,
    player_stat_games,
    stat_line,
    stat_rate,
    stat_state,
)

_FX = Path(__file__).resolve().parents[1] / "fixtures"
_OWN, _D38 = _FX / "nba_stat_memory", _FX / "bb_box_prior_v2"
_END = dt.date(2012, 12, 31)  # after the last game of the 100-game slice
_MID = dt.date(2012, 12, 5)  # inside 2012-13: players carry last season's games and some changed team


@pytest.fixture(scope="module")
def raw13() -> dict[str, pl.DataFrame]:
    names = {"p": "player_logs", "t": "team_logs", "poss": "possessions", "bio": "bio"}
    return {k: pl.read_parquet(_OWN / f"{n}_2013_slice.parquet") for k, n in names.items()}


@pytest.fixture(scope="module")
def games13(raw13) -> pl.DataFrame:
    return player_stat_games(raw13["p"], raw13["poss"])


@pytest.fixture(scope="module")
def two() -> pl.DataFrame:
    return pl.read_parquet(_OWN / "games_2012_2013_slice.parquet")


def test_games_add_back_to_the_box_line(raw13, games13) -> None:
    """x + league rate * exposure is the logged total, and a day's league rate is that of the games through it."""
    lp = raw13["p"].rename({"fg3_m": "fg3m", "fg3_a": "fg3a"}, strict=False)
    j = games13.join(lp.with_columns(gp=pl.lit(1.0)), on=["game_id", "player_id"], how="inner", validate="1:1")
    assert j.height == games13.height > 2000
    for s, (x, _) in STAT_EXPOSURE.items():
        back = j[f"{s}_x"] + j[f"{s}_lg"] * j[f"{s}_n"]
        assert (back - j[x].cast(pl.Float64)).abs().max() < 1e-9, s
    day = games13["game_date"].unique().sort()[6]
    thru = j.filter(pl.col("game_date") <= day)
    on = thru.filter(pl.col("game_date") == day)
    assert on["pts_lg"].n_unique() == 1
    assert on["pts_lg"][0] == pytest.approx(thru["pts"].sum() / thru["pts_n"].sum(), rel=1e-12)
    assert on["fg3_pct_lg"][0] == pytest.approx(thru["fg3m"].sum() / thru["fg3a"].sum(), rel=1e-12)


def test_exposure_is_on_court_possessions(raw13, games13) -> None:
    """A player-game's exposure is the possessions with him on that side: offense for shots, defense for steals."""
    r = games13.row(500, named=True)
    g = raw13["poss"].filter(pl.col("game_id") == r["game_id"])
    on = {
        side: sum(int((g[f"{side}_player_{i}"] == r["player_id"]).sum()) for i in range(1, 6))
        for side in ("off", "def")
    }
    assert on["off"] != on["def"] and min(on.values()) > 0
    defense = {"dreb", "stl", "blk", "pf"}
    for s in set(STAT_EXPOSURE) - {"fg3_pct", "mpg"}:
        assert r[f"{s}_n"] == on["def" if s in defense else "off"], s


def test_threes_made_come_from_attempts_and_percentage(two) -> None:
    """fg3m_rel is the filtered attempt rate times the filtered percentage, less the league's."""
    seq = GameSequence(two)
    rows, day = seq.last_before(_MID), (_MID - dt.date(1970, 1, 1)).days
    rate = {}
    for s in ("fg3a", "fg3_pct"):
        m = NBA_STAT_MEMORY[s]
        rate[s] = stat_rate(seq, stat_state(seq, two[f"{s}_x"].to_numpy(), two[f"{s}_n"].to_numpy(), m), rows, day, 2013, m)  # fmt: skip
    last = two.filter(pl.col("game_date") < _MID).sort("game_date").row(-1, named=True)
    want = (last["fg3a_lg"] + rate["fg3a"]) * (last["fg3_pct_lg"] + rate["fg3_pct"]) - last["fg3a_lg"] * last[
        "fg3_pct_lg"
    ]
    got = stat_line(two, NBA_STAT_MEMORY, _MID, 2013)["fg3m_rel"].to_numpy()
    assert got == pytest.approx(100.0 * want, abs=1e-9) and np.ptp(rate["fg3_pct"]) > 0.02


def _by_hand(g: pl.DataFrame, stat: str, m: StatMemory, day: dt.date, season: int) -> float | None:
    """One player's rate, game by game: predict, then update. The textbook form, not the module's."""
    mean, var, last = 0.0, 1.0 / m.pad, None
    num = den = 0.0
    for r in g.filter(pl.col("game_date") < day).iter_rows(named=True):
        gap = min((r["game_date"] - last["game_date"]).days, m.cap) if last else 0
        new_s = last is not None and r["season"] != last["season"]
        new_t = last is not None and r["team_id"] != last["team_id"]
        x, n = r[f"{stat}_x"], r[f"{stat}_n"]
        if m.form == "kalman":
            var += m.drift * gap + m.season * new_s + m.team * new_t
            if n > 0:  # an observation x / n with noise variance 1 / n
                gain = var / (var + 1.0 / n)
                mean, var = mean + gain * (x / n - mean), (1.0 - gain) * var
        else:
            keep = 0.5 ** (gap / m.half_life) * (m.season if new_s else 1.0) * (m.team if new_t else 1.0)
            num, den = num * keep + x, den * keep + n
        last = r
    if last is None:
        return None
    if m.form == "kalman":
        return mean
    keep = 0.5 ** (min((day - last["game_date"]).days, m.cap) / m.half_life) * (
        m.season if season > last["season"] else 1.0
    )
    return num * keep / (den * keep + m.pad)


@pytest.mark.parametrize(
    ("stat", "memory"),
    [
        *NBA_STAT_MEMORY.items(),
        # shocks large enough that leaving one out shows, in both forms
        ("fga", StatMemory("decay", 50.0, half_life=90.0, season=0.6, team=0.4)),
        ("fga", StatMemory("kalman", 120.0, drift=1e-5, season=0.004, team=0.003)),
        ("fga", StatMemory("decay", 50.0, half_life=20.0, season=0.9, team=0.9, cap=3.0)),
        ("fga", StatMemory("kalman", 120.0, drift=1e-3, cap=3.0)),
    ],
)
def test_filter_matches_a_game_by_game_loop(two, stat, memory) -> None:
    """The vectorized state equals the scalar recursion, midseason and before a season's first game."""
    seq = GameSequence(two)
    state = stat_state(seq, two[f"{stat}_x"].to_numpy(), two[f"{stat}_n"].to_numpy(), memory)
    opening = two.filter(pl.col("season") == 2013)["game_date"].min()
    for day in (_MID, opening):
        rows = seq.last_before(day)
        assert rows.size >= 15
        got = stat_rate(seq, state, rows, (day - dt.date(1970, 1, 1)).days, 2013, memory)
        assert got.dtype == np.float64 and got.shape == rows.shape
        scalar = stat_rate(seq, state, int(rows[0]), (day - dt.date(1970, 1, 1)).days, 2013, memory)
        assert isinstance(scalar, np.float64)
        assert scalar == pytest.approx(got[0], abs=1e-12)
        for r, v in zip(rows, got, strict=True):
            hand = _by_hand(two.filter(pl.col("player_id") == int(seq.pid[r])), stat, memory, day, 2013)
            assert v == pytest.approx(hand, abs=1e-10)


@pytest.mark.parametrize("m", [StatMemory("decay", 50.0, half_life=20.0), StatMemory("kalman", 120.0, drift=1e-3)])
def test_a_limit_on_absences_changes_rates(two, m) -> None:
    seq, x, n = GameSequence(two), two["fga_x"].to_numpy(), two["fga_n"].to_numpy()
    rows, day = seq.last_before(_MID), (_MID - dt.date(1970, 1, 1)).days
    rate = {
        cap: stat_rate(seq, stat_state(seq, x, n, c), rows, day, 2013, c)
        for cap in (3.0, 1e6, float("inf"))
        for c in [replace(m, cap=cap)]
    }
    np.testing.assert_array_equal(rate[1e6], rate[float("inf")])
    assert np.abs(rate[3.0] - rate[1e6]).max() > 1e-3


def test_the_slice_holds_season_and_team_changes(two) -> None:
    seq = GameSequence(two)
    before = two["game_date"].to_numpy() < np.datetime64(_MID)
    assert (seq.new_season & before).sum() >= 10 and (seq.new_team & before).sum() >= 5


def test_line_reads_only_games_before_the_date(raw13) -> None:
    """Dropping, or changing, every game on or after the date leaves the line as it was; an earlier one moves it."""
    d = dt.date(2012, 11, 7)
    on = pl.col("game_date").str.to_date() >= d

    def line(logs: pl.DataFrame) -> pl.DataFrame:
        return stat_line(player_stat_games(logs, raw13["poss"]), NBA_STAT_MEMORY, d, 2013).sort("player_id")

    base = line(raw13["p"])
    assert base.columns == ["player_id", *STAT_LINE_COLUMNS] and base.height > 200

    def bump(when: pl.Expr) -> pl.DataFrame:
        return raw13["p"].with_columns(pts=pl.when(when).then(pl.col("pts") + 40).otherwise(pl.col("pts")))

    for other in (line(raw13["p"].filter(~on)), line(bump(on))):
        assert other["player_id"].equals(base["player_id"])
        assert max((other[c] - base[c]).abs().max() for c in STAT_LINE_COLUMNS) < 1e-9
    assert (line(bump(pl.col("game_date").str.to_date() == dt.date(2012, 11, 5)))["pts_rel"] - base["pts_rel"]).abs().max() > 0.1  # fmt: skip


def test_line_units_match_the_window_features(raw13, games13) -> None:
    """With nothing forgotten and the window's padding, the line is the window line on another league average.

    The window centers on the whole span's possession-weighted player mean and the line on each game's league
    rate, so they differ by a small amount, but sit on one scale (per 100, minutes) and one sign.
    """
    poss = raw13["poss"]
    window = box_prior_features(raw13["p"], raw13["t"], poss, raw13["bio"], pad_poss=1000.0)
    keep = {s: StatMemory("decay", 1000.0, half_life=1e9) for s in STAT_EXPOSURE}
    line = stat_line(games13, keep, _END, 2013)
    j = window.join(line, on="player_id", suffix="_line", validate="1:1")
    assert j.height == window.height
    for c in STAT_LINE_COLUMNS:
        if c in ("fg3m_rel", "mpg_rel"):  # filtered through attempts and percentage; padded in games
            continue
        a, b = j[c].to_numpy(), j[f"{c}_line"].to_numpy()
        assert np.corrcoef(a, b)[0, 1] > 0.99, c  # observed 0.9966 (pf) to 0.9995 (blk) on 2026-12-22
        assert 0.97 < np.polyfit(a, b, 1)[0] < 1.08, c  # observed 1.017 (pts) to 1.044 (pf)


def test_features_take_the_line_and_keep_the_rest(raw13, games13) -> None:
    """line= replaces every rate, the pads and the lineup context built on them; bio and possessions stay."""
    args = (raw13["p"], raw13["t"], raw13["poss"], raw13["bio"])
    assert set(STAT_LINE_COLUMNS) == {*[f"{s}_rel" for s in _RATES], "mpg_rel"}
    base = box_prior_features(*args).sort("player_id")
    line = stat_line(games13, NBA_STAT_MEMORY, _END, 2013)
    f = box_prior_features(*args, line=line).sort("player_id")
    assert f.columns == base.columns and f["player_id"].equals(base["player_id"])
    j = f.join(line, on="player_id", suffix="_line", how="inner", validate="1:1")
    assert j.height == f.height
    assert all((j[c] - j[f"{c}_line"]).abs().max() < 1e-12 for c in STAT_LINE_COLUMNS)
    moved = {c for c in BOX_PRIOR_FEATURES if (f[c] - base[c]).abs().max() > 1e-6}
    assert moved == {*STAT_LINE_COLUMNS, *[c for c in BOX_PRIOR_FEATURES if c.startswith(("tm_", "opp_"))]}
    # a player the line does not hold is league average, not dropped
    gone = int(f["player_id"][0])
    g = box_prior_features(*args, line=line.filter(pl.col("player_id") != gone)).filter(pl.col("player_id") == gone)
    assert g.height == 1 and g.select(STAT_LINE_COLUMNS).row(0) == (0.0,) * len(STAT_LINE_COLUMNS)


def test_teammate_context_is_built_from_the_line(raw13, games13) -> None:
    """A teammate's filtered points reach a player's lineup context: raise one player's, and only others' move."""
    args = (raw13["p"], raw13["t"], raw13["poss"], raw13["bio"])
    line = stat_line(games13, NBA_STAT_MEMORY, _END, 2013)
    star = int(games13.group_by("player_id").agg(pl.col("pts_n").sum()).sort("pts_n")["player_id"][-1])
    up = line.with_columns(pts_rel=pl.col("pts_rel") + 10.0 * (pl.col("player_id") == star))
    a, b = (box_prior_features(*args, line=x).sort("player_id") for x in (line, up))
    for c in ("tm_pts", "opp_pts"):
        d = b[c] - a[c]
        assert d.filter(a["player_id"] == star).abs().max() < 1e-9 and d.max() > 0.5, c


def test_current_impact_prior_passes_the_line_through(raw13, games13) -> None:
    """current_impact_prior(line=) is apply_box_prior on the line's features, over the window's players."""
    # the rule only has to be the same on both sides
    model = train_box_prior(pl.read_parquet(_D38 / "nba_panel_2022_2023.parquet"), season=2024)
    d = dt.date(2012, 11, 10)
    args = (raw13["p"], raw13["t"], raw13["poss"], raw13["bio"], model, d)
    base = current_impact_prior(*args).sort("player_id")
    line = stat_line(games13, NBA_STAT_MEMORY, d, 2013)
    got = current_impact_prior(*args, line=line).sort("player_id")
    assert got["player_id"].equals(base["player_id"])
    assert (got["o_prior"] - base["o_prior"]).abs().max() > 0.05
    assert current_impact_prior(*args, line=None).sort("player_id")["o_prior"].to_list() == pytest.approx(
        base["o_prior"].to_list(), abs=1e-9
    )


def test_bad_inputs_raise(raw13, two) -> None:
    with pytest.raises(ValueError, match="no memory for \\['blk'\\]"):
        stat_line(two, {k: v for k, v in NBA_STAT_MEMORY.items() if k != "blk"}, _MID, 2013)
    with pytest.raises(ValueError, match="must be sorted"):
        GameSequence(two.reverse())
    with pytest.raises(ValueError, match="no player-game"):
        player_stat_games(raw13["p"].with_columns(pl.lit("x").alias("game_id")), raw13["poss"])


def test_before_the_first_game_there_is_no_line(two) -> None:
    out = stat_line(two, NBA_STAT_MEMORY, two["game_date"].min(), 2012)
    assert out.height == 0 and out.columns == ["player_id", *STAT_LINE_COLUMNS]
    assert out.schema["player_id"] == pl.Int64 and all(out.schema[c] == pl.Float64 for c in STAT_LINE_COLUMNS)


def test_pandas_returns(two) -> None:
    line = stat_line(two, NBA_STAT_MEMORY, _MID, 2013, return_as_pandas=True)
    assert list(line.columns) == ["player_id", *STAT_LINE_COLUMNS]
    assert not any(math.isnan(v) for v in line["pts_rel"])
