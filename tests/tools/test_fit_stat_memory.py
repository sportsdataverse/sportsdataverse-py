"""The per-stat memory fits, held to what ``tools/fit_stat_memory.py`` wrote (NBA 2026-12-22, WNBA 2026-12-25).

``tests/fixtures/{nba,wnba}_stat_memory/fit.json`` is the tool's output on 2007-2013 (README there). Floors sit
under the observed values and are never lowered to pass: if a refit falls below one, debug it.
"""

from __future__ import annotations

import datetime as dt
import importlib.util
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_stat_memory import NBA_STAT_MEMORY, STAT_EXPOSURE, StatMemory
from sportsdataverse.wnba.wnba_current_impact import WNBA_STAT_MEMORY

_ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("fit_stat_memory", _ROOT / "tools" / "fit_stat_memory.py")
fit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fit)  # type: ignore[union-attr]
_FX = _ROOT / "tests" / "fixtures" / "nba_stat_memory"
_MEMORY = {"nba": NBA_STAT_MEMORY, "wnba": WNBA_STAT_MEMORY}
_EPOCH = dt.date(1970, 1, 1)


def _body(league: str) -> dict:
    return json.loads((_FX.parent / f"{league}_stat_memory" / "fit.json").read_text())


@pytest.mark.parametrize("league", _MEMORY)
def test_no_holdout_season_is_read(league) -> None:
    """Chosen on 2007-2010, checked on 2011-2013; the rating's 2014-2026 holdout is never loaded."""
    body = _body(league)
    assert body.get("league", "nba") == league
    assert (body["fit_seasons"], body["tune"], body["check"]) == ([2007, 2013], [2007, 2010], [2011, 2013])
    assert not set(fit.TUNE) & set(fit.CHECK) and set(fit.TUNE) | set(fit.CHECK) == set(fit.FIT)
    assert fit.WARMUP < fit.FIT[0] and fit.FIT[-1] < 2014


@pytest.mark.parametrize("league", _MEMORY)
def test_constants_are_the_fit(league) -> None:
    """Each league's constants are its fit.json's 2007-2013 setting of each stat's chosen form, to 4 significant figures."""
    stats = _body(league)["stats"]
    assert list(_MEMORY[league]) == list(STAT_EXPOSURE) == list(stats)
    for s, m in _MEMORY[league].items():
        got = stats[s]["memories"][stats[s]["form"]]
        assert m.form == stats[s]["form"]
        for k in ("pad", "season", "team", "half_life" if m.form == "decay" else "drift"):
            assert getattr(m, k) == pytest.approx(got[k], rel=6e-4), (s, k)


@pytest.mark.parametrize("league", _MEMORY)
def test_every_stat_beats_the_window_on_unseen_seasons(league) -> None:
    """The form with the lower 2011-2013 error is the one used, and it wins in each of those seasons."""
    for s, r in _body(league)["stats"].items():
        cut = {f: c["cut_vs_window"] for f, c in r["check"].items()}
        assert r["form"] == max(cut, key=cut.get)
        assert r["check"][r["form"]]["seasons_better"] == 3, s
        assert cut[r["form"]] > 0.02, s  # observed 0.0222 (NBA fg3_pct) to 0.2389 (NBA mpg); WNBA 0.0260, 0.2330


def test_pairs_look_forward_only() -> None:
    """The forecast target of a (player, date) pair is his next 28 days, recounted by hand on real games."""
    g = pl.read_parquet(_FX / "games_2012_2013_slice.parquet")
    pairs = fit.Pairs(g, range(2013, 2014))
    fx, fn, wx, wn = pairs.target(g["pts_x"].to_numpy(), g["pts_n"].to_numpy())
    for i in np.linspace(0, pairs.rows.size - 1, 40).astype(int):
        day = _EPOCH + dt.timedelta(days=int(pairs.day[i]))
        mine = g.filter(pl.col("player_id") == int(pairs.seq.pid[pairs.rows[i]]))
        nxt = mine.filter(pl.col("game_date").is_between(day, day + dt.timedelta(days=28), closed="left"))
        past = mine.filter(pl.col("game_date").is_between(day - dt.timedelta(days=365), day, closed="left"))
        assert (fx[i], fn[i]) == pytest.approx((nxt["pts_x"].sum(), nxt["pts_n"].sum()), abs=1e-8)
        assert (wx[i], wn[i]) == pytest.approx((past["pts_x"].sum(), past["pts_n"].sum()), abs=1e-8)


def test_the_optimizer_vector_maps_to_valid_settings() -> None:
    z = np.array([4.0, 5.0, -2.0, 3.0])
    d, k = fit._memory("decay", z), fit._memory("kalman", z)
    assert isinstance(d, StatMemory) and 0 < d.season < 1 and 0 < d.team < 1 and d.half_life == pytest.approx(np.exp(5))
    assert min(k.pad, k.drift, k.season, k.team) > 0
