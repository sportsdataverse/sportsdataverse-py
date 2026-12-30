"""WNBA current impact (NM-0407): the WNBA wrappers run the shared filter at the WNBA's fitted constants.

Fixtures, all real (README in ``tests/fixtures/wnba_current_impact``): the WNBA regular-season possessions of
2015 before June 19 and the 365-day window priors ``tools/fit_current_impact.py inputs --league wnba`` built at
June 5 (opening night), 12 and 19. The prior-padding test reads the NBA BB-D38 slice relabeled as league
``10`` (game ids ``00...`` -> ``10...``): it checks only that the wrapper passes the WNBA padding through, which
the league of the box lines does not change.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_box_prior import BOX_PRIOR_PAD_POSS, train_box_prior
from sportsdataverse.nba.nba_current_impact import (
    CURRENT_IMPACT_SCHEMA,
    CurrentImpactParams,
    current_impact_prior,
    nba_current_impact,
    run_current_impact,
)
from sportsdataverse.wnba.wnba_current_impact import (
    WNBA_BOX_PRIOR_PAD_POSS,
    WNBA_CURRENT_IMPACT_PARAMS,
    wnba_current_impact,
    wnba_current_impact_prior,
)

_FX = Path(__file__).resolve().parents[1] / "fixtures"
_CI, _D38 = _FX / "wnba_current_impact", _FX / "bb_box_prior_v2"
_ASOF = dt.date(2015, 6, 19)


@pytest.fixture(scope="module")
def poss() -> pl.DataFrame:
    return pl.read_parquet(_CI / "wnba_poss_2015_slice.parquet")


@pytest.fixture(scope="module")
def priors() -> pl.DataFrame:
    return pl.read_parquet(_CI / "wnba_window_priors_2015_slice.parquet")


def _relabel(df: pl.DataFrame, league: str) -> pl.DataFrame:
    """``game_id`` as a 10-digit string with its league prefix set to ``league``."""
    g = pl.col("game_id").cast(pl.Utf8).str.zfill(10)
    return df.with_columns((pl.lit(league) + g.str.slice(2)).alias("game_id"))


def _diff(a: pl.DataFrame, b: pl.DataFrame) -> float:
    j = a.join(b, on=["player_id", "as_of"], how="inner", suffix="_b")
    assert j.height == a.height == b.height
    return float((j["current_impact"] - j["current_impact_b"]).abs().max())


def test_the_defaults_are_the_wnba_fit(poss, priors) -> None:
    """``wnba_current_impact`` is the shared filter at the WNBA constants, and those move the output."""
    got = wnba_current_impact(poss, priors, _ASOF)
    assert got.schema == pl.Schema(CURRENT_IMPACT_SCHEMA)
    assert got.height > 100 and got["as_of"].unique().to_list() == [_ASOF]
    assert (got["last_game_date"] < _ASOF).all()
    assert got.equals(nba_current_impact(poss, priors, _ASOF, params=WNBA_CURRENT_IMPACT_PARAMS))
    nba = nba_current_impact(poss, priors, _ASOF, params=CurrentImpactParams())
    assert _diff(got, nba) > 0.05  # the NBA constants give another answer


def test_the_nba_entry_points_refuse_wnba_games_at_nba_defaults(poss, priors) -> None:
    """Called on WNBA possessions without WNBA settings, the NBA functions raise instead of using NBA ones."""
    with pytest.raises(ValueError, match="league 10 possessions: pass params"):
        nba_current_impact(poss, priors, _ASOF)
    with pytest.raises(ValueError, match="league 10 possessions: pass params"):
        run_current_impact(poss, priors, [_ASOF])
    with pytest.raises(ValueError, match="league 10 possessions: pass params"):  # every game on or after as_of
        nba_current_impact(poss, priors, poss["game_date"].cast(pl.Utf8).str.slice(0, 10).min())
    with pytest.raises(ValueError, match="league 10 possessions: pass pad_poss"):
        current_impact_prior(poss.head(0), poss.head(0), poss, poss.head(0), None, _ASOF)  # type: ignore[arg-type]


def test_the_wnba_wrappers_refuse_other_leagues(poss, priors) -> None:
    """The WNBA constants are not applied to NBA (or G League) games."""
    nba = _relabel(poss, "00")
    with pytest.raises(ValueError, match="league 00 possessions"):
        wnba_current_impact(nba, priors, _ASOF)
    with pytest.raises(ValueError, match="league 00 possessions"):
        wnba_current_impact_prior(nba.head(0), nba.head(0), nba, nba.head(0), None, _ASOF)  # type: ignore[arg-type]
    empty = wnba_current_impact(poss.head(0), priors, _ASOF)  # empty input is not a league: a typed empty frame
    assert empty.height == 0 and empty.schema == pl.Schema(CURRENT_IMPACT_SCHEMA)


def test_the_first_season_uses_the_wnba_noise_fallback(poss, priors) -> None:
    """The slice is the run's first season, so its points variance is the fallback: changing it moves the rating."""
    other = dataclasses.replace(WNBA_CURRENT_IMPACT_PARAMS, noise_var_fallback=1.3)
    assert WNBA_CURRENT_IMPACT_PARAMS.noise_var_fallback != other.noise_var_fallback
    assert (
        _diff(wnba_current_impact(poss, priors, _ASOF), wnba_current_impact(poss, priors, _ASOF, params=other)) > 1e-3
    )


def test_the_window_prior_pads_at_the_wnba_possessions() -> None:
    """``wnba_current_impact_prior`` is ``current_impact_prior`` at the WNBA padding, which changes the prior."""
    lp = _relabel(pl.read_parquet(_D38 / "nba_player_logs_2024_slice.parquet"), "10")
    lt = _relabel(pl.read_parquet(_D38 / "nba_team_logs_2024_slice.parquet"), "10")
    pos = _relabel(pl.read_parquet(_D38 / "nba_possessions_2024_slice.parquet"), "10")
    bio = pl.read_parquet(_D38 / "nba_bio_2023_2024.parquet").filter(pl.col("season") == 2024)
    model = train_box_prior(pl.read_parquet(_D38 / "nba_panel_2022_2023.parquet"), season=2024)
    dates = lp["game_date"].unique().sort()
    d = dt.date.fromisoformat(dates[len(dates) // 2])
    got = wnba_current_impact_prior(lp, lt, pos, bio, model, d).sort("player_id")
    want = current_impact_prior(lp, lt, pos, bio, model, d, pad_poss=WNBA_BOX_PRIOR_PAD_POSS).sort("player_id")
    nba = current_impact_prior(lp, lt, pos, bio, model, d, pad_poss=BOX_PRIOR_PAD_POSS).sort("player_id")
    assert got.height > 100 and got["player_id"].equals(want["player_id"]) and got["player_id"].equals(nba["player_id"])
    for c in ("o_prior", "d_prior"):
        assert (got[c] - want[c]).abs().max() < 1e-9, c  # polars sums reorder
    assert WNBA_BOX_PRIOR_PAD_POSS != BOX_PRIOR_PAD_POSS
    assert (got["o_prior"] - nba["o_prior"]).abs().max() > 0.01


def test_snapshot_ignores_future_corrections_and_compares_calendar_days(poss, priors):
    # Move a previous estimate for the same player onto June 19 at noon.
    prior = priors.filter(pl.col("prior_date") == dt.date(2015, 6, 12))
    latest = priors.filter(pl.col("prior_date") == _ASOF)
    changed = prior.join(latest, on="player_id").filter(pl.col("o_prior") != pl.col("o_prior_right")).head(1)
    assert changed.height == 1
    timed = priors.with_columns(pl.col("prior_date").cast(pl.Datetime))
    correction = changed.select(priors.columns).with_columns(pl.lit(dt.datetime(2015, 6, 19, 12)).alias("prior_date"))
    replay = pl.concat([timed, correction])
    days = ["2015-06-12", dt.date(2015, 6, 18)]
    assert wnba_current_impact(poss, replay, days).equals(wnba_current_impact(poss, priors, days))
    with pytest.raises(ValueError, match="Conflicting WNBA player records"):
        wnba_current_impact(poss, replay, _ASOF)


def test_game_conflicts_apply_only_inside_the_window():
    logs = pl.read_parquet(_D38 / "nba_player_logs_2024_slice.parquet")
    day = dt.date.fromisoformat(str(logs["game_date"][0])[:10])
    game = logs.filter(pl.col("game_id") == logs["game_id"][0]).head(2)
    assert game["player_id"].n_unique() == 2
    conflict = game.with_columns(pl.col("player_id").first())
    empty = pl.read_parquet(_D38 / "nba_possessions_2024_slice.parquet").head(0)

    def prior(as_of):
        # No possessions or fitted model are needed for an empty window.
        return wnba_current_impact_prior(conflict, empty, empty, empty, None, as_of, window_days=1)

    assert prior(day).is_empty()
    assert prior(day + dt.timedelta(days=2)).is_empty()
    with pytest.raises(ValueError, match="Conflicting WNBA player records"):
        prior(day + dt.timedelta(days=1))
