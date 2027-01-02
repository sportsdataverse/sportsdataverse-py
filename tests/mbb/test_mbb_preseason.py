"""Every college team before its season, on the real 2025 seasons with 2024's as the season before.

The committed ESPN schedules and team boxes of ``tests/fixtures/bb_college_season`` and
``{mbb,wbb}_prediction``. The gates are the values observed when this landed (2026-12-25) less the stated
margin; 2025 is one of the seasons ``PRESEASON_RANGE`` was not fit on.
"""

from __future__ import annotations

import datetime
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.mbb.mbb_college_season import season_inputs
from sportsdataverse.mbb.mbb_preseason import (
    PRESEASON_OUTLOOK_SCHEMA,
    PRESEASON_RANGE,
    mbb_preseason_outlook,
    preseason_outlook,
)
from sportsdataverse.wbb import wbb_preseason_outlook

FIX = Path("tests/fixtures")
LEAGUE = {"mbb": "mens", "wbb": "womens"}
SUMMER = datetime.date(2024, 8, 1)
pytestmark = [
    pytest.mark.filterwarnings("ignore:raw_game_efficiency.*0 turnovers:UserWarning"),
    pytest.mark.filterwarnings(
        r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
    ),
]


def _releases(lg: str) -> dict[int, tuple[pl.DataFrame, pl.DataFrame]]:
    return {
        2024: (
            pl.read_parquet(FIX / f"bb_college_season/{lg}_schedule_2024.parquet"),
            pl.read_parquet(FIX / f"{lg}_prediction/team_box_2024.parquet"),
        ),
        2025: (
            pl.read_parquet(FIX / f"bb_college_season/{lg}_schedule_2025.parquet"),
            pl.read_parquet(FIX / f"bb_college_season/{lg}_team_box_2025.parquet"),
        ),
    }


@pytest.fixture(scope="module", params=["mbb", "wbb"])
def corpus(request):
    lg = request.param
    league, seasons = LEAGUE[lg], _releases(lg)
    inputs = season_inputs(*seasons[2025], as_of_date=SUMMER, league=league, ineligible=(), prior_season=seasons[2024])
    return {
        "lg": lg,
        "league": league,
        "seasons": seasons,
        "inputs": inputs,
        "out": preseason_outlook(inputs, league=league, n_sims=4000),
        "final": season_inputs(*seasons[2025], league=league, ineligible=()).resume,
    }


def _records(schedule: pl.DataFrame) -> pl.DataFrame:
    """Each team's regular-season games and wins, conference tournaments left out, off the schedule itself."""
    games = schedule.filter(
        (pl.col("season_type") == 2) & pl.col("completed") & (pl.col("type_abbreviation") != "TRNMNT")
    )
    home = pl.col("home_score") > pl.col("away_score")
    sides = [games.select(team_id="home_team_id", won=home), games.select(team_id="away_team_id", won=~home)]
    return pl.concat(sides).group_by("team_id").agg(pl.len().alias("played"), pl.col("won").sum().alias("wins"))


def test_the_table(corpus) -> None:
    out = corpus["out"]
    assert dict(out.schema) == PRESEASON_OUTLOOK_SCHEMA
    assert out.height == corpus["inputs"].teams.height == {"mbb": 364, "wbb": 362}[corpus["lg"]]
    assert out["team_id"].n_unique() == out.height
    assert sum(out.drop("conference_id", "conference").null_count().row(0)) == 0
    assert out["rating"].is_sorted(descending=True) and out["rating_rank"][0] == 1
    assert out["opening_date"].unique().to_list() == [datetime.date(2024, 11, 4)]
    fit = PRESEASON_RANGE[corpus["league"]]
    assert ((out["rating_hi"] - out["rating_lo"]) - 2 * fit.half_width).abs().max() < 1e-9
    assert ((out["proj_wins"] + out["proj_losses"]) - out["games"]).abs().max() < 1e-6
    assert ((out["proj_conf_wins"] + out["proj_conf_losses"]) - out["conf_games"]).abs().max() < 1e-6
    assert (out["conf_games"] <= out["games"]).all()
    assert ((out["wins_lo"] <= out["proj_wins"]) & (out["proj_wins"] <= out["wins_hi"])).all()
    assert ((out["wins_lo"] >= 0) & (out["wins_hi"] <= out["games"])).all()


def test_against_the_season_that_followed(corpus) -> None:
    """Men / women: ratings r 0.849 / 0.884, in range 0.755 / 0.765; wins MAE 3.56 / 3.48, in range 0.784 / 0.783."""
    gate = {
        "mbb": {"rating_r": 0.84, "rating_in": 0.74, "wins_mae": 3.6, "wins_in": (0.76, 0.84)},
        "wbb": {"rating_r": 0.87, "rating_in": 0.75, "wins_mae": 3.55, "wins_in": (0.76, 0.84)},
    }[corpus["lg"]]
    final = corpus["final"].select("team_id", final="adj_em")
    j = corpus["out"].join(final, on="team_id", validate="1:1").join(_records(corpus["seasons"][2025][0]), on="team_id")
    assert j.height == corpus["out"].height
    got = j.select(
        rating_r=pl.corr("rating", "final"),
        rating_in=pl.col("final").is_between("rating_lo", "rating_hi").mean(),
        wins_mae=(pl.col("wins") - pl.col("proj_wins")).abs().mean(),
        wins_in=pl.col("wins").is_between("wins_lo", "wins_hi", closed="none").mean()
        + 0.5 * pl.col("wins").is_in(pl.concat_list("wins_lo", "wins_hi")).mean(),
    ).row(0, named=True)
    assert got["rating_r"] >= gate["rating_r"], got
    assert got["rating_in"] >= gate["rating_in"], got
    assert got["wins_mae"] <= gate["wins_mae"], got
    assert gate["wins_in"][0] <= got["wins_in"] <= gate["wins_in"][1], got


def test_a_season_under_way_gives_the_same_table(corpus) -> None:
    """The results of the season are not read: the scores of its games can be there or not."""
    sched, box = corpus["seasons"][2025]
    cut = datetime.date(2025, 1, 1)
    later = pl.col("date") >= cut
    sched = sched.filter(pl.col("completed"))  # a later game that will be called off is not known to be, midway
    whole = season_inputs(
        sched, box, as_of_date=SUMMER, league=corpus["league"], ineligible=(), prior_season=corpus["seasons"][2024]
    )
    midway = sched.with_columns(
        pl.when(later).then(False).otherwise(pl.col("completed")).alias("completed"),
        *[pl.when(~later).then(pl.col(c)).alias(c) for c in ("home_score", "away_score")],
    )
    inputs = season_inputs(
        midway,
        box.head(0),
        as_of_date=SUMMER,
        league=corpus["league"],
        ineligible=(),
        prior_season=corpus["seasons"][2024],
    )
    args = {"league": corpus["league"], "n_sims": 1000}
    assert_frame_equal(preseason_outlook(inputs, **args), preseason_outlook(whole, **args))


def test_a_game_called_off_is_not_a_game(corpus) -> None:
    sched, box = corpus["seasons"][2025]
    team = corpus["out"]["team_id"][0]
    first = (
        sched.filter((pl.col("home_team_id") == team) | (pl.col("away_team_id") == team))
        .sort("date")["game_id"]
        .head(1)
    )
    off = pl.col("game_id").is_in(first.implode())
    called = sched.with_columns(
        pl.when(off).then(False).otherwise(pl.col("completed")).alias("completed"),
        *[pl.when(~off).then(pl.col(c)).alias(c) for c in ("home_score", "away_score")],
    )
    inputs = season_inputs(
        called, box, as_of_date=SUMMER, league=corpus["league"], ineligible=(), prior_season=corpus["seasons"][2024]
    )
    got = preseason_outlook(inputs, league=corpus["league"], n_sims=100).filter(team_id=team)["games"].item()
    assert got == corpus["out"].filter(team_id=team)["games"].item() - 1


def test_seeded(corpus) -> None:
    one, two, other = (
        preseason_outlook(corpus["inputs"], league=corpus["league"], n_sims=1500, seed=s) for s in (3, 3, 4)
    )
    assert_frame_equal(one, two)
    assert not one["proj_wins"].equals(other["proj_wins"])


def test_no_prior_and_games_played(corpus) -> None:
    sched, box = corpus["seasons"][2025]
    bare = season_inputs(sched, box, as_of_date=SUMMER, league=corpus["league"], ineligible=())
    empty = preseason_outlook(bare, league=corpus["league"])
    assert empty.height == 0 and dict(empty.schema) == PRESEASON_OUTLOOK_SCHEMA
    late = season_inputs(sched, box, as_of_date=datetime.date(2024, 12, 1), league=corpus["league"], ineligible=())
    with pytest.raises(ValueError, match="already played"):
        preseason_outlook(late, league=corpus["league"])


def test_the_public_functions(corpus, monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.mbb import mbb_college_season as core

    seen = {}

    def load(season: int, **kwargs: object):  # type: ignore[no-untyped-def]
        seen.update(kwargs, season=season)
        return corpus["inputs"]

    monkeypatch.setattr("sportsdataverse.mbb.mbb_preseason.load_season_inputs", load)
    fn = {"mbb": mbb_preseason_outlook, "wbb": wbb_preseason_outlook}[corpus["lg"]]
    assert_frame_equal(fn(2025, n_sims=4000), corpus["out"])
    # the summer table is the blend by definition: the formula has no games to read before a season starts
    assert seen == {
        "season": 2025,
        "as_of_date": SUMMER,
        "league": corpus["league"],
        "ineligible": (),
        "net_method": "blend",
    }
    assert fn(2025, n_sims=10, return_as_pandas=True).shape == corpus["out"].shape
    assert core.load_season_inputs is not load
    with pytest.raises(ValueError, match="league"):
        mbb_preseason_outlook(2025, league="coed")


def test_the_constants_are_the_recorded_fit() -> None:
    record = json.loads(Path("tools/models/mbb_prediction/preseason_range.json").read_text())
    for league, fit in PRESEASON_RANGE.items():
        assert record[league]["fitted"] == pytest.approx(fit._asdict())
        assert max(record[league]["fit"]["seasons"]) < min(record[league]["held_out"]["seasons"])


@pytest.mark.parametrize("batch", [1, 4, 10])
def test_wins_follow_draw_and_team_order(corpus, monkeypatch, batch) -> None:
    """Replay each batch's seeded draws with the season simulator and count wins by winning team."""
    from sportsdataverse.mbb import mbb_preseason as preseason
    from sportsdataverse.mbb.mbb_college_season import _draw_shift, _remaining_games, game_noise_sd

    league, inputs = corpus["league"], corpus["inputs"]
    res = corpus["out"].sort("team_id")
    n, sd = res.height, PRESEASON_RANGE[league].rating_sd
    em = res["rating"].to_numpy()
    sched = _remaining_games(inputs.remaining, inputs.teams, res, em, np.arange(1, n + 1), league)
    monkeypatch.setattr(preseason, "_BATCH", batch)
    got = preseason._simulated_wins(em, sched, sd, league, n_sims=10, seed=17)
    assert got.shape == (10, 2 * n) and got.dtype == np.float32

    # A single-column home matrix otherwise broadcasts across every team.
    partial = dict(sched, inc_h=sched["inc_h"][:, :1])
    with pytest.raises(ValueError, match="conference win columns"):
        preseason._simulated_wins(em, partial, sd, league, n_sims=1, seed=17)

    rng = np.random.default_rng(17)
    h, a = sched["h"], sched["a"]
    noise = game_noise_sd(np.where(h >= 0, sd, 0.0), np.where(a >= 0, sd, 0.0), league)
    conf = sched["inc_h"][:, n : 2 * n].any(axis=1)
    assert conf.any() and not conf.all()
    for start in range(0, 10, batch):
        size = min(batch, 10 - start)
        _, prob = _draw_shift(rng, {"tau": np.full(n, sd), "sd_game": noise}, sched, size, league, True)
        winners = np.where(rng.random(prob.shape) < prob, h, a)
        for i, winner in enumerate(winners, start):
            valid = winner >= 0
            np.testing.assert_array_equal(got[i, :n], np.bincount(winner[valid], minlength=n))
            np.testing.assert_array_equal(got[i, n:], np.bincount(winner[valid & conf], minlength=n))
