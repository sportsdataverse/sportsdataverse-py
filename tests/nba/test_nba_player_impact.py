"""nba_player_impact_context / nba_player_impact_league_averages on the real 2025 player_impact releases.

Fixtures: tests/fixtures/bb_player_impact/ (README there): the published 2024-25 NBA and 2025 WNBA
``player_impact`` tables, both season types, columns only dropped.
"""

from __future__ import annotations

import pathlib

import polars as pl
import pytest

from sportsdataverse._common.league_context import MIN_COHORT_PLAYERS
from sportsdataverse._common.rate_gates import IMPACT_MIN_N, ON_OFF_MIN_N
from sportsdataverse.nba import nba_player_impact_context, nba_player_impact_league_averages
from sportsdataverse.nba.nba_player_impact import IMPACT_LOWER_IS_BETTER, IMPACT_RANKED

_FX = pathlib.Path(__file__).resolve().parents[1] / "fixtures" / "bb_player_impact"
_LEAGUES = [("nba", "00"), ("wnba", "10")]
_SIDE_N = {"o": "off_poss", "d": "def_poss"}
_SIDE_GATE = {"o": "off_rtg_on", "d": "def_rtg_on", "net": "net_rtg_on"}


def _impact(lg: str) -> pl.DataFrame:
    return pl.read_parquet(_FX / f"{lg}_player_impact_2025.parquet")


@pytest.fixture(scope="module", params=_LEAGUES, ids=[lg for lg, _ in _LEAGUES])
def ranked(request):
    lg, league_id = request.param
    raw = _impact(lg)
    return lg, raw, nba_player_impact_context(raw, league_id=league_id)


def test_appends_n_rank_pct_for_every_metric(ranked) -> None:
    _, raw, out = ranked
    assert out.columns[: raw.width] == raw.columns and out.height == raw.height
    for m in IMPACT_RANKED:
        assert out.schema[f"{m}_n"] == pl.Int64
        assert out.schema[f"{m}_rank"] == pl.Float64 and out.schema[f"{m}_pct"] == pl.Float64


def test_n_is_the_possessions_of_the_metric_side(ranked) -> None:
    _, _, out = ranked
    for m, side in IMPACT_RANKED.items():
        want = out[_SIDE_N[side]] if side in _SIDE_N else out["off_poss"] + out["def_poss"]
        assert (out[f"{m}_n"] == want).all(), m


def test_a_rating_is_ranked_exactly_when_its_n_reaches_its_gate(ranked) -> None:
    """Ranked <=> finite metric and <m>_n >= the rating's own gate, or the same side's on-court gate where it has
    none; war (a count) is ungated. Observed on the 2024-25 NBA regular season (569 players) and 2025 WNBA (181)."""
    lg, _, out = ranked
    rs = out.filter(pl.col("season_type") == "Regular Season")
    for m, side in IMPACT_RANKED.items():
        gate = 0 if m == "war" else IMPACT_MIN_N[lg].get(m, ON_OFF_MIN_N[lg][_SIDE_GATE[side]])
        eligible = (pl.col(f"{m}_n") >= gate) & pl.col(m).is_finite()
        assert rs.filter(eligible).height >= MIN_COHORT_PLAYERS, m
        assert rs.filter(eligible & pl.col(f"{m}_rank").is_null()).height == 0, m
        assert rs.filter(~eligible & pl.col(f"{m}_rank").is_not_null()).height == 0, m
    seen = ("o_rapm", "d_rapm", "rapm", "ospm", "dspm", "spm", "obpm", "dbpm", "bpm", "o_adj_rapm", "adj_rapm", "war")
    counts = {"nba": [298, 305, 314, 447, 444, 433, 413, 460, 417, 307, 297, 569],
              "wnba": [131, 92, 121, 133, 127, 133, 131, 139, 131, 131, 121, 181]}  # fmt: skip
    assert {m: rs[f"{m}_rank"].count() for m in seen} == dict(zip(seen, counts[lg]))
    playoffs = out.filter(pl.col("season_type") == "Playoffs")
    assert playoffs["rapm_rank"].count() == 0 and playoffs["war_rank"].count() == playoffs.height


def test_a_deep_playoff_run_is_ranked_on_the_box_ratings(ranked) -> None:
    """Most playoff runs still fall short: 219 NBA and 91 WNBA players, 2025."""
    lg, _, out = ranked
    playoffs = out.filter(pl.col("season_type") == "Playoffs")
    seen = ("ospm", "dspm", "spm", "obpm", "dbpm", "bpm", "o_adj_rapm", "adj_rapm")
    counts = {"nba": [60, 55, 48, 36, 77, 38, 0, 0], "wnba": [13, 0, 12, 0, 16, 0, 0, 0]}
    assert {m: playoffs[f"{m}_rank"].count() for m in seen} == dict(zip(seen, counts[lg]))


def test_rank_one_is_the_highest_value_and_pct_follows_the_weibull_formula(ranked) -> None:
    lg, _, out = ranked
    rs = out.filter(pl.col("season_type") == "Regular Season")
    for m in IMPACT_RANKED:  # higher-is-better (the defensive ones included) except boban_projected_sd
        ranked_rows = rs.filter(pl.col(f"{m}_rank").is_not_null())
        best = ranked_rows.filter(pl.col(f"{m}_rank") == 1.0)
        want = ranked_rows[m].min() if m in IMPACT_LOWER_IS_BETTER else ranked_rows[m].max()
        assert best[m].item() == want, m
        n = ranked_rows.height
        assert ((ranked_rows[f"{m}_pct"] - 100 * (n + 1 - ranked_rows[f"{m}_rank"]) / (n + 1)).abs() < 1e-9).all()
    top = rs.filter(pl.col("adj_rapm_rank") == 1.0)["player_name"].item()
    assert top == {"nba": "Giannis Antetokounmpo", "wnba": "Breanna Stewart"}[lg]


def test_idempotent(ranked) -> None:
    lg, _, out = ranked
    assert nba_player_impact_context(out, league_id=dict(_LEAGUES)[lg]).equals(out)


def test_league_averages_describe_the_ranked_cohort(ranked) -> None:
    lg, raw, out = ranked
    avg = nba_player_impact_league_averages(raw, league_id=dict(_LEAGUES)[lg])
    assert set(avg["category"]) == {"player_impact_regular_season", "player_impact_playoffs"}
    assert set(avg["level"]) == {lg} and set(avg["entity"]) == {"player"}
    rs = out.filter(pl.col("season_type") == "Regular Season")
    rows = avg.filter(pl.col("category") == "player_impact_regular_season")
    assert set(rows["metric"]) == set(IMPACT_RANKED)
    for m in IMPACT_RANKED:
        row = rows.filter(pl.col("metric") == m)
        cohort = rs.filter(pl.col(f"{m}_rank").is_not_null())[m]
        assert row["n"].item() == cohort.len(), m
        assert abs(row["mean"].item() - cohort.mean()) < 1e-9, m


def test_unknown_league_raises() -> None:
    with pytest.raises(ValueError, match="league_id"):
        nba_player_impact_context(_impact("nba"), league_id="20")


def test_boban_columns_are_ranked_and_the_projection_sd_ascends(ranked) -> None:
    """The three BOBAN columns take the net on-court gate on off_poss + def_poss; the projection sd ranks
    ascending (1 = most certain), the skill and the projected rating descending."""
    lg, _, out = ranked
    rs = out.filter(pl.col("season_type") == "Regular Season")
    gate = ON_OFF_MIN_N[lg]["net_rtg_on"]
    for m in ("boban_filtered_skill", "boban_projected_rating", "boban_projected_sd"):
        assert (rs[f"{m}_n"] == rs["off_poss"] + rs["def_poss"]).all()
        assert rs.filter(pl.col(f"{m}_rank").is_not_null())[f"{m}_n"].min() >= gate
        assert rs[f"{m}_rank"].count() == rs["rapm_rank"].count()  # same gate and sample as rapm
    sd = rs.filter(pl.col("boban_projected_sd_rank").is_not_null()).sort("boban_projected_sd")
    assert (
        sd["boban_projected_sd_rank"][0] == 1.0
        and sd["boban_projected_sd_pct"][0] == sd["boban_projected_sd_pct"].max()
    )
    sk = rs.filter(pl.col("boban_filtered_skill_rank") == 1.0)
    assert (
        sk["boban_filtered_skill"].item()
        == rs.filter(pl.col("boban_filtered_skill_rank").is_not_null())["boban_filtered_skill"].max()
    )
