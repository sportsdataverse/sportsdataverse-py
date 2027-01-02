"""BB-D17 college season products on the real 2024 seasons (men's and women's), and the preseason prior.

Oracles (all committed, see tests/fixtures/bb_college_season/README.md):

* WarrenNolan's end-of-season 2024 RPI and its RPI-quadrant records, and its NET mirror.
* The actual 2024 NCAA tournament fields and seeds (``*_prediction/ncaa_tourney_2024``).

The 2025 seasons carry the preseason prior from the committed 2024 season, as the producers do;
the 2024 seasons are rated without one (2023 is not committed).

Every gate is the value observed when the products landed (2026-11-03) less a stated margin.
Raise a gate when the model improves; never lower one.

The gates here were observed with the NET estimate made by the blend, so every table in this file
pins ``net_method="blend"`` (``BLEND``). The formula and the ``auto`` default have their own
observations in ``tests/mbb/test_mbb_net_formula.py``.
"""

from __future__ import annotations

import datetime

import numpy as np
import polars as pl
import pytest

from polars.testing import assert_frame_equal
from scipy.stats import norm

from sportsdataverse.mbb.mbb_bracketology import project_bracket
from sportsdataverse.mbb.mbb_ncaa_tournament import _SLOT_OF, _bracket_slots, _play_tournament, _seed_units
from sportsdataverse.mbb.mbb_college_season import (
    TOURNAMENT_ROUNDS,
    _bracket_order,
    _d1_games,
    college_teams,
    game_noise_sd,
    rating_shift_sd,
    season_bracketology,
    season_inputs,
    season_prior,
    simulate_season,
    split_season,
    tournament_field_size,
)
from sportsdataverse._common.team_strength import CONFERENCE_MIN_TEAMS, ESPN_INDEPENDENTS_ID
from sportsdataverse.mbb.mbb_prediction_constants import (
    PRESEASON_PRIOR,
    get_constants,
    spearman_corr,
)
from sportsdataverse.mbb.mbb_team_ratings import adjust_efficiency, raw_game_efficiency
from sportsdataverse.mbb.mbb_strength_of_schedule import strength_of_schedule

FIX = "tests/fixtures"
SELECTION = datetime.date(2024, 3, 18)  # Selection Sunday was 2024-03-17: every game before the 18th
FEB1 = datetime.date(2024, 2, 1)
# The bundled list (mbb_tournament_ineligible): 11 programs reclassifying to Division I in 2023-24,
# Southern Indiana (ESPN 88) among them. ``None`` is the season_inputs default that reads it.
INELIGIBLE = None
LEAGUE = {"mbb": "mens", "wbb": "womens"}
BLEND = {"net_method": "blend"}  # the method every gate in this file was observed with
# One 2024 men's game (401600077) ships a box score with 0 turnovers; the ratings engine drops it
# and says so. The women's 2024 box has none.
# The preseason and first-week college slates here leave adj_net moving at the solver's cap, which warns
# RatingsConvergenceWarning. tests/common/test_ratings_iterative.py::test_cap_with_adj_net_still_moving_warns
# asserts that warning; the tests here check other things.
pytestmark = [
    pytest.mark.filterwarnings("ignore:raw_game_efficiency.*0 turnovers:UserWarning"),
    pytest.mark.filterwarnings(
        r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
    ),
]

# (observed, gate) per league; the margin is stated beside each gate.
GATES = {
    "mbb": {
        "rpi_spearman": 0.998,  # observed 0.9999
        "rpi_rank_mae": 0.8,  # observed 0.54
        "rpi_within2": 0.92,  # observed 0.950
        "quad_cells": 0.97,  # observed 0.9779 (1416 / 1448)
        "net_spearman": 0.994,  # observed 0.9960
        "field": 63,  # observed 64 / 68
        "at_large": 31,  # observed 32 / 36
        "exact_seeds": 31,  # observed 34
        "seed_mae": 0.85,  # observed 0.750
        "paymon": 270,  # observed 278 / 340
        "bid_brier_feb1": 0.090,  # observed 0.0797 (0.0801 with Southern Indiana alone barred, 0.0810 without the noise)
    },
    "wbb": {
        "rpi_spearman": 0.998,  # observed 0.9996
        "rpi_rank_mae": 1.5,  # observed 1.18 (18 teams' ESPN D1 records differ from the oracle's)
        "rpi_within2": 0.86,  # observed 0.892
        "quad_cells": 0.965,  # observed 0.9736 (1402 / 1440)
        "net_spearman": 0.995,  # observed 0.9975 (out of sample: the NET weights were fit on the men)
        "field": 63,  # observed 64 / 68
        "at_large": 31,  # observed 32 / 36
        "exact_seeds": 31,  # observed 34
        "seed_mae": 0.80,  # observed 0.672
        "paymon": 270,  # observed 280 / 340
        "bid_brier_feb1": 0.075,  # observed 0.0645 (0.0652 with Southern Indiana alone barred, 0.0653 without the noise)
    },
}


def _load(lg: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    sched = pl.read_parquet(f"{FIX}/bb_college_season/{lg}_schedule_2024.parquet")
    box = pl.read_parquet(f"{FIX}/{lg}_prediction/team_box_2024.parquet")
    return sched, box


@pytest.fixture(scope="module", params=["mbb", "wbb"])
def lg(request):
    return request.param


@pytest.fixture(scope="module")
def corpus(lg):
    sched, box = _load(lg)
    league = LEAGUE[lg]
    return {
        "lg": lg,
        "league": league,
        "sched": sched,
        "box": box,
        "wn": pl.read_parquet(f"{FIX}/bb_college_season/{lg}_warrennolan_2024.parquet"),
        "seeds": pl.read_parquet(f"{FIX}/{lg}_prediction/ncaa_tourney_2024.parquet")
        .group_by("team_id")
        .agg(pl.col("seed").min()),
        "full": season_inputs(sched, box, league=league, ineligible=INELIGIBLE, **BLEND),
        "selection": season_inputs(sched, box, league=league, as_of_date=SELECTION, ineligible=INELIGIBLE, **BLEND),
    }


def test_division_one_teams_and_conferences(corpus):
    teams = corpus["full"].teams
    expected = {"mbb": 362, "wbb": 360}[corpus["lg"]]  # WarrenNolan's 2024 Division I counts
    assert teams.height == expected
    assert teams.filter(pl.col("conference").is_not_null()).get_column("conference_id").n_unique() == 32
    if corpus["lg"] == "wbb":
        # ESPN leaves Dayton's conference id null; its A-10 conference games recover it
        assert teams.filter(pl.col("team_id") == "2168").get_column("conference").to_list() == ["A-10"]
    assert teams.schema["team_id"] == pl.Utf8


def test_rpi_matches_the_warrennolan_rpi(corpus):
    g = GATES[corpus["lg"]]
    r = corpus["full"].resume.join(corpus["wn"].select("team_id", pl.col("rpi_rank").alias("oracle")), on="team_id")
    assert r.schema["rpi_rank"] == pl.Float64
    assert r.height == corpus["full"].teams.height  # every ESPN Division I team is on the oracle
    d = (r["rpi_rank"] - r["oracle"]).abs()
    rho = spearman_corr(r["rpi_rank"].to_numpy(), r["oracle"].to_numpy())
    assert rho >= g["rpi_spearman"], rho
    assert d.mean() <= g["rpi_rank_mae"], d.mean()
    assert (d <= 2).mean() >= g["rpi_within2"], (d <= 2).mean()


def test_rpi_components_are_bounded_and_weighted(corpus):
    r = corpus["full"].resume.drop_nulls("rpi")
    for c in ("rpi_wp", "rpi_owp", "rpi_oowp", "rpi"):
        assert r[c].min() >= 0.0 and r[c].max() <= 1.0, c
    from sportsdataverse.mbb.mbb_college_season import RPI_WEIGHTS

    a, b, c = RPI_WEIGHTS  # the published components add up to the published rpi
    blend = a * r["rpi_wp"] + b * r["rpi_owp"] + c * r["rpi_oowp"]
    assert float((blend - r["rpi"]).abs().max()) < 1e-12


def test_quads_reproduce_the_oracle_quadrant_records(corpus):
    """Quads from the oracle's own RPI ranks must give its quadrant W-L, cell for cell.

    WarrenNolan's RPI quadrants use the men's NET ranges for both leagues, so both run with
    ``league="mens"`` here; the women's tables use the women's ranges.
    """
    full = corpus["full"]
    rk = full.resume.select("season", "team_id", "adj_em").join(
        corpus["wn"].select("team_id", pl.col("rpi_rank").alias("rank")), on="team_id"
    )
    assert rk.schema["team_id"] == full.played.schema["home_team_id"]
    q = strength_of_schedule(_d1_games(full.played, full.teams), rk, league="mens").join(corpus["wn"], on="team_id")
    cells = [
        x[f"q{k}"] == f"{x[f'quad{k}_w']}-{x[f'quad{k}_l']}" for x in q.iter_rows(named=True) for k in (1, 2, 3, 4)
    ]
    assert np.mean(cells) >= GATES[corpus["lg"]]["quad_cells"], np.mean(cells)


def test_net_estimate_tracks_the_net(corpus):
    r = corpus["full"].resume.join(corpus["wn"].select("team_id", "net_rank"), on="team_id")
    rho = spearman_corr(r["net_estimate_rank"].to_numpy(), r["net_rank"].to_numpy())
    assert rho >= GATES[corpus["lg"]]["net_spearman"], rho


def test_resume_schema_and_rank_grammar(corpus):
    from sportsdataverse.mbb.mbb_college_season import RESUME_SCHEMA

    r = corpus["full"].resume
    assert dict(r.schema) == RESUME_SCHEMA
    assert r.get_column("team_id").is_unique().all()
    n = r.height
    for m in ("adj_em", "sos", "wab", "rpi", "net_estimate"):
        ranked = r.drop_nulls(f"{m}_rank")
        assert ranked.height >= n - 2, m
        assert ranked[f"{m}_rank"].min() == 1.0
        assert (ranked[f"{m}_pct"] < 100).all() and (ranked[f"{m}_pct"] > 0).all()
    assert (r["rpi_n"] == r["rpi_games"]).all()
    # the women's tables use the women's quad ranges
    from sportsdataverse.mbb.mbb_prediction_constants import get_constants

    assert get_constants(corpus["league"]).quad_thresholds["home"]["q1"] == {"mens": 30, "womens": 25}[corpus["league"]]


def test_auto_bids_are_the_conference_champions(corpus):
    sel = corpus["selection"]
    bids = sel.auto_bids
    assert bids.height == 32 and bids["champion"].all()
    field = set(corpus["seeds"]["team_id"])
    assert set(bids["team_id"]) <= field
    if corpus["lg"] == "wbb":
        # Southern Indiana won the OVC final; the runner-up UT Martin took the auto-bid
        ovc = bids.filter(pl.col("conference_id") == "20")["team_id"].to_list()
        assert ovc == ["2630"]


def test_auto_bids_before_the_finals_are_alive_conference_leaders(corpus):
    sched, box = corpus["sched"], corpus["box"]
    inp = season_inputs(
        sched, box, league=corpus["league"], as_of_date=datetime.date(2024, 3, 1), ineligible=INELIGIBLE, **BLEND
    )
    bids = inp.auto_bids.join(inp.resume, on=["season", "team_id"])
    assert bids.height == 32 and not bids["champion"].any()
    best = inp.resume.filter(pl.col("conference").is_not_null() & pl.col("eligible")).with_columns(
        (pl.col("conf_wins") / (pl.col("conf_wins") + pl.col("conf_losses"))).alias("p")
    )
    top = best.group_by("conference_id").agg(pl.col("p").max())
    j = bids.with_columns((pl.col("conf_wins") / (pl.col("conf_wins") + pl.col("conf_losses"))).alias("p")).join(
        top, on="conference_id", suffix="_top"
    )
    assert (j["p"] == j["p_top"]).all()


def test_bracketology_against_selection_sunday(corpus):
    g = GATES[corpus["lg"]]
    sel = corpus["selection"]
    br = season_bracketology(sel.resume, sel.auto_bids, league=corpus["league"])
    field = br.filter(pl.col("bid") == True)  # noqa: E712
    assert field.height == 68
    assert field.filter(pl.col("auto_bid") == True).height == 32  # noqa: E712
    seeds = corpus["seeds"]
    assert field.schema["team_id"] == seeds.schema["team_id"]
    both = field.join(seeds, on="team_id", how="inner")
    actual_al = seeds.join(sel.auto_bids, on="team_id", how="anti")
    our_al = field.filter(pl.col("auto_bid") == False)  # noqa: E712
    d = (both["projected_seed"] - both["seed"]).abs()
    paymon = 3 * both.height + 2 * int((d == 0).sum()) + int((d == 1).sum())
    assert both.height >= g["field"], both.height
    assert our_al.join(actual_al, on="team_id").height >= g["at_large"]
    assert int((d == 0).sum()) >= g["exact_seeds"], int((d == 0).sum())
    assert d.mean() <= g["seed_mae"], d.mean()
    assert paymon >= g["paymon"], paymon


def test_first_four_seed_structure_and_bubble(corpus):
    sel = corpus["selection"]
    br = season_bracketology(sel.resume, sel.auto_bids, league=corpus["league"])
    field = br.filter(pl.col("bid") == True)  # noqa: E712
    per_line = field.group_by("projected_seed").len().sort("projected_seed")
    assert per_line["projected_seed"].to_list() == list(range(1, 17))
    # 64 slots, four per line; two First Four pairs share the 16 line and two share an at-large line
    counts = sorted(per_line["len"].to_list())
    assert counts == [4] * 14 + [6, 6]
    assert per_line.filter(pl.col("projected_seed") == 16)["len"].item() == 6
    for label, in_field in (
        ("last_four_byes", True),
        ("last_four_in", True),
        ("first_four_out", False),
        ("next_four_out", False),
    ):
        rows = br.filter(pl.col("bubble") == label)
        assert rows.height == 4, label
        assert (rows["bid"] == in_field).all(), label
    lfi = br.filter(pl.col("bubble") == "last_four_in")
    assert lfi["at_large_rank"].sort().to_list() == [33, 34, 35, 36]
    # the last four in play in the First Four: they share their seed line in pairs
    assert lfi.group_by("projected_seed").len()["len"].min() >= 2


def _as_season(frame: pl.DataFrame, season: int) -> pl.DataFrame:
    return frame.with_columns(pl.lit(season, dtype=frame.schema["season"]).alias("season"))


def test_field_size_by_season():
    """The NCAA's own dates: men 65 in 2001, 68 in 2011, 76 in 2027; women 68 in 2022, 76 in 2027."""
    men = {1985: 64, 2000: 64, 2001: 65, 2010: 65, 2011: 68, 2026: 68, 2027: 76}
    women = {1994: 64, 2021: 64, 2022: 68, 2026: 68, 2027: 76}
    assert {s: tournament_field_size(s) for s in men} == men
    assert {s: tournament_field_size(s, "womens") for s in women} == women
    with pytest.raises(ValueError, match="mens"):
        tournament_field_size(2027, "wbb")


def test_76_team_field_and_its_opening_round(corpus):
    """2024's résumés under the 2027 format: 44 at-large bids and 12 opening games, six of each kind.

    The NCAA (2026-05-07): the 12 lowest-seeded automatic qualifiers play six Opening Round games and the 12
    lowest-seeded at-large teams the other six, each against its neighbor on the seed list.
    """
    sel = corpus["selection"]
    br = season_bracketology(_as_season(sel.resume, 2027), sel.auto_bids, league=corpus["league"])
    field = br.filter(pl.col("bid") == True)  # noqa: E712
    assert field.height == 76
    assert field["auto_bid"].sum() == 32
    # the field of 68 is inside it, and the eight added teams are the next eight at-large
    old = season_bracketology(sel.resume, sel.auto_bids, league=corpus["league"])
    assert set(old.filter(pl.col("bid") == True)["team_id"]) < set(field["team_id"])  # noqa: E712
    assert field["at_large_rank"].max() == 44
    score, bid, auto = (
        br[c].fill_null(-9.0 if c == "resume_score" else False).to_numpy() for c in ("resume_score", "bid", "auto_bid")
    )
    units = _seed_units(score, bid, auto)
    assert units is not None and len(units) == 64
    pairs = [u for u in units if len(u) == 2]
    assert [sum(bool(auto[a]) for a, _ in pairs), len(pairs)] == [6, 12]
    for kind in (True, False):
        order = [i for i in np.argsort(-score, kind="stable") if bid[i] and auto[i] == kind]
        assert sorted(p for p in pairs if auto[p[0]] == kind) == sorted(
            order[k : k + 2] for k in range(len(order) - 12, len(order), 2)
        )
    # six auto-bid pairs hold the last six slots: all four of the 16 line and two of the 15 line
    line = field.group_by("projected_seed").len().sort("projected_seed")["len"].to_list()
    assert len(line) == 16 and line[15] == 8 and line[14] == 6 and sum(line) == 76
    labels = {
        k: br.filter(pl.col("bubble") == k)["at_large_rank"].sort().to_list()
        for k in br["bubble"].drop_nulls().unique()
    }
    assert labels == {
        "last_four_byes": [29, 30, 31, 32],  # ranks 33 to 44 play in the Opening Round
        "last_four_in": [41, 42, 43, 44],
        "first_four_out": [45, 46, 47, 48],
        "next_four_out": [49, 50, 51, 52],
    }


@pytest.mark.parametrize(("season", "size", "last_line"), [(2010, 65, 5), (2000, 64, 4)])
def test_older_fields(corpus, season, size, last_line):
    """65 teams is one game between the two lowest auto-bids; 64 has no opening game."""
    sel = corpus["selection"]
    br = season_bracketology(_as_season(sel.resume, season), sel.auto_bids, league="mens")
    field = br.filter(pl.col("bid") == True)  # noqa: E712
    assert field.height == size
    line = field.group_by("projected_seed").len().sort("projected_seed")["len"].to_list()
    assert line == [4] * 15 + [last_line]


def test_season_sim_plays_the_76_team_tournament(corpus):
    inp = corpus["selection"]
    kw = {"league": corpus["league"], "n_sims": 200, "seed": 3}
    sims = {
        s: simulate_season(inp.played, inp.remaining, inp.teams, _as_season(inp.resume, s), **kw) for s in (2027, 2000)
    }
    for season, size in ((2027, 76.0), (2000, 64.0)):
        sim = sims[season]
        assert abs(sim["bid_prob"].sum() - size) < 1e-9
        assert abs(sim["champion_prob"].sum() - 1.0) < 1e-9
        assert abs(sim["reach_s16_prob"].sum() - 16.0) < 1e-9
        assert (sim["reach_s16_prob"] <= sim["bid_prob"] + 1e-9).all()


def test_ineligible_team_gets_no_bid(corpus):
    from sportsdataverse.mbb.mbb_tournament_eligibility import mbb_tournament_ineligible

    barred = set(mbb_tournament_ineligible([2024], league=corpus["league"])["team_id"])
    teams = corpus["full"].teams
    # the default reads the bundled list: exactly those programs are barred, and all are Division I
    assert set(teams.filter(pl.col("eligible") == False)["team_id"]) == barred  # noqa: E712
    assert len(barred) == 11
    sel = corpus["selection"]
    br = season_bracketology(sel.resume, sel.auto_bids, league=corpus["league"])
    usi = br.filter(pl.col("team_id") == "88").row(0, named=True)
    assert usi["eligible"] is False and usi["bid"] is False


def test_one_bid_per_team_even_if_a_resume_is_replayed(corpus):
    sel = corpus["selection"]
    repeated = pl.concat([sel.resume, sel.resume.filter(pl.col("adj_em").is_not_null()).head(1)])
    with pytest.raises(ValueError, match="one resume per team"):
        project_bracket(repeated, set(sel.auto_bids["team_id"]), league=corpus["league"])


def test_project_bracket_takes_the_resume_frame_as_it_is(corpus):
    """The public pair, ``*_strength_of_schedule`` then ``project_bracket``, gives the ``bracketology`` field.

    Barred teams are left out of the field and of the z-scores. Scored with them, the women's 2024 Selection
    Sunday field puts two teams on another seed line.
    """
    sel = corpus["selection"]
    assert sel.resume.filter(pl.col("eligible") == False).height == 11  # noqa: E712
    br = season_bracketology(sel.resume, sel.auto_bids, league=corpus["league"])
    out = project_bracket(sel.resume, set(sel.auto_bids["team_id"]), league=corpus["league"])
    assert out.height == sel.resume.height
    cols = ["season", "team_id", "resume_score", "projected_seed", "at_large_prob", "auto_bid", "at_large_rank", "bid"]
    assert_frame_equal(out.select(cols).sort("team_id"), br.select(cols).sort("team_id"))
    assert set(out.filter(pl.col("auto_bid"))["team_id"]) == set(sel.auto_bids["team_id"])
    assert out.filter(pl.col("auto_bid"))["bid"].all()
    # Both 2024 fields had 32 automatic bids and 36 at-large spots.
    last_in = out.filter(at_large_rank=36).row(0, named=True)
    first_out = out.filter(at_large_rank=37).row(0, named=True)
    assert last_in["bid"] and last_in["projected_seed"] is not None
    assert not first_out["bid"] and first_out["projected_seed"] is None


def test_project_bracket_in_the_first_days_of_a_season(corpus):
    """Teams without a Division I game have a null résumé: no score and no bid, and no TypeError."""
    opening_night = datetime.date(2023, 11, 7)  # the season began on November 6
    early = season_inputs(
        corpus["sched"],
        corpus["box"],
        league=corpus["league"],
        as_of_date=opening_night,
        ineligible=INELIGIBLE,
        **BLEND,
    )
    waiting = early.resume.filter(pl.col("wab").is_null())
    assert 0 < waiting.height < early.resume.height
    out = project_bracket(early.resume, set(early.auto_bids["team_id"]), league=corpus["league"])
    assert out.height == early.resume.height
    unscored = out.join(waiting.select("team_id"), on="team_id")
    assert unscored["resume_score"].null_count() == waiting.height
    assert not unscored["bid"].any()
    assert out.filter(pl.col("bid") == True)["resume_score"].null_count() == 0  # noqa: E712


@pytest.fixture(scope="module")
def feb_sim(corpus):
    inp = season_inputs(
        corpus["sched"], corpus["box"], league=corpus["league"], as_of_date=FEB1, ineligible=INELIGIBLE, **BLEND
    )
    sim = simulate_season(
        inp.played, inp.remaining, inp.teams, inp.resume, league=corpus["league"], n_sims=2000, seed=0
    )
    return inp, sim


def test_season_sim_bid_probabilities_are_calibrated(corpus, feb_sim):
    inp, sim = feb_sim
    assert inp.remaining.height > 1500  # a real month of games left
    y = sim.join(corpus["seeds"].select("team_id", pl.lit(1.0).alias("y")), on="team_id", how="left").with_columns(
        pl.col("y").fill_null(0.0)
    )
    brier = float(((y["bid_prob"] - y["y"]) ** 2).mean())
    base = float(((y["y"].mean() - y["y"]) ** 2).mean())
    assert brier <= GATES[corpus["lg"]]["bid_brier_feb1"], brier
    assert brier <= 0.6 * base, (brier, base)


def test_season_sim_accounting(corpus, feb_sim):
    from sportsdataverse.mbb.mbb_college_season import SEASON_SIM_SCHEMA

    inp, sim = feb_sim
    assert dict(sim.schema) == SEASON_SIM_SCHEMA
    assert sim.height == inp.teams.height
    assert abs(sim["bid_prob"].sum() - 68.0) < 1e-9
    assert abs(sim["auto_bid_prob"].sum() - 32.0) < 1e-9
    seeds = sim.select([f"seed_{k}_prob" for k in range(1, 17)])
    assert np.allclose(seeds.sum_horizontal().to_numpy(), sim["bid_prob"].to_numpy())
    line = seeds.sum().to_numpy().ravel()
    assert abs(line[15] - 6.0) < 1e-9  # the two auto-bid First Four pairs
    assert (line[:15] >= 4.0 - 1e-9).all() and (line[:15] <= 6.0 + 1e-9).all()
    assert abs(float(seeds.sum().to_numpy().sum()) - 68.0) < 1e-9
    # every remaining game is played once: projected games = played + remaining
    games = (sim["proj_wins"] + sim["proj_losses"]) - (sim["wins"] + sim["losses"])
    assert games.min() >= 0
    left = (
        pl.concat(
            [
                inp.remaining.select(pl.col("home_team_id").alias("t")),
                inp.remaining.select(pl.col("away_team_id").alias("t")),
            ]
        )
        .group_by("t")
        .len()
    )
    j = (
        sim.select("team_id", games.alias("g"))
        .join(left, left_on="team_id", right_on="t", how="left")
        .with_columns(pl.col("len").fill_null(0))
    )
    assert np.allclose(j["g"].to_numpy(), j["len"].to_numpy())
    # one regular-season champion per conference at least (co-champions share)
    per_conf = (
        sim.filter(pl.col("conference").is_not_null())
        .group_by("conference_id")
        .agg(pl.col("reg_season_title_prob").sum())
    )
    assert (per_conf["reg_season_title_prob"] >= 1.0 - 1e-9).all()
    usi = sim.filter(pl.col("team_id") == "88").row(0, named=True)
    assert usi["bid_prob"] == 0.0 and usi["auto_bid_prob"] == 0.0
    # no barred team ever holds a bid, even where both finalists can be barred (the 2024 NEC
    # had Stonehill and Le Moyne; the auto-bid total above was 31.995 before that fallback)
    assert sim.join(inp.teams.filter(pl.col("eligible") == False), on="team_id")["bid_prob"].max() == 0.0  # noqa: E712
    # every unfinished tournament crowns one champion per sim, ineligible winners included
    titles = (
        sim.filter(pl.col("conference").is_not_null())
        .group_by("conference_id")
        .agg(pl.col("conf_tourney_title_prob").sum())
    )
    assert np.allclose(titles["conf_tourney_title_prob"].to_numpy(), 1.0)


def test_bracket_slots_snake_the_seed_list_across_the_regions():
    """The S-curve: seed-list position p sits on line p // 4 in region k, snaked; semis pair 1 v 4 and 2 v 3."""
    units = [[p] for p in range(64)]
    units[42], units[63] = [42, 64], [63, 65]  # an at-large First Four pair on line 11, an auto-bid pair on 16
    slots, ff = _bracket_slots(units)
    assert ff.tolist() == [42, 64, 63, 65]
    assert slots[_SLOT_OF[42]] == -1 and slots[_SLOT_OF[63]] == -2  # First Four game k fills its own slot
    # the four 1 seeds by block: overall 1 and 4 meet in one semifinal, 2 and 3 in the other
    assert slots[[0, 16, 32, 48]].tolist() == [0, 3, 1, 2]
    order = _bracket_order(16)
    pos = {p: i for i, p in enumerate(slots.tolist()) if p >= 0}
    for p in range(64):
        if p in (42, 63):
            continue
        line, k = divmod(p, 4)
        region = k if line % 2 == 0 else 3 - k
        assert pos[p] // 16 == (0, 2, 3, 1)[region], p
        assert order[pos[p] % 16] == line + 1, p  # 1 v 16, 8 v 9, ... inside the region
    # line 2 snakes back: the overall 1 seed's region gets the worst 2 seed
    assert slots[8] == 7


def test_tournament_first_four_winners_take_their_slots():
    """With certain games: each First Four pair's stronger team fills that pair's slot, and the best team wins."""
    from sportsdataverse.mbb.mbb_season_sim import mbb_bracket_sim

    units = [[p] for p in range(64)]
    units[42], units[63] = [42, 64], [65, 63]  # the stronger of each pair is 42 and 63
    slots, ff = _bracket_slots(units)
    ems = np.linspace(400.0, 0.0, 66)  # team i beats every j > i by a mile
    ems[42] = 1000.0  # ... but the line-11 First Four winner beats everyone
    alive = _play_tournament(
        slots[None], ff[None], ems[None], lambda a, b: get_constants("mens").margin_sd, "mens", np.random.default_rng(0)
    )
    assert [a.shape[1] for a in alive] == [16, 8, 4, 2, 1]
    s16 = set(alive[0].ravel().tolist())
    # 42 plays from its own line-11 slot; dropped into the other pair's 16-line slot it would knock out the 1 seed
    assert 42 in s16 and 0 in s16 and not s16 & {63, 64, 65}
    assert alive[-1].item() == 42

    # Uncertain games, no rating noise: the 64-team phase is mbb_bracket_sim's fold on the same slots
    rng = np.random.default_rng(5)
    ems = rng.normal(0.0, 8.0, 66)
    ems[[64, 65]] = -200.0  # the First Four losers are certain: the bracket is the 64 singles
    n = 20000
    alive = _play_tournament(
        np.tile(slots, (n, 1)),
        np.tile(ff, (n, 1)),
        np.tile(ems, (n, 1)),
        lambda a, b: get_constants("mens").margin_sd,
        "mens",
        np.random.default_rng(1),
    )
    field = np.where(slots == -1, 42, np.where(slots == -2, 63, slots))
    ref = mbb_bracket_sim(
        pl.DataFrame({"team_id": field.tolist()}),
        pl.DataFrame({"team_id": list(range(66)), "adj_em": ems.tolist()}),
        n_sims=n,
        seed=2,
    )
    champ = np.bincount(alive[-1].ravel(), minlength=66) / n
    want = dict(zip(ref["team_id"].to_list(), ref["champion"].to_list(), strict=True))
    for t in range(64):
        p = want[t]
        assert abs(champ[t] - p) <= 4 * np.sqrt(p * (1 - p) / n) + 1e-3, (t, champ[t], p)


def test_tournament_games_keep_the_total_margin_sd():
    """Rating noise on: a First Four game's sd is game_noise_sd, not margin_sd (the shift already carries the rest)."""
    from scipy.stats import norm

    from sportsdataverse.mbb.mbb_college_season import game_noise_sd
    from sportsdataverse.mbb.mbb_prediction_constants import get_constants

    units = [[p] for p in range(64)]
    units[42], units[63] = [42, 64], [65, 63]
    slots, ff = _bracket_slots(units)
    ems = np.full(66, -200.0)  # everyone else loses for sure, so the First Four winner reaches the Sweet 16
    ems[42], ems[64] = 8.0, 0.0
    tau = np.full(66, 10.0)
    n = 40000
    alive = _play_tournament(
        np.tile(slots, (n, 1)),
        np.tile(ff, (n, 1)),
        np.tile(ems, (n, 1)),
        lambda a, b: game_noise_sd(tau[a], tau[b], "mens"),
        "mens",
        np.random.default_rng(4),
    )
    c = get_constants("mens")
    sd = float(game_noise_sd(tau[[42]], tau[[64]], "mens")[0])
    assert sd < c.margin_sd - 3.0  # so the check below can tell the two sds apart (0.725 vs 0.660)
    want = float(norm.cdf(c.em_scale * 8.0 / sd))
    got = float((alive[0] == 42).any(axis=1).mean())
    assert abs(got - want) < 4 * np.sqrt(want * (1 - want) / n), (got, want)


def test_ncaa_tournament_started_reads_only_ncaa_games():
    from sportsdataverse.mbb.mbb_college_season import _ncaa_tournament_started

    def played(*notes: str, season_type: int = 3) -> pl.DataFrame:
        return pl.DataFrame({"season_type": [season_type] * len(notes), "notes_headline": list(notes)})

    others = (
        "NIT - First Round",
        "Women's NIT - Final",
        "WBIT - Semifinal",
        "Ro CBI Championship",
        "CIT Championship Game",
    )
    assert not _ncaa_tournament_started(played(*others, "Women's Basketball Championship - Final"))
    assert not _ncaa_tournament_started(played("Men's Basketball Championship - Final", season_type=2))
    assert _ncaa_tournament_started(played(*others, "Men's Basketball Championship - East Region - First Four"))
    assert _ncaa_tournament_started(played("NCAA Women's Championship - First Four"))


def test_season_sim_rounds_are_null_once_the_tournament_starts(corpus):
    """After the First Four the simulated bracket is not the real one: the round columns are null."""
    full = corpus["full"]
    assert full.played.filter(pl.col("season_type") == 3).height > 0
    sim = simulate_season(
        full.played, full.remaining.head(0), full.teams, full.resume, league=corpus["league"], n_sims=50, seed=0
    )
    assert sim.select(pl.all_horizontal(pl.col(*TOURNAMENT_ROUNDS).is_null()).all()).item()
    assert sim["bid_prob"].sum() > 0  # the rest of the table is still there


def test_season_sim_tournament_accounting(corpus, feb_sim):
    """Every simulated field plays one tournament: 16 / 8 / 4 / 2 / 1 teams reach each round per sim."""
    _inp, sim = feb_sim
    for name, alive in zip(TOURNAMENT_ROUNDS, (16, 8, 4, 2, 1), strict=True):
        assert abs(sim[name].sum() - alive) < 1e-9, name
    reach = sim.select("bid_prob", *TOURNAMENT_ROUNDS).to_numpy()
    assert (np.diff(reach, axis=1) <= 1e-12).all()  # reaching a round means reaching the one before
    assert sim.filter(pl.col("bid_prob") == 0.0).select(pl.max_horizontal(*TOURNAMENT_ROUNDS).max()).item() == 0.0


def test_tournament_draws_leave_the_season_columns_alone(corpus, feb_sim, monkeypatch):
    """The tournament has its own generator: without it, every other column is the same draw."""
    import sportsdataverse.mbb.mbb_college_season as cs

    inp, sim = feb_sim
    monkeypatch.setattr(cs, "_tournament_rounds", lambda units, *a, **k: len(units))
    bare = simulate_season(
        inp.played, inp.remaining, inp.teams, inp.resume, league=corpus["league"], n_sims=2000, seed=0
    )
    keep = [c for c in sim.columns if c not in TOURNAMENT_ROUNDS]
    assert bare.select(keep).equals(sim.select(keep))


def test_season_sim_is_seeded_and_reproducible(corpus, feb_sim):
    inp, sim = feb_sim
    again = simulate_season(
        inp.played, inp.remaining, inp.teams, inp.resume, league=corpus["league"], n_sims=2000, seed=0
    )
    assert again.equals(sim)
    other = simulate_season(
        inp.played, inp.remaining, inp.teams, inp.resume, league=corpus["league"], n_sims=2000, seed=1
    )
    assert not other.equals(sim)
    # 2000 sims: two seeds agree on bid odds to within Monte Carlo noise
    j = sim.join(other, on="team_id", suffix="_b")
    assert float((j["bid_prob"] - j["bid_prob_b"]).abs().max()) < 0.06


def test_selection_sunday_tournament_odds(corpus):
    """The fixed 2024 field's tournament: the champions (UConn, South Carolina) are among the favorites."""
    sel = corpus["selection"]
    sim = simulate_season(
        sel.played, sel.remaining.head(0), sel.teams, sel.resume, league=corpus["league"], n_sims=4000, seed=3
    )
    top = sim.sort("champion_prob", descending=True).select(
        "team_id", "team", "seed_mean", "reach_f4_prob", "champion_prob"
    )
    champ = {"mbb": "41", "wbb": "2579"}[corpus["lg"]]
    # observed 2026-12-12 at 4000 sims: UConn 2nd (Houston 1st), South Carolina 1st
    assert champ in top["team_id"].head(3).to_list(), top.head(5)


def test_unfinished_games_with_scores_do_not_enter_records(corpus):
    from sportsdataverse.mbb.mbb_college_season import season_resume

    schedule = corpus["sched"]
    played, _ = split_season(schedule)
    assert schedule.height > played.height > 0
    teams = corpus["full"].teams
    columns = ["team_id", "wins", "losses", "conf_wins", "conf_losses", "rpi_games"]

    def records(frame):
        return season_resume(frame, corpus["box"], teams, league=corpus["league"]).select(columns).sort("team_id")

    assert records(schedule).equals(records(played))


def test_split_season_leaves_conference_tournaments_to_the_sim(corpus):
    played, remaining = split_season(corpus["sched"], FEB1)
    assert played["date"].max() < FEB1 <= remaining["date"].min()
    assert remaining.filter((pl.col("type_abbreviation") == "TRNMNT") & pl.col("conference_competition")).height == 0
    assert remaining.filter(pl.col("season_type") != 2).height == 0


def test_season_sim_after_selection_sunday_is_the_bracket(corpus):
    """With every game played the sim has nothing to draw: its field is the bracketology field."""
    sel = corpus["selection"]
    sim = simulate_season(
        sel.played, sel.remaining.head(0), sel.teams, sel.resume, league=corpus["league"], n_sims=50, seed=3
    )
    br = season_bracketology(sel.resume, sel.auto_bids, league=corpus["league"])
    j = sim.join(br.select("team_id", "bid", "projected_seed"), on="team_id")
    assert ((j["bid_prob"] == 1.0) == j["bid"]).all()
    if corpus["lg"] == "wbb":
        ovc = sim.filter(pl.col("team_id").is_in(["88", "2630"])).sort("team_id")
        # Southern Indiana won the OVC title; UT Martin, the runner-up, holds the auto-bid
        assert ovc.select("team_id", "conf_tourney_title_prob", "auto_bid_prob").rows() == [
            ("2630", 0.0, 1.0),
            ("88", 1.0, 0.0),
        ]
    assert j.filter(pl.col("bid") == True).select((pl.col("seed_mean") == pl.col("projected_seed")).all()).item()  # noqa: E712


def test_sim_selection_score_is_the_bracketology_resume_score(corpus):
    """With nothing left to play, every sim scores each résumé exactly as season_bracketology does.

    Both standardize on the same teams (eligible, every input known). Scored on different populations
    they differed by up to 0.019, enough to swap two men's teams 0.0008 apart (ESPN 2579 and 2628) between
    seed lines 8 and 9 under the ratings at the college free-throw possession weight.
    """
    import importlib

    cs = importlib.import_module("sportsdataverse.mbb.mbb_college_season")
    sel, league = corpus["selection"], corpus["league"]
    res = sel.resume.sort("team_id")
    em = res.get_column("adj_em").fill_null(res.get_column("adj_em").min()).to_numpy().astype(np.float64)
    net_rank = res.get_column("net_estimate_rank").fill_null(float(res.height)).to_numpy()
    sched = cs._remaining_games(sel.remaining.head(0), sel.teams, res, em, net_rank, league)
    base, t = cs._sim_state(res, sched, em, net_rank, league)
    col = lambda c: res.get_column(c).fill_null(0).to_numpy().astype(np.float64)  # noqa: E731
    t["wab"] = (col("wab") - sched["pb_left"])[None, :]
    t["q1"] = col("quad1_w")[None, :]
    score = cs._selection_score(base, t, em[None, :])[0]
    br = season_bracketology(sel.resume, sel.auto_bids, league=league)
    j = (
        res.select("team_id")
        .with_columns(pl.Series("sim", score))
        .join(br.select("team_id", "resume_score").drop_nulls(), on="team_id")
    )
    assert j.height == int(t["pop"].sum()) > 300  # observed 351 men / 349 women
    assert (j["sim"] - j["resume_score"]).abs().max() < 1e-9
    if corpus["lg"] == "mbb":  # the pair that swapped: the sim now orders them as bracketology does
        pair = j.filter(pl.col("team_id").is_in(["2579", "2628"])).sort("team_id")
        assert pair.height == 2 and pair["sim"].arg_max() == pair["resume_score"].arg_max()
    # a rating shift the committee sees moves the score (the AdjEM term is live, not only zero at rest)
    shift = np.linspace(-3.0, 3.0, em.size)[None, :]
    moved = cs._selection_score(base, t, em[None, :] + shift)[0] - score
    assert np.abs(moved[t["pop"]]).max() > 0.05


def test_auto_bids_mid_conference_tournaments(corpus):
    """As of 2024-03-13 some finals are played (11 men's, 14 women's) and the rest are under way."""
    inp = season_inputs(
        corpus["sched"],
        corpus["box"],
        league=corpus["league"],
        as_of_date=datetime.date(2024, 3, 13),
        ineligible=INELIGIBLE,
        **BLEND,
    )
    bids = inp.auto_bids
    assert bids.height == 32
    assert int(bids["champion"].sum()) == {"mbb": 11, "wbb": 14}[corpus["lg"]]
    final = season_inputs(
        corpus["sched"], corpus["box"], league=corpus["league"], as_of_date=SELECTION, ineligible=INELIGIBLE, **BLEND
    )
    champs = final.auto_bids.select("conference_id", pl.col("team_id").alias("final_champ"))
    j = bids.join(champs, on="conference_id")
    assert (j.filter(pl.col("champion"))["team_id"] == j.filter(pl.col("champion"))["final_champ"]).all()
    # a projected auto-bid has not lost a conference-tournament game
    ct = inp.played.filter((pl.col("type_abbreviation") == "TRNMNT") & pl.col("conference_competition"))
    losers = set(
        ct.select(
            pl.when(pl.col("home_score") > pl.col("away_score"))
            .then(pl.col("away_team_id"))
            .otherwise(pl.col("home_team_id"))
        )
        .to_series()
        .to_list()
    )
    assert not (set(bids.filter(~pl.col("champion"))["team_id"]) & losers)


# --- 2025: out of sample (the NET weights and the résumé blend were set on 2024) ---------------
# The 2025 inputs carry the preseason prior from the committed 2024 season, as the producers do.

GATES_2025 = {
    "mbb": {"field": 64, "at_large": 33, "exact_seeds": 36, "seed_mae": 0.75, "paymon": 283, "bid_brier_feb1": 0.072},
    # observed with the shipped prior (men's conference target) and the NET estimate rated without it
    # (2026-12-03): field 65 / 68, at-large 34 / 37, exact 38, seed MAE 0.646, paymon 287, Brier 0.0631
    # (base 0.1519); with the prior in the NET too: exact 39, seed MAE 0.615, paymon 291, Brier 0.0634;
    # with the league target before it: exact 40, seed MAE 0.585, paymon 292, Brier 0.0626;
    # without the prior and the rating noise (BB-D17): exact 39, seed MAE 0.646, paymon 291, Brier 0.0644
    "wbb": {"bid_brier_feb1": 0.060},
    # observed Brier 0.0523 (0.0527 with the prior in the NET; base 0.1526); the field is not gated, see below
}


@pytest.fixture(scope="module")
def corpus_2025(lg):
    sched = pl.read_parquet(f"{FIX}/bb_college_season/{lg}_schedule_2025.parquet")
    box = pl.read_parquet(f"{FIX}/bb_college_season/{lg}_team_box_2025.parquet")
    seeds = pl.read_parquet(f"{FIX}/bb_college_season/{lg}_ncaa_seeds_2025.parquet")
    return sched, box, seeds


@pytest.fixture(scope="module")
def prior_2024(lg):
    """The 2024 season as the 2025 prior season: ``(schedule, team_box)``."""
    return _load(lg)


def test_2025_selection_sunday(lg, corpus_2025, prior_2024):
    sched, box, seeds = corpus_2025
    inp = season_inputs(
        sched, box, league=LEAGUE[lg], as_of_date=datetime.date(2025, 3, 17), prior_season=prior_2024, **BLEND
    )
    assert inp.auto_bids.height == 31  # the Pac-12 played 2024-25 with two members and no auto-bid
    champs = inp.auto_bids.filter(pl.col("champion"))
    # every conference whose final is in the release crowns a team that was in the field
    assert champs.join(seeds, on="team_id", how="anti").height == 0
    if lg == "wbb":
        # ESPN's 2025 women's schedule stops carrying conference-tournament games after 2025-03-10
        # (184 of ~300), so 20 auto-bids fall back to the projected leader; no field gate.
        assert champs.height == 11
        return
    g = GATES_2025[lg]
    assert champs.height == 31
    br = season_bracketology(inp.resume, inp.auto_bids, league=LEAGUE[lg])
    field = br.filter(pl.col("bid") == True)  # noqa: E712
    both = field.join(seeds, on="team_id")
    d = (both["projected_seed"] - both["seed"]).abs()
    actual_al = seeds.join(inp.auto_bids, on="team_id", how="anti")
    assert both.height >= g["field"], both.height
    assert field.filter(pl.col("auto_bid") == False).join(actual_al, on="team_id").height >= g["at_large"]  # noqa: E712
    assert int((d == 0).sum()) >= g["exact_seeds"]
    assert d.mean() <= g["seed_mae"], d.mean()
    assert 3 * both.height + 2 * int((d == 0).sum()) + int((d == 1).sum()) >= g["paymon"]


def test_2025_season_sim_bid_brier(lg, corpus_2025, prior_2024):
    sched, box, seeds = corpus_2025
    inp = season_inputs(
        sched, box, league=LEAGUE[lg], as_of_date=FEB1.replace(year=2025), prior_season=prior_2024, **BLEND
    )
    sim = simulate_season(inp.played, inp.remaining, inp.teams, inp.resume, league=LEAGUE[lg], n_sims=2000, seed=0)
    y = sim.join(seeds.select("team_id", pl.lit(1.0).alias("y")), on="team_id", how="left").with_columns(
        pl.col("y").fill_null(0.0)
    )
    brier = float(((y["bid_prob"] - y["y"]) ** 2).mean())
    assert brier <= GATES_2025[lg]["bid_brier_feb1"], brier


def test_preseason_tables_are_empty_not_errors(corpus):
    """Before the first game the daily tables still build: every team, no résumé, no field."""
    inp = season_inputs(
        corpus["sched"], corpus["box"], league=corpus["league"], as_of_date=datetime.date(2023, 10, 1), **BLEND
    )
    assert inp.played.height == 0 and inp.resume.height == inp.teams.height
    br = season_bracketology(inp.resume, inp.auto_bids, league=corpus["league"])
    assert br.height == inp.teams.height and not br["bid"].any()
    sim = simulate_season(inp.played, inp.remaining, inp.teams, inp.resume, league=corpus["league"], n_sims=50, seed=0)
    assert abs(sim["bid_prob"].sum() - 68.0) < 1e-9


def test_2025_rpi_and_net_estimate_out_of_sample(lg, corpus_2025, prior_2024):
    """The 2025 NET estimate against the real NET, out of sample. Never lower a gate to pass.

    The floors are the observed values truncated to 4 dp, with no margin. The NET estimate is rated
    without the preseason prior (2026-12-03, owner-approved), as the real NET has none, and the
    floors were raised to what that observes: men 0.9939 -> 0.9961, women 0.990 -> 0.9935. On 2027-01-02
    five team ids in the women's 2025 oracle were corrected (UT Martin, UNCW, Sacramento State, Alcorn State
    and Morgan State sat under each other's ids: see the fixture README) and the women's floor rose to what
    the corrected file observes, 0.9970. This is the blend; the formula is gated in test_mbb_net_formula.py.
    """
    sched, box, _seeds = corpus_2025
    wn = pl.read_parquet(f"{FIX}/bb_college_season/{lg}_warrennolan_2025.parquet")
    r = season_inputs(sched, box, league=LEAGUE[lg], prior_season=prior_2024, **BLEND).resume.join(
        wn.select("team_id", pl.col("rpi_rank").alias("o_rpi"), pl.col("net_rank").alias("o_net")), on="team_id"
    )
    assert r.height == wn.height
    net = spearman_corr(r["net_estimate_rank"].to_numpy(), r["o_net"].to_numpy())
    # the WAB share is judged against AdjEM alone rated the same way, without the prior
    bare = season_inputs(sched, box, league=LEAGUE[lg], **BLEND).resume.join(
        wn.select("team_id", pl.col("net_rank").alias("o_net")), on="team_id"
    )
    em_only = spearman_corr(bare["adj_em_rank"].to_numpy(), bare["o_net"].to_numpy())
    # observed, the NET estimate without the prior: men 0.99616 (AdjEM alone, also without it, 0.99383),
    # women 0.99703 (0.99685; 0.99352 and 0.99227 before the 2027-01-02 id fix). With the prior in the NET too: men 0.99394 on the conference
    # target, 0.9946 on the league target; women 0.9931. A few pseudo-games of prior (4 men, 3 women) out of
    # ~34 move the end-of-season AdjEM a little away from the NET, which has none. Margins over the floors
    # are ~5e-5 / ~2e-5, so a red run here after a polars rank or float-order change is drift, not a regression.
    assert net >= {"mbb": 0.9961, "wbb": 0.9970}[lg], net
    assert net > em_only  # the WAB share earns its place out of sample
    if lg == "wbb":
        return  # 2025 women's release: 66% of D1 records differ from the oracle's (missing games)
    d = (r["rpi_rank"] - r["o_rpi"]).abs()
    assert d.mean() <= 0.5, d.mean()  # observed 0.26
    assert (d <= 2).mean() >= 0.95  # observed 0.978


# --- the preseason prior and the rating noise (2025, prior from the committed 2024 season) ---------

# Weeks 0-6 log loss of every later Division I regular-season game, ratings as of each weekly
# cutoff from the first game, with the shipped game model. Observed: men 0.5794 with the prior
# against 0.7463 without (2026-12-03, the conference target; 0.5807 with the league target),
# women 0.5094 against 0.6926 (2026-11-03). Gate: observed + 0.01, and the prior beats no prior by
# at least half the observed gap.
EARLY_GATES = {"mbb": (0.5894, 0.0834), "wbb": (0.5194, 0.0916)}


def _early_log_loss(sched: pl.DataFrame, box: pl.DataFrame, lg: str, prior_season) -> float:  # type: ignore[no-untyped-def]
    c = get_constants(LEAGUE[lg])
    teams = set(college_teams(sched)["team_id"].to_list())
    done = sched.filter(pl.col("completed") & pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null())
    scored = done.filter(
        (pl.col("season_type") == 2) & pl.col("home_team_id").is_in(teams) & pl.col("away_team_id").is_in(teams)
    )
    start = done["date"].min()
    losses = []
    for week in range(7):
        cut = start + datetime.timedelta(days=7 * week)
        res = season_inputs(sched, box, league=LEAGUE[lg], as_of_date=cut, prior_season=prior_season, **BLEND).resume
        em = dict(zip(res["team_id"].to_list(), res["adj_em"].to_list(), strict=True))
        rated = [v for v in em.values() if v is not None]
        fill = min(rated) if rated else 0.0  # the sim's rule: an unrated team plays as the weakest
        fut = scored.filter(pl.col("date") >= cut)
        dem = np.array(
            [
                (em[h] if em[h] is not None else fill) - (em[a] if em[a] is not None else fill)
                for h, a in fut.select("home_team_id", "away_team_id").iter_rows()
            ]
        )
        p = norm.cdf((c.em_scale * dem + c.hfa * (~fut["neutral_site"].fill_null(False).to_numpy())) / c.margin_sd)
        y = (fut["home_score"] > fut["away_score"]).to_numpy()
        p = np.clip(p, 1e-15, 1 - 1e-15)
        losses.append(-(y * np.log(p) + (~y) * np.log(1 - p)))
    return float(np.concatenate(losses).mean())


def test_preseason_prior_improves_early_season_log_loss(lg, corpus_2025, prior_2024):
    sched, box, _seeds = corpus_2025
    with_prior = _early_log_loss(sched, box, lg, prior_2024)
    without = _early_log_loss(sched, box, lg, None)
    gate, gain = EARLY_GATES[lg]
    assert with_prior <= gate, (with_prior, without)
    assert without - with_prior >= gain, (with_prior, without)


def test_preseason_prior_regresses_last_season_and_defaults_new_programs(lg, corpus_2025, prior_2024):
    """Last season's D-I teams carry ``regression`` x their final rating; programs new to D-I start at the quantile."""
    sched, box, _seeds = corpus_2025
    league, pp = LEAGUE[lg], PRESEASON_PRIOR[LEAGUE[lg]]
    teams = college_teams(sched)
    prior = season_prior(*prior_2024, teams, league=league)
    assert prior.height == teams.height and prior["team_id"].n_unique() == teams.height
    prev_sched, prev_box = prior_2024
    played, _ = split_season(prev_sched)
    final = adjust_efficiency(raw_game_efficiency(played, prev_box), league=league).join(
        college_teams(prev_sched).select("team_id"), on="team_id", how="semi"
    )
    new = prior.filter(pl.col("new_team"))
    assert new.height == 2, new  # 2024-25 newcomers to Division I: Mercyhurst, West Georgia
    want = float(final["adj_em"].quantile(pp.new_team_quantile, interpolation="linear"))
    np.testing.assert_allclose(new["off_dev"].to_numpy(), want / 2)
    np.testing.assert_allclose(new["def_dev"].to_numpy(), -want / 2)
    avg = float(raw_game_efficiency(played, prev_box)["off_eff"].mean())
    # the shipped targets: men's regress to last season's conference average (measured from the D-I
    # average) when it had CONFERENCE_MIN_TEAMS rated teams, else the league; women's to the league
    # (their switch failed its registered test, see PREGAME_PROB_CALIBRATION)
    assert pp.target == {"mbb": "conference", "wbb": "league"}[lg]
    cid = pl.col("conference_id").cast(pl.Utf8)
    conf = college_teams(prev_sched).select("team_id", pl.when(cid != ESPN_INDEPENDENTS_ID).then(cid).alias("conf"))
    means = (
        final.join(conf, on="team_id", validate="1:1")
        .group_by("conf")
        .agg(pl.len().alias("n"), pl.col("adj_o").mean().alias("m_o"), pl.col("adj_d").mean().alias("m_d"))
        .filter(pl.col("conf").is_not_null() & (pl.col("n") >= CONFERENCE_MIN_TEAMS))
    )
    old = (
        prior.filter(~pl.col("new_team"))
        .join(final, on="team_id", validate="1:1")
        .join(conf, on="team_id", validate="1:1")
        .join(means, on="conf", how="left")
    )
    if pp.target == "conference":  # both branches are exercised
        assert old["n"].is_null().sum() > 0 and old["n"].is_not_null().sum() > 100
        # and the conference target really differs from the league one for most of those teams
        assert int(((old["m_o"] - float(final["adj_o"].mean())).abs() > 0.1).sum()) > 100
    for side in ("o", "d"):
        d1 = float(final[f"adj_{side}"].mean())
        t = (old[f"m_{side}"] - d1).fill_null(0.0).to_numpy() if pp.target == "conference" else 0.0
        want = t + pp.regression * (old[f"adj_{side}"].to_numpy() - avg - t)
        np.testing.assert_allclose(old[f"{'off' if side == 'o' else 'def'}_dev"].to_numpy(), want)
    assert (prior["prior_avg"] == avg).all()
    # before the first game the ratings are the prior; a newcomer is rated, not left null
    pre = season_inputs(
        sched, box, league=league, as_of_date=datetime.date(2024, 10, 1), prior_season=prior_2024, **BLEND
    )
    r = pre.resume.join(prior, on="team_id", validate="1:1")
    assert r["adj_em"].null_count() == 0 and (r["games"] == 0).all()
    np.testing.assert_allclose(r["adj_em"].to_numpy(), (r["off_dev"] - r["def_dev"]).to_numpy(), atol=1e-9)


def test_first_week_sim_is_not_a_one_game_projection(lg, corpus_2025, prior_2024):
    """A week in, the shipped sim no longer projects one-game teams to run the table (BB-D17 did)."""
    sched, box, _seeds = corpus_2025
    league = LEAGUE[lg]
    start = split_season(sched)[0]["date"].min()
    cut = start + datetime.timedelta(days=7)
    out = {}
    for name, ps, noise in (("bb_d17", None, False), ("shipped", prior_2024, True)):
        inp = season_inputs(sched, box, league=league, as_of_date=cut, prior_season=ps, **BLEND)
        sim = simulate_season(
            inp.played, inp.remaining, inp.teams, inp.resume, league=league, n_sims=500, seed=0, rating_noise=noise
        )
        games = sim["proj_wins"] + sim["proj_losses"]
        out[name] = {
            "top_win_pct": float((sim["proj_wins"] / games).max()),
            "locks": int((sim["bid_prob"] >= 0.995).sum()),
        }
    # observed: the top projected winning pct men 0.997 -> 0.859 (0.870 with the league target),
    # women 1.000 -> 0.906; teams at a 99.5% bid men 27 -> 3, women 36 -> 5
    assert out["bb_d17"]["top_win_pct"] > 0.99, out
    assert out["shipped"]["top_win_pct"] < 0.95, out
    assert out["shipped"]["locks"] <= out["bb_d17"]["locks"] / 2, out


def test_rating_noise_spreads_the_odds_and_keeps_the_marginals(corpus, feb_sim):
    """The rating shift moves bid odds off 0 / 1 without moving the projected wins."""
    inp, noisy = feb_sim
    fixed = simulate_season(
        inp.played,
        inp.remaining,
        inp.teams,
        inp.resume,
        league=corpus["league"],
        n_sims=2000,
        seed=0,
        rating_noise=False,
    )
    j = noisy.join(fixed, on="team_id", suffix="_fixed", validate="1:1")
    assert float((j["proj_wins"] - j["proj_wins_fixed"]).abs().max()) < 0.6
    sure = lambda col: int(((j[col] < 0.001) | (j[col] > 0.999)).sum())  # noqa: E731
    assert sure("bid_prob") < sure("bid_prob_fixed"), (sure("bid_prob"), sure("bid_prob_fixed"))


def test_prior_edge_cases_are_explicit(prior_2024, corpus_2025):
    """A prior with no game needs a baseline; a prior season with no rated D-I team gives no prior."""
    from sportsdataverse._common.ratings import iterative_opponent_adjust
    from sportsdataverse.mbb.mbb_team_ratings import preseason_prior

    prev_sched, prev_box = prior_2024
    eff = raw_game_efficiency(split_season(prev_sched)[0], prev_box)
    cols = dict(team_col="team_id", opp_col="opp_team_id", off_col="off_eff", def_col="def_eff")
    cols |= dict(home_col="is_home", neutral_col="neutral_site", hfa=3.0)
    with pytest.raises(ValueError, match="baseline"):
        iterative_opponent_adjust(eff.head(0), **cols, prior={"1": (1.0, -1.0)}, prior_weight=4.0)
    out = iterative_opponent_adjust(eff.head(0), **cols, baseline=100.0, prior={"1": (1.0, -1.0)}, prior_weight=4.0)
    assert out.select("adj_off", "adj_def", "games").row(0) == (101.0, 99.0, 0)
    teams = college_teams(corpus_2025[0])
    nobody = college_teams(prev_sched).with_columns(pl.lit("none").alias("team_id")).head(1)
    assert preseason_prior(eff, teams, nobody).is_empty()
    prev_teams = college_teams(prev_sched)
    with pytest.raises(ValueError, match="target"):
        preseason_prior(eff, teams, prev_teams, target="division")
    with pytest.raises(ValueError, match="conference_id"):
        preseason_prior(eff, teams, prev_teams.drop("conference_id"), target="conference")


def test_net_estimate_keeps_the_prior_for_a_team_without_a_box_score():
    """A team with a result but no box score yet is rated by the prior alone: the NET keeps that rating.

    Three days into 2025 four men's teams (Bowling Green, Southern Miss, TCU, Florida A&M: two games
    with no box rows) have a W-L record, a Division I opponent and no box row. Dropping them would
    drop them from the résumé's SoS, WAB, NET and quads, and keep them from ever being Quad 1 in the
    season sim. The ranks pin the fallback value: the prior rating, not a fill. (Bryant has played only a
    non-Division I opponent, so it has none of the three with or without the prior. No women's 2025
    team has a result and no box row on days 1-39, so this is men's only.)
    """
    sched = pl.read_parquet(f"{FIX}/bb_college_season/mbb_schedule_2025.parquet")
    box = pl.read_parquet(f"{FIX}/bb_college_season/mbb_team_box_2025.parquet")
    start = split_season(sched)[0]["date"].min()
    r = season_inputs(
        sched, box, league="mens", as_of_date=start + datetime.timedelta(days=3), prior_season=_load("mbb"), **BLEND
    ).resume
    nobox = r.filter((pl.col("adj_em_n") == 0) & (pl.col("wins") + pl.col("losses") > 0) & (pl.col("sos_n") > 0))
    ranks = dict(zip(nobox["team_id"].to_list(), nobox["net_estimate_rank"].to_list(), strict=True))
    assert ranks == {"2628": 79, "2572": 146, "189": 190, "50": 205}, ranks  # TCU, USM, BGSU, FAMU
    assert nobox.select("net_estimate", "sos", "wab").null_count().sum_horizontal().item() == 0


def test_preseason_prior_constants_are_the_committed_fit(lg):
    """PRESEASON_PRIOR is tools/fit_preseason_prior.py --target compare's train choice (its --out JSON)."""
    import json

    from pathlib import Path

    fit = json.loads(Path(f"{FIX}/bb_college_season/preseason_prior_{lg}.json").read_text(encoding="utf-8"))
    pp = PRESEASON_PRIOR[LEAGUE[lg]]
    assert fit["league"] == lg
    assert not set(fit["train"]) & set(fit["holdout"])
    chosen = fit["fits"][pp.target]["chosen_on_train"]
    assert (chosen["regression"], chosen["weight"], chosen["rating_sd"]) == (pp.regression, pp.weight, pp.rating_sd)
    # train prefers the conference target in both leagues (men ship it; women defer until k is refit) ...
    ll = {t: fit["fits"][t]["train_log_loss"]["prior"] for t in ("league", "conference")}
    assert ll["conference"] < ll["league"]
    # ... and the holdout confirms it beyond two standard errors, game-clustered and season-level
    # (a conference shifts all its teams at once, so the seasons are the safer unit)
    cml = fit["holdout_conference_minus_league"]
    assert cml["all"]["diff"] + 2 * cml["all"]["se"] < 0
    by = np.array([cml["by_season"][str(s)]["diff"] for s in fit["holdout"]])
    assert by.mean() + 2 * by.std(ddof=1) / np.sqrt(by.size) < 0
    # the women's ship the league target until their pregame calibration is refit with the switch
    assert pp.target == {"mbb": "conference", "wbb": "league"}[lg]


def test_preseason_prior_targets(lg, corpus_2025, prior_2024):
    """The league target is the old rule; the conference target moves only teams in a big-enough conference."""
    from sportsdataverse.mbb.mbb_team_ratings import preseason_prior

    league = LEAGUE[lg]
    prev_sched, prev_box = prior_2024
    eff = raw_game_efficiency(split_season(prev_sched)[0], prev_box)
    teams, prev_teams = college_teams(corpus_2025[0]), college_teams(prev_sched)
    avg = float(eff["off_eff"].mean())
    final = adjust_efficiency(eff, league=league).join(prev_teams.select("team_id"), on="team_id", how="semi")
    lg_prior = preseason_prior(eff, teams, prev_teams, league=league, regression=0.5, target="league")
    old = lg_prior.filter(~pl.col("new_team")).join(final, on="team_id", validate="1:1")
    np.testing.assert_allclose(old["off_dev"].to_numpy(), 0.5 * (old["adj_o"].to_numpy() - avg))
    # every conference too small: the conference target is the league target
    tiny = preseason_prior(
        eff,
        teams,
        prev_teams.with_columns(pl.col("team_id").alias("conference_id")),
        league=league,
        regression=0.5,
        target="conference",
    )
    assert tiny.equals(lg_prior)
    # one conference holding every team: its average is the Division I average, so the league target
    one = prev_teams.with_columns(pl.lit("1").alias("conference_id"))
    same = preseason_prior(eff, teams, one, league=league, regression=0.5, target="conference").join(
        lg_prior, on="team_id", validate="1:1"
    )
    assert same.height == lg_prior.height
    for c in ("off_dev", "def_dev"):
        np.testing.assert_allclose(same[c].to_numpy(), same[f"{c}_right"].to_numpy(), atol=1e-9)
    # regression 0 puts each big-conference team on its conference average, measured from the D-I average
    d1 = float(final["adj_o"].mean())
    zero = preseason_prior(eff, teams, prev_teams, league=league, regression=0.0, target="conference").join(
        final.join(prev_teams.select("team_id", "conference_id"), on="team_id"), on="team_id"
    )
    sizes = zero.group_by("conference_id").agg(pl.len().alias("n"), pl.col("adj_o").mean().alias("m"))
    big = zero.join(sizes, on="conference_id").filter(pl.col("n") >= CONFERENCE_MIN_TEAMS)
    assert big.height > 100
    np.testing.assert_allclose(big["off_dev"].to_numpy(), (big["m"] - d1).to_numpy())
    # a big conference relabelled as the independents keeps the league target
    conf = big.group_by("conference_id").len().sort("len", descending=True)["conference_id"][0]
    relabelled = prev_teams.with_columns(
        pl.when(pl.col("conference_id") == conf)
        .then(pl.lit(ESPN_INDEPENDENTS_ID))
        .otherwise("conference_id")
        .alias("conference_id")
    )
    ind = preseason_prior(eff, teams, relabelled, league=league, regression=0.5, target="conference").join(
        prev_teams.filter(pl.col("conference_id") == conf).select("team_id"), on="team_id", how="semi"
    )
    assert ind.height >= CONFERENCE_MIN_TEAMS
    assert ind.equals(lg_prior.join(ind.select("team_id"), on="team_id", how="semi"))


def test_game_noise_keeps_each_margin_at_margin_sd(lg):
    """The shift's variance comes out of each game's own noise: margin_sd ** 2 overall, floored at a quarter."""
    league = LEAGUE[lg]
    c = get_constants(league)
    tau = rating_shift_sd(np.array([0.0, 4.0, 30.0]), league)
    assert tau[0] > tau[1] > tau[2] > 0  # more games, less rating error
    zero = game_noise_sd(np.zeros(3), np.zeros(3), league)
    np.testing.assert_allclose(zero, c.margin_sd)
    sd = game_noise_sd(tau, tau[::-1], league)
    np.testing.assert_allclose(sd**2 + c.em_scale**2 * (tau**2 + tau[::-1] ** 2), c.margin_sd**2)
    big = game_noise_sd(np.array([1e3]), np.array([1e3]), league)
    np.testing.assert_allclose(big, 0.5 * c.margin_sd)
