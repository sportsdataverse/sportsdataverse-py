"""``nba_joint_impact`` on the real 2023-24 possessions slice, against the same model solved in one piece.

Fixture: ``tests/fixtures/bb_box_prior_v2`` (README there): the first 100 regular-season games of 2023-24, a real
prior (the 2022-23 career-target rows, read here as the box prior) and the players' listed ages. Two seasons are the
slice's first and second 50 games.
"""

from __future__ import annotations

import json
from dataclasses import asdict, replace
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest

from sportsdataverse.nba.nba_joint_impact import (
    JOINT_IMPACT_FULL_PARAMS,
    JOINT_IMPACT_OPTIONAL_PARAMS,
    JOINT_IMPACT_PARAMS,
    JOINT_IMPACT_SCHEMA,
    JOINT_IMPACT_STATE_SCHEMA,
    JointImpactParams,
    joint_impact_season,
    nba_joint_impact,
)
from sportsdataverse.nba.nba_joint_impact_steps import FULL_BLEND, FULL_BOX_AMOUNTS
from sportsdataverse.nba.nba_rapm import build_rapm_design
from sportsdataverse.nba.nba_reml_rapm import nba_reml_rapm

_FX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_box_prior_v2"
_TOOL = Path(__file__).resolve().parents[2] / "tools" / "models" / "joint_impact"
P = JOINT_IMPACT_PARAMS["00"]
VARIANCES = ("season_var", "noise_scale", "miss_var", "box_var", "box_poss_var", "entry_var")


@pytest.fixture(scope="module")
def poss() -> pl.DataFrame:
    return pl.read_parquet(_FX / "nba_possessions_2024_slice.parquet")


@pytest.fixture(scope="module")
def halves(poss: pl.DataFrame) -> dict[int, pl.DataFrame]:
    first = poss["game_id"].unique().sort()[:50]
    return {2023: poss.filter(pl.col("game_id").is_in(first)), 2024: poss.filter(~pl.col("game_id").is_in(first))}


@pytest.fixture(scope="module")
def box() -> pl.DataFrame:
    pan = pl.read_parquet(_FX / "nba_panel_2022_2023.parquet").filter(pl.col("season") == 2023)
    one = pan.select("player_id", o_box_prior="o_target", d_box_prior="d_target")
    return pl.concat([one.with_columns(season=pl.lit(y, dtype=pl.Int64)) for y in (2023, 2024)])


@pytest.fixture(scope="module")
def ages() -> pl.DataFrame:
    return pl.read_parquet(_FX / "nba_bio_2023_2024.parquet").select("player_id", "season", "age")


def test_one_season_is_the_whole_model_solved_at_once(poss, box, ages) -> None:
    """Box prior first, then lineups, must equal one Gaussian solve over both with skill and miss as 4P unknowns."""
    ratings, state = joint_impact_season(poss, box, ages, 2024)
    X, y, pids = build_rapm_design(poss)
    n = len(pids)
    counts = np.asarray(X.sum(axis=0)).ravel()
    w = counts[:n] + counts[n:]
    low = 1 / (1 + w / 2000)
    # unknowns: offense skill, defense skill, offense miss, defense miss
    prior_var = np.repeat([P.entry_var, P.entry_var, P.miss_var, P.miss_var], n)
    prior_mean = np.concatenate([np.tile(P.entry_level + P.entry_low * low, 2), np.zeros(2 * n)])
    info, lin = np.diag(1 / prior_var), prior_mean / prior_var
    read = pl.DataFrame({"player_id": pids}).join(
        box.filter(pl.col("season") == 2024), on="player_id", how="left", maintain_order="left"
    )
    for e, c in enumerate(("o_box_prior", "d_box_prior")):
        for i, v in enumerate(read[c].to_list()):
            if v is None:
                continue
            at, noise = [e * n + i, (2 + e) * n + i], P.box_var + P.box_poss_var / w[i]
            info[np.ix_(at, at)] += 1 / noise
            lin[at] += (v - P.box_low * low[i]) / noise
    design = np.hstack([X.toarray()[:, :n], -X.toarray()[:, n:]])
    points = y * 100
    noise = points.var() * P.noise_scale
    centered = design - design.mean(axis=0)
    info[: 2 * n, : 2 * n] += centered.T @ centered / noise
    lin[: 2 * n] += centered.T @ (points - points.mean()) / noise
    cov = np.linalg.inv(info)
    mean = cov @ lin

    s = state.sort("player_id")
    assert s["player_id"].to_list() == pids
    for k, col in enumerate(("o_skill", "d_skill", "o_miss", "d_miss")):
        assert np.abs(s[col].to_numpy() - mean[k * n : (k + 1) * n]).max() < 1e-7
    for k, col in enumerate(("o_skill_var", "d_skill_var", "o_miss_var", "d_miss_var")):
        assert np.abs(s[col].to_numpy() - np.diag(cov)[k * n : (k + 1) * n]).max() < 1e-7
    at = np.arange(n)
    assert np.abs(s["o_cov"].to_numpy() - cov[at, 2 * n + at]).max() < 1e-7
    total = cov[at, at] + cov[n + at, n + at] + 2 * cov[at, n + at]
    assert np.abs(ratings.sort("player_id")["joint_impact_sd"].to_numpy() - np.sqrt(total)).max() < 1e-7


def test_without_memory_or_miss_it_is_the_fixed_penalty_ridge(poss, box, ages) -> None:
    """A newcomer known only by an exact-width box prior is nba_reml_rapm's player at that one penalty."""
    have = box.filter(pl.col("season") == 2024)
    zero = pl.DataFrame({"player_id": build_rapm_design(poss)[2]}).join(have, on="player_id", how="left")
    full = zero.with_columns(pl.col("o_box_prior", "d_box_prior").fill_null(0.0), season=pl.lit(2024, dtype=pl.Int64))
    p = replace(P, miss_var=1e-9, entry_var=1e7, box_var=4.0, box_poss_var=1e-9, box_low=0.0, noise_scale=1.0)
    mine, _ = joint_impact_season(poss, full, ages, 2024, params=p)
    lam = float((build_rapm_design(poss)[1] * 100).var()) / 4.0
    prior = {i: (o, d) for i, o, d in full.select("player_id", "o_box_prior", "d_box_prior").iter_rows()}
    theirs = nba_reml_rapm(poss, prior, lambdas=(lam, lam))
    j = mine.join(theirs, on="player_id", validate="1:1")
    assert j.height == mine.height
    for a, b in (("o_joint_impact", "o_reml_rapm"), ("d_joint_impact", "d_reml_rapm")):
        gap = (j[a] - j[b]).to_numpy()
        assert np.ptp(gap) < 1e-4  # one constant apart: nba_joint_impact is centered


def test_ratings_are_centered_and_the_sides_add_up(halves, box, ages) -> None:
    out = nba_joint_impact(halves, box, ages)
    assert out.schema == pl.Schema(JOINT_IMPACT_SCHEMA)
    assert out["season"].unique().sort().to_list() == [2023, 2024]
    w = pl.col("off_poss") + pl.col("def_poss")
    means = out.group_by("season").agg(
        (pl.col(c) * w).sum() / w.sum() for c in ("o_joint_impact", "d_joint_impact", "projected_rating")
    )
    assert means.drop("season").to_numpy() == pytest.approx(0, abs=1e-9)
    assert (out["o_joint_impact"] + out["d_joint_impact"] - out["joint_impact"]).abs().max() < 1e-12
    assert (out["projected_sd"] > out["joint_impact_sd"]).all()
    pdf = nba_joint_impact(halves, box, ages, return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame)
    assert pdf.shape == (out.height, out.width)


def test_a_saved_belief_gives_the_same_second_season(halves, box, ages, tmp_path) -> None:
    both = nba_joint_impact(halves, box, ages)
    first, state = joint_impact_season(halves[2023], box, ages, 2023)
    assert state.schema == pl.Schema(JOINT_IMPACT_STATE_SCHEMA)
    state.write_parquet(tmp_path / "belief.parquet")
    second, after = joint_impact_season(
        halves[2024], box, ages, 2024, state=pl.read_parquet(tmp_path / "belief.parquet")
    )
    assert pl.concat([first, second]).equals(both)
    alone, _ = joint_impact_season(halves[2024], box, ages, 2024)
    assert not alone.equals(second)
    # who didn't play the second season stays in the belief, a year older and less sure
    gone = state.join(second, on="player_id", how="anti").join(after, on="player_id", suffix="_after")
    assert gone.height > 0
    assert (gone["o_skill_var_after"] - gone["o_skill_var"]).to_numpy() == pytest.approx(P.season_var)
    assert (gone["o_miss_after"] - gone["o_miss"] * P.miss_carry).abs().max() < 1e-12


def test_a_belief_saved_before_careers_were_counted(halves, box, ages) -> None:
    """Only ``box_trust`` reads career possessions, so other settings take an older saved belief as it is."""
    _, state = joint_impact_season(halves[2023], box, ages, 2023)
    old = state.drop("career_poss")
    want, _ = joint_impact_season(halves[2024], box, ages, 2024, state=state)
    got, after = joint_impact_season(halves[2024], box, ages, 2024, state=old)
    assert got.equals(want)
    carried = after.join(state, on="player_id", how="semi")["career_poss"]
    assert carried.len() == state.height and carried.is_nan().all()  # not a count that starts late
    with pytest.raises(ValueError, match="career_poss"):
        joint_impact_season(halves[2024], box, ages, 2024, state=old, params=replace(P, box_trust=0.1))


def test_a_skipped_season_only_ages_the_players(halves, box, ages) -> None:
    _, state = joint_impact_season(halves[2023], box, ages, 2023)
    none = halves[2024].clear()
    empty, rolled = joint_impact_season(none, box, ages, 2024, state=state)
    assert empty.is_empty() and empty.schema == pl.Schema(JOINT_IMPACT_SCHEMA)
    assert rolled["season"].unique().to_list() == [2024]
    later = box.with_columns(pl.col("season") + 1)
    a, _ = joint_impact_season(halves[2024], later, ages, 2025, state=rolled)
    b, _ = joint_impact_season(halves[2024], later, ages, 2025, state=state)
    assert a.equals(b)


def test_an_empty_season_is_aged_with_the_settings_of_the_other_seasons(halves, box, ages) -> None:
    """WNBA ids: a season without rows can't name its league, and must not fall back to the NBA's settings."""
    wnba = {y: p.with_columns(game_id=pl.lit("10") + pl.col("game_id").str.slice(2)) for y, p in halves.items()}
    gap = {2023: wnba[2023], 2024: wnba[2024].clear(), 2025: wnba[2024]}
    out = nba_joint_impact(gap, box, ages)
    assert out.equals(nba_joint_impact(gap, box, ages, params=JOINT_IMPACT_PARAMS["10"]))
    assert not out.equals(nba_joint_impact(gap, box, ages, params=P))
    with pytest.raises(ValueError, match="one league at a time"):
        nba_joint_impact({2023: halves[2023], 2024: wnba[2024]}, box, ages)


def test_young_players_are_projected_to_gain_on_old_ones(halves, box, ages) -> None:
    out, state = joint_impact_season(halves[2024], box, ages, 2024)
    j = out.join(state.select("player_id", age=2024 - pl.col("birth_season")), on="player_id").with_columns(
        change=pl.col("projected_rating") - pl.col("joint_impact")
    )
    by = {a: j.filter(pl.col("age") == a)["change"].mean() for a in (21, 28, 35)}
    assert by[21] - by[28] == pytest.approx(2 * 6 * P.growth)
    assert by[28] - by[35] == pytest.approx(2 * 6 * P.decline)


def test_a_player_without_an_age_gets_no_growth_or_decline(halves, box, ages) -> None:
    known, state = joint_impact_season(halves[2024], box, ages.clear(), 2024)
    assert state["birth_season"].null_count() == state.height == known.height
    assert (known["projected_rating"] - known["joint_impact"]).abs().max() < 1e-9
    _, later = joint_impact_season(halves[2024].clear(), box, ages, 2025, state=state)
    assert later["birth_season"].null_count() == later.height  # a season without games looks nobody up


def test_one_factor_on_every_variance_moves_only_the_standard_deviations(halves, box, ages) -> None:
    """Why the fit can't set that factor (JOINT_IMPACT_PARAMS)."""
    wide = replace(P, **{n: getattr(P, n) * 4 for n in VARIANCES})
    a, b = nba_joint_impact(halves, box, ages), nba_joint_impact(halves, box, ages, params=wide)
    j = a.join(b, on=["player_id", "season"], suffix="_wide", validate="1:1")
    for c in ("o_joint_impact", "d_joint_impact", "projected_rating"):
        assert (j[c] - j[f"{c}_wide"]).abs().max() < 1e-8
    for c in ("joint_impact_sd", "projected_sd"):
        assert (j[c] * 2 - j[f"{c}_wide"]).abs().max() < 1e-8


def test_nothing_to_rate_and_bad_input(halves, box, ages) -> None:
    ratings, state = joint_impact_season(halves[2023].clear(), box, ages, 2023)
    assert ratings.is_empty() and state.is_empty()
    assert state.schema == pl.Schema(JOINT_IMPACT_STATE_SCHEMA)
    again, _ = joint_impact_season(halves[2024], box, ages, 2024, state=state)
    assert again.equals(joint_impact_season(halves[2024], box, ages, 2024)[0])
    assert nba_joint_impact({}, box, ages).schema == pl.Schema(JOINT_IMPACT_SCHEMA)
    _, state = joint_impact_season(halves[2023], box, ages, 2023)
    with pytest.raises(ValueError, match="before 2023"):
        joint_impact_season(halves[2023], box, ages, 2023, state=state)
    with pytest.raises(ValueError, match="state is from league"):
        joint_impact_season(halves[2024], box, ages, 2024, state=state.with_columns(league_id=pl.lit("10")))
    with pytest.raises(ValueError, match="twice"):
        joint_impact_season(halves[2023], pl.concat([box, box]), ages, 2023)
    with pytest.raises(ValueError, match="league"):
        joint_impact_season(halves[2023], box, ages, 2023, league_id="10")
    g_league = halves[2023].with_columns(game_id=pl.lit("20") + pl.col("game_id").str.slice(2))
    with pytest.raises(ValueError, match="no settings are fitted for league 20"):
        joint_impact_season(g_league, box, ages, 2023)
    assert joint_impact_season(g_league, box, ages, 2023, params=P)[0].height > 0
    with pytest.raises(ValueError, match="miss_carry"):
        replace(P, miss_carry=1.0)
    with pytest.raises(ValueError, match="positive"):
        replace(P, box_var=0.0)


@pytest.mark.parametrize(("league", "league_id"), [("nba", "00"), ("wnba", "10")])
def test_the_settings_are_the_fitted_ones(league: str, league_id: str) -> None:
    saved = json.loads((_TOOL / f"result_{league}.json").read_text(encoding="utf-8"))
    settings = asdict(JOINT_IMPACT_PARAMS[league_id])
    assert len(saved["settings"]) == 13
    off = asdict(JointImpactParams(**saved["settings"]))
    assert {n: settings.pop(n) for n in saved["settings"]} == pytest.approx(saved["settings"])
    assert settings == {n: off[n] for n in settings}  # every optional step is off


def test_the_optional_settings_are_the_fitted_ones() -> None:
    saved = json.loads((_TOOL / "result_nba_optional.json").read_text(encoding="utf-8"))
    settings = asdict(JOINT_IMPACT_OPTIONAL_PARAMS)
    off = asdict(JointImpactParams(**saved["settings"]))
    assert {n: settings.pop(n) for n in saved["settings"]} == pytest.approx(saved["settings"])
    assert settings == {n: off[n] for n in settings}


def test_the_settings_of_every_step_are_the_fitted_ones() -> None:
    saved = json.loads((_TOOL / "result_nba_every_step.json").read_text(encoding="utf-8"))
    assert JOINT_IMPACT_FULL_PARAMS == JointImpactParams(**saved["settings"])  # newer settings stay at 0
    assert FULL_BOX_AMOUNTS == saved["box_amounts"]
    assert FULL_BLEND == saved["blend"]
