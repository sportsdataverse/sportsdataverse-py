"""More steps of ``nba_joint_impact`` (``nba_joint_impact_extras``), each against the same sum worked out by hand.

Fixtures (README beside them): ``tests/fixtures/nba_joint_impact_extras`` has the 14 games of
``nba_joint_impact_steps`` with the clock, 4 preseason games, free throws, goaltending calls and head coaches.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import replace
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_joint_impact import (
    JOINT_IMPACT_PARAMS,
    _enter,
    _equations,
    _roll,
    joint_impact_forecast,
    joint_impact_season,
)
from sportsdataverse.nba.nba_joint_impact_inputs import FREE_THROW_PAD, LUCK_DECAY
from sportsdataverse.nba.nba_joint_impact_extras import (
    GOALTENDING_FEATURES,
    GOALTENDING_PAD,
    coached_seasons,
    free_throw_trip_points,
    game_decided,
    goaltending_rates,
    preseason_forecast,
)

_FX = Path(__file__).resolve().parents[1] / "fixtures"
_LINEUP = [f"{s}_player_{i}" for s in ("off", "def") for i in range(1, 6)]
P = JOINT_IMPACT_PARAMS["00"]


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(_FX / f"{name}.parquet")


@pytest.fixture(scope="module")
def plays() -> dict[int, pl.DataFrame]:
    return {y: _read(f"nba_joint_impact_extras/nba_free_throws_goaltending_{y}_slice") for y in (2023, 2024)}


@pytest.fixture(scope="module")
def every(plays) -> pl.DataFrame:
    rows = game_decided(_read("nba_joint_impact_extras/nba_possessions_2024_slice"))
    return free_throw_trip_points(rows, plays, 2024).with_columns(
        preseason=pl.col("game_id").str.starts_with("001"), playoffs=pl.col("game_id").str.starts_with("004")
    )


@pytest.fixture(scope="module")
def rows(every) -> pl.DataFrame:
    return every.filter(~pl.col("preseason")).drop("preseason")


@pytest.fixture(scope="module")
def ages() -> pl.DataFrame:
    return _read("bb_box_prior_v2/nba_bio_2023_2024").select("player_id", "season", "age")


@pytest.fixture(scope="module")
def box() -> pl.DataFrame:
    panel = _read("bb_box_prior_v2/nba_panel_2022_2023").filter(pl.col("season") == 2023)
    now = panel.select("player_id", o_box_prior="o_target", d_box_prior="d_target")
    return pl.concat([now.with_columns(season=pl.lit(y, pl.Int64)) for y in (2023, 2024)])


@pytest.fixture(scope="module")
def belief(box, ages) -> tuple[pl.DataFrame, pl.DataFrame]:
    """A season before: the last games of another slice of 2023-24, as 2022-23."""
    other = _read("bb_box_prior_v2/nba_possessions_2024_slice")
    last = other["game_id"].unique().sort()[-12:].to_list()
    return joint_impact_season(other.filter(pl.col("game_id").is_in(last)), box, ages, 2023)


def test_how_decided_a_game_is_by_hand(every) -> None:
    score: dict[tuple[str, int], float] = defaultdict(float)
    teams = defaultdict(set)
    for g, t in every.select("game_id", "offense_team_id").iter_rows():
        teams[g].add(t)
    want = np.zeros(every.height)
    for r in every.with_row_index("i").sort("game_id", "period", "possession_number").iter_rows(named=True):
        g, us = r["game_id"], r["offense_team_id"]
        (them,) = teams[g] - {us}
        left = max(r["start_seconds_remaining"] + 720 * max(4 - r["period"], 0), 30)
        want[r["i"]] = 1 - math.exp(-(((score[g, us] - score[g, them]) / (13 * math.sqrt(left / 2880))) ** 2) / 2)
        score[g, us] += r["points"]
    np.testing.assert_allclose(every["decided"], want, rtol=0, atol=1e-12)
    assert every["decided"].min() == 0.0 and every["decided"].max() > 0.999
    mixed = every.drop("decided").with_row_index("i").sample(fraction=1.0, shuffle=True, seed=1)
    assert game_decided(mixed).sort("i")["decided"].to_list() == every["decided"].to_list()


def test_what_the_number_of_a_free_throw_adds(every, plays) -> None:
    made: dict[int, list[float]] = defaultdict(list)
    tries = []
    for r in plays[2023].iter_rows(named=True):
        if "free throw" not in r["action_type"].lower() or r["is_technical"] or r["ft_number"] is None:
            continue
        went_in = float(not r["description"].startswith("MISS"))
        made[r["person_id"]].append(went_in)
        tries.append((r["person_id"], (r["ft_number"], r["ft_attempts"]), went_in))
    assert len(tries) > 10_000
    league = np.mean([t[2] for t in tries])
    pad = FREE_THROW_PAD / LUCK_DECAY  # a season ago counts a little less, so the pad counts more
    over = defaultdict(list)
    for who, number, went_in in tries:
        over[number].append(went_in - (sum(made[who]) + pad * league) / (len(made[who]) + pad))
    effect = {k: float(np.mean(v)) for k, v in over.items()}
    assert effect[1, 2] < -0.01 < 0.01 < effect[2, 2]  # the second of two is the better one
    want: dict[tuple[str, int, int], float] = defaultdict(float)
    for r in plays[2024].iter_rows(named=True):
        kept = "free throw" in r["action_type"].lower() and not r["is_technical"] and r["ft_number"] is not None
        if kept and r["game_id"].startswith("002"):
            want[r["game_id"], r["period"], r["possession_number"]] += effect[r["ft_number"], r["ft_attempts"]]
    keys = every.select("game_id", "period", "possession_number").iter_rows()
    np.testing.assert_allclose(every["trip_points"], [want.get(k, 0.0) for k in keys], rtol=0, atol=1e-12)
    assert (every["trip_points"] != 0).sum() > 100
    assert (every.filter(pl.col("playoffs") | pl.col("preseason"))["trip_points"] == 0).all()
    with pytest.raises(ValueError, match="no season 2025"):
        free_throw_trip_points(every, plays, 2025)


@pytest.mark.parametrize(
    "shares",
    [
        {"trip_share": 0.7},
        {"blowout_share": 0.6},
        {"preseason_share": 0.3},
        {"trip_share": 0.7, "blowout_share": 0.6, "preseason_share": 0.3, "playoff_share": 0.5},
    ],
)
def test_the_equations_of_each_share_by_hand(every, shares) -> None:
    """Weighted, centered sums over the players of the regular season, one row of the design per possession."""
    full = every.drop_nulls(_LINEUP)
    eq = _equations(every)
    n = len(eq.pids)
    usual = full.filter(~pl.col("preseason") & ~pl.col("playoffs"))
    assert eq.pids.tolist() == sorted(set(usual.select(_LINEUP).to_numpy().ravel().tolist()))
    column = {int(i): k for k, i in enumerate(eq.pids)}
    x = np.zeros((full.height, 2 * n))
    for c in _LINEUP:
        side, sign = (0, 1.0) if c.startswith("off") else (n, -1.0)
        for i, who in enumerate(full[c].to_list()):
            if who in column:
                x[i, side + column[who]] += sign
    other = full["playoffs"].to_numpy(), full["preseason"].to_numpy()
    w = 1.0 - shares.get("blowout_share", 0.0) * full["decided"].to_numpy()
    w = np.where(other[0], shares.get("playoff_share", 0.0), np.where(other[1], shares.get("preseason_share", 0.0), w))
    y = 100 * (full["points"] - shares.get("trip_share", 0.0) * full["trip_points"]).to_numpy()
    x, y = x - (w @ x) / w.sum(), y - (w @ y) / w.sum()
    gram, rhs, variance = eq.system(replace(P, **shares))
    np.testing.assert_allclose(gram, (x.T * w) @ x, rtol=0, atol=1e-7)
    np.testing.assert_allclose(rhs, (x.T * w) @ y, rtol=0, atol=1e-5)
    assert variance == pytest.approx((w @ y**2) / w.sum(), rel=1e-10)
    np.testing.assert_array_equal(eq.counts, np.abs(x[:0]).sum(axis=0) + _regular_counts(usual, column, n))


def _regular_counts(usual: pl.DataFrame, column: dict[int, int], n: int) -> np.ndarray:
    counts = np.zeros(2 * n)
    for c in _LINEUP:
        for who in usual[c].to_list():
            counts[column[who] + (0 if c.startswith("off") else n)] += 1.0
    return counts


@pytest.mark.parametrize(
    ("share", "column"),
    [("trip_share", "trip_points"), ("blowout_share", "decided"), ("preseason_share", "preseason")],
)
def test_a_share_needs_its_column_and_does_nothing_at_zero(every, box, ages, share, column) -> None:
    on = replace(P, **{share: 0.5})
    with pytest.raises(ValueError, match=f"{share} is above 0 but the possessions have no {column}"):
        joint_impact_season(every.drop(column), box, ages, 2024, params=on)
    regular = every.filter(~pl.col("preseason") & ~pl.col("playoffs"))
    plain = joint_impact_season(regular.drop("trip_points", "decided", "preseason", "playoffs"), box, ages, 2024)[0]
    off = joint_impact_season(every, box, ages, 2024)[0]
    for c in ("joint_impact", "joint_impact_sd", "projected_rating"):
        np.testing.assert_allclose(off.sort("player_id")[c], plain.sort("player_id")[c], rtol=0, atol=1e-8)
    moved = joint_impact_season(every, box, ages, 2024, params=on)[0].sort("player_id")["joint_impact"]
    assert (moved - off.sort("player_id")["joint_impact"]).abs().max() > 1e-4
    with pytest.raises(ValueError, match=rf"{share} must be in \[0, 1\]"):
        replace(P, **{share: 1.5})


def test_who_starts_under_another_coach() -> None:
    games, coaches = (
        _read(f"nba_joint_impact_extras/{n}") for n in ("nba_first_last_games_2023_2024", "nba_head_coach_runs")
    )
    got = coached_seasons(games, coaches)
    assert got["player_id"].is_unique().all() and set(got["player_id"]) == set(games["player_id"])
    runs = coaches.sort("first_date")
    end, start = {}, {}
    for r in runs.iter_rows(named=True):
        end[r["team_id"], r["season"]] = r["coach_id"]
        start.setdefault((r["team_id"], r["season"]), r["coach_id"])
    line = games.sort("game_date", maintain_order=True)
    for who, seasons in got.iter_rows():
        own = line.filter(pl.col("player_id") == who)
        old, new = (own.filter(pl.col("season") == y)["team_id"].to_list() for y in (2023, 2024))
        changed = bool(old and new) and old[-1] == new[0] and end[old[-1], 2023] != start[new[0], 2024]
        assert seasons == ([2024] if changed else []), who
    assert 40 < got["coached_seasons"].list.len().sum() < 200


def test_a_new_coach_widens_the_belief(rows, belief, box, ages) -> None:
    before = belief[1]
    who = before["player_id"].to_list()[:5]
    players = pl.DataFrame({"player_id": who, "coached_seasons": [[2024]] * 4 + [[2023]]})
    p = replace(P, coach_speed=0.4)
    plain = _roll(before.drop("league_id"), 2024, P).sort("player_id")
    fast = _roll(before.drop("league_id"), 2024, p, {"coach_speed": who[:4]}).sort("player_id")
    extra = np.where(plain["player_id"].is_in(who[:4]), (math.exp(0.4) - 1), 0.0)
    for side in "od":
        added = (fast[f"{side}_skill_var"] - plain[f"{side}_skill_var"]).to_numpy()
        assert np.allclose(added, extra * added.max() / (math.exp(0.4) - 1), atol=1e-12) and added.max() > 0
    got = joint_impact_season(rows, box, ages, 2024, state=before, params=p, players=players)[0]
    assert not got.equals(joint_impact_season(rows, box, ages, 2024, state=before)[0])
    with pytest.raises(ValueError, match="coach_speed needs players= with coached_seasons"):
        joint_impact_season(rows, box, ages, 2024, state=before, params=p, players=players.drop("coached_seasons"))


def test_offense_ages_faster_past_thirty(belief) -> None:
    """``offense_decline`` takes its amount off the offense for each year over 30, and touches nothing else."""
    before = belief[1].drop("league_id")
    p = replace(P, offense_decline=0.2)
    plain, late = (_roll(before, 2024, q).sort("player_id") for q in (P, p))
    age = (2023 - plain["birth_season"]).fill_null(27.0).to_numpy()  # no listed age: no growth or decline
    over = np.clip(age - 30, 0, None)
    assert (over > 0).sum() >= 10 and (over == 0).sum() >= 10
    np.testing.assert_allclose((plain["o_skill"] - late["o_skill"]).to_numpy(), 0.2 * over, rtol=0, atol=1e-12)
    assert late.drop("o_skill").equals(plain.drop("o_skill"))
    assert _roll(before, 2024, replace(P, offense_decline=0.0)).sort("player_id").equals(plain)
    # a season skipped: a year older in the second
    plain, late = (_roll(before, 2025, q).sort("player_id") for q in (P, p))
    both = 0.2 * (over + np.clip(age - 29, 0, None))
    np.testing.assert_allclose((plain["o_skill"] - late["o_skill"]).to_numpy(), both, rtol=0, atol=1e-12)


def test_goaltending_rates_by_hand(plays) -> None:
    calls = plays[2024]
    regular = calls.filter(pl.col("game_id").str.starts_with("002"))
    poss = _read("bb_box_prior_v2/nba_possessions_2024_slice")
    on_offense = poss.unpivot([f"off_player_{i}" for i in range(1, 6)], index="game_id", value_name="player_id")
    games = on_offense.drop_nulls().group_by("player_id", "game_id").agg(pts_n=pl.len())
    got = goaltending_rates(calls, games)
    assert got.columns == ["player_id", *GOALTENDING_FEATURES]
    n = defaultdict(float)
    for who, poss in games.select("player_id", "pts_n").iter_rows():
        n[who] += poss
    for c, name in zip(GOALTENDING_FEATURES, ("defensive goaltending", "offensive goaltending"), strict=True):
        count = {who: 0 for who in n}
        for who, kind in regular.select("person_id", "sub_type").iter_rows():
            if who in count and (kind or "").lower() == name:
                count[who] += 1
        rate = sum(count.values()) / sum(n.values())
        want = [100 * ((count[i] + GOALTENDING_PAD * rate) / (n[i] + GOALTENDING_PAD) - rate) for i in got["player_id"]]
        np.testing.assert_allclose(got[c], want, rtol=0, atol=1e-12)
    assert got["def_goaltends"].n_unique() > 3


def test_a_forecast_that_has_read_the_preseason(every, belief, ages) -> None:
    """The gain is one Gaussian update of the belief by the preseason's weighted rows."""
    ratings, state = belief
    forecast = joint_impact_forecast(ratings, state, ages, _everyone(every))
    early = every.filter(pl.col("preseason")).drop("preseason", "playoffs")
    p = replace(P, preseason_share=0.25)
    assert preseason_forecast(forecast, state, early, ages).equals(forecast)
    got = preseason_forecast(forecast, state, early, ages, params=p)
    assert got.drop("forecast").equals(forecast.drop("forecast"))
    marked = every.filter(pl.col("preseason"))  # the mark of a season's rows changes nothing here
    assert preseason_forecast(forecast, state, marked, ages, params=p).equals(got)
    gain = dict(zip(got["player_id"], (got["forecast"] - forecast["forecast"]).to_list(), strict=True))
    seen = set(early.select(_LINEUP).to_numpy().ravel().tolist())
    rated = set(forecast.filter(pl.col("forecast").is_not_null())["player_id"])  # one season says nothing of newcomers
    assert {i for i, g in gain.items() if g} == seen & rated and len(seen & rated) > 20
    twice = preseason_forecast(forecast, state, early, ages, params=replace(P, preseason_share=0.5))
    a = np.array([gain[i] or 0.0 for i in got["player_id"]])
    b = (twice["forecast"] - forecast["forecast"]).fill_null(0.0).to_numpy()
    assert np.abs(b).sum() > np.abs(a).sum() > 0
    # information form of the same update: precision of the belief plus a quarter of the rows over their variance
    eq = _equations(early)
    n = len(eq.pids)
    gram, rhs, variance = eq.system(P)
    noise = variance * P.noise_scale
    full = _enter(_roll(state.drop("league_id"), 2024, P), eq.pids, eq.counts[:n] + eq.counts[n:], 2024, ages, P, None)
    full = pl.DataFrame({"player_id": eq.pids}).join(full, on="player_id", how="left", maintain_order="left")
    said = full.join(forecast.select("player_id", "forecast"), on="player_id", how="left", maintain_order="left")
    half = (said["forecast"] - said["o_skill"] - said["d_skill"]) / 2
    half = half.fill_null(half.mean()).to_numpy()  # a player without a forecast starts as far off as the others
    mean = np.concatenate([said["o_skill"].to_numpy() + half, said["d_skill"].to_numpy() + half])
    precise = np.diag(1 / np.concatenate([said["o_skill_var"].to_numpy(), said["d_skill_var"].to_numpy()]))
    after = np.linalg.solve(precise + 0.25 * gram / noise, precise @ mean + 0.25 * rhs / noise)
    want = (after - mean)[:n] + (after - mean)[n:]
    at = [k for k, i in enumerate(eq.pids) if gain[int(i)] is not None]
    np.testing.assert_allclose([gain[int(eq.pids[k])] for k in at], want[at], rtol=0, atol=1e-8)


def test_seasons_without_a_free_throw(every, plays) -> None:
    """An earlier season without one is as good as none; without any the effect is 0."""
    none = {y: p.filter(~pl.col("action_type").str.to_lowercase().str.contains("free throw")) for y, p in plays.items()}
    assert all(p.height for p in none.values())  # the slices' goaltending plays
    got = free_throw_trip_points(every, {2023: none[2023], 2024: plays[2024]}, 2024)
    assert got.equals(free_throw_trip_points(every, {2024: plays[2024]}, 2024)) and (got["trip_points"] != 0).any()
    assert (free_throw_trip_points(every, none, 2024)["trip_points"] == 0.0).all()


def test_games_that_were_over_say_nothing(rows, belief, box, ages) -> None:
    """With only possessions of weight 0 a rating is its prior: what one possession of hardly any weight leaves too."""
    over = rows.filter(~pl.col("playoffs")).with_columns(decided=pl.lit(1.0))
    p = replace(P, blowout_share=1.0)
    gram, rhs, _ = _equations(over).system(p)
    assert not gram.any() and not rhs.any()
    got, _ = joint_impact_season(over, box, ages, 2024, state=belief[1], params=p)
    nearly, _ = joint_impact_season(
        over.with_columns(decided=pl.lit(1.0 - 1e-9)), box, ages, 2024, state=belief[1], params=p
    )
    both = got.join(nearly, on="player_id", suffix="_nearly")
    assert both.height == got.height > 100
    for c in ("joint_impact", "joint_impact_sd"):
        np.testing.assert_allclose(both[c], both[f"{c}_nearly"], rtol=0, atol=1e-5)


def test_a_preseason_of_one_possession_and_a_forecast_of_nobody(every, belief, ages) -> None:
    ratings, state = belief
    early = every.filter(pl.col("preseason")).drop_nulls(_LINEUP)
    p = replace(P, preseason_share=0.25)
    forecast = joint_impact_forecast(ratings, state, ages, _everyone(every))
    got = preseason_forecast(forecast, state, early.head(1), ages, params=p)
    np.testing.assert_allclose(got["forecast"].drop_nulls(), forecast["forecast"].drop_nulls(), rtol=0, atol=1e-12)
    nobody = joint_impact_forecast(ratings, state, ages, [])
    assert nobody.is_empty() and preseason_forecast(nobody, state, early, ages, params=p).equals(nobody)


def _everyone(every: pl.DataFrame) -> pl.Series:
    return pl.Series(sorted(set(every.drop_nulls(_LINEUP).select(_LINEUP).to_numpy().ravel().tolist())))
