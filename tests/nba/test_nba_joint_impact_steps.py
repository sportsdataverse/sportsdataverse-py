"""The further steps of ``nba_joint_impact``, each against the same sum worked out another way, on real rows.

Fixtures (README beside them): ``tests/fixtures/nba_joint_impact_steps`` has 12 regular-season and 2 playoff games of
2023-24 with the team on offense, and the players' heights, draft slots and team changes;
``tests/fixtures/bb_box_prior_v2`` has the first 100 games of 2023-24, box score rows and ages.
"""

from __future__ import annotations

import datetime as dt
from collections import defaultdict
from dataclasses import fields, replace
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest

from sportsdataverse._common.player_war import PTS_PER_WIN, REPLACEMENT_LEVEL
from sportsdataverse.nba.nba_box_prior import BOX_PRIOR_FEATURES, season_gram
from sportsdataverse.nba.nba_joint_impact import (
    CAREER_POSS,
    JOINT_IMPACT_PARAMS,
    JointImpactParams,
    entry_profile,
    joint_impact_forecast,
    joint_impact_season,
)
from sportsdataverse.nba.nba_joint_impact_inputs import free_throw_luck, three_point_luck
from sportsdataverse.nba.nba_joint_impact_steps import (
    BLEND_POSS,
    adjusted_points,
    boosted_box_misses,
    career_blend,
    combine_box_priors,
    estimated_impact,
    fading_rapm,
    impact_wins,
    lineup_context,
    moved_seasons,
)
from sportsdataverse.nba.nba_rapm import RAPM_PENALTY, build_rapm_design

_FX = Path(__file__).resolve().parents[1] / "fixtures"
P = JOINT_IMPACT_PARAMS["00"]
EVERY = replace(
    P,
    luck_share=0.7,
    free_throw_share=0.9,
    context_share=0.4,
    recency_share=0.5,
    playoff_share=0.6,
    box_trust=0.3,
    young_speed=0.2,
    move_speed=0.5,
    entry_draft=2.0,
    entry_age=-0.3,
    entry_height_off=-0.2,
    entry_height_def=0.4,
    projection_share=0.5,
    offense_decline=0.15,
)
OPTIONAL = [f.name for f in fields(JointImpactParams)][13:]  # the last four: test_nba_joint_impact_extras


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(_FX / f"{name}.parquet")


@pytest.fixture(scope="module")
def slice_() -> pl.DataFrame:
    return _read("nba_joint_impact_steps/nba_possessions_2024_slice")


@pytest.fixture(scope="module")
def logs() -> pl.DataFrame:
    return _read("nba_joint_impact_steps/nba_team_games_2024_slice")


@pytest.fixture(scope="module")
def players() -> pl.DataFrame:
    return _read("nba_joint_impact_steps/nba_players")


@pytest.fixture(scope="module")
def ages() -> pl.DataFrame:
    return _read("bb_box_prior_v2/nba_bio_2023_2024").select("player_id", "season", "age")


@pytest.fixture(scope="module")
def rows(slice_, logs) -> pl.DataFrame:
    """The slice with every optional column. The playoff games' plays aren't in the fixture, so they get no luck."""
    plays = {
        2023: _read("nba_joint_impact_inputs/nba_threes_2023"),
        2024: _read("nba_joint_impact_inputs/nba_play_by_play_2024_slice"),
    }
    free = plays | {2023: _read("nba_joint_impact_inputs/nba_free_throws_2023")}
    return free_throw_luck(three_point_luck(lineup_context(slice_, logs), plays, 2024), free, 2024)


@pytest.fixture(scope="module")
def early() -> pl.DataFrame:
    """Twelve other games, taken as the season before: some players of ``rows`` are in them, some are new."""
    poss = _read("bb_box_prior_v2/nba_possessions_2024_slice")
    return poss.filter(pl.col("game_id").is_in(poss["game_id"].unique().sort()[-12:].to_list())).with_columns(
        three_point_luck=pl.lit(0.0),
        free_throw_luck=pl.lit(0.0),
        context_points=pl.lit(0.0),
        recency=pl.lit(1.0),
        playoffs=pl.lit(False),
    )


@pytest.fixture(scope="module")
def box() -> pl.DataFrame:
    """Two real box score ratings: one as the season's, one as what next season's stats would say."""
    panel = _read("bb_box_prior_v2/nba_panel_2022_2023")
    now = panel.filter(pl.col("season") == 2023).select("player_id", o_box_prior="o_target", d_box_prior="d_target")
    then = panel.filter(pl.col("season") == 2022).select("player_id", o_box_next="o_target", d_box_next="d_target")
    one = now.join(then, on="player_id", how="left")
    return pl.concat([one.with_columns(season=pl.lit(y, pl.Int64)) for y in (2023, 2024)])


@pytest.fixture(scope="module")
def two(rows, early, box, ages, players) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    first, before = joint_impact_season(early, box, ages, 2023, params=EVERY, players=players)
    second, after = joint_impact_season(rows, box, ages, 2024, state=before, params=EVERY, players=players)
    return first, before, second, after


def _dense(possessions: pl.DataFrame) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Players, and the design and points per 100 with a defender's column as minus one, row by row.

    A few real rows list a player twice; he counts twice, as in the package's design.
    """
    full = possessions.drop_nulls([f"{s}_player_{i}" for s in ("off", "def") for i in range(1, 6)])
    five = [full.select(f"{s}_player_{i}" for i in range(1, 6)).to_numpy() for s in ("off", "def")]
    ids = np.unique(np.concatenate(five))
    design = np.zeros((full.height, 2 * ids.size))
    for e, (who, sign) in enumerate(zip(five, (1.0, -1.0), strict=True)):
        for c in range(5):
            design[np.arange(full.height), e * ids.size + np.searchsorted(ids, who[:, c])] += sign
    return ids, design, full["points"].to_numpy() * 100.0


def test_home_and_score_by_hand(slice_, logs) -> None:
    got = lineup_context(slice_, logs)
    assert got.columns == [*slice_.columns, "context_points", "recency", "playoffs"]
    assert got.select(slice_.columns).equals(slice_)
    home = {(r["game_id"], r["team_id"]): " vs. " in r["matchup"] for r in logs.iter_rows(named=True)}
    day = {r["game_id"]: dt.date.fromisoformat(str(r["game_date"])[:10]) for r in logs.iter_rows(named=True)}
    score: dict[tuple[str, int], float] = defaultdict(float)
    order = slice_.with_row_index("i").sort("game_id", "period", "possession_number")
    z = np.zeros((slice_.height, 2))
    for r in order.iter_rows(named=True):
        ours = r["game_id"], r["offense_team_id"]
        (theirs,) = [k for k in home if k[0] == ours[0] and k != ours]
        z[r["i"]] = home[ours], np.clip(score[ours] - score[theirs], -30, 30)
        score[ours] += r["points"]
    _, design, points = _dense(slice_)  # every row of the slice has both lineups
    assert len(points) == slice_.height
    # one ridge on players, intercept and the two effects, only the players penalized
    both = np.column_stack([design, np.ones(len(z)), z - z.mean(axis=0)])
    penalty = np.diag(np.r_[np.full(design.shape[1], RAPM_PENALTY["00"]), np.zeros(3)])
    effects = np.linalg.solve(both.T @ both + penalty, both.T @ points)[-2:] / 100
    np.testing.assert_allclose(got["context_points"], (z - z.mean(axis=0)) @ effects, rtol=0, atol=1e-9)
    assert abs(got["context_points"].mean()) < 1e-12
    last = max(day.values())
    want = [0.5 ** ((last - day[g]).days / 365) for g in slice_["game_id"]]
    np.testing.assert_allclose(got["recency"], want, rtol=1e-12)
    assert got["playoffs"].to_list() == [g[2] == "4" for g in slice_["game_id"]]
    assert 0 < got["playoffs"].sum() < got.height


def test_context_in_any_row_order_and_with_a_date(slice_, logs) -> None:
    got = lineup_context(slice_, logs)
    mixed = slice_.with_row_index("i").sample(fraction=1.0, shuffle=True, seed=1)
    again = lineup_context(mixed.drop("i"), logs).with_columns(mixed["i"]).sort("i").drop("i")
    np.testing.assert_allclose(again["context_points"], got["context_points"], rtol=0, atol=1e-9)
    assert again["recency"].equals(got["recency"])
    past = lineup_context(slice_, logs, as_of=dt.date(2023, 1, 1))
    assert (past["recency"] == 1.0).all()  # a later possession is never worth more than one
    frame = lineup_context(slice_, logs, return_as_pandas=True)
    assert isinstance(frame, pd.DataFrame) and frame.shape == (got.height, got.width)
    with pytest.raises(ValueError, match="no date"):
        lineup_context(slice_, logs.filter(pl.col("game_id") != slice_["game_id"][0]))


def test_points_without_the_shares(rows) -> None:
    got = adjusted_points(rows, luck_share=0.75, free_throw_share=0.25, context_share=0.5)
    luck = 0.75 * rows["three_point_luck"] + 0.25 * rows["free_throw_luck"]
    want = rows["points"] - luck - 0.5 * rows["context_points"]
    np.testing.assert_allclose(got["points"], want, rtol=0, atol=1e-12)
    assert got.drop("points").equals(rows.drop("points"))
    bare = rows.drop("three_point_luck", "free_throw_luck", "context_points")
    assert adjusted_points(bare)["points"].to_list() == rows["points"].to_list()
    a, b = season_gram(rows), season_gram(got)
    assert np.array_equal(a.gram, b.gram) and not np.allclose(a.xty, b.xty)


def _belief(before: pl.DataFrame, pids, weight, box, ages, players, p) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Means and covariance of (skill, miss) per side before 2023-24, box prior not yet read, and career possessions."""
    saved = {r["player_id"]: r for r in before.iter_rows(named=True)}
    who = {r["player_id"]: r for r in players.iter_rows(named=True)}
    mean, cov = np.zeros((2, 2, len(pids))), np.zeros((2, 2, 2, len(pids)))
    career = np.zeros(len(pids))
    for i, pid in enumerate(pids):
        listed = ages.filter((pl.col("player_id") == pid) & pl.col("age").is_not_null())
        near = listed.sort((pl.col("season") - 2024).abs(), "season").head(1)
        born = None if near.is_empty() else near["season"][0] - near["age"][0]
        if pid in saved:
            s = saved[pid]
            born = s["birth_season"]
            age = 27 if born is None else 2023 - born
            change = p.drift + p.growth * max(27 - age, 0) - p.decline * max(age - 29, 0)
            late = p.offense_decline * max(age - 30, 0)
            faster = 0.0 if born is None else p.young_speed * min(max((25 - age) / 3, -1), 2)
            faster += p.move_speed * (pid in who and 2024 in who[pid]["moved_seasons"])
            c = p.miss_carry
            for e, side in enumerate("od"):
                mean[e, :, i] = s[f"{side}_skill"] + change - late * (side == "o"), c * s[f"{side}_miss"]
                cov[e, 0, 0, i] = s[f"{side}_skill_var"] + p.season_var * np.exp(faster)
                cov[e, 0, 1, i] = cov[e, 1, 0, i] = c * s[f"{side}_cov"]
                cov[e, 1, 1, i] = c**2 * s[f"{side}_miss_var"] + (1 - c**2) * p.miss_var
            career[i] = s["career_poss"]
            continue
        own = who.get(pid)
        pick = own["draft_pick"] if own else None
        draft = 0.0 if pick is None else 1 - np.log(min(pick, 61)) / np.log(61)
        tall = (own["height_in"] - 79) / 3.5 if own else 0.0
        old = 0.0 if born is None else (2024 - born - 23) / 3
        level = p.entry_level + p.entry_low / (1 + weight[i] / 2000) + p.entry_draft * draft + p.entry_age * old
        for e, h in enumerate((p.entry_height_off, p.entry_height_def)):
            mean[e, 0, i], cov[e, 0, 0, i], cov[e, 1, 1, i] = level + h * tall, p.entry_var, p.miss_var
    return mean, cov, career


def test_every_setting_at_once_is_one_solve(rows, two, box, ages, players) -> None:
    """The second season with every optional setting on, as one Gaussian solve over skills and misses."""
    _, before, second, after = two
    p = EVERY
    regular = rows.filter(~pl.col("playoffs"))
    pids, own, _ = _dense(regular)
    n = pids.size
    weight = np.abs(own).sum(axis=0)[:n] + np.abs(own).sum(axis=0)[n:]
    new = ~np.isin(pids, before["player_id"].to_numpy())
    assert 20 < new.sum() < n - 20
    mean, cov, career = _belief(before, pids, weight, box, ages, players, p)
    info, lin = np.zeros((4 * n, 4 * n)), np.zeros(4 * n)
    prior = {r["player_id"]: r for r in box.filter(pl.col("season") == 2024).iter_rows(named=True)}
    for i, pid in enumerate(pids):
        trust = (((career[i] + weight[i]) / CAREER_POSS + 0.25) / 1.25) ** p.box_trust
        for e, side in enumerate("od"):
            at = [e * n + i, (2 + e) * n + i]
            precise = np.linalg.inv(cov[e, :, :, i])
            info[np.ix_(at, at)] += precise
            lin[at] += precise @ mean[e, :, i]
            if pid in prior:
                noise = p.box_var * trust + p.box_poss_var / weight[i]
                info[np.ix_(at, at)] += 1 / noise
                lin[at] += (prior[pid][f"{side}_box_prior"] - p.box_low / (1 + weight[i] / 2000)) / noise
    ids, design, _ = _dense(rows)  # playoff possessions count too, for the players of the regular season
    keep = np.isin(ids, pids)
    design = design[:, np.r_[keep, keep]]
    points = adjusted_points(rows, luck_share=0.7, free_throw_share=0.9, context_share=0.4)
    y = points["points"].to_numpy() * 100
    w = np.where(rows["playoffs"], p.playoff_share, 1 + p.recency_share * (rows["recency"].to_numpy() - 1))
    x = design - (w @ design) / w.sum()
    y = y - (w @ y) / w.sum()
    noise = (w @ y**2) / w.sum() * p.noise_scale
    info[: 2 * n, : 2 * n] += (x.T * w) @ x / noise
    lin[: 2 * n] += (x.T * w) @ y / noise
    found = np.linalg.solve(info, lin)
    out = np.linalg.inv(info)
    got = after.filter(pl.col("player_id").is_in(pids.tolist())).sort("player_id")
    assert got["player_id"].to_list() == pids.tolist()
    for k, c in enumerate(("o_skill", "d_skill", "o_miss", "d_miss")):
        np.testing.assert_allclose(got[c], found[k * n : (k + 1) * n], rtol=0, atol=1e-7, err_msg=c)
        np.testing.assert_allclose(got[f"{c}_var"], np.diag(out)[k * n : (k + 1) * n], rtol=0, atol=1e-7, err_msg=c)
    np.testing.assert_allclose(got["career_poss"], career + weight)
    assert sorted(second["player_id"]) == pids.tolist()
    assert (second.sort("player_id")["off_poss"] + second.sort("player_id")["def_poss"]).to_list() == weight.tolist()


def test_the_projection_takes_over_part_of_next_seasons_box(rows, two, box, ages, players) -> None:
    _, before, second, _ = two
    still = replace(EVERY, projection_share=0.0)
    other, _ = joint_impact_season(rows, box, ages, 2024, state=before, params=still, players=players)
    assert other.drop("projected_rating").equals(second.drop("projected_rating"))
    j = second.join(other, on="player_id", suffix="_still").join(
        box.filter(pl.col("season") == 2024), on="player_id", how="left"
    )
    change = (pl.col("o_box_next") - pl.col("o_box_prior") + pl.col("d_box_next") - pl.col("d_box_prior")).fill_null(
        0.0
    )
    j = j.select(
        w=pl.col("off_poss") + pl.col("def_poss"),
        got=pl.col("projected_rating") - pl.col("projected_rating_still"),
        want=0.5 * change,
    )
    level = (j["want"] * j["w"]).sum() / j["w"].sum()
    np.testing.assert_allclose(j["got"], j["want"] - level, rtol=0, atol=1e-9)
    with pytest.raises(ValueError, match="o_box_next"):
        joint_impact_season(rows, box.drop("o_box_next"), ages, 2024, state=before, params=EVERY, players=players)


def test_spreads_change_standard_deviations_only(rows, two, box, ages, players) -> None:
    """With the true belief and noise variances other than the filter's, the variance of its estimate, by hand."""
    _, before, second, _ = two
    p = replace(EVERY, belief_spread=2.25, noise_spread=1.6, ahead_spread=1.3)
    got, state = joint_impact_season(rows, box, ages, 2024, state=before, params=p, players=players)
    same = [c for c in got.columns if not c.endswith("_sd")]
    assert got.select(same).equals(second.select(same))
    assert state.equals(two[3])
    assert (got["joint_impact_sd"] > second["joint_impact_sd"]).all()
    every = replace(EVERY, belief_spread=1.7, noise_spread=1.7)
    wide, _ = joint_impact_season(rows, box, ages, 2024, state=before, params=every, players=players)
    np.testing.assert_allclose(wide["joint_impact_sd"] ** 2, 1.7 * second["joint_impact_sd"] ** 2, rtol=1e-9)
    ahead, _ = joint_impact_season(
        rows, box, ages, 2024, state=before, params=replace(EVERY, ahead_spread=1.3), players=players
    )
    np.testing.assert_allclose(ahead["projected_sd"] ** 2, 1.3 * second["projected_sd"] ** 2, rtol=1e-9)
    # one of each: the sum of both parts is the filter's own variance, so (b, n) is a weighted mean of the two
    only_b = replace(EVERY, belief_spread=2.0)
    only_n = replace(EVERY, noise_spread=2.0)
    parts = [
        joint_impact_season(rows, box, ages, 2024, state=before, params=q, players=players)[0]["joint_impact_sd"] ** 2
        - second["joint_impact_sd"] ** 2
        for q in (only_b, only_n)
    ]
    assert all((part > 0).all() for part in parts)
    np.testing.assert_allclose(parts[0] + parts[1], second["joint_impact_sd"] ** 2, rtol=1e-8)
    np.testing.assert_allclose(got["joint_impact_sd"] ** 2, 2.25 * parts[0] + 1.6 * parts[1], rtol=1e-8)


@pytest.mark.parametrize(
    ("share", "column"),
    [
        ("luck_share", "three_point_luck"),
        ("free_throw_share", "free_throw_luck"),
        ("context_share", "context_points"),
        ("recency_share", "recency"),
        ("playoff_share", "playoffs"),
    ],
)
def test_a_share_needs_its_column_and_does_nothing_at_zero(rows, box, ages, share, column) -> None:
    on = replace(P, **{share: 0.5})
    with pytest.raises(ValueError, match=f"{share} is above 0 but the possessions have no {column}"):
        joint_impact_season(rows.drop(column), box, ages, 2024, params=on)
    regular = rows.filter(~pl.col("playoffs"))
    plain = joint_impact_season(
        regular.drop("three_point_luck", "free_throw_luck", "context_points", "recency", "playoffs"), box, ages, 2024
    )[0]
    off = joint_impact_season(rows, box, ages, 2024)[0].sort("player_id")
    for c in ("joint_impact", "joint_impact_sd", "projected_rating"):
        np.testing.assert_allclose(off[c], plain.sort("player_id")[c], rtol=0, atol=1e-9)
    assert not joint_impact_season(rows, box, ages, 2024, params=on)[0].sort("player_id").equals(off)
    with pytest.raises(ValueError, match=rf"{share} must be in \[0, 1\]"):
        replace(P, **{share: 1.5})


@pytest.mark.parametrize("column", ["three_point_luck", "free_throw_luck", "context_points"])
def test_a_hole_in_a_column_that_is_not_used(rows, box, ages, column) -> None:
    shares = {
        "three_point_luck": "luck_share",
        "free_throw_luck": "free_throw_share",
        "context_points": "context_share",
    }
    hole = rows.with_columns(pl.when(pl.int_range(pl.len()) == 7).then(float("nan")).otherwise(column).alias(column))
    for p in (P, replace(P, **{share: 0.5 for c, share in shares.items() if c != column})):
        want = joint_impact_season(rows, box, ages, 2024, params=p)[0]
        assert joint_impact_season(hole, box, ages, 2024, params=p)[0].equals(want)


def test_settings_that_need_players_say_so(rows, two, box, ages, players) -> None:
    before = two[1]
    assert len(OPTIONAL) == 21 and OPTIONAL[13:16] == ["belief_spread", "noise_spread", "ahead_spread"]  # new ones last
    for p, gone in ((replace(P, move_speed=0.5), "moved_seasons"), (replace(P, entry_draft=1.0), "draft_pick")):
        with pytest.raises(ValueError, match=gone):
            joint_impact_season(rows, box, ages, 2024, state=before, params=p)
    with pytest.raises(ValueError, match="twice"):
        joint_impact_season(rows, box, ages, 2024, state=before, params=EVERY, players=pl.concat([players, players]))
    with pytest.raises(ValueError, match="spreads must be positive"):
        replace(P, ahead_spread=0.0)
    with pytest.raises(ValueError, match="count below 0"):
        replace(JOINT_IMPACT_PARAMS["00"], recency_share=0.6, blowout_share=0.5)


def test_entry_profile(ages, players) -> None:
    first = players.filter(pl.col("draft_pick") == 1)["player_id"][0]
    undrafted = players.filter(pl.col("draft_pick").is_null())["player_id"][0]
    got = entry_profile(pl.Series([first, undrafted, 1]), 2024, ages, players)
    assert got["draft"].to_list() == [1.0, 0.0, 0.0]
    tall = dict(players.select("player_id", "height_in").iter_rows())
    assert got["height"].to_list() == pytest.approx([(tall[first] - 79) / 3.5, (tall[undrafted] - 79) / 3.5, 0.0])
    assert got.row(2) == (1, 0.0, 0.0, 0.0)  # nobody known by that id


def test_a_forecast_for_everyone_on_a_roster(two, ages, players) -> None:
    first, _, second, after = two
    ratings = pl.concat([first, second])
    gone = sorted(set(first["player_id"]) - set(second["player_id"]))
    unseen = sorted(set(players["player_id"]) - set(ratings["player_id"]))[:20]
    assert gone and unseen
    who = pl.Series([*second["player_id"], *gone, *unseen, unseen[0]])
    got = joint_impact_forecast(ratings, after, ages, who, params=EVERY, players=players)
    assert got["player_id"].to_list() == who.to_list()[:-1] and (got["season"] == 2025).all()
    assert got.group_by("source").len().sort("source")["len"].to_list() == [len(unseen), second.height, len(gone)]
    rated = got.join(second, on="player_id")
    assert rated["forecast"].equals(rated["projected_rating"])
    # those who sat out: the saved belief a year of aging on, on the scale of the others
    saved = {r["player_id"]: r for r in after.iter_rows(named=True)}

    def carried(pid: int) -> float:
        born = saved[pid]["birth_season"]
        age = 27 if born is None else 2024 - born
        change = EVERY.drift + EVERY.growth * max(27 - age, 0) - EVERY.decline * max(age - 29, 0)
        return saved[pid]["o_skill"] + saved[pid]["d_skill"] + 2 * change - EVERY.offense_decline * max(age - 30, 0)

    w = (second["off_poss"] + second["def_poss"]).to_numpy()
    level = np.average([carried(i) for i in second["player_id"]], weights=w)
    sat = got.filter(pl.col("source") == "returning")
    assert sat["forecast"].to_list() == pytest.approx([carried(i) - level for i in sat["player_id"]], abs=1e-9)
    # newcomers: a ridge on last season's newcomers
    came = second.filter(~pl.col("player_id").is_in(first["player_id"].to_list()))
    wide = came.join(entry_profile(came["player_id"], 2024, ages, players), on="player_id", maintain_order="left")
    x = np.column_stack([np.ones(came.height), wide.select("draft", "age", "height").to_numpy()])
    cw = (came["off_poss"] + came["def_poss"]).to_numpy()
    y = came["joint_impact"].to_numpy()  # already centered
    line = np.linalg.solve((x.T * cw) @ x + np.diag([0, 2e4, 2e4, 2e4]), (x.T * cw) @ y)
    new = got.filter(pl.col("source") == "new")
    z = entry_profile(new["player_id"], 2025, ages, players).select("draft", "age", "height").to_numpy()
    np.testing.assert_allclose(new["forecast"], line[0] + z @ line[1:], rtol=0, atol=1e-8)
    level_only = joint_impact_forecast(ratings, after, ages, who, params=EVERY).filter(pl.col("source") == "new")
    np.testing.assert_allclose(level_only["forecast"], np.average(y, weights=cw), rtol=0, atol=1e-9)
    alone = joint_impact_forecast(second, after, ages, who, params=EVERY, players=players)
    assert alone.filter(pl.col("source") == "new")["forecast"].is_null().all()  # no season of newcomers to learn from
    with pytest.raises(ValueError, match="ratings end in 2023"):
        joint_impact_forecast(first, after, ages, who, params=EVERY)


def test_box_priors_added_up(box) -> None:
    now = box.filter(pl.col("season") == 2024).select("player_id", "season", "o_box_prior", "d_box_prior")
    half = now.with_columns(o_box_prior=pl.col("o_box_prior") / 2).head(200)
    got = combine_box_priors(now, {"a": (half, now), "b": (now, now)}, {"a": 0.5, "b": 3.0})
    want = now["o_box_prior"].to_numpy() * np.where(np.arange(now.height) < 200, 0.75, 1.0)
    np.testing.assert_allclose(got["o_box_prior"], want, rtol=0, atol=1e-12)
    assert got["d_box_prior"].equals(now["d_box_prior"]) and got.columns == now.columns
    assert combine_box_priors(now, {}, {}).equals(now)
    with pytest.raises(ValueError, match="same names"):
        combine_box_priors(now, {"a": (half, now)}, {})
    with pytest.raises(ValueError, match="twice"):
        combine_box_priors(now, {"a": (pl.concat([half, half]), now)}, {"a": 1.0})
    with pytest.raises(ValueError, match="base lists"):
        combine_box_priors(pl.concat([now, now]), {"a": (half, now)}, {"a": 1.0})


def test_trees_read_nobodys_own_rows() -> None:
    panel = _read("bb_box_prior_v2/nba_panel_2022_2023").rename({"o_target": "o_miss", "d_target": "d_miss"})
    now = panel.filter(pl.col("season") == 2023)
    got = boosted_box_misses(panel, now, BOX_PRIOR_FEATURES, season=2024)
    assert got["player_id"].equals(now["player_id"]) and (got["season"] == 2024).all()
    truth = now.select("o_miss", "d_miss").to_numpy()
    for k, c in enumerate(("o_boost", "d_boost")):
        assert np.corrcoef(got[c], truth[:, k])[0, 1] > 0.3  # the raw rating here, so there is a lot to find
    # one player's own results, however wild, don't reach his own number, only others'
    star = now.sort("poss", descending=True)["player_id"][0]
    wild = panel.with_columns(o_miss=pl.when(pl.col("player_id") == star).then(500.0).otherwise("o_miss"))
    other = boosted_box_misses(wild, now, BOX_PRIOR_FEATURES, season=2024)
    at = now["player_id"] == star
    assert other.filter(at).equals(got.filter(at)) and not other.equals(got)
    with pytest.raises(ValueError, match="own season 2023"):
        boosted_box_misses(panel, now, BOX_PRIOR_FEATURES, season=2023)


def test_who_changed_teams() -> None:
    games = _read("nba_stat_memory/player_logs_2013_slice")
    have = games.select(
        "player_id", "team_id", season=pl.lit(2013), game_date=pl.col("game_date").cast(pl.Utf8).str.slice(0, 10)
    )
    one = have["player_id"].unique().sort()[:3].to_list()
    a, b = have.filter(pl.col("player_id") == one[0]), have.filter(pl.col("player_id") == one[1])
    next_ = pl.concat([a.with_columns(team_id=pl.lit(1, pl.Int64)), b]).with_columns(season=pl.lit(2015))
    got = dict(moved_seasons(pl.concat([have, next_])).iter_rows())
    assert got[one[0]] == [2015] and got[one[1]] == [] and got[one[2]] == []
    assert set(got) == set(have["player_id"])


def test_a_fading_plus_minus_is_one_weighted_ridge(rows, early) -> None:
    """Over the single possessions of two seasons, each with its own level, the older one at 0.6."""
    grams = {2023: season_gram(early), 2024: season_gram(rows), 2025: season_gram(early)}
    parts = [_dense(f) for f in (early, rows)]
    ids = np.unique(np.concatenate([part[0] for part in parts]))
    n = ids.size
    left, right = np.diag(np.full(2 * n, 3000.0)), np.zeros(2 * n)
    faded, blocks = np.zeros(n), []
    for (who, design, y), w in zip(parts, (0.6, 1.0), strict=True):
        at = np.searchsorted(ids, who)
        x = np.zeros((len(y), 2 * n))
        x[:, np.r_[at, n + at]] = design
        faded += w * (np.abs(x).sum(axis=0)[:n] + np.abs(x).sum(axis=0)[n:])
        x, y = x - x.mean(axis=0), y - y.mean()
        blocks.append((x, y, w))
        left += w * x.T @ x
        right += w * x.T @ y
    got = fading_rapm(grams, 2024, decay=0.6)
    now = np.searchsorted(ids, parts[1][0])
    assert got["player_id"].to_list() == parts[1][0].tolist()
    coef = np.linalg.solve(left, right)
    np.testing.assert_allclose(got["o_fading_rapm"], coef[now], rtol=0, atol=1e-8)
    np.testing.assert_allclose(got["d_fading_rapm"], coef[n + now], rtol=0, atol=1e-8)
    np.testing.assert_allclose(got["faded_poss"], faded[now], rtol=1e-12)
    # toward a prior: the same ridge on what the prior leaves over
    some = ids[::2]
    prior = pl.DataFrame(
        {"player_id": some, "o_prior": np.linspace(-3, 3, some.size), "d_prior": np.linspace(2, -2, some.size)}
    )
    start = np.zeros(2 * n)
    start[:n][::2], start[n:][::2] = prior["o_prior"], prior["d_prior"]
    right = sum(w * x.T @ (y - x @ start) for x, y, w in blocks)
    coef = start + np.linalg.solve(left, right)
    got = fading_rapm(grams, 2024, decay=0.6, prior=prior)
    np.testing.assert_allclose(got["o_fading_rapm"], coef[now], rtol=0, atol=1e-8)
    np.testing.assert_allclose(got["d_fading_rapm"], coef[n + now], rtol=0, atol=1e-8)
    with pytest.raises(ValueError, match="no sums for 2022"):
        fading_rapm(grams, 2022, decay=0.6)
    with pytest.raises(ValueError, match="decay"):
        fading_rapm(grams, 2024, decay=0.0)


def test_the_blend_trusts_lineups_more_as_a_career_grows(two, rows, early, box) -> None:
    second = two[2]
    court = fading_rapm(
        {2023: season_gram(early), 2024: season_gram(rows.filter(~pl.col("playoffs")))}, 2024, decay=0.6
    )
    got = career_blend(second, court, box, weight=0.15)
    assert got.columns == [*second.columns, "o_career_blend", "d_career_blend"]
    fixed = [c for c in second.columns if c != "projected_rating"]
    assert got.select(fixed).equals(second.select(fixed))
    w = (second["off_poss"] + second["def_poss"]).to_numpy()
    c = second.select("player_id").join(court, on="player_id", how="left", maintain_order="left")
    b = second.select("player_id").join(
        box.filter(pl.col("season") == 2024), on="player_id", how="left", maintain_order="left"
    )
    blend = np.zeros(second.height)
    for s, half in zip("od", BLEND_POSS, strict=True):
        h = c["faded_poss"].to_numpy() / (c["faded_poss"].to_numpy() + half)
        plus = c[f"{s}_fading_rapm"].to_numpy()
        side = (
            h * (plus - np.average(plus, weights=w))
            + (1 - h) * b[f"{s}_box_prior"].cast(pl.Float64).fill_null(np.nan).to_numpy()
        )
        np.testing.assert_allclose(got[f"{s}_career_blend"].fill_null(np.nan), side, rtol=0, atol=1e-9)
        blend += side
    gap = blend - second["joint_impact"].to_numpy()
    has = np.isfinite(gap)
    assert 0 < (~has).sum() < has.size
    gap = np.where(has, gap - np.average(gap[has], weights=w[has]), 0.0)
    np.testing.assert_allclose(got["projected_rating"], second["projected_rating"] + 0.15 * gap, rtol=0, atol=1e-9)
    assert career_blend(second, court, box, weight=0.0)["projected_rating"].equals(second["projected_rating"])
    with pytest.raises(ValueError, match="weight"):
        career_blend(second, court, box, weight=1.5)


def test_estimated_and_actual_side_by_side(two, box) -> None:
    both = pl.concat([two[0], two[2]])
    got = estimated_impact(both, box)
    assert got.select(both.columns).equals(both)
    w = pl.col("off_poss") + pl.col("def_poss")
    known = got.drop_nulls("estimated_impact")
    assert 0 < known.height < got.height
    means = known.group_by("season").agg((pl.col("estimated_impact") * w).sum() / w.sum())
    assert means["estimated_impact"].to_numpy() == pytest.approx(0, abs=1e-9)
    j = known.filter(pl.col("season") == 2024).join(box.filter(pl.col("season") == 2024), on="player_id")
    gap = j["estimated_impact"] - j["o_box_prior"] - j["d_box_prior"]
    assert gap.max() - gap.min() < 1e-9  # the box prior, less one number
    assert np.corrcoef(known["estimated_impact"], known["joint_impact"])[0, 1] > 0.5
    # a player with one side only is left out of both, so the totals still average zero
    starter = known.sort("off_poss")["player_id"][-1]
    one = box.with_columns(o_box_prior=pl.when(pl.col("player_id") != starter).then("o_box_prior"))
    less = estimated_impact(both, one)
    assert less.filter(pl.col("player_id") == starter)["d_estimated_impact"].is_null().all()
    left = less.drop_nulls("estimated_impact").group_by("season")
    for c in ("o_estimated_impact", "d_estimated_impact", "estimated_impact"):
        assert left.agg((pl.col(c) * w).sum() / w.sum())[c].to_numpy() == pytest.approx(0, abs=1e-9)


def test_wins(two, box) -> None:
    got = impact_wins(impact_wins(estimated_impact(two[2], box)), rating="estimated_impact")
    level, points = REPLACEMENT_LEVEL["nba"], PTS_PER_WIN["nba"]
    assert "estimated_impact_wins_sd" not in got.columns
    for r in got.head(20).iter_rows(named=True):
        played = (r["off_poss"] + r["def_poss"]) / 2
        assert r["joint_impact_wins"] == pytest.approx((r["joint_impact"] - level) * played / 100 / points)
        assert r["joint_impact_wins_sd"] == pytest.approx(r["joint_impact_sd"] * played / 100 / points)
    # a league of average players is worth the level of a replacement over every possession, ten at a time
    total = (got["off_poss"] + got["def_poss"]).sum() / 2
    assert got["joint_impact_wins"].sum() == pytest.approx(-level * total / 100 / points)


@pytest.mark.parametrize("name", ["slice_", "early"])
def test_the_design_of_these_tests_is_the_packages(name, request) -> None:
    possessions = request.getfixturevalue(name)
    ids, design, points = _dense(possessions)
    x, y, pids = build_rapm_design(possessions)
    assert ids.tolist() == list(pids)
    sign = np.repeat([1.0, -1.0], ids.size)
    assert np.array_equal(x.toarray() * sign, design) and np.allclose(np.asarray(y) * 100, points)
