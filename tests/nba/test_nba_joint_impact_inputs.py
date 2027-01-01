"""The three optional inputs of ``nba_joint_impact``, on real rows (``tests/fixtures/nba_joint_impact_inputs``)."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest

from sportsdataverse.nba import nba_joint_impact_inputs as inputs
from sportsdataverse.nba.nba_joint_impact import JOINT_IMPACT_PARAMS, joint_impact_season
from sportsdataverse.nba.nba_joint_impact_inputs import free_throw_luck, three_point_luck, tracking_box_prior

_FX = Path(__file__).resolve().parents[1] / "fixtures" / "nba_joint_impact_inputs"
P = JOINT_IMPACT_PARAMS["00"]


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(_FX / f"{name}.parquet")


@pytest.fixture(scope="module")
def poss() -> pl.DataFrame:
    return _read("nba_possessions_2024_slice")


@pytest.fixture(scope="module")
def plays() -> dict[int, pl.DataFrame]:
    return {2023: _read("nba_threes_2023"), 2024: _read("nba_play_by_play_2024_slice")}


@pytest.fixture(scope="module")
def season() -> dict[str, pl.DataFrame]:
    return {
        "box_prior": _read("nba_box_prior_2016_2019"),
        "tracking": _read("nba_tracking_value_2016_2019"),
        "hustle": _read("nba_stats_hustle_2016_2019"),
        "targets": _read("nba_career_target_2016_2018"),
    }


@pytest.fixture(scope="module")
def box(poss: pl.DataFrame) -> pl.DataFrame:
    """The 2018-19 box priors of whoever is in the slice: real numbers, one season's worth."""
    ids = pl.concat([poss[c].alias("player_id") for c in poss.columns if "_player_" in c]).unique()
    return (
        _read("nba_box_prior_2016_2019")
        .filter((pl.col("season") == 2019) & pl.col("player_id").is_in(ids.to_list()))
        .with_columns(season=pl.lit(2024, dtype=pl.Int64))
    )


@pytest.fixture(scope="module")
def ages() -> pl.DataFrame:
    bio = pl.read_parquet(_FX.parent / "bb_box_prior_v2" / "nba_bio_2023_2024.parquet")
    return bio.select("player_id", "season", "age")


def test_luck_is_points_less_what_the_shooters_usually_get(poss, plays) -> None:
    """Every possession, counted play by play."""
    made: dict[int, float] = defaultdict(float)
    taken: dict[int, float] = defaultdict(float)
    shots, hits, of_possession = 0, 0, defaultdict(list)
    for year, weight in ((2023, 0.6), (2024, 1.0)):
        for r in plays[year].iter_rows(named=True):
            if r["game_id"][2] != "2" or not r["is_field_goal"] or r["shot_value"] != 3:
                continue
            made[r["person_id"]] += weight * r["is_made_shot"]
            taken[r["person_id"]] += weight
            if year == 2024:
                shots, hits = shots + 1, hits + r["is_made_shot"]
                of_possession[r["game_id"], r["period"], r["possession_number"]].append(r)
    want = []
    for r in poss.iter_rows(named=True):
        luck = 0.0
        for s in of_possession[r["game_id"], r["period"], r["possession_number"]]:
            i = s["person_id"]
            luck += 3 * (s["is_made_shot"] - (made[i] + 250 * hits / shots) / (taken[i] + 250))
        want.append(luck)
    got = three_point_luck(poss, plays, 2024)
    assert got.drop("three_point_luck").equals(poss)
    assert got["three_point_luck"].to_numpy() == pytest.approx(np.array(want), abs=1e-12)
    assert (got["three_point_luck"] != 0).sum() > 700


@pytest.fixture(scope="module")
def free(plays: dict[int, pl.DataFrame]) -> dict[int, pl.DataFrame]:
    return {2023: _read("nba_free_throws_2023"), 2024: plays[2024]}


def test_free_throw_luck_counted_by_hand(poss, free) -> None:
    """Every possession, free throw by free throw; what was scored is read from the running total in the text."""
    made: dict[int, float] = defaultdict(float)
    taken: dict[int, float] = defaultdict(float)
    of_possession = defaultdict(list)
    shots, hits = 0, 0
    for year, weight in ((2023, 0.6), (2024, 1.0)):
        for r in free[year].iter_rows(named=True):
            if r["game_id"][2] != "2" or r["action_type"] != "Free Throw":
                continue
            good = r["description"].endswith("PTS)")
            assert good != r["description"].startswith("MISS ")
            made[r["person_id"]] += weight * good
            taken[r["person_id"]] += weight
            if year == 2024:
                shots, hits = shots + 1, hits + good
                of_possession[r["game_id"], r["period"], r["possession_number"]].append((r["person_id"], good))
    want = [
        sum(
            good - (made[i] + 25 * hits / shots) / (taken[i] + 25)
            for i, good in of_possession[r["game_id"], r["period"], r["possession_number"]]
        )
        for r in poss.iter_rows(named=True)
    ]
    got = free_throw_luck(poss, free, 2024)
    assert got.drop("free_throw_luck").equals(poss)
    assert got["free_throw_luck"].to_numpy() == pytest.approx(np.array(want), abs=1e-12)
    assert (got["free_throw_luck"] != 0).sum() > 200
    assert not free_throw_luck(poss, {2024: free[2024]}, 2024).equals(got)
    assert isinstance(free_throw_luck(poss, free, 2024, return_as_pandas=True), pd.DataFrame)
    with pytest.raises(ValueError, match="no regular-season free throw in 2024"):
        free_throw_luck(poss, {2024: free[2024].filter(pl.col("game_id").str.starts_with("001"))}, 2024)


def test_luck_never_reads_a_later_season(poss, plays) -> None:
    now = three_point_luck(poss, {2024: plays[2024]}, 2024)
    assert three_point_luck(poss, {2024: plays[2024], 2025: plays[2023]}, 2024).equals(now)
    assert not three_point_luck(poss, plays, 2024).equals(now)
    assert isinstance(three_point_luck(poss, plays, 2024, return_as_pandas=True), pd.DataFrame)


def test_luck_needs_the_season_and_its_threes(poss, plays) -> None:
    with pytest.raises(ValueError, match="no season 2024"):
        three_point_luck(poss, {2023: plays[2023]}, 2024)
    preseason = plays[2024].filter(pl.col("game_id").str.starts_with("001"))
    assert preseason.height > 100
    with pytest.raises(ValueError, match="no regular-season three"):
        three_point_luck(poss, {2024: preseason}, 2024)


def test_a_share_of_zero_ignores_the_column(poss, plays, box, ages) -> None:
    """The rating as it ships is the same to the last bit, with or without the new column."""
    with_luck = three_point_luck(poss, plays, 2024)
    for a, b in zip(
        joint_impact_season(poss, box, ages, 2024), joint_impact_season(with_luck, box, ages, 2024), strict=True
    ):
        assert a.equals(b)


def test_a_share_takes_that_much_luck_out_of_the_points(poss, plays, box, ages) -> None:
    with_luck = three_point_luck(poss, plays, 2024)
    got, _ = joint_impact_season(with_luck, box, ages, 2024, params=replace(P, luck_share=0.75))
    by_hand = with_luck.with_columns(points=pl.col("points") - 0.75 * pl.col("three_point_luck"))
    want, _ = joint_impact_season(by_hand, box, ages, 2024)
    assert got["player_id"].to_list() == want["player_id"].to_list()
    for c in ("o_joint_impact", "d_joint_impact", "joint_impact_sd", "projected_rating"):
        assert got[c].to_numpy() == pytest.approx(want[c].to_numpy(), abs=1e-9)
    plain, _ = joint_impact_season(poss, box, ages, 2024)
    both = got.join(plain, on="player_id", suffix="_plain", validate="1:1")
    assert both.height == got.height
    assert (both["joint_impact"] - both["joint_impact_plain"]).abs().max() > 0.05


def test_players_tied_but_for_rounding_are_listed_by_id(poss, plays, box, ages) -> None:
    """Teammates who were only ever on the floor together are tied; the last bits of a solve must not order them."""
    with_luck = three_point_luck(poss, plays, 2024)
    for share in (0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0):
        got, _ = joint_impact_season(with_luck, box, ages, 2024, params=replace(P, luck_share=share))
        rows = got.select("player_id", r=pl.col("joint_impact").round(9))
        assert rows["r"].n_unique() < rows.height
        assert rows.equals(rows.sort("r", "player_id", descending=[True, False])), share


def test_a_share_needs_the_column_and_a_sane_value(poss, box, ages) -> None:
    with pytest.raises(ValueError, match="no three_point_luck column"):
        joint_impact_season(poss, box, ages, 2024, params=replace(P, luck_share=0.5))
    with pytest.raises(ValueError, match="luck_share"):
        replace(P, luck_share=1.1)


def _by_hand(d: dict[str, pl.DataFrame], penalty: float) -> dict[int, float]:
    """The 2018-19 correction from plain loops: padded rates, scaled by season, one ridge for each group of players."""
    names = [*inputs.TRACKING_FEATURES, *inputs.HUSTLE_FEATURES]
    totals = d["hustle"].filter(pl.col("per_mode") == "totals")
    target = {(r["player_id"], r["season"]): r["d_target"] for r in d["targets"].iter_rows(named=True)}
    prior = {(r["player_id"], r["season"]): r["d_box_prior"] for r in d["box_prior"].iter_rows(named=True)}
    rows: dict[tuple[int, int], list[float]] = {}
    minutes: dict[tuple[int, int], float] = {}
    for s in (2016, 2017, 2018, 2019):
        t = {r["player_id"]: r for r in d["tracking"].filter(pl.col("season") == s).iter_rows(named=True)}
        h = {r["player_id"]: r for r in totals.filter(pl.col("season") == s).iter_rows(named=True)}
        rows |= {(i, s): [] for i in t}
        minutes |= {(i, s): t[i]["min"] for i in t}
        for c in names:
            source = t if c in inputs.TRACKING_FEATURES else h
            m = np.array([source.get(i, {}).get("min") or 0.0 for i in t])
            v = np.array([source.get(i, {}).get(c) or 0.0 for i in t], dtype=float)
            z = np.zeros(len(v))
            if any(v):
                rate = (v + 400 * v.sum() / m.sum()) / (m + 400)
                mean = (rate * m).sum() / m.sum()
                z = (rate - mean) / np.sqrt(((rate - mean) ** 2 * m).sum() / m.sum())
            for i, x in zip(t, z, strict=True):
                rows[i, s].append(x)
    learn = [k for k in rows if k in target and k in prior and minutes[k] > 200]
    out = {}
    for group in range(5):
        use = [k for k in learn if k[0] % 5 != group]
        root = np.sqrt([minutes[k] / 1000 for k in use])
        x = np.array([[*rows[k], 1.0] for k in use]) * root[:, None]
        y = np.array([target[k] - prior[k] for k in use]) * root
        shrink = np.sqrt(penalty) * np.eye(len(names), len(names) + 1)
        b = np.linalg.lstsq(np.vstack([x, shrink]), np.concatenate([y, np.zeros(len(names))]), rcond=None)[0]
        out |= {i: float(np.dot(v, b[:-1])) for (i, s), v in rows.items() if s == 2019 and i % 5 == group}
    return out


def test_the_tracking_correction_is_a_ridge_on_other_players(season, monkeypatch) -> None:
    monkeypatch.setattr(inputs, "TRACKING_PENALTIES", (300.0,))
    want = _by_hand(season, 300.0)
    got = tracking_box_prior(**season, season=2019)
    assert got.height == season["box_prior"].filter(pl.col("season") == 2019).height
    have = dict(got.select("player_id", "d_tracking_correction").iter_rows())
    assert have == pytest.approx({i: want.get(i, 0.0) for i in have}, abs=1e-9)
    assert got["d_tracking_correction"].std() > 0.1
    before = season["box_prior"].filter(pl.col("season") == 2019)
    assert got["o_box_prior"].equals(before["o_box_prior"])
    moved = (got["d_box_prior"] - before["d_box_prior"]).to_numpy()
    assert moved == pytest.approx(got["d_tracking_correction"].to_numpy())


def test_a_players_own_career_never_sets_his_correction(season, monkeypatch) -> None:
    monkeypatch.setattr(inputs, "TRACKING_PENALTIES", (300.0,))
    mine = pl.col("player_id") % 5 == 1
    other = season | {
        "targets": season["targets"].with_columns(pl.when(mine).then(9.0).otherwise("d_target").alias("d_target"))
    }
    a, b = (tracking_box_prior(**d, season=2019) for d in (season, other))
    gap = (a["d_tracking_correction"] - b["d_tracking_correction"]).abs()
    own = (a["player_id"] % 5 == 1) & (a["d_tracking_correction"] != 0)
    assert own.sum() > 10
    assert gap.filter(own).max() == 0
    assert gap.filter(~own).max() > 0.01


def test_the_penalty_is_the_one_that_misses_least_on_other_players(season, monkeypatch) -> None:
    picked = tracking_box_prior(**season, season=2019)["d_tracking_correction"]
    each = {}
    for penalty in inputs.TRACKING_PENALTIES:
        with monkeypatch.context() as m:
            m.setattr(inputs, "TRACKING_PENALTIES", (penalty,))
            each[penalty] = tracking_box_prior(**season, season=2019)["d_tracking_correction"]
    assert sum(picked.equals(v) for v in each.values()) == 1


def test_a_stat_that_sums_to_zero_still_counts(season) -> None:
    """Rim protection is points saved against average, so a season's total can be exactly 0."""
    t = season["tracking"].filter(pl.col("season") == 2018)
    saved = t["rim_protect_pts_saved"].round().to_numpy().copy()
    saved[-1] -= saved.sum()
    assert saved.sum() == 0
    rates = inputs._rates(t.with_columns(rim_protect_pts_saved=pl.Series(saved)), season["hustle"], 2018)
    assert np.ptp(rates["rim_protect_pts_saved"].to_numpy()) > 1


def test_without_three_seasons_nothing_is_corrected(season) -> None:
    early = tracking_box_prior(**(season | {"targets": season["targets"].filter(pl.col("season") < 2018)}), season=2018)
    assert early.height > 100
    assert early["d_tracking_correction"].unique().to_list() == [0.0]
    assert early["d_box_prior"].equals(season["box_prior"].filter(pl.col("season") == 2018)["d_box_prior"])


@pytest.mark.parametrize("kept", [pl.col("player_id") % inputs.TRACKING_FOLDS == 0, pl.lit(False)])
def test_without_other_players_to_learn_from_nothing_is_corrected(season, kept) -> None:
    before = pl.col("season") < 2019
    box = season["box_prior"].filter(~before | kept)
    out = tracking_box_prior(**(season | {"box_prior": box}), season=2019)
    assert out.height > 100
    assert out["d_tracking_correction"].unique().to_list() == [0.0]


def test_targets_may_not_hold_the_season_itself(season) -> None:
    with pytest.raises(ValueError, match="must end before 2018"):
        tracking_box_prior(**season, season=2018)
