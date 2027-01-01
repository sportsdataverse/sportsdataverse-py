"""Roles and schedule for the box stat forecasts (``nba_stat_role``), on real games.

Fixtures (README beside them): ``tests/fixtures/nba_stat_role`` has the shots and box lines of the first 100 games of
2012-13, and the shot mix of 23 players' games of 2011-12 and 2012-13; ``tests/fixtures/nba_stat_memory`` has the same
players' games, ages and heights.
"""

from __future__ import annotations

import datetime as dt
from collections import defaultdict
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_box_prior import BOX_PRIOR_FEATURES, apply_box_prior, train_box_prior
from sportsdataverse.nba.nba_stat_combine import (
    NBA_STAT_DECAY,
    NBA_STAT_KALMAN,
    CombineInputs,
    combined_stat_line,
    fit_stat_combiner,
)
from sportsdataverse.nba.nba_stat_memory import STAT_EXPOSURE, STAT_LINE_COLUMNS, GameSequence, stat_state
from sportsdataverse.nba.nba_stat_role import (
    OPPONENT_PAD,
    SHOT_MIX_COUNTS,
    SHOT_MIX_FEATURES,
    RoleInputs,
    schedule_adjusted_games,
    shot_mix_features,
    shot_mix_games,
)

_FX = Path(__file__).resolve().parents[1] / "fixtures"
_MID = dt.date(2012, 12, 5)
_DAY = (_MID - dt.date(1970, 1, 1)).days


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(_FX / f"{name}.parquet")


@pytest.fixture(scope="module")
def plays() -> pl.DataFrame:
    return _read("nba_stat_role/plays_2013_slice")


@pytest.fixture(scope="module")
def logs() -> pl.DataFrame:
    return _read("nba_stat_role/player_logs_2013_slice")


@pytest.fixture(scope="module")
def mix() -> pl.DataFrame:
    return _read("nba_stat_role/mix_2012_2013_slice")


@pytest.fixture(scope="module")
def games() -> pl.DataFrame:
    return _read("nba_stat_memory/games_2012_2013_slice")


@pytest.fixture(scope="module")
def bio() -> pl.DataFrame:
    now = _read("nba_stat_memory/bio_2013_slice").with_columns(season=pl.lit(2013))
    return pl.concat([now.with_columns(pl.col("age") - 1, season=pl.lit(2012)), now])


@pytest.fixture(scope="module")
def roles(games, bio, mix) -> RoleInputs:
    return RoleInputs(games, bio, mix, season=2013, first=2012)


def test_shot_mix_counted_shot_by_shot(plays, logs) -> None:
    want: dict[tuple[str, int], dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for r in plays.iter_rows(named=True):
        if not r["is_field_goal"] or not r["person_id"]:
            continue
        c, far = want[r["game_id"], r["person_id"]], r["shot_distance"]
        c["shots"] += 1
        kind = "threes" if r["shot_value"] == 3 else "twos"
        if kind == "threes":
            c["threes"] += 1
            c["corner_threes"] += r["y_legacy"] < 92.5
        else:
            c["rim" if far <= 4 else "short_mid" if far <= 14 else "long_mid"] += 1
        c["putbacks"] += bool(r["is_putback"] or r["is_tip"])
        c["hooks"] += "hook" in (r["sub_type"] or "").lower()
        c[f"made_{kind}"] += bool(r["is_made_shot"])
        c[f"assisted_{kind}"] += bool(r["is_assisted"])
    got = shot_mix_games(plays, logs)
    box = {(r["game_id"], r["player_id"]): r for r in logs.iter_rows(named=True)}
    assert got.height == logs.height and got["player_id"].to_list() == logs["player_id"].to_list()
    for r in got.iter_rows(named=True):
        key = r["game_id"], r["player_id"]
        for c in SHOT_MIX_COUNTS:
            assert r[c] == (box[key][c] if c in logs.columns else want[key][c]), (key, c)
    # the shots of the play by play are the attempts of the box score
    assert (got["shots"] == got["fga"]).mean() > 0.995
    assert got["hooks"].sum() > 300 and got["putbacks"].sum() > 300 and got["corner_threes"].sum() > 500


def test_home_rest_and_opponent(plays, logs) -> None:
    teams: dict[str, set[int]] = defaultdict(set)
    played: dict[int, set[dt.date]] = defaultdict(set)
    for r in logs.iter_rows(named=True):
        teams[r["game_id"]].add(r["team_id"])
        played[r["team_id"]].add(dt.date.fromisoformat(str(r["game_date"])[:10]))
    joined = shot_mix_games(plays, logs).with_columns(logs["team_id"], logs["matchup"], logs["game_date"])
    for r in joined.iter_rows(named=True):
        (other,) = teams[r["game_id"]] - {r["team_id"]}
        before = dt.date.fromisoformat(str(r["game_date"])[:10]) - dt.timedelta(days=1)
        assert r["opponent_id"] == other
        assert r["home"] == (" vs. " in r["matchup"])
        assert r["back_to_back"] == (before in played[r["team_id"]])
        assert r["opponent_back_to_back"] == (before in played[other])
    assert 0.1 < joined["back_to_back"].mean() < 0.4


def test_travel_of_both_teams(plays, logs) -> None:
    trips = _read("nba_stat_role/travel_2013_slice")
    km = {(r["game_id"], r["team_id"]): r["travel_km"] for r in trips.iter_rows(named=True)}
    got = shot_mix_games(plays, logs, travel=trips)
    for r, team in zip(got.iter_rows(named=True), logs["team_id"], strict=True):
        assert r["travel"] == pytest.approx(km[r["game_id"], team] / 1000, rel=1e-12)
        assert r["opponent_travel"] == pytest.approx(km[r["game_id"], r["opponent_id"]] / 1000, rel=1e-12)
    assert got["travel"].max() > 2 and (got["travel"] == 0).any()
    without = shot_mix_games(plays, logs)
    both = ["travel", "opponent_travel"]
    assert without.schema == got.schema and without.drop(both).equals(got.drop(both))
    assert without["travel"].is_null().all() and without["opponent_travel"].is_null().all()


def test_travel_moves_little_and_none_is_average(games, mix) -> None:
    """The most a game's points move for travel on this slice is 0.34; the whole schedule step moves one by 2.26."""
    both = pl.col("travel", "opponent_travel")
    have, none, usual = (
        schedule_adjusted_games(games, m, warm_up=1)["pts_x"].to_numpy()
        for m in (mix, mix.with_columns(both * None), mix.with_columns(both * 0 + 0.9))
    )
    np.testing.assert_allclose(none, usual, rtol=0, atol=1e-9)
    assert 0.2 < np.abs(have - none).max() < 0.5 < 2 < np.abs(none - games["pts_x"].to_numpy()).max()


def test_the_schedule_taken_out_by_hand(games, mix) -> None:
    """Points, both passes, with plain loops over the opponent's earlier days."""
    got = schedule_adjusted_games(games, mix, warm_up=1)
    assert got.drop(f"{s}_x" for s in STAT_EXPOSURE).equals(games.drop(f"{s}_x" for s in STAT_EXPOSURE))
    seq = GameSequence(games)
    at = games.select("player_id", "game_id").join(mix, on=["player_id", "game_id"], how="left", maintain_order="left")
    z = np.column_stack(
        [
            at["home"].to_numpy() - 0.5,
            at["back_to_back"].to_numpy() - 0.2,
            at["opponent_back_to_back"].to_numpy() - 0.2,
            at["travel"].to_numpy() - 0.9,
            at["opponent_travel"].to_numpy() - 0.9,
        ]
    )
    x, n = games["pts_x"].to_numpy(), games["pts_n"].to_numpy()
    first = ~np.r_[False, seq.pid[1:] == seq.pid[:-1]]
    pad, clean, other = OPPONENT_PAD["pts"] * n[n > 0].mean(), x.copy(), at["opponent_id"].to_numpy()
    for _ in range(2):
        sx, sn = stat_state(seq, clean, n, NBA_STAT_KALMAN["pts"])
        miss = np.array([x[i] - (0.0 if first[i] else n[i] * sx[i - 1] / sn[i - 1]) for i in range(len(x))])
        learn = ~first & (n > 0) & (seq.season == 2012)  # both seasons read 2011-12, the only earlier one
        w = np.sqrt(n[learn])
        effect = z @ np.linalg.lstsq(z[learn] * w[:, None], miss[learn] / w, rcond=None)[0]
        new = np.empty(len(x))
        for i in range(len(x)):
            r = ~first & (other == other[i]) & (seq.season == seq.season[i]) & (seq.day < seq.day[i])
            new[i] = x[i] - n[i] * (effect[i] + (miss[r] - n[r] * effect[r]).sum() / (n[r].sum() + pad))
        clean = new
    np.testing.assert_allclose(got["pts_x"].to_numpy(), clean, rtol=0, atol=1e-8)
    assert np.abs(clean - x).max() > 0.5


def test_the_schedule_reads_nothing_later_and_skips_what_it_lacks(games, mix) -> None:
    """Later results change nothing before them; only the average exposure, for the pad, is read from every game."""
    later = pl.col("game_date") >= _MID
    other = games.with_columns(pl.when(later).then(0.0).otherwise(f"{s}_x").alias(f"{s}_x") for s in STAT_EXPOSURE)
    whole, past = (schedule_adjusted_games(g, mix, warm_up=1).filter(~later) for g in (games, other))
    for s in STAT_EXPOSURE:
        np.testing.assert_allclose(past[f"{s}_x"].to_numpy(), whole[f"{s}_x"].to_numpy(), rtol=0, atol=1e-9)
    nothing = schedule_adjusted_games(games, mix.clear())
    for s in STAT_EXPOSURE:
        np.testing.assert_allclose(nothing[f"{s}_x"].to_numpy(), games[f"{s}_x"].to_numpy(), rtol=0, atol=1e-9)


def test_roles_add_five_columns_and_change_none(games, bio, roles) -> None:
    plain = CombineInputs(games, bio)
    rows = plain.seq.last_before(_MID)
    a, b = plain.features(rows, _DAY, 2013), roles.features(rows, _DAY, 2013)
    ages = dict(bio.filter(pl.col("age").is_not_null()).select("player_id", "age").iter_rows())
    known = np.array([p in ages for p in plain.seq.pid[rows]])
    assert 0 < known.sum() < known.size
    for s in STAT_EXPOSURE:
        assert b[s].shape == (a[s].shape[0], a[s].shape[1] + 5)
        np.testing.assert_array_equal(b[s][:, :-5], a[s])
        assert np.isfinite(b[s][:, [-5, -2, -1]]).all()
        assert (np.isfinite(b[s][:, [-4, -3]]) == known[:, None]).all()  # no years under 27 without an age
    # what the role says to expect follows what players do: bigs rebound and block, guards pass
    tall = roles._height[rows]
    for s, sign in {"oreb": 1, "blk": 1, "ast": -1}.items():
        assert sign * np.corrcoef(b[s][:, -2], tall)[0, 1] > 0.3, s
    threes = {i: (plain._x["fg3a"][plain.seq.pid == i].sum(), plain._n["fg3a"][plain.seq.pid == i].sum()) for i in ages}
    often = [k for k, i in enumerate(plain.seq.pid[rows]) if i in threes and threes[i][1] > 500]
    own = [threes[i][0] / threes[i][1] for i in plain.seq.pid[rows][often]]
    assert len(own) > 10 and np.corrcoef(b["fg3a"][often, -2], own)[0, 1] > 0.5


def test_roles_read_nothing_from_the_day_on(games, bio, mix, roles) -> None:
    before = games.filter(pl.col("game_date") < _MID)
    cut = RoleInputs(before, bio, mix, season=2013, first=2012)
    whole, past = (i.features(i.seq.last_before(_MID), _DAY, 2013) for i in (roles, cut))
    for s in STAT_EXPOSURE:
        np.testing.assert_allclose(whole[s], past[s], rtol=0, atol=1e-9, err_msg=s)


def test_a_role_reads_no_later_biography(games, bio, mix, roles) -> None:
    later = bio.with_columns(season=pl.lit(2014), height_in=pl.lit(90.0), position_num=pl.lit(5.0))
    same = RoleInputs(games, pl.concat([bio, later], how="vertical_relaxed"), mix, season=2013, first=2012)
    unlisted = pl.when(pl.col("season") == 2013).then(pl.col("height_in", "position_num"))
    late = RoleInputs(games, bio.with_columns(unlisted), mix, season=2013, first=2012)
    at = roles.seq.last_before(_MID)
    a, b = (i.features(at, _DAY, 2013) for i in (roles, same))
    for s in STAT_EXPOSURE:
        np.testing.assert_array_equal(a[s], b[s], err_msg=s)
    early = late.seq.season == 2012
    assert early.any() and (late._height[early] == 79.0).all() and (late._listed[early] == 3.0).all()
    assert np.array_equal(late._height[~early], roles._height[~early])


def test_roles_and_schedules_want_a_filter(games, bio, mix) -> None:
    with pytest.raises(ValueError, match="Kalman filter for every stat"):
        RoleInputs(games, bio, mix, season=2013, first=2012, kalman=NBA_STAT_DECAY)
    with pytest.raises(ValueError, match="Kalman filter for every stat"):
        schedule_adjusted_games(games, mix, kalman=NBA_STAT_DECAY)


def test_a_combiner_with_roles(roles, games, bio, mix) -> None:
    combiner = fit_stat_combiner(roles, 2013, first=2012, min_seasons=1)
    line = combined_stat_line(roles, combiner, _MID, 2013)
    assert set(STAT_LINE_COLUMNS) < set(line.columns) and line["player_id"].is_unique().all()
    plain = CombineInputs(games, bio)
    other = combined_stat_line(plain, fit_stat_combiner(plain, 2013, first=2012, min_seasons=1), _MID, 2013)
    assert not line.equals(other)
    with pytest.raises(ValueError, match="too late for 2012"):  # the roles have read 2011-12
        fit_stat_combiner(roles, 2012, first=2012, min_seasons=1)
    with pytest.raises(ValueError, match="to learn roles from"):
        RoleInputs(games, bio, mix, season=2012, first=2012)


def test_shot_mix_features_by_hand(games, bio, mix) -> None:
    own = games.filter(pl.col("season") == 2013)
    people = bio.filter(pl.col("season") == 2013).select("player_id", "position_num")
    got = shot_mix_features(own, mix, people)
    assert got.columns == ["player_id", *SHOT_MIX_FEATURES] and got.height == own["player_id"].n_unique()
    spot = {r["player_id"]: min(max(round(r["position_num"]), 1), 5) for r in people.iter_rows(named=True)}
    counted = own.select("player_id", "game_id", "pts_n").join(mix, on=["player_id", "game_id"])
    rim: dict[int, float] = defaultdict(float)
    shots: dict[int, float] = defaultdict(float)
    poss: dict[int, float] = defaultdict(float)
    for r in counted.iter_rows(named=True):
        rim[r["player_id"]] += r["rim"]
        shots[r["player_id"]] += r["shots"]
        poss[r["player_id"]] += r["pts_n"]
    share = {}
    for i in rim:
        same = [j for j in rim if spot.get(j, 3) == spot.get(i, 3)]
        usual = sum(rim[j] for j in same) / sum(shots[j] for j in same)
        share[i] = (rim[i] + 80 * usual) / (shots[i] + 80)
    level = sum(share[i] * poss[i] for i in share) / sum(poss.values())
    for r in got.iter_rows(named=True):
        assert r["share_rim"] == pytest.approx(share[r["player_id"]] - level, abs=1e-9)


def test_shot_mix_features_over_a_window(games, bio, mix) -> None:
    people = bio.filter(pl.col("season") == 2013).select("player_id", "position_num")
    got = shot_mix_features(games, mix, people, as_of=_MID, days=60)
    kept = games.filter((pl.col("game_date") < _MID) & (pl.col("game_date") >= _MID - dt.timedelta(days=60)))
    assert got.equals(shot_mix_features(kept, mix, people))


def test_a_box_prior_can_read_more_columns() -> None:
    """The 2021-22 and 2022-23 rows, with and without a column of their own beside the usual ones."""
    panel = _read("bb_box_prior_v2/nba_panel_2022_2023")
    names = [c for c in BOX_PRIOR_FEATURES if c != "blk_rel"]
    usual, fewer = train_box_prior(panel, season=2024), train_box_prior(panel, season=2024, features=names)
    assert usual.feature_names == list(BOX_PRIOR_FEATURES) and fewer.feature_names == names
    assert fewer.o_coef.shape[1] == len(names)
    same = train_box_prior(panel, season=2024, features=BOX_PRIOR_FEATURES)
    now = panel.filter(pl.col("season") == 2023)
    assert apply_box_prior(now, same).equals(apply_box_prior(now, usual))
    assert not apply_box_prior(now, fewer).equals(apply_box_prior(now, usual))
