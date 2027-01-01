"""The pro recipes on real college games: one conference's 2018 to 2020 seasons.

Too few games to say anything about a rating. They check that the counts agree with the scoreboard, that nothing
from after a rating date reaches it, that box parts add up to the team, and that the error comparisons do what
they say.
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from tools.models.cbb_blended_rating.data import person_bridge
from tools.models.cbb_blended_rating.run import name_changes
from tools.models.cbb_pro_recipes import box as bx
from tools.models.cbb_pro_recipes import beside, engine, evaluate, prep, recipes, rivals
from tools.models.cbb_pro_recipes.box_metrics import COUNTS, box_metrics

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
YEARS = [2018, 2019, 2020]


@pytest.fixture(scope="module")
def inputs(tmp_path_factory) -> Path:
    """The frames of ``prep``, and a table of remembered stats: every player's own rates to date."""
    root, out = tmp_path_factory.mktemp("raw"), tmp_path_factory.mktemp("inputs")
    for name in ("player_box", "schedule", "team_rosters", "possessions"):
        folder = "cbb_blended_rating" if name in ("player_box", "schedule") else "cbb_pro_recipes"
        for y in YEARS:
            (root / f"{name}_{y}.parquet").symlink_to(FIXTURES / folder / f"{name}_{y}.parquet")
    changes = name_changes("mens")
    bridge = person_bridge([pl.read_parquet(root / f"team_rosters_{y}.parquet") for y in YEARS], changes)
    for y in YEARS:
        plays = FIXTURES / f"cbb_pro_recipes/pbp_{y}.parquet"
        got = prep.build_inputs(y, root, plays, "mens", bridge, changes)
        for name in ("stints", "shots", "box", "people"):
            getattr(got, name).write_parquet(out / f"{name}_{y}.parquet")
    return out


@pytest.fixture(scope="module")
def walk(inputs) -> recipes.Walk:
    with pytest.MonkeyPatch.context() as m:
        m.setattr(recipes, "SETTING_SEASONS", (2018, 2019))
        return recipes.Walk(inputs, YEARS, [2020])


def test_the_plays_add_up_to_the_points_of_their_possessions(inputs):
    """Oracle: ``pts`` of the possessions file, which comes from the running score, not from the shots."""
    st = pl.concat([pl.read_parquet(inputs / f"stints_{y}.parquet") for y in YEARS])
    shots = 2 * st["fgm2"] + 3 * st["fgm3"] + st["ftm"]
    assert (shots == st["pts"]).mean() > 0.998  # 0.9988: a few plays are missing from the log
    assert abs(shots.sum() / st["pts"].sum() - 1) < 0.002


def test_luck_is_zero_for_a_shooter_at_their_own_rate_and_three_points_a_make(walk):
    lg = walk.lg
    a = lg.seasons[2020]
    day = int(a.day.max())
    got = engine.luck(lg, 2020, day, ft=False, k=200.0, seen=True)
    threes = ~a.shots["ft"]
    made = np.bincount(a.shots["stint"][threes], a.shots["made"][threes], len(a.n))
    tried = np.bincount(a.shots["stint"][threes], a.shots["att"][threes], len(a.n))
    assert np.all(got[tried == 0] == 0)
    assert np.all(got[(made == tried) & (tried > 0)] > 0) and np.all(got[(made == 0) & (tried > 0)] < 0)
    assert np.all(got <= 3 * made) and np.all(got >= -3 * tried)


def test_before_a_season_starts_shooters_are_held_to_last_seasons_rate(walk):
    lg = walk.lg
    last = int(lg.seasons[2019].day.max())
    assert last < lg.seasons[2020].day.min()
    league = engine.shot_rates(lg, 2020, last, False, 200.0)[2]
    assert league == engine.shot_rates(lg, 2019, last, False, 200.0)[2] and 0.3 < league < 0.4


def test_a_carry_over_factor_is_never_fitted_on_the_season_it_scores(walk, inputs, tmp_path):
    """The same real rating for 2018 and 2019: 2019's games have no earlier pair to fit on, 2020's have one."""
    beta = recipes.rate_season(walk, 2020)["plain/1000/0.5", "end"]
    for y in (2018, 2019):
        np.savez(tmp_path / f"ratings_{y}.npz", names=np.array(["plain|end"]), beta=beta[None])
    with pytest.MonkeyPatch.context() as m:
        m.setattr(evaluate, "load", lambda *_: walk.lg)
        sc = evaluate.Scores(inputs, tmp_path, [2018, 2019])
    for errors in (sc.next_errors, sc.two_factor_errors, sc.newcomer_errors):
        assert set(errors("plain")) == {2020}


def test_incomplete_commands_stop_before_any_work(tmp_path):
    with pytest.raises(SystemExit):
        beside.main(["walk", "--league", "mens", "--root", str(tmp_path), "--runs", str(tmp_path)])
    with pytest.raises(SystemExit, match="2014 or later"):
        rivals.main([str(tmp_path), str(tmp_path / "out"), "mens", "refit", "2013"])


def test_nothing_after_the_rating_date_reaches_the_rating(inputs, walk, tmp_path):
    """Every later stint and box score of 2020 is doubled: the February ratings must not move, the final ones must."""
    for f in inputs.iterdir():
        (tmp_path / f.name).symlink_to(f)
    for name, columns in (("stints", ["pts", "fgm2", "fga"]), ("box", list(engine.COUNTS))):
        df = pl.read_parquet(inputs / f"{name}_2020.parquet")
        late = pl.col("game_date").cast(pl.Date) > pl.date(2020, 2, 1)
        (tmp_path / f"{name}_2020.parquet").unlink()
        df.with_columns(pl.when(late).then(2 * pl.col(c)).otherwise(pl.col(c)).alias(c) for c in columns).write_parquet(
            tmp_path / f"{name}_2020.parquet"
        )
    with pytest.MonkeyPatch.context() as m:
        m.setattr(recipes, "SETTING_SEASONS", (2018, 2019))
        changed = recipes.Walk(tmp_path, YEARS, [2020])
    before, after = recipes.rate_season(walk, 2020), recipes.rate_season(changed, 2020)
    for (version, when), b in before.items():
        if when == "feb":
            np.testing.assert_allclose(after[version, when], b, atol=1e-6, err_msg=version)
    moved = [v for (v, when), b in before.items() if when == "end" and np.abs(after[v, when] - b).max() > 1e-3]
    assert {"skill/10000/0.5/luck0", "role/10000/luck1", "onoff", "plain/1000/0.5"} <= set(moved)


def test_a_box_part_adds_up_to_the_team(walk):
    lg, look = walk.lg, walk.looks[2020, "end"]
    a = lg.seasons[2020]
    model = walk.box_models(2020, ("skill",), 0.0)["skill"]
    b = walk.box_part("skill", 2020, "end", model)
    gap = bx.against_team(lg, 2020, None, walk.split(b, 2020))
    fifth = walk.split(walk.fifth(2020, "end"), 2020)
    assert np.abs(walk.split(b, 2020) - gap - fifth).max() < 1e-6
    assert np.isfinite(look.team.o).all() and len(a.who) == len(b[a.who])


def test_remembered_stats_are_the_last_ones_on_or_before_the_date(walk):
    """A table made from the real boxes: each row holds the player's running count of games in every column."""
    lg = walk.lg
    who, day = lg.seasons[2020].box["who"], lg.seasons[2020].box["day"]
    order = np.lexsort((day, who))
    who, day = who[order], day[order]
    first = np.r_[True, who[1:] != who[:-1]]
    games = np.arange(len(who)) - np.maximum.accumulate(np.where(first, np.arange(len(who)), 0)) + 1.0
    table = np.repeat(games[:, None], len(bx.REMEMBERED), axis=1)
    cut = lg.seasons[2020].cut
    own = replace(lg, memory={2020: (who, day, table)})
    got = bx.remembered(own, 2020, cut, walk.k)[:, 0]
    played = np.bincount(who[day <= cut], minlength=lg.people)
    assert np.array_equal(got[played > 0], played[played > 0])
    without = np.flatnonzero(played == 0)
    np.testing.assert_array_equal(got[without], bx.skills(lg, 2020, cut, walk.k)[without, 0])
    nobody = replace(lg, memory={2020: (who[:0], day[:0], table[:0])})
    np.testing.assert_array_equal(bx.remembered(nobody, 2020, cut, walk.k), bx.skills(lg, 2020, cut, walk.k))


def test_later_games_score_a_perfect_rating_at_its_floor_and_flag_a_worse_one(walk):
    n = np.array([100.0, 120.0, 90.0, 110.0])
    good, bad = np.array([50.0, 60.0, 40.0, 55.0]), np.array([90.0, 99.0, 80.0, 97.0])
    d, lo, hi = evaluate.difference(good, bad, n)
    assert d == pytest.approx((good.sum() - bad.sum()) / n.sum()) and lo <= d <= hi < 0
    assert evaluate.difference(good, good, n) == (0.0, 0.0, 0.0)


def test_box_metrics_average_fifteen_and_share_out_the_wins():
    """Conference games of 2020. PER averages 15 over minutes by definition; win shares follow the teams' real wins."""
    c = pl.col
    box = (
        pl.read_parquet(FIXTURES / "cbb_blended_rating/player_box_2020.parquet")
        .rename({"mins": "min", "tpm": "x3pm"})
        .with_columns(ftm=c("pts") - 2 * c("fgm") - c("x3pm"))
        .with_columns(other=pl.when(c("team") == c("home")).then("away").otherwise("home"))
    )
    total = [c(k).sum() for k in COUNTS]
    teams = box.group_by("team").agg(total)
    got = box_metrics(
        box.group_by("team", "player").agg(total), teams, box.group_by(c("other").alias("team")).agg(total)
    )
    assert np.average(got["per"], weights=got["min"]) == pytest.approx(15.0)
    points = box.group_by("contest_id", "team").agg(c("pts").sum())
    wins = (
        points.join(points, on="contest_id")
        .filter(c("team") != c("team_right"))
        .group_by("team")
        .agg((c("pts") > c("pts_right")).sum().alias("wins"), pl.len().alias("games"))
    )
    both = got.group_by("team").agg(c("ws").sum()).join(wins, on="team")
    assert both["ws"].sum() == pytest.approx(both["wins"].sum(), rel=0.1)
    assert np.corrcoef(both["ws"], both["wins"])[0, 1] > 0.9  # 0.95
