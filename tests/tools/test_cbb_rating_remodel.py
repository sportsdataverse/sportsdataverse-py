"""The remodeled college ratings' code, on real games: one conference's 2018 to 2020 seasons.

Too little data to say anything about the ratings. The published blend's solver, team fit and scorer, which were
written apart from this code, are the answer key for the parts both share; plain loops are the key for the rest.
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import asdict, replace
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_rapm_league import solve_rapm_league
from tools.models.cbb_blended_rating import model as blend
from tools.models.cbb_blended_rating import score as blend_score
from tools.models.cbb_blended_rating.data import split
from tools.models.cbb_rating_remodel import fit, model, rivals, run, score
from tools.models.cbb_rating_remodel.inputs import THREE_PAD, cutoff, three_point_chances
from tools.models.cbb_rating_remodel.walk import _rate, walk

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
TOOL = Path(run.__file__).parent
YEARS = [2018, 2019, 2020]
FITTED = (2019, 2020)


def _read(dataset: str, season: int) -> pl.DataFrame:
    folder = "cbb_rating_remodel" if dataset in ("possessions", "pbp") else "cbb_blended_rating"
    return pl.read_parquet(FIXTURES / folder / f"{dataset}_{season}.parquet")


@pytest.fixture(scope="module")
def data() -> run.Loaded:
    extra = FIXTURES / "cbb_rating_remodel"
    neutral = pl.read_parquet(extra / "neutral.parquet")
    careers = pl.read_parquet(extra / "careers.parquet")
    return run.shape(YEARS, _read, careers, dict.fromkeys(YEARS, neutral), run.name_changes("mens"))


@pytest.fixture(scope="module")
def settings() -> model.Settings:
    padding = {"on_o": (500.0, 0.25), "on_d": (1000.0, 0.5)}
    return replace(fit.settings("mens", run.published_constants("mens"), padding)["blend"], alpha=100.0)


@pytest.fixture(scope="module")
def walked(data, settings):
    return walk(data.arrays, settings, fitted=FITTED, first=FITTED, start=2018)


# ------------------------------------------------------------------ inputs


def test_every_three_reaches_a_stint(data):
    s = data.arrays[2019]
    made = data.threes.filter((pl.col("season") == 2019) & pl.col("made")).height
    assert made > 1000
    assert 0.97 * made <= s.threes.sum() <= made  # possessions without ten known players are dropped
    assert abs(s.chance_all.sum() / s.threes.sum() - 1) < 0.01


def test_a_chance_never_reads_its_own_game_or_a_later_month(data):
    """The shooter with the most attempts, each game's chance written out as a loop."""
    threes = data.threes
    someone = threes["person_id"].drop_nulls().value_counts(sort=True)["person_id"][0]
    only = threes.filter((pl.col("person_id") == someone) & (pl.col("season") == 2020))
    fast = three_point_chances(threes)
    for name in ("feb", "all"):
        for game, poss in only.select("contest_id", "poss_num").unique().head(25).rows():
            over = n = 0.0
            for y in YEARS:
                season = threes.filter(pl.col("season") == y)
                if y == 2020 and name == "feb":
                    season = season.filter(pl.col("game_date") <= cutoff(y))
                level = season["made"].cast(pl.Float64).mean()
                his = season.filter((pl.col("person_id") == someone) & (pl.col("contest_id") != game))
                over += his["made"].sum() - level * his.height
                n += his.height
            shots = threes.filter((pl.col("contest_id") == game) & (pl.col("poss_num") == poss))
            if shots["person_id"].n_unique() > 1:
                continue
            row = fast.filter(
                (pl.col("season") == 2020) & (pl.col("contest_id") == game) & (pl.col("poss_num") == poss)
            )
            assert row[f"chance_{name}"].item() == pytest.approx(shots.height * (level + over / (n + THREE_PAD)))


def test_neutral_games_have_no_home_edge(data):
    s = data.arrays[2019]
    neutral = data.neutral[2019].filter("neutral")["contest_id"]
    flags = data.seasons[2019].stints["contest_id"].is_in(neutral.implode()).to_numpy()
    assert 0 < flags.sum() < len(flags)
    assert (s.edge[flags] == 0).all() and (s.edge[~flags] == s.side[~flags]).all()


def test_halves_share_no_game_and_cover_the_season(data):
    even, odd, whole = (x[2019] for x in (data.half(0), data.half(1), data.arrays))
    assert even.n.sum() + odd.n.sum() == whole.n.sum() and min(even.n.sum(), odd.n.sum()) > 0.3 * whole.n.sum()
    assert set(even.box["contest_id"]).isdisjoint(odd.box["contest_id"])


# ------------------------------------------------------------------- model


def test_team_ratings_equal_the_published_ones(data, settings):
    """Same possessions, home edge everywhere, pulled as hard as a team: the published team fit is the key."""
    s = data.arrays[2019]
    same = replace(s, edge=s.side)
    published = run.published_constants("mens")
    k = replace(settings, home_lambda=published.team_lambda, team_lambda=published.team_lambda)
    mine = model.team_fit(same, np.ones(len(s.n), dtype=bool), s.pts, k, None)
    theirs, level, home = blend.team_rating(data.seasons[2019].stints, published)
    key = pl.DataFrame({"team": s.teams}).join(theirs, on="team", how="left", maintain_order="left")
    # The two put the league's average in different places; teams against each other must agree.
    np.testing.assert_allclose(mine.o - mine.o.mean(), key["team_o"] - key["team_o"].mean(), atol=0.005)
    np.testing.assert_allclose(mine.d - mine.d.mean(), key["team_d"] - key["team_d"].mean(), atol=0.005)
    assert mine.home == pytest.approx(home, abs=0.005)
    average = (mine.level + mine.o.mean() - mine.d.mean(), level + key["team_o"].mean() - key["team_d"].mean())
    assert average[0] == pytest.approx(average[1], abs=0.05)


def test_ratings_and_errors_equal_the_published_solver(data, settings, walked):
    """One season of possessions, no neutral courts: ``solve_rapm_league`` with the same starting values is the key."""
    s = data.arrays[2019]
    end = walked[0][2019].end
    rows = np.ones(len(s.n), dtype=bool)
    same = replace(s, edge=s.side)
    k = replace(settings, earlier=())
    mine = model.player_fit(same, rows, s.pts, (end.start_o, end.start_d), k, [], end.team, end.minutes, errors=True)
    prior = pl.DataFrame({"player_id": s.people, "orapm_prior": end.start_o, "drapm_prior": end.start_d})
    theirs, _ = solve_rapm_league(data.seasons[2019].stints, ridge_lambda=k.rating_lambda, prior_mean=prior)
    key = pl.DataFrame({"player_id": s.people, "o": mine.o, "d": mine.d, "se": mine.se}).join(theirs, on="player_id")
    assert key.height == theirs.height > 100
    gap = key.select(pl.col("o") - pl.col("orapm"), pl.col("d") - pl.col("drapm"))
    assert gap.select(pl.all().std()).row(0) == pytest.approx((0.0, 0.0), abs=0.01)  # levels may differ, players not
    np.testing.assert_allclose(key["se"], key["rapm_net_se"], rtol=0.02)


def test_starting_values_add_up_to_the_team(walked, data):
    feb = walked[0][2020].feb
    for side, team in ((feb.start_o, feb.team.o), (feb.start_d, feb.team.d)):
        for t in range(len(feb.stints.teams)):
            his = feb.stints.team == t
            assert 5 * np.average(side[his], weights=feb.minutes[his]) == pytest.approx(team[t], abs=1e-9)
    assert feb.start_o.std() > 0.1


def test_slopes_solve_the_stint_regression(walked, data, settings):
    """The cross products against least squares on the same rows, written out."""
    s, feb = data.arrays[2020], walked[0][2020].feb
    later = ~s.early
    f, minutes = model.features(s, settings, feb.team, [walked[0][2019].end, walked[0][2018].end], early=True)
    use = model.BOX_FEATURES[:6]
    x = model.centered(s, f, minutes, use)
    rows, y = [], []
    for i in np.flatnonzero(later):
        rows.append([*x[s.off[i]].sum(0), *-x[s.dfn[i]].sum(0), 1.0])
        t, u = feb.team, feb.team
        y.append(100 * s.pts[i] / s.n[i] - t.level - t.home * s.edge[i] - t.o[s.off_team[i]] + u.d[s.def_team[i]])
    w = np.sqrt(s.n[later])
    slow = np.linalg.lstsq(np.array(rows) * w[:, None], np.array(y) * w, rcond=None)[0][:-1]
    fast = model.slopes([model.normal(s, later, x, feb.team, s.pts)], 1e-9)
    np.testing.assert_allclose(fast, slow, rtol=1e-4)


def test_nothing_after_february_first_moves_a_rating_as_of_then(data, settings, walked):
    """Rewrite every later possession, box row and three: the rating as of February 1 must not move."""
    s = data.arrays[2020]
    late = ~s.early
    box = s.box.with_columns(
        pl.when(pl.col("game_date") > cutoff(2020)).then(40.0).otherwise(pl.col("points")).alias("points")
    )
    tampered = replace(
        s,
        pts=np.where(late, 3 * s.n, s.pts),
        threes=np.where(late, 9.0, s.threes),
        chance_all=s.chance_all + 5.0,
        box=box,
    )
    other, _ = walk({**data.arrays, 2020: tampered}, settings, fitted=FITTED, first=(2019,), start=2018)
    same, _ = walk(data.arrays, settings, fitted=FITTED, first=(2019,), start=2018)
    np.testing.assert_allclose(other[2020].feb.o, same[2020].feb.o, atol=1e-6)
    np.testing.assert_allclose(other[2020].feb.d, same[2020].feb.d, atol=1e-6)
    assert np.abs(other[2020].end.o - same[2020].end.o).max() > 0.1


def test_who_plays_after_february_first_moves_no_rating_as_of_then(data, settings):
    """Build 2020 again from the games through February 1 alone: everyone in them must get the same rating."""

    def through_february_first(dataset: str, season: int) -> pl.DataFrame:
        frame = _read(dataset, season)
        if season != 2020 or dataset in ("team_rosters", "schedule"):
            return frame
        played = _read("possessions", 2020).filter(pl.col("game_date").str.to_date("%m/%d/%Y") <= cutoff(2020))
        return frame.join(played.select("contest_id").unique(), on="contest_id", how="semi", maintain_order="left")

    cut = run.shape(YEARS, through_february_first, data.careers, data.neutral, run.name_changes("mens"))
    assert (~cut.arrays[2020].early).sum() == 0
    assert set(cut.arrays[2020].people) < set(data.arrays[2020].people)
    before, parts = walk({y: data.arrays[y] for y in (2018, 2019)}, settings, fitted=(2019,), first=(2019,), start=2018)
    past, b = [before[2019].end, before[2018].end], model.slopes([parts[2019]], settings.alpha)
    full, short = (_rate(s[2020], settings, past, b, early=True) for s in (data.arrays, cut.arrays))
    at = np.array([full.at[p] for p in short.stints.people])
    for name in ("start_o", "start_d", "o", "d"):
        np.testing.assert_allclose(getattr(full, name)[at], getattr(short, name), atol=1e-5, err_msg=name)


def test_a_returning_player_brings_last_seasons_rating(walked, data, settings):
    past = [walked[0][2019].end, walked[0][2018].end]
    f, _ = model.features(data.arrays[2020], settings, walked[0][2020].end.team, past, early=False)
    back = [i for i, p in enumerate(data.arrays[2020].people) if p in past[0].at]
    assert len(back) > 40
    for i in back[:20]:
        j = past[0].at[data.arrays[2020].people[i]]
        assert f["back_o"][i] + f["moved_o"][i] == past[0].o[j]
        assert f["miss_o"][i] == pytest.approx(past[0].o[j] - past[0].start_o[j])
    fresh = [i for i, p in enumerate(data.arrays[2020].people) if p not in past[0].at and p not in past[1].at]
    assert (f["freshman"][fresh] + f["new"][fresh] == 1).all() and (f["back_o"][fresh] == 0).all()


def test_the_rapm_version_reads_no_earlier_rating(walked, data, settings):
    assert not {"back_o", "moved_d", "share", "miss_o"} & set(model.BOX_PRIOR_ONLY)
    assert set(model.BOX_PRIOR_ONLY) >= {*model.BOX_FEATURES, *model.ON_FLOOR, *model.HEIGHT, *model.NEWCOMERS}


# ------------------------------------------------------------------- score


def test_game_errors_equal_the_published_scorer(data, walked):
    s, feb = data.arrays[2020], replace(walked[0][2020].feb, home_everywhere=True)
    rating, _ = run.as_rating(feb)
    theirs = blend_score.game_errors(split(data.seasons[2020], cutoff(2020))[1], rating)
    mine = score.later_games(s, feb)
    assert mine.error.sum() == pytest.approx(theirs["sse"].sum(), rel=1e-9)
    assert len(mine.n) == theirs.height and mine.n.sum() == theirs["poss"].sum()


def test_next_season_counts_newcomers_as_a_fifth_of_their_team(data, walked):
    s, last = data.arrays[2020], walked[0][2019].end
    teams = {t: i for i, t in enumerate(last.stints.teams)}
    at = [teams.get(s.teams[t]) for t in s.team]
    o, d = (
        np.array(
            [r[last.at[p]] if p in last.at else 0.0 if i is None else 0.8 * v[i] / 5 for p, i in zip(s.people, at)]
        )
        for r, v in ((last.o, last.team.o), (last.d, last.team.d))
    )
    assert any(p not in last.at for p in s.people)
    expected = score.misses(s, np.ones(len(s.n), dtype=bool), o, d, last)
    assert score.next_season(s, last).error == pytest.approx(expected.error)


def test_borrowed_team_ratings_move_to_the_recipes_own_zero(data, walked):
    """A solver can add a constant to every team's offense and take it from the scoring level: no score may move."""
    fit = walked[0][2019].end
    s, rows = data.arrays[2019], np.ones(len(data.arrays[2019].n), dtype=bool)
    players = pl.DataFrame({"person_id": s.people[3:], "orapm": fit.o[3:], "drapm": fit.d[3:]})
    rating = blend.Rating(players, fit.level, fit.home)
    shifted = replace(fit.team, o=fit.team.o + 3.0, d=fit.team.d - 2.0)
    one, other = (rivals._with(rating, t, s, rows) for t in (fit.team, shifted))
    assert one.team.o == pytest.approx(other.team.o) and one.team.d == pytest.approx(other.team.d)
    assert one.o == pytest.approx(other.o) and not np.isnan(one.o).any()
    slots, n = s.off.ravel(), np.repeat(s.n, 5)
    lineup = 5 * np.average(fit.o[slots[slots >= 3]], weights=n[slots >= 3])
    assert np.average(one.team.o[s.off_team], weights=s.n) == pytest.approx(lineup)


def test_the_pass_rule():
    clear = {"high": -0.1, "low": -0.5, "difference": -0.3, "seasons_better": 4, "seasons": dict.fromkeys(range(6))}
    assert score.passes(clear, {"difference": 0.1, "low": -0.1})
    assert not score.passes({**clear, "high": 0.01}, {"difference": -1.0, "low": -2.0})
    assert not score.passes({**clear, "seasons_better": 3}, {"difference": -1.0, "low": -2.0})
    assert not score.passes(clear, {"difference": 0.2, "low": 0.1})


def test_both_versions_are_scored_against_the_published_blend(data, settings):
    versions = {"blend": settings, "rapm": replace(settings, use=model.BOX_PRIOR_ONLY, earlier=(0.75, 0.5625))}
    data = replace(data, seasons={**data.seasons})
    report = run.against_rivals(
        data, "mens", versions, (2019, 2020), {"both": (2019, 2020)}, None, fitted=FITTED, first=FITTED
    )
    for name in versions:
        result = report[name]["against"]["published_blend"]["both"]
        assert set(result["later_games"]["seasons"]) == {2019, 2020}
        assert result["later_games"]["low"] < result["later_games"]["difference"] < result["later_games"]["high"]
        assert 0 <= min(report[name]["team_sums"].values()) <= 1


def test_a_rival_keeps_its_own_numbers(data, walked):
    s = data.arrays[2019]
    k = run.published_constants("mens")
    team, level, home = blend.team_rating(data.seasons[2019].stints, k)
    rating = blend.Rating(
        pl.DataFrame({"person_id": s.people[::-1], "orapm": np.arange(len(s.people)) * 1.0, "drapm": 2.0}), level, home
    )
    fitted = rivals.as_fit(rating, team, s)
    assert fitted.o.tolist() == list(np.arange(len(s.people))[::-1]) and fitted.home_everywhere
    assert fitted.team.o[0] == team.filter(pl.col("team") == s.teams[0])["team_o"].item()


# ------------------------------------------------------------ fit and tables


def test_ranges_hold_eighty_percent_where_they_were_fitted(data, settings, walked, monkeypatch):
    monkeypatch.setattr(fit, "ENOUGH", 300.0)
    monkeypatch.setattr(fit, "ERROR_SEASONS", (2019,))
    rated, _ = walk(data.arrays, settings, fitted=FITTED, first=FITTED, start=2018, errors=FITTED)
    misses = fit.range_misses(rated)
    scales, held = fit.range_scales(misses)
    assert np.mean(misses["season_end"][2019] <= fit.Z80 * scales["season_end"]) == pytest.approx(0.8, abs=0.02)
    assert set(held["season_end"]) == {2020} and set(misses["next_season"]) == {2019}


def test_start_error_is_a_quarter_of_the_gap_between_halves(walked, monkeypatch):
    monkeypatch.setattr(fit, "ERROR_SEASONS", (2019,))
    rated = {2019: walked[0][2019]}
    shifted = {2019: replace(rated[2019], end=replace(rated[2019].end, start_o=rated[2019].end.start_o + 2.0))}
    assert fit.start_error((rated, shifted)) == 1.0


def test_season_tables_repeat_the_ratings(data, walked):
    end = walked[0][2020].end
    rating, minutes = run.as_rating(end)
    k = run.published_constants("mens")
    # The blend's fixture leaves these three out.
    rosters = data.rosters[2020].with_columns(
        pl.lit("1").alias("team_id"), pl.lit("G").alias("position"), pl.col("player").alias("name")
    )
    table = run.tables.season_table(data.seasons[2020], minutes, rating, rosters, data.careers, k)
    assert table.columns == list(run.tables.SCHEMA) and table.height == len(end.stints.people)
    shown = table.filter("has_rating")
    assert shown.height > 20 and shown["rating"].is_sorted(descending=True)
    for person, offense, defense in shown.select("person_id", "offense", "defense").rows():
        assert (offense, defense) == (end.o[end.at[person]], end.d[end.at[person]])


# ------------------------------------------------------------------ guards


@pytest.mark.parametrize("league", ["mens", "womens"])
def test_committed_settings_are_the_chosen_ones(league):
    saved = run.read_settings(TOOL / f"settings_{league}.json", league)
    for name, (use, earlier) in fit.VERSIONS.items():
        k = saved["versions"][name]
        assert (k.use, k.earlier) == (use, earlier)
        assert {c: getattr(k, c) for c in fit.CHOSEN[league]} == fit.CHOSEN[league]
        assert k.moments == {c: tuple(v) for c, v in run.published_constants(league).moments.items()}
        for kind, by_season in saved["ranges"][name]["held"].items():
            assert 0.72 < min(by_season.values()) and max(by_season.values()) < 0.88, (kind, by_season)
    with pytest.raises(SystemExit, match="not the"):
        run.read_settings(TOOL / f"settings_{league}.json", "other")


@pytest.mark.parametrize("league", ["mens", "womens"])
def test_committed_scores_follow_from_their_own_numbers(league):
    saved = json.loads((TOOL / f"scores_{league}.json").read_text())
    for name in fit.VERSIONS:
        assert min(saved[name]["team_sums"].values()) >= 0.90
        for groups in saved[name]["against"].values():
            for result in groups.values():
                assert result["passes"] == score.passes(result["later_games"], result["next_season"])
    assert saved["blend"]["against"]["published_blend"]["choice"]["passes"]
    assert saved["rapm"]["against"]["three_season_rapm"]["choice"]["passes"]


def test_the_final_look_is_guarded(tmp_path, settings):
    path, out = tmp_path / "settings.json", tmp_path / "result.json"
    saved = {"corrected_possessions": False, "versions": {"blend": asdict(settings)}}
    path.write_text(json.dumps(saved))
    over = date(2027, 4, 20)

    def git(*args: str, day: str = "2027-01-20") -> None:
        who = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
        env = {"GIT_COMMITTER_DATE": f"{day}T12:00:00", "GIT_AUTHOR_DATE": f"{day}T12:00:00", "PATH": "/usr/bin:/bin"}
        subprocess.run(["git", "-C", str(tmp_path), *who, *args], check=True, capture_output=True, env=env)

    with pytest.raises(SystemExit, match="corrected"):
        run.refuse_final(path, saved, out, over)
    saved["corrected_possessions"] = True
    with pytest.raises(SystemExit, match="not over"):
        run.refuse_final(path, saved, out, date(2027, 2, 2))
    with pytest.raises(SystemExit, match="commit the settings"):
        run.refuse_final(path, saved, out, over)
    git("init")
    git("add", "settings.json")
    git("commit", "-m", "freeze")
    run.refuse_final(path, saved, out, over)
    path.write_text(path.read_text() + "\n")
    with pytest.raises(SystemExit, match="commit the settings"):
        run.refuse_final(path, saved, out, over)
    git("commit", "-am", "late", day="2027-03-01")
    with pytest.raises(SystemExit, match="after February 1"):
        run.refuse_final(path, saved, out, over)
    out.write_text("{}")
    with pytest.raises(SystemExit, match="scored once"):
        run.refuse_final(path, saved, out, over)
