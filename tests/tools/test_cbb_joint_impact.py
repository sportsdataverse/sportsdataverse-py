"""The joint college rating's code, on real games: one conference's 2018 to 2020 seasons.

Too little data to say anything about the ratings. Dense solves and plain loops are the answer key.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
from dataclasses import replace
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from tools.models.cbb_joint_impact import fit, inputs, model, run
from tools.models.cbb_rating_remodel import fit as remodel_fit
from tools.models.cbb_rating_remodel import run as remodel
from tools.models.cbb_rating_remodel import score
from tools.models.cbb_rating_remodel.inputs import cutoff
from tools.models.cbb_rating_remodel.walk import walk

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
YEARS = [2018, 2019, 2020]
SETTINGS = model.Params(together=0.8, entry_team=0.7, entry_conference=1.2, young_speed=0.3, move_speed=0.5)


def _read(dataset: str, season: int) -> pl.DataFrame:
    folder = "cbb_rating_remodel" if dataset in ("possessions", "pbp") else "cbb_blended_rating"
    return pl.read_parquet(FIXTURES / folder / f"{dataset}_{season}.parquet")


def _listed(season: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    folder = FIXTURES / "cbb_joint_impact"
    return pl.read_parquet(folder / f"games_{season}.parquet"), pl.read_parquet(folder / f"schedule_{season}.parquet")


def _build(read=_read) -> run.Built:
    extra = FIXTURES / "cbb_rating_remodel"
    neutral, careers = pl.read_parquet(extra / "neutral.parquet"), pl.read_parquet(extra / "careers.parquet")
    data = remodel.shape(YEARS, read, careers, dict.fromkeys(YEARS, neutral), remodel.name_changes("mens"))
    k = remodel_fit.settings(
        "mens", remodel.published_constants("mens"), {"on_o": (500.0, 0.25), "on_d": (1000.0, 0.5)}
    )
    k = replace(k["blend"], alpha=100.0)
    walked = walk(data.arrays, run.box_settings(k), fitted=(2019, 2020), first=(2019,), start=2018)[0]
    conference = {y: inputs.conferences(*_listed(y)) for y in YEARS}
    years, people = inputs.years(data.arrays, walked, run.class_years(data), conference, k.team_carry)
    return run.Built(data, years, people, walked)


@pytest.fixture(scope="module")
def built() -> run.Built:
    return _build()


@pytest.fixture(scope="module")
def rated(built):
    return model.run(built.years, SETTINGS, len(built.people), (2019, 2020))


@pytest.fixture(scope="module")
def problem(built):
    return fit.problem_of(built.data.arrays, built.years, len(built.people))


# ------------------------------------------------------------------ inputs


def test_conferences_are_the_ones_most_games_list(built):
    for y in YEARS:
        games, schedule = _listed(y)
        found = inputs.conferences(games, schedule)
        by_game = {str(g): (h, a) for g, h, a in schedule.iter_rows()}
        seen: dict[str, list[int]] = {}
        for _, home, away, game in games.iter_rows():
            for team, conference in zip((home, away), by_game.get(game, (None, None))):
                if conference is not None:
                    seen.setdefault(team, []).append(int(conference))
        assert found == {t: max(sorted(set(v)), key=v.count) for t, v in seen.items()}
        assert {found[t] for t in built.data.arrays[y].teams} == {4}  # the Big East
        assert len(set(found.values())) > 15


def test_class_years_come_from_the_roster(built):
    s, y = built.data.arrays[2020], built.years[2020]
    links = built.data.careers.filter(pl.col("season") == 2020)
    roster = dict(built.data.rosters[2020].select(pl.col("player_id").cast(pl.Utf8), "class").iter_rows())
    person = dict(links.select("person_id", "player_id").iter_rows())
    said = [inputs.CLASSES.get(roster.get(person.get(p, ""), ""), 0) for p in s.people]
    assert y.class_year.tolist() == said and set(said) >= {1, 2, 3, 4}


def test_teammates_are_found_where_they_stood_last_season(built):
    last, now = built.years[2019], built.years[2020]
    m, old, kept = now.members, last.members, 0
    place = {int(last.who[p]): (t, i) for t, row in enumerate(old) for i, p in enumerate(row) if p >= 0}
    for t, row in enumerate(m):
        for i, a in enumerate(row):
            for j, b in enumerate(row):
                want = -1
                if a >= 0 and b >= 0 and a != b:
                    u, v = place.get(int(now.who[a])), place.get(int(now.who[b]))
                    if u and v and u[0] == v[0]:
                        want = (u[0] * old.shape[1] + u[1]) * old.shape[1] + v[1]
                assert now.pairs[t, i, j] == want
                kept += want >= 0
    assert kept > 200


# ------------------------------------------------------------------- model


def test_without_a_past_or_a_box_score_it_is_the_plain_ridge(built):
    """Equal uncertainty for everyone and nothing else to read: least squares on every stint written out is the key."""
    s, y, size = built.data.arrays[2019], built.years[2019], len(built.data.arrays[2019].people)
    flat = np.zeros((5, 2, size))
    flat[2], flat[4] = 4.0, 1e-9
    p = model.Params()
    mine, home, level, _ = model.read_lineups(flat, flat, y.looks["end"], y.members, p, 0.0)
    rows, points = np.zeros((len(s.n), 2 * size + 2)), 100 * s.pts / s.n
    for i in range(len(s.n)):
        rows[i, s.off[i]], rows[i, size + s.dfn[i]], rows[i, -2], rows[i, -1] = 1.0, -1.0, s.edge[i], 1.0
    noise = p.noise_scale * np.mean(s.n * (points - np.average(points, weights=s.n)) ** 2)
    pull = np.diag(np.r_[np.full(2 * size, noise / 4.0), [noise * model.LOOSE] * 2]) ** 0.5
    w = np.sqrt(s.n)
    key = np.linalg.lstsq(np.r_[rows * w[:, None], pull], np.r_[points * w, np.zeros(len(pull))], rcond=None)[0]
    np.testing.assert_allclose(mine[0].ravel(), key[:-2], atol=1e-5)
    assert (home, level) == pytest.approx((key[-2], key[-1]), abs=1e-3)
    assert key[:size].std() > 0.3


def test_the_fast_solve_equals_the_exact_one(built, rated):
    """Every step written as one dense system. The spread takes opponents as known, so it can only be too small."""
    y, p, last = built.years[2020], SETTINGS, rated[2019]["end"].belief
    look, size = y.looks["end"], len(y.who)
    opening, _ = model.carried(last, y, p, look.poss)
    boxed = model.read_box(opening, look, p)
    spread = np.diag(np.r_[opening[2].ravel(), 1e6, 1e6])
    for side in (0, 1):
        for t, i, j in zip(*np.nonzero(y.pairs >= 0), strict=True):
            a, b = side * size + y.members[t, i], side * size + y.members[t, j]
            spread[a, b] = p.together * p.keep**2 * last.together[side].ravel()[y.pairs[t, i, j]]
    before = np.linalg.inv(spread)
    box = np.r_[(1.0 / boxed[2] - 1.0 / opening[2]).ravel(), 0.0, 0.0]
    scale = 1.0 / (look.sums.variance * p.noise_scale)
    whole = np.linalg.inv(before + np.diag(box) + scale * look.sums.gram.toarray())
    toward = np.r_[(boxed[0] / boxed[2] - opening[0] / opening[2]).ravel(), 0.0, 0.0]
    exact = whole @ (before @ np.r_[opening[0].ravel(), 0.0, 0.0] + toward + scale * look.sums.points)
    r = rated[2020]["end"]
    np.testing.assert_allclose(np.r_[r.o, r.d], exact[: 2 * size], atol=1e-5)
    assert r.home == pytest.approx(exact[-2], abs=1e-4) and r.level == pytest.approx(exact[-1], abs=1e-3)
    share = r.var.ravel() / np.diag(whole)[: 2 * size]
    # 0.998 to 1.000 on a whole season (2014, men); ten teams that only play each other know less of their opponents.
    assert share.max() <= 1.0 + 1e-6 and share.min() > 0.85


def test_what_is_carried_is_written_out_by_hand(built, rated):
    y, p, last = built.years[2020], SETTINGS, rated[2019]["end"].belief
    got, known = model.carried(last, y, p)
    assert 20 < known.sum() < len(known) - 20
    gains = {2: p.second, 3: p.third, 4: p.fourth}
    for i, w in enumerate(y.who):
        for side in (0, 1):
            if not last.season[w]:
                level = (p.freshman if y.freshman[i] else p.other)[side]
                level += (p.entry_team * y.strength[side, i] + p.entry_conference * y.conference[side, i]) / 5
                assert got[:, side, i] == pytest.approx([level, 0.0, p.entry_var, 0.0, p.miss_var])
                continue
            n, moved = 2020 - last.season[w], last.team[w] != y.team[i]
            skill = p.keep**n * last.skill[side, w] + gains.get(int(y.class_year[i]), (0.0, 0.0))[side]
            speed = np.exp(p.young_speed * (y.class_year[i] == 2) + p.move_speed * moved)
            assert got[0, side, i] == pytest.approx(skill)  # no share of a move in these settings
            assert got[2, side, i] == pytest.approx(
                p.keep ** (2 * n) * last.var[side, w] + p.season_var * (n - 1 + speed)
            )


def test_who_plays_after_february_first_moves_no_rating_as_of_then(built, rated):
    """Build 2020 again without its later games, but for the last one: nobody's rating as of February 1 may move."""

    def through(dataset: str, season: int) -> pl.DataFrame:
        frame = _read(dataset, season)
        if season != 2020 or dataset in ("team_rosters", "schedule"):
            return frame
        games = _read("possessions", 2020).select("contest_id", day=pl.col("game_date").str.to_date("%m/%d/%Y"))
        kept = games.filter((pl.col("day") <= cutoff(2020)) | (pl.col("contest_id") == games.sort("day")[-1, 0]))
        return frame.join(kept.unique("contest_id"), on="contest_id", how="semi", maintain_order="left")

    cut = _build(through)
    other = model.run(cut.years, SETTINGS, len(cut.people), (2020,))[2020]["feb"]
    mine = pl.DataFrame(
        {"person": built.data.arrays[2020].people, "o": rated[2020]["feb"].o, "d": rated[2020]["feb"].d}
    )
    theirs = pl.DataFrame({"person": cut.data.arrays[2020].people, "o2": other.o, "d2": other.d})
    assert (~cut.data.arrays[2020].early).sum() < 0.1 * (~built.data.arrays[2020].early).sum()
    both = mine.join(theirs, on="person")
    assert both.height == theirs.height > 90
    np.testing.assert_allclose(both["o"], both["o2"], atol=1e-5)
    np.testing.assert_allclose(both["d"], both["d2"], atol=1e-5)
    assert np.abs(rated[2020]["end"].o - rated[2020]["feb"].o).max() > 0.1


def test_a_step_taken_out_does_nothing(built, rated):
    """Each of :data:`fit.WITHOUT`, held from the same settings: what it reads no longer matters."""
    last, y, look = rated[2019]["end"].belief, built.years[2020], built.years[2020].looks["end"]

    def out(name: str) -> model.Params:
        x = fit.pack(replace(SETTINGS, move_share=0.3, moved=(0.4, 0.2)))
        for setting, value in fit.WITHOUT[name].items():
            x[fit.NAMES.index(setting)] = value
        return fit.unpack(x)

    def ratings(p: model.Params, **changed) -> np.ndarray:
        r = model.rate(replace(y, **changed), "end", last, p)
        return np.stack([r.o, r.d])

    nobody = {"class_year": np.zeros_like(y.class_year)}
    here = {"team": np.where(last.season[y.who] > 0, last.team[y.who], y.team)}
    none = {"strength": 0 * y.strength, "conference": 0 * y.conference}
    apart = {"pairs": np.full_like(y.pairs, -1)}
    blank = {"looks": {"end": replace(look, reading=np.full_like(look.reading, np.nan))}}
    names = ("class_year", "transfers", "newcomers_team_and_conference", "teammates_together", "box_score")
    for name, change in zip(names, (nobody, here, none, apart, blank), strict=True):
        p = out(name)
        assert np.abs(ratings(SETTINGS) - ratings(SETTINGS, **change)).max() > 0.01 or name == "transfers"
        np.testing.assert_allclose(ratings(p), ratings(p, **change), atol=1e-3, err_msg=name)
    p = replace(out("lineups"), together=0.0)  # what lineups said last season has its own step
    boxed = model.read_box(model.carried(last, y, p, look.poss)[0], look, p)[0]
    assert np.abs(ratings(p) - boxed).max() < 0.05 < np.abs(ratings(SETTINGS) - boxed).max()
    never = model.run(built.years, out("lasting_miss"), len(built.people))[2020]["end"].belief.miss
    assert np.abs(never).max() < 1e-4 < 0.1 < np.abs(rated[2020]["end"].belief.miss).max()


# --------------------------------------------------------------------- fit


def test_the_loss_is_the_squared_error_of_margins_and_possessions(built, problem):
    s = built.data.arrays[2020]
    found = problem.forecasts(SETTINGS, (2020,), (2020,))
    for key, rows in ((("later", 2020), ~s.early), (("next", 2020), np.ones(len(s.n), dtype=bool))):
        t, z, size = problem.target(key), found[key].z, len(s.people)
        games: dict[int, float] = {}
        squares = constant = 0.0
        for i in np.flatnonzero(rows):
            said = z[s.off[i]].sum() - z[size + s.dfn[i]].sum() + z[-2] * s.edge[i] + z[-1]
            games[s.game[i]] = games.get(s.game[i], 0.0) + s.side[i] * (s.pts[i] - s.n[i] * said / 100)
            squares += s.n[i] * (100 * s.pts[i] / s.n[i] - said) ** 2
            constant += s.n[i] * (100 * s.pts[i] / s.n[i]) ** 2
        np.testing.assert_allclose(sorted(found[key].miss), sorted(games.values()), atol=1e-8)
        margins, lineups, pull = fit.parts(problem, {key: found[key]}, fit.pack(SETTINGS), fit.pack(SETTINGS))
        assert margins == pytest.approx(sum(v**2 for v in games.values()) / 260)
        assert lineups == pytest.approx(0.1 * (squares - constant) / (2 * t.variance))
        assert pull == 0.0


def test_settings_survive_the_search_scale():
    x = fit.pack(SETTINGS)
    assert len(x) == len(fit.NAMES) == len(fit.WIDE)
    again = fit.unpack(x)
    for name, _, _ in fit.SEARCH:
        assert getattr(again, name) == pytest.approx(getattr(SETTINGS, name))
    for held in fit.WITHOUT.values():
        assert held and set(held) <= set(fit.NAMES)


def test_the_search_lowers_the_loss_and_leaves_held_settings_alone(problem):
    p, losses = fit.solve(problem, (2020,), (2020,), held=fit.WITHOUT["transfers"], steps=2, workers=2)
    totals = [sum(v) for v in losses]
    assert len(totals) > 1 and all(b < a for a, b in zip(totals, totals[1:]))
    assert p.move_speed == p.move_share == 0.0 and p.moved == (0.0, 0.0)
    assert p != model.Params()


# --------------------------------------------------------------------- run


def test_the_table_has_everyone_once_and_averages_zero(built, rated):
    t = run.table(built, 2020, rated[2020]["end"])
    assert t["person_id"].is_unique().all() and t.height == len(built.data.arrays[2020].people)
    assert t["player"].null_count() < 0.05 * t.height
    for side, poss in (("offense", "off_poss"), ("defense", "def_poss")):
        assert float((t[side] * t[poss]).sum() / t[poss].sum()) == pytest.approx(0.0, abs=1e-9)


def test_the_average_moved_to_zero_changes_no_forecast(built, rated):
    r, y = rated[2020]["end"], built.years[2020]
    f = run.as_fit(r, y.looks["end"], built.read[2020].end.team, built.read[2020].end)
    five, other = built.data.arrays[2020].off[0], built.data.arrays[2020].dfn[0]
    assert f.level + f.o[five].sum() - f.d[other].sum() == pytest.approx(r.level + r.o[five].sum() - r.d[other].sum())


@pytest.mark.parametrize("league", ["mens", "womens"])
def test_committed_settings_and_scores(league):
    folder = Path(run.__file__).parent
    p = run.read_settings(folder / f"settings_{league}.json", league)
    assert fit.unpack(fit.pack(p)).keep == pytest.approx(p.keep) and 0.9 < p.keep < 1.0
    x = dict(zip(fit.NAMES, fit.pack(p), strict=True))
    assert all(x[name] == pytest.approx(v) for name, v in run.held_settings(league).items())
    assert (p.move_share == 0.0 and p.moved == (0.0, 0.0)) == (league == "womens")
    with pytest.raises(SystemExit, match="settings are the"):
        run.read_settings(folder / f"settings_{league}.json", "womens" if league == "mens" else "mens")
    scores = json.loads((folder / f"scores_{league}.json").read_text(encoding="utf-8"))
    assert set(scores["against"]) == {"remodeled_blend", "remodeled_rapm", "published_blend"}
    assert set(scores["fitted_through"]) == {"2015", "2017", "2019"}
    assert scores["against"]["remodeled_rapm"]["passes"] and not scores["against"]["remodeled_blend"]["passes"]


def test_scored_seasons_come_after_the_ones_settings_were_fitted_on():
    assert all(last < season for season, last in run.ANCHORS.items())
    assert max(run.TARGETS) == max(run.ANCHORS) == run.LAST_FITTED == 2022  # 2023 to 2026 used up, 2027 sealed


# ------------------------------------------------------------------ the one look at 2027


def test_the_final_look_scores_one_season_both_ways(built):
    """On 2020 here, a season these fixtures have: the 2027 games are never read by a test."""
    k = remodel_fit.settings(
        "mens", remodel.published_constants("mens"), {"on_o": (500.0, 0.25), "on_d": (1000.0, 0.5)}
    )
    versions = {"blend": replace(k["blend"], alpha=100.0), "rapm": replace(k["rapm"], alpha=100.0)}
    report = run.final_scores(built, "mens", versions, SETTINGS, 2020, first=(2019,))
    s = built.data.arrays[2020]
    assert report["season"] == 2020
    assert report["games"] == {"all": len(np.unique(s.game)), "after_february_1": len(np.unique(s.game[~s.early]))}
    assert 0 < report["games"]["after_february_1"] < report["games"]["all"]
    assert set(report["against"]) == {"remodeled_blend", "remodeled_rapm", "published_blend"}
    mine = run.rated_seasons(built, SETTINGS, [2020])[2020]
    for result in report["against"].values():
        for part in ("later_games", "next_season"):
            assert set(result[part]["seasons"]) == {2020}
            assert result[part]["low"] < result[part]["difference"] < result[part]["high"]
    assert mine.feb is not None
    later = score.later_games(s, mine.feb)
    assert len(later.n) == report["games"]["after_february_1"]
    assert len(score.next_season(s, mine.end).n) == report["games"]["all"]
    blend = walk(built.data.arrays, versions["blend"], fitted=(2019, 2020), first=(2019,))[0][2020].feb
    assert blend is not None
    expected = score.compare({2020: later}, {2020: score.later_games(s, blend)})
    assert report["against"]["remodeled_blend"]["later_games"]["difference"] == pytest.approx(expected["difference"])


def test_the_final_look_is_guarded(tmp_path):
    folder, out, after = tmp_path / "tool", tmp_path / "out.json", tmp_path / "remodel.json"
    folder.mkdir()
    source = Path(run.__file__).parent
    for name in ("settings_mens.json", *run.FROZEN):
        shutil.copy(source / name, folder / name)
    over = date(2027, 4, 20)

    def git(*args: str, day: str = "2027-01-02") -> None:
        who = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
        env = {"GIT_COMMITTER_DATE": f"{day}T12:00:00", "GIT_AUTHOR_DATE": f"{day}T12:00:00", "PATH": "/usr/bin:/bin"}
        subprocess.run(["git", "-C", str(folder), *who, *args], check=True, capture_output=True, env=env)

    def refused(reason: str, today: date = over) -> None:
        with pytest.raises(SystemExit, match=reason):
            run.refuse_final("mens", out, after, today, folder)

    refused("not over", date(2027, 4, 6))
    refused("comes first")
    after.write_text(json.dumps({"league": "womens", "step": "final"}))
    refused("comes first")
    after.write_text(json.dumps({"league": "mens", "step": "score"}))
    refused("comes first")
    after.write_text(json.dumps({"league": "mens", "step": "final"}))
    refused("settings_mens.json is not what is committed")
    git("init")
    git("add", "settings_mens.json")
    git("commit", "-m", "settings")
    refused("model.py is not what is committed")
    git("add", *run.FROZEN)
    git("commit", "-m", "code")
    assert run.refuse_final("mens", out, after, over, folder) == folder / "settings_mens.json"
    (folder / "inputs.py").write_text((folder / "inputs.py").read_text() + "\n")
    refused("inputs.py is not what is committed")
    git("commit", "-am", "late", day="2027-03-01")
    refused("inputs.py was changed after February 1")
    out.write_text("{}")
    refused("scored once")


def test_the_result_names_every_file_a_rating_comes_from():
    found = run.digests("womens")
    mine = {f"cbb_joint_impact/{name}" for name in ("settings_womens.json", "run.py", *run.FROZEN)}
    theirs = {f"cbb_rating_remodel/{name}" for name in ("settings_womens.json", "walk.py", "model.py", "rivals.py")}
    assert mine | theirs <= set(found) and not any("mens.json" in k and "womens" not in k for k in found)
    folder = Path(run.__file__).parent
    for key, value in found.items():
        assert value == hashlib.sha256((folder.parent / key).read_bytes()).hexdigest()


def test_the_one_look_is_at_the_remodeled_ratings_own_season():
    assert run.FINAL == remodel.FINAL == 2027 and run.FINAL not in run.TARGETS and run.FINAL not in run.ANCHORS
