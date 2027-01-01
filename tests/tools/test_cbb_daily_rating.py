"""The daily college rating's code, on real games: one conference's 2018 to 2020 seasons.

Too little data to say anything about the ratings. Plain loops over the same rows, finite differences and the two
ratings it grew from are the answer keys.
"""

from __future__ import annotations

import json
import os
import subprocess
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from scipy.sparse.linalg import cg

from tools.models.cbb_blended_rating.data import BOX
from tools.models.cbb_daily_rating import final, fit, memory, memory_fit, rating, run
from tools.models.cbb_daily_rating.memory import ENTRY, STATS, STEPS
from tools.models.cbb_rating_remodel import model as remodel
from tools.models.cbb_rating_remodel import run as remodel_run
from tools.models.cbb_rating_remodel.rivals import published_blend

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
TOOL = Path(run.__file__).parent
YEARS = [2018, 2019, 2020]
DAY = date(2020, 2, 5)
MADE = [c for c in run.BOX_COLUMNS if c not in BOX]


def _read(dataset: str, season: int) -> pl.DataFrame:
    folder = "cbb_rating_remodel" if dataset in ("possessions", "pbp") else "cbb_blended_rating"
    frame = pl.read_parquet(FIXTURES / folder / f"{dataset}_{season}.parquet")
    if dataset == "player_box":
        made = pl.read_parquet(FIXTURES / f"cbb_daily_rating/made_{season}.parquet")
        frame = frame.join(made, on=["contest_id", "team", "player"], how="left", validate="1:1")
    return frame


@pytest.fixture(scope="module")
def people() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "cbb_daily_rating/people.parquet")


@pytest.fixture(scope="module")
def settings() -> rating.Daily:
    return run.read_settings(TOOL / "settings_mens.json", "mens")


def _shape(people: pl.DataFrame, read=_read) -> remodel_run.Loaded:
    neutral = pl.read_parquet(FIXTURES / "cbb_rating_remodel/neutral.parquet")
    links = people.select("season", "player_id", "person_id")
    changes = run.name_changes("mens")
    return remodel_run.shape(YEARS, read, links, dict.fromkeys(YEARS, neutral), changes, run.BOX_COLUMNS)


def _assemble(loaded: remodel_run.Loaded, people: pl.DataFrame, k: rating.Daily) -> run.Data:
    """As :func:`run.assemble`, which leaves the first season's lineups out."""
    games = memory.player_games({y: s.box for y, s in loaded.seasons.items()}, people)
    states = memory.remembered(games, k.memories)
    made = rating.years(loaded.seasons, loaded.arrays, loaded.threes, states, people, k.memories.height)
    return run.Data(made, loaded.seasons, people, games)


@pytest.fixture(scope="module")
def loaded(people):
    return _shape(people)


@pytest.fixture(scope="module")
def data(loaded, people, settings):
    return _assemble(loaded, people, settings)


@pytest.fixture(scope="module")
def finals(data, settings):
    return rating.final_ratings(data.years, lambda _: settings)


# ------------------------------------------------------------------ remembered stats


def test_every_box_row_is_a_player_game(data):
    for stat in ("rim_made", "fouls", "minutes", "free_throws_made"):
        raw = sum(s.box.filter(pl.col("o_poss") > 0)[stat].sum() for s in data.seasons.values())
        assert data.games[stat].sum() == pytest.approx(raw, rel=1e-12)
    assert data.games.select("season", "contest_id", "person_id").is_duplicated().sum() == 0


@pytest.mark.parametrize("stat", ["ast", "tp_pct"])
def test_opponents_are_known_from_earlier_days_only(data, stat):
    """The opponent effect written out day by day, one team at a time."""
    top, bottom = STATS[stat]
    season = data.games.filter(pl.col("season") == 2019)
    rows = season.group_by("game_date", "contest_id", "team").agg(pl.col(top).sum(), pl.col(bottom).sum())
    rows = rows.sort("game_date", "contest_id", "team").to_dicts()
    seen = season.select("contest_id", "team", f"{stat}_league", f"{stat}_opponent").unique()
    got = {(r["contest_id"], r["team"]): (r[f"{stat}_league"], r[f"{stat}_opponent"]) for r in seen.to_dicts()}
    other = {(a["contest_id"], a["team"]): b["team"] for a in rows for b in rows
             if a["contest_id"] == b["contest_id"] and a["team"] != b["team"]}  # fmt: skip
    made, allowed, sums = {}, {}, {}
    total = count = 0.0
    for day in sorted({r["game_date"] for r in rows}):
        today = [r for r in rows if r["game_date"] == day]
        total, count = total + sum(r[top] for r in today), count + sum(r[bottom] for r in today)
        sizes = [r[bottom] for r in rows if r["game_date"] <= day and r[bottom] > 0]
        pad = memory.OPPONENT_GAMES * float(np.median(sizes))
        for r in today:
            foe = other[r["contest_id"], r["team"]]
            assert got[r["contest_id"], r["team"]] == pytest.approx((total / count, allowed.get(foe, 0.0)), abs=1e-12)
        for r in today:
            foe, n = other[r["contest_id"], r["team"]], r[bottom]
            for who, effect in (
                ((r["team"], "made"), allowed.get(foe, 0.0)),
                ((foe, "allowed"), made.get(r["team"], 0.0)),
            ):
                x, m = sums.get(who, (0.0, 0.0))
                sums[who] = (x + r[top] - n * (total / count + effect), m + n)
        for (t, side), (x, m) in sums.items():
            if t in {r["team"] for r in today}:  # an idle team's effect stands still
                (made if side == "made" else allowed)[t] = x / (m + pad)


def test_the_filter_is_the_plain_loop(data, settings):
    """One estimate after another for the players with the longest careers and one with a single game."""
    careers = memory.Careers(data.games, settings.memories.height)
    k = settings.memories.stats["ast"]
    x, n = careers.evidence("ast", k.adjusted)
    b = np.array([k.means[c] for c in (*ENTRY, *STEPS)])
    fast = careers.run(x, n, k.pad, k.day, k.season, k.school) @ np.r_[1.0, b]
    sizes = np.bincount(careers.person)
    for who in [*np.argsort(-sizes)[:5], int(np.argmin(sizes))]:
        rows = np.flatnonzero(careers.person == who)
        mean, weight = float(careers.entry[rows[0]] @ b[: len(ENTRY)]), k.pad
        for i in rows:
            if i != rows[0]:
                fade = k.day * careers.gap[i] + k.season * careers.fall[i] + k.school * careers.moved[i]
                weight = 1.0 / (1.0 / weight + fade)
                mean += float(careers.steps[i] @ b[len(ENTRY) :])
            mean = (weight * mean + x[i]) / (weight + n[i])
            weight += n[i]
            assert fast[i] == pytest.approx(mean, abs=1e-12)


def test_a_season_starts_before_its_first_game(data, settings):
    states = data.years[2020].states
    opening = states.filter(pl.col("contest_id").is_null())
    assert opening["person_id"].is_unique().all()
    assert set(opening["person_id"]) == set(states["person_id"])
    first = states.filter(pl.col("contest_id").is_not_null()).group_by("person_id").agg(pl.col("game_date").min())
    both = opening.join(first, on="person_id", suffix="_first")
    assert (both["game_date_first"] - both["game_date"] == timedelta(days=1)).all()
    assert states.null_count().drop("contest_id").sum_horizontal()[0] == 0
    #: A morning in the middle of the season knows everyone, from his last game before it or his season's start.
    known = memory.as_of(states, DAY)
    assert sorted(known["person_id"]) == sorted(opening["person_id"])
    late = first.filter(pl.col("game_date") >= DAY)["person_id"]
    assert known.filter(pl.col("contest_id").is_null())["person_id"].is_in(late.to_list()).all()


def test_the_next_four_weeks_are_the_next_four_weeks(data, settings):
    ahead = memory_fit.Ahead(memory.Careers(data.games, settings.memories.height))
    games = data.games
    total, count = ahead.future("ast", adjusted=False)
    days = games["game_date"].cast(pl.Int32).to_numpy()
    beyond = (games["assists"] - games["o_poss"] * games["ast_league"]).to_numpy()
    for i in range(0, len(ahead.rows), 997):
        mine = ahead.careers.person == ahead.careers.person[ahead.rows[i]]
        window = mine & (days >= ahead.dates[i]) & (days < ahead.dates[i] + 28)
        assert count[i] == pytest.approx(games["o_poss"].to_numpy()[window].sum())
        assert total[i] == pytest.approx(beyond[window].sum(), abs=1e-9)
        assert days[ahead.rows[i]] < ahead.dates[i]


def test_opponents_ahead_are_taken_as_they_stood(data, settings):
    """With the opponent, each future game's effect is the one the opponent's earlier games gave on the rating date."""
    ahead = memory_fit.Ahead(memory.Careers(data.games, settings.memories.height))
    plain, count = ahead.future("ast", adjusted=False)
    total, _ = ahead.future("ast", adjusted=True)
    games = data.games.with_columns(pl.Series("foe", ahead.other))
    days = games["game_date"].cast(pl.Int32).to_numpy()
    season, foe, n = games["season"].to_numpy(), games["foe"].to_numpy(), games["o_poss"].to_numpy()
    effect = games["ast_opponent"].to_numpy()
    for i in range(0, len(ahead.rows), 1499):
        mine = ahead.careers.person == ahead.careers.person[ahead.rows[i]]
        off = 0.0
        for j in np.flatnonzero(mine & (days >= ahead.dates[i]) & (days < ahead.dates[i] + 28)):
            faced = np.flatnonzero((season == season[j]) & (foe == foe[j]) & (days >= ahead.dates[i]))
            off += n[j] * effect[faced[np.argmin(days[faced])]]
        assert total[i] == pytest.approx(plain[i] - off, abs=1e-9)


def test_fitting_a_memory_beats_the_start_of_the_search(data, settings):
    ahead = memory_fit.Ahead(memory.Careers(data.games, settings.memories.height))
    fade, means = memory_fit.fit_stat(ahead, "drb", False, (2019, 2020))
    n = data.games["o_poss"].to_numpy()
    pad = 8.0 * float(np.median(n[n > 0]))
    start = np.array([pad, 1.0 / (pad * 200.0), 0.1 / pad, 0.1 / pad])
    found, begun = (memory_fit.stat_error(ahead, "drb", False, f, means, (2019, 2020)) for f in (fade, start))
    assert found < begun
    assert (fade > 0).all()


# ------------------------------------------------------------------ the rating


def test_a_chance_reads_earlier_games_only(loaded):
    threes = loaded.threes
    fast = rating.earlier_chances(threes).filter(pl.col("season") == 2020)
    someone = threes["person_id"].drop_nulls().value_counts(sort=True)["person_id"][0]
    rows = threes.filter(pl.col("person_id") == someone).sort("game_date")
    level = {}
    means = dict(threes.group_by("season").agg(pl.col("made").mean()).iter_rows())
    for y, day in rows.select("season", "game_date").unique().iter_rows():
        before = threes.filter((pl.col("season") == y) & (pl.col("game_date") < day))["made"]
        last = means.get(y - 1, means[y])
        level[day] = (before.sum() + rating.LEVEL_ATTEMPTS * last) / (len(before) + rating.LEVEL_ATTEMPTS)
    for game, poss, day in (
        rows.filter(pl.col("season") == 2020).select("contest_id", "poss_num", "game_date").rows()[:40]
    ):
        past = rows.filter(pl.col("game_date") < day)
        over = sum(m - level[d] for m, d in past.select("made", "game_date").iter_rows())
        here = threes.filter((pl.col("contest_id") == game) & (pl.col("poss_num") == poss))
        if here.height == 1:
            got = fast.filter((pl.col("contest_id") == game) & (pl.col("poss_num") == poss))["chance"].item()
            assert got == pytest.approx(level[day] + over / (past.height + 300.0), abs=1e-12)


def test_later_games_change_nothing(loaded, people, data, finals, settings):
    """Every result from the morning on is rewritten: points, made threes, box scores. The ratings stay the same."""

    def rewritten(dataset: str, season: int) -> pl.DataFrame:
        frame = _read(dataset, season)
        if season != 2020 or dataset in ("team_rosters", "schedule"):
            return frame
        if dataset == "pbp":
            days = _read("possessions", season).select("contest_id", "game_date").unique()
            frame = frame.join(days, on="contest_id", how="left", maintain_order="left")
        later = pl.col("game_date").str.to_date("%m/%d/%Y") >= DAY
        changed = {
            "possessions": [pl.when(later).then(3).otherwise(pl.col("pts")).cast(frame.schema.get("pts")).alias("pts")]
            if dataset == "possessions"
            else [],
            "pbp": [pl.when(later).then(pl.lit("missed")).otherwise(pl.col("event_result")).alias("event_result")]
            if dataset == "pbp"
            else [],
            "player_box": [
                pl.when(later & (pl.col("o_poss") > 0)).then(pl.col(c) * 3 + 1).otherwise(pl.col(c)).alias(c)
                for c in run.BOX_COLUMNS
            ]
            if dataset == "player_box"
            else [],
        }[dataset]
        return frame.with_columns(changed)

    other = _assemble(_shape(people, rewritten), people, settings)
    past = rating.earlier(finals, 2020)
    a, b = (rating.rate(d.years[2020], DAY, past, settings) for d in (data, other))
    assert np.array_equal(a.stints.people, b.stints.people)
    assert other.years[2020].stints.pts.sum() > 1.2 * data.years[2020].stints.pts.sum()
    np.testing.assert_allclose(a.o, b.o, atol=1e-9)
    np.testing.assert_allclose(a.d, b.d, atol=1e-9)
    np.testing.assert_allclose(a.start_o, b.start_o, atol=1e-9)
    end = rating.rate(other.years[2020], None, past, settings)
    assert np.abs(end.o - finals[2020].o).max() > 0.1


def test_players_and_games_still_to_come_change_nothing(people, data, finals, settings, monkeypatch):
    """The season cut off at the morning: whoever first plays later isn't there at all, and the ratings stay."""

    def cut(dataset: str, season: int) -> pl.DataFrame:
        frame = _read(dataset, season)
        if season != 2020 or dataset in ("team_rosters", "schedule"):
            return frame
        seen = _read("possessions", season).filter(pl.col("game_date").str.to_date("%m/%d/%Y") < DAY)
        return frame.join(seen.select("contest_id").unique(), on="contest_id", how="semi", maintain_order="left")

    other = _assemble(_shape(people, cut), people, settings)
    past = rating.earlier(finals, 2020)
    #: The solver stops early enough to leave a few millionths between two sizes of the same problem.
    monkeypatch.setattr(remodel, "cg", lambda *args, **kw: cg(*args, **{**kw, "rtol": 1e-13, "maxiter": 5000}))
    a, b = (rating.rate(d.years[2020], DAY, past, settings) for d in (data, other))
    later = [p for p in a.stints.people if p not in b.at]
    assert sum(p in past[0].at for p in later) >= 2, "no one from last season comes back later: the test shows little"
    at = [a.at[p] for p in b.stints.people]
    np.testing.assert_allclose(a.o[at], b.o, atol=1e-8)
    np.testing.assert_allclose(a.d[at], b.d, atol=1e-8)
    #: After the first day some teams haven't played. Whoever joins them after DAY may not move their teammates.
    first = (data.years[2020].day.min() + np.timedelta64(1, "D")).astype(object)
    a, b = (rating.rate(d.years[2020], first, past, settings) for d in (data, other))
    waiting = np.bincount(a.stints.team, a.minutes, len(a.stints.teams)) == 0
    assert waiting[[a.stints.team[a.at[p]] for p in later]].any()
    for side in ("start_o", "start_d", "o", "d"):
        np.testing.assert_allclose(getattr(a, side)[at], getattr(b, side), atol=1e-8)


def test_seconds_without_a_possession_leave_no_stats(data, settings):
    """Files cut off at the morning have no stats for him, so stats carried over for his later games may not count."""
    year = data.years[2020]
    s, here = year.stints, year.here(DAY)
    box, waiting = s.box, set(year.states.filter(pl.col("contest_id").is_null())["person_id"])
    i = next(i for i, p in enumerate(s.people) if p in waiting and not here[i])
    z, _, _ = rating.remembered_box(year, DAY, settings)
    assert any(v[i] for v in z.values()), "his stats from before the season are the point of the test"
    row = box.filter(pl.col("person_id") == s.people[i]).head(1)
    early = row.with_columns(pl.lit(DAY - timedelta(days=1)).alias("game_date"), pl.lit(0.2).alias("minutes"))
    seconds = replace(year, stints=replace(s, box=pl.concat([box, early])))
    z, minutes, share = rating.remembered_box(seconds, DAY, settings)
    assert not any(v[i] for v in z.values())
    assert minutes[i] == share[i] == 0.0


def test_a_morning_before_the_first_game_is_refused(data, finals, settings):
    year = data.years[2020]
    with pytest.raises(ValueError, match="no games before"):
        rating.rate(year, year.day.min().astype(object), rating.earlier(finals, 2020), settings)


def test_first_weeks_are_the_first_four_weeks_of_games(data, settings, conferences):
    rival = final.published(data.seasons, data.years, remodel_run.published_constants("mens"), (2020,))
    year = data.years[2020]
    _, groups, _ = final.beside(data.years, settings, rival)
    end = year.day.min() + np.timedelta64(28, "D")
    assert groups["first_weeks"]
    for r in groups["first_weeks"]:
        assert r.n.sum() == pytest.approx(year.stints.n[year.after(r.day) & (year.day < end)].sum())


def test_without_a_roster_the_team_is_the_remodel_s(data, finals, settings):
    plain = replace(settings, teams=np.zeros_like(settings.teams))
    year, past = data.years[2020], rating.earlier(finals, 2020)
    r = rating.prepare(year, DAY, past, plain)
    s = replace(year.stints, early=year.before(DAY))
    pts = remodel.responses(s, settings.base.luck_share, early=True)
    team = remodel.team_fit(s, s.early, pts, settings.base, past[0])
    np.testing.assert_allclose(r.team.o, team.o, atol=1e-10)
    np.testing.assert_allclose([r.team.level, r.team.home], [team.level, team.home], atol=1e-10)
    full = rating.prepare(year, DAY, past, settings)
    assert np.abs(full.team.o - team.o).max() > 0.05


def test_the_answer_of_the_team_step(data, finals, settings):
    """Moving last season's ratings by a known amount moves the fit as :func:`rating.team_answer` says."""
    year, last = data.years[2020], finals[2019]
    s, rows, base = year.stints, year.before(DAY), settings.base
    step = np.random.default_rng(3).normal(size=(2, len(last.team.o)))
    other = replace(last, team=replace(last.team, o=last.team.o + step[0], d=last.team.d + step[1]))
    a, b = (remodel.team_fit(s, rows, s.pts, base, q) for q in (last, other))
    at = [last.stints.teams.index(t) for t in s.teams]
    answer = rating.team_answer(s, rows, base) @ (base.team_carry * np.r_[step[0][at], step[1][at]])
    got = rating.moved(s, rows, a, answer)
    for name in ("o", "d", "level", "home"):
        np.testing.assert_allclose(getattr(got, name), getattr(b, name), atol=1e-9)


def test_roster_terms_are_averages_over_expected_minutes(data, finals, settings):
    year, past = data.years[2020], rating.earlier(finals, 2020)
    r = rating.prepare(year, DAY, past, settings)
    s = r.stints
    box = rating.remembered_box(year, DAY, settings)
    f, minutes = remodel.features(s, settings.base, r.team, past, early=True, box=box)
    col = {c: i for i, c in enumerate(rating.TEAM_TERMS)}
    raw = {}
    for t in range(len(s.teams)):
        who = [i for i in np.flatnonzero(s.team == t) if minutes[i] > 0]
        share = [f["share"][i] for i in who]
        raw[t] = [sum(share) / 5.0, np.average([f["usage"][i] for i in who], weights=share),
                  np.average([f["back_o"][i] for i in who], weights=share)]  # fmt: skip
    table = np.array([raw[t] for t in range(len(s.teams))])
    played = np.bincount(s.off_team[r.rows], s.n[r.rows], len(s.teams))
    table -= np.average(table, axis=0, weights=played)
    np.testing.assert_allclose(r.terms[:, [col["share"], col["usage"], col["back_o"]]], table, atol=1e-8)


def test_players_are_centered_on_their_team(data, finals, settings):
    """Before any lineup result, a team's players, weighted by minutes, average a fifth of its rating."""
    f = rating.rate(data.years[2020], DAY, rating.earlier(finals, 2020), settings)
    s = f.stints
    for start, team in ((f.start_o, f.team.o), (f.start_d, f.team.d)):
        mean = np.bincount(s.team, f.minutes * start) / np.bincount(s.team, f.minutes)
        np.testing.assert_allclose(mean, team / 5.0, atol=1e-9)


def test_slopes_are_whole_whatever_the_current_ones_are(data, finals, settings):
    """The roster part of the regression may not depend on the slopes it starts from."""
    day, past = data.years[2020].mornings()[6], rating.earlier(finals, 2020)
    size = len(rating.TEAM_TERMS) * 2
    plain = replace(settings, teams=np.zeros(size))
    (xx, xy), (_, other) = (rating.slope_products(data.years[2020], day, past, k) for k in (settings, plain))
    np.testing.assert_allclose(xy[-size:], other[-size:], rtol=1e-6, atol=1e-5 * np.abs(other).max())
    assert np.linalg.eigvalsh(xx).min() > -1e-6 * np.trace(xx)


def test_mornings_and_windows(data):
    for year in data.years.values():
        mornings = year.mornings()
        first, last = year.day.min().astype(object), year.day.max().astype(object)
        assert mornings[0] == first + timedelta(days=7)
        assert all((b - a).days == 7 for a, b in zip(mornings, mornings[1:]))
        assert (last - mornings[-1]).days >= rating.MARGIN
        for day in mornings:
            seen, later = year.before(day), year.after(day)
            assert not (seen & later).any()
            assert later.any()


def test_fit_slopes_takes_turns_and_round_trips(data, settings):
    k, others, penalty = fit.fit_slopes(data.years, settings.base, settings.memories, (2019, 2020), (1e3, 1e5))
    assert penalty in (1e3, 1e5)
    assert set(others) == {2019, 2020}
    assert not np.allclose(others[2019].players, others[2020].players)
    saved = json.loads(json.dumps(fit.write_daily("mens", k, penalty, (2019, 2020))))
    back = rating.read_daily(saved)
    np.testing.assert_array_equal(back.players, k.players)
    np.testing.assert_array_equal(back.teams, k.teams)
    assert back.base == k.base
    assert back.memories == k.memories
    assert back.moments == k.moments


# ------------------------------------------------------------------ the comparison


@pytest.fixture(scope="module")
def conferences() -> pl.DataFrame:
    """Two halves of the ten teams stand in for conferences: these games have only one."""
    teams = sorted(pl.read_parquet(FIXTURES / "cbb_blended_rating/team_rosters_2020.parquet")["team"].unique())
    return pl.DataFrame({"season": 2020, "team": teams, "conference": ["a"] * 5 + ["b"] * 5})


def test_the_rival_is_the_published_blend(data, monkeypatch):
    """As of the morning after February 1 it must be the rating the blend's own code gives through February 1."""
    k = remodel_run.published_constants("mens")
    monkeypatch.setattr(rating.Year, "mornings", lambda self: [date(self.stints.season, 2, 2)])
    mine = final.published(data.seasons, data.years, k, (2020,))[2020][date(2020, 2, 2)]
    arrays = {y: v.stints for y, v in data.years.items()}
    theirs = published_blend(data.seasons, arrays, k, [2020])[2020].feb
    np.testing.assert_allclose(mine.o, theirs.o, atol=1e-9)
    np.testing.assert_allclose(mine.d, theirs.d, atol=1e-9)
    np.testing.assert_allclose(mine.team.o, theirs.team.o, atol=1e-9)


def test_report_on_real_games(data, settings, conferences):
    rival = final.published(data.seasons, data.years, remodel_run.published_constants("mens"), (2020,))
    begin = date(2020, 1, 15)
    rows, groups, finals = final.beside(data.years, settings, rival, {2020: begin})
    assert all(r.day >= begin for r in rows)
    assert all(r.day >= begin for r in groups["first_weeks"])
    for r in rows:
        window = data.years[2020].after(r.day)
        assert r.n.sum() == pytest.approx(data.years[2020].stints.n[window].sum())
    assert 0 < sum(r.n.sum() for r in groups["freshman"]) < sum(r.n.sum() for r in rows)
    assert groups["transfer"] == []  # nobody moved within this conference
    report = final.compare(rows, groups, data.years, conferences, draws=50)
    gap = sum((r.new - r.old).sum() for r in rows) / sum(r.n.sum() for r in rows)
    assert report["all"]["difference"] == pytest.approx(gap)
    assert report["error"]["new"][2020] - report["error"]["old"][2020] == pytest.approx(gap)
    assert report["all"]["low"] <= report["all"]["high"]


def test_transfers_are_players_from_another_school(data, finals):
    """Nobody moved within this conference, so three players' last season is put at another of its schools."""
    year, s = data.years[2020], data.years[2020].stints
    assert not final.transfers(year, finals).any()
    both = [p for p in s.people if p in finals[2019].at]
    older = [p for p in s.people if p in finals[2018].at and p not in finals[2019].at]
    moved = {2019: both[:2], 2018: [*older[:1], *[p for p in both if p in finals[2018].at][-1:]]}
    other = {}
    for y, f in finals.items():
        team = f.stints.team.copy()
        for p in moved.get(y, []):
            team[f.at[p]] = (team[f.at[p]] + 1) % len(f.stints.teams)
        other[y] = replace(f, stints=replace(f.stints, team=team))
    marked = set(s.people[final.transfers(year, other)])
    #: The last of them moved before 2019, which he spent at his school of 2020.
    assert marked == {*both[:2], *older[:1]}
    floors = final.on_floor(year, np.isin(s.people, list(marked)))
    i = int(np.flatnonzero(floors)[0])
    assert marked & set(s.people[np.r_[s.off[i], s.dfn[i]]])
    i = int(np.flatnonzero(~floors)[0])
    assert not marked & set(s.people[np.r_[s.off[i], s.dfn[i]]])


def test_conference_weights(data, conferences):
    s = data.years[2020].stints
    games = np.unique(s.game)
    row = final.Scored(2020, DAY, games, np.ones(len(games)), np.zeros(len(games)), np.ones(len(games)))
    draw = final.by_conference([row], data.years, conferences)
    half = dict(conferences.select("team", "conference").iter_rows())
    sides = {g: {half[s.teams[t]] for t in s.off_team[s.game == g]} for g in games[:20]}
    rng = np.random.default_rng(0)
    for _ in range(5):
        w = draw(rng)[0]
        whole = {c: w[i] for i, g in enumerate(games[:20]) for c in sides[g] if len(sides[g]) == 1}
        assert sum(whole.values()) == pytest.approx(2.0) or len(whole) < 2
        for i, g in enumerate(games[:20]):
            assert w[i] == pytest.approx(np.mean([whole.get(c, 2.0 - sum(whole.values())) for c in sides[g]]))


def test_the_pass_rule():
    good = {"difference": -2.0, "low": -3.0, "high": -1.0, "seasons": {2027: -2.0, 2028: -1.0}}
    report = {"all": good, "transfer": good, "freshman": good, "first_weeks": good}
    assert final.verdict(report)
    assert not final.verdict({**report, "all": {**good, "high": 0.1}})
    assert not final.verdict({**report, "all": {**good, "seasons": {2027: -2.0, 2028: 0.1}}})
    assert not final.verdict({**report, "freshman": {**good, "low": 0.2, "high": 0.9}})
    assert final.verdict({**report, "freshman": {**good, "low": -0.2, "high": 0.9}})


# ------------------------------------------------------------------ the command line


@pytest.mark.parametrize("league", ["mens", "womens"])
def test_committed_settings(league):
    k = run.read_settings(TOOL / f"settings_{league}.json", league)
    assert k.base.team_lambda == fit.CHOSEN[league]["team_lambda"]
    assert k.base.rating_lambda == fit.CHOSEN[league]["rating_lambda"]
    assert set(k.memories.stats) == set(STATS)
    assert len(k.players) == 2 * len(k.base.use)
    saved = json.loads((TOOL / f"settings_{league}.json").read_text(encoding="utf-8"))
    assert saved["fitted_on"] == list(fit.FITTED)
    with pytest.raises(SystemExit, match="settings are the"):
        run.read_settings(TOOL / f"settings_{league}.json", "womens" if league == "mens" else "mens")


def test_a_table_has_everyone_who_played(data, finals, settings):
    got = run.table(data, 2020, DAY, rating.rate(data.years[2020], DAY, rating.earlier(finals, 2020), settings))
    box = data.seasons[2020].box.filter(pl.col("game_date") < DAY)
    played = box["person_id"].unique()  # also who was on for seconds of defense only
    assert got["minutes"].sum() == pytest.approx(box["minutes"].sum())
    assert set(got["person_id"]) == set(played)
    assert got["person_id"].is_unique().all()
    assert got.filter(pl.col("person_id").str.starts_with("m"))["player"].null_count() == 0
    assert (got["as_of"] == DAY).all()


def test_used_up_seasons_are_refused(tmp_path):
    args = ["--root", str(tmp_path), "--settings", str(TOOL / "settings_mens.json"), "--out", str(tmp_path / "x.json")]
    for season in (*run.USED_UP, *final.FINAL):
        with pytest.raises(SystemExit):
            run.main(["score", *args, "--seasons", str(season)])
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("step", "extra", "says"),
    [
        ("score", ["--seasons", "2022", "--day", "2022-01-10"], "only rate takes --day"),
        ("fit", ["--day", "2022-01-10"], "only rate takes --day"),
        ("fit", ["--seasons", "2018"], "takes no --settings or --seasons"),
    ],
)
def test_choices_a_step_would_ignore_are_refused(step, extra, says, tmp_path, capsys):
    args = ["--root", str(tmp_path), "--out", str(tmp_path / "x.json")]
    with pytest.raises(SystemExit):
        run.main([step, *args, *extra])
    assert says in capsys.readouterr().err


def test_final_runs_once_on_frozen_settings(tmp_path):
    def git(*args: str, when: str = "2027-01-01T12:00:00") -> None:
        who = ["-c", "user.name=t", "-c", "user.email=t@example.com"]
        env = {"GIT_COMMITTER_DATE": when, "GIT_AUTHOR_DATE": when, "PATH": "/usr/bin:/bin:/usr/local/bin"}
        subprocess.run(["git", "-C", str(tmp_path), *who, *args], check=True, capture_output=True, env=env)

    def stamp(path: Path, when: date) -> None:
        at = datetime(when.year, when.month, when.day, 12).timestamp()
        os.utime(path, (at, at))

    path, out, root, after = tmp_path / "settings.json", tmp_path / "result.json", tmp_path / "root", date(2028, 4, 10)
    root.mkdir()
    (root / "possessions_2027.parquet").write_text("")
    stamp(root / "possessions_2027.parquet", after)
    path.write_text("{}")
    git("init", "-q")
    with pytest.raises(SystemExit, match="commit the settings"):
        run.refuse_final(path, out, root, after)
    git("add", "settings.json")
    git("commit", "-qm", "frozen")
    run.refuse_final(path, out, root, after)
    with pytest.raises(SystemExit, match="not over"):
        run.refuse_final(path, out, root, date(2028, 4, 1))
    stamp(root / "possessions_2027.parquet", date(2028, 2, 1))
    with pytest.raises(SystemExit, match="new folder"):
        run.refuse_final(path, out, root, after)
    stamp(root / "possessions_2027.parquet", after)
    path.write_text("{} ")
    with pytest.raises(SystemExit, match="commit the settings"):
        run.refuse_final(path, out, root, after)
    git("commit", "-qam", "changed", when="2027-02-01T12:00:00")
    with pytest.raises(SystemExit, match="after the freeze"):
        run.refuse_final(path, out, root, after)
    out.write_text("{}")
    with pytest.raises(SystemExit, match="scored once"):
        run.refuse_final(path, out, root, after)


def test_final_wants_whole_seasons(data):
    """These fixtures end with a conference tournament in March, before the title game."""
    with pytest.raises(SystemExit, match="before the title game"):
        run.refuse_unfinished(dict.fromkeys(final.FINAL, data.years[2020]))


@pytest.mark.parametrize("extra", [["--out", "x.json"], ["--settings", "x.json"], ["--seasons", "2022"]])
def test_final_takes_no_choices(extra, capsys):
    with pytest.raises(SystemExit):
        run.main(["final", "--root", "nowhere", "--league", "mens", *extra])
    assert "--root and --league only" in capsys.readouterr().err


def test_season_of_a_day():
    assert [run.season_of(d) for d in (date(2026, 11, 4), date(2027, 1, 2), date(2027, 4, 5))] == [2027] * 3
