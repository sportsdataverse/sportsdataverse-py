"""fantasy_luck on real leagues, against the platforms' own standings, seeds and playoff brackets.

Provenance: tests/fixtures/fantasy_luck/README.md.
"""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest

from sportsdataverse.analytics import fantasy_luck as fl
from sportsdataverse.errors import NoDataError

FIX = Path(__file__).parent / "fixtures" / "fantasy_luck"
ESPN = ("espn_fba_1535462463", "espn_ffl_557722070")
SLEEPER = ("sleeper_289646328504385536", "sleeper_median_game", "sleeper_late_start")


def _raw(name: str) -> dict:
    return json.loads((FIX / f"{name}.json").read_text())


def _league(name: str) -> fl.FantasySeason:
    raw = _raw(name)
    if name.startswith("espn"):
        return fl.parse_espn_fantasy_season(raw)
    weeks = {int(week): rows for week, rows in raw["matchups"].items()}
    return fl.parse_sleeper_fantasy_season(raw["league"], raw["rosters"], raw["users"], weeks)


def _through(league: fl.FantasySeason, week: int) -> fl.FantasySeason:
    """The league as it stood after ``week``: later weeks keep their pairings and lose their scores."""
    done = pl.col("week") <= week
    scores = [pl.when(done).then(pl.col(c)).alias(c) for c in ("points", "opponent_points", "result")]
    return replace(league, games=league.games.with_columns(*scores, is_final=done))


def _rows(frame: pl.DataFrame) -> dict[int, dict]:
    return {row["team_id"]: row for row in frame.iter_rows(named=True)}


@pytest.mark.parametrize("name", ESPN)
def test_espn_records_match_the_standings(name):
    luck = _rows(fl.fantasy_luck(_league(name)))
    official = {t["id"]: t["record"]["overall"] for t in _raw(name)["teams"]}
    assert {t: {k: r[k] for k in ("wins", "losses", "ties")} for t, r in luck.items()} == official


@pytest.mark.parametrize("name", SLEEPER)
def test_sleeper_records_match_the_standings(name):
    luck = _rows(fl.fantasy_luck(_league(name)))
    # the scores of one 2018 matchup were corrected after its result went into the standings (see the README)
    corrected = {2, 6} if name == "sleeper_289646328504385536" else set()
    for roster in _raw(name)["rosters"]:
        if roster["roster_id"] in corrected:
            continue
        row, official = luck[roster["roster_id"]], roster["settings"]
        for ours, median, theirs in (
            ("wins", "median_wins", "wins"),
            ("losses", "median_losses", "losses"),
            ("ties", "median_ties", "ties"),
        ):
            assert row[ours] + (row[median] or 0) == official[theirs]


def test_the_median_game_can_be_tied():
    luck = fl.fantasy_luck(_league("sleeper_median_game"))
    assert luck["median_ties"].sum() == 2
    assert luck["ties"].sum() == 0


def test_the_official_records_decide_whether_weeks_before_start_week_count():
    assert _league("sleeper_289646328504385536").games["week"].min() == 1  # start_week 2, but 13 games counted
    assert _league("sleeper_late_start").games["week"].min() == 4


def test_a_sleeper_league_that_has_not_started_keeps_only_its_own_weeks():
    raw = _raw("sleeper_late_start")
    raw["league"]["settings"].update(leg=1, last_scored_leg=0)
    for roster in raw["rosters"]:
        roster["settings"] = {}
    weeks = {int(week): rows for week, rows in raw["matchups"].items()}
    league = fl.parse_sleeper_fantasy_season(raw["league"], raw["rosters"], raw["users"], weeks)
    assert league.games["week"].min() == 4
    assert not league.games["is_final"].any()


def test_expected_wins_by_hand():
    # ESPN basketball week 5 alone: expected wins are the share of the nine other teams outscored
    league = _through(_league(ESPN[0]), 5)
    scores = league.games.filter(pl.col("week") == 5).select("team_id", "points").rows()
    by_hand = {t: sum(p > other for _, other in scores) / 9 for t, p in scores}
    luck = _rows(fl.fantasy_luck(league))
    assert {t: pytest.approx(v) for t, v in by_hand.items()} == {t: r["expected_wins"] for t, r in luck.items()}
    assert sorted(round(v * 9) for v in by_hand.values()) == list(range(10))


@pytest.mark.parametrize("name", ESPN + SLEEPER)
def test_luck_is_zero_sum(name):
    luck = fl.fantasy_luck(_league(name))
    assert luck.schema == fl.LUCK_SCHEMA
    assert luck["luck"].sum() == pytest.approx(0, abs=1e-9)


def test_a_week_in_progress_is_not_counted():
    league = _league(ESPN[0])
    live = league.games.filter(pl.col("week") == 10)
    assert live["is_final"].to_list() == [False] * 10
    assert live["points"].null_count() == 10
    assert league.games["week"].unique().sort().to_list() == list(range(5, 20))
    assert fl.fantasy_luck(league)["games"].unique().to_list() == [5]


@pytest.mark.parametrize("name", ESPN)
def test_espn_seeds_follow_the_league_rule(name):
    league = _league(name)
    finished = replace(league, games=league.games.filter(pl.col("is_final")))
    odds = _rows(fl.fantasy_playoff_odds(finished, n_sims=1))
    assert {t: r["average_seed"] for t, r in odds.items()} == {t["id"]: t["playoffSeed"] for t in _raw(name)["teams"]}


@pytest.mark.parametrize("name", SLEEPER)
def test_a_finished_season_sends_the_real_teams_to_the_playoffs(name):
    odds = fl.fantasy_playoff_odds(_league(name), n_sims=1)
    entered = {
        game[side]
        for game in _raw(name)["winners_bracket"]
        for side in ("t1", "t2")
        if game["r"] <= 2 and game.get(side) and not game.get(f"{side}_from")
    }
    assert set(odds.filter(pl.col("playoff_odds") == 1)["team_id"]) == entered
    assert odds.filter(pl.col("playoff_odds") == 0).height == odds.height - len(entered)


def test_head_to_head_is_skipped_when_teams_have_not_met_equally_often():
    # three teams 2-1; team 0 beat team 1, team 2 has met neither: points for decide (team 2, 0, 1)
    pct = np.full((1, 3), 2 / 3)
    points = np.array([[200.0, 100.0, 300.0]])
    h2h = np.array([[[0, 1, 0], [0, 0, 0], [0, 0, 0]]], dtype=float)
    met = np.array([[0, 1, 0], [1, 0, 0], [0, 0, 0]])
    assert fl._seed(pct, points, h2h, met, use_h2h=True).tolist() == [[2, 3, 1]]
    # only teams 0 and 1 level, one meeting: the winner goes first however few points it has
    pct = np.array([[0.5, 0.5, 0.9]])
    points = np.array([[100.0, 200.0, 0.0]])
    assert fl._seed(pct, points, h2h, met, use_h2h=True).tolist() == [[2, 3, 1]]
    assert fl._seed(pct, points, h2h, met, use_h2h=False).tolist() == [[3, 2, 1]]


@pytest.mark.parametrize("name", [ESPN[0], "sleeper_289646328504385536", "sleeper_median_game"])
def test_odds_add_up(name):
    league = _league(name)
    league = league if name.startswith("espn") else _through(league, 8)
    odds = fl.fantasy_playoff_odds(league, n_sims=500, seed=3)
    n = odds.height
    assert odds.schema == fl.ODDS_SCHEMA
    assert odds["playoff_odds"].sum() == pytest.approx(league.playoff_teams)
    assert odds["top_seed_odds"].sum() == pytest.approx(1)
    assert odds["average_seed"].sum() == pytest.approx(n * (n + 1) / 2)
    # every matchup has one winner, and the median game gives out half a win per team per week
    weeks = league.games.group_by("week").len().height
    assert odds["projected_wins"].sum() == pytest.approx(n * weeks / 2 * (2 if league.median_game else 1))
    assert odds.equals(fl.fantasy_playoff_odds(league, n_sims=500, seed=3))


def test_scoring_averages_are_pulled_toward_the_league():
    league = _through(_league("sleeper_289646328504385536"), 4)
    odds = _rows(fl.fantasy_playoff_odds(league, n_sims=1))
    luck = _rows(fl.fantasy_luck(league))
    raw = {t: r["points_for"] / 4 for t, r in luck.items()}
    mean = sum(raw.values()) / len(raw)
    pull = {t: (odds[t]["projected_points"] - mean) / (raw[t] - mean) for t in raw}
    first = next(iter(pull.values()))
    assert 0 < first < 1
    assert all(p == pytest.approx(first) for p in pull.values())


def test_odds_beat_the_base_rate_midseason():
    # one league-season: 12 teams, 6 places, odds after each of weeks 5 to 12 against who got in
    league = _league("sleeper_289646328504385536")
    entered = set(fl.fantasy_playoff_odds(league, n_sims=1).filter(pl.col("playoff_odds") == 1)["team_id"])
    errors = [
        (row["playoff_odds"] - (row["team_id"] in entered)) ** 2
        for week in range(5, 13)
        for row in fl.fantasy_playoff_odds(_through(league, week), n_sims=2000, seed=week).iter_rows(named=True)
    ]
    assert np.mean(errors) < 0.25


def test_what_the_odds_refuse():
    league = _league(ESPN[0])
    for change, message in (
        ({"playoff_teams": 0}, "no playoffs"),
        ({"divisions": 2}, "divisions"),
        ({"tiebreak": "INTRA_DIVISION_RECORD"}, "tie-break"),
    ):
        with pytest.raises(ValueError, match=message):
            fl.fantasy_playoff_odds(replace(league, **change))
    with pytest.raises(ValueError, match="two finished weeks"):
        fl.fantasy_playoff_odds(_through(league, 5))
    with pytest.raises(ValueError, match="n_sims"):
        fl.fantasy_playoff_odds(league, n_sims=0)


def test_no_scores_yet_and_other_formats():
    league = _league(ESPN[0])
    with pytest.raises(NoDataError):
        fl.fantasy_luck(_through(league, 4))
    raw = _raw(ESPN[0])
    raw["settings"]["scoringSettings"]["scoringType"] = "H2H_MOST_CATEGORIES"
    with pytest.raises(ValueError, match="H2H_MOST_CATEGORIES"):
        fl.parse_espn_fantasy_season(raw)
    with pytest.raises(NoDataError):
        fl.parse_espn_fantasy_season({**_raw(ESPN[0]), "schedule": []})
    sleeper = _raw("sleeper_late_start")
    with pytest.raises(NoDataError):
        fl.parse_sleeper_fantasy_season(sleeper["league"], sleeper["rosters"], sleeper["users"], {})


def test_pandas_output():
    league = _league(ESPN[1])
    assert isinstance(fl.fantasy_luck(league, return_as_pandas=True), pd.DataFrame)
    assert isinstance(fl.fantasy_playoff_odds(league, n_sims=1, return_as_pandas=True), pd.DataFrame)


def test_the_fetchers_ask_for_what_the_parsers_read(monkeypatch):
    import sportsdataverse.nfl.sleeper as sleeper
    import sportsdataverse.providers.espn_fantasy.espn_fantasy as espn

    seen = {}
    monkeypatch.setattr(espn, "espn_fantasy_league_matchups", lambda **kw: seen.update(kw) or _raw(ESPN[1]))
    assert fl.espn_fantasy_season("ffl", 2026, 557722070).games.equals(_league(ESPN[1]).games)
    assert seen["params"] == {"view": ["mMatchupScore", "mSettings", "mTeam"]}

    raw = _raw("sleeper_289646328504385536")
    weeks = []
    monkeypatch.setattr(sleeper, "sleeper_league", lambda *a, **k: raw["league"])
    monkeypatch.setattr(sleeper, "sleeper_rosters", lambda *a, **k: raw["rosters"])
    monkeypatch.setattr(sleeper, "sleeper_users", lambda *a, **k: raw["users"])
    monkeypatch.setattr(sleeper, "sleeper_matchups", lambda lid, week, **k: weeks.append(week) or raw["matchups"][week])
    assert fl.sleeper_fantasy_season("289646328504385536").games.equals(_league("sleeper_289646328504385536").games)
    assert weeks == [str(week) for week in range(1, 14)]


@pytest.mark.parametrize("missing", ["winner", "totalPoints"])
def test_an_undecided_matchup_in_a_partly_final_week_has_no_score(missing):
    raw = _raw(ESPN[0])
    matchup = next(m for m in raw["schedule"] if m["matchupPeriodId"] == 9)
    source = matchup if missing == "winner" else matchup["away"]
    assert source.pop(missing) is not None
    league = fl.parse_espn_fantasy_season(raw)
    week = league.games.filter(week=matchup["matchupPeriodId"])
    assert week.height == 10 and not week["is_final"].any()
    for col in ("points", "opponent_points", "result"):
        assert week[col].null_count() == week.height
    expected = _through(_league(ESPN[0]), 8)
    assert fl.fantasy_luck(league).equals(fl.fantasy_luck(expected))
    assert fl.fantasy_playoff_odds(league, n_sims=20, seed=1).equals(
        fl.fantasy_playoff_odds(expected, n_sims=20, seed=1)
    )
