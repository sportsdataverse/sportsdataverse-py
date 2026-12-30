"""Hide-and-recover scoring of the optional NCAA tackler supplement, on one real game.

Arkansas State-Nevada, 16 December 2018 (ESPN 401035252, NCAA contest 1641217), cut from the public
espn_cfb_pbp, ncaa_mfb_pbp and espn_cfb_game_rosters releases as downloaded on 2026-12-30: the 107 rushes and
receptions both feeds describe alike, and the roster rows of the players ESPN credits. On ten of them the NCAA
feed names the wrong team on offense, although every recovered tackler is ESPN's own.
"""

from pathlib import Path

import polars as pl
import pytest

from tools.validation.cfb_tackle_recovery import NAMES, SLOTS, _records, _summary, score_game, verdict

DATA = Path(__file__).parent / "fixtures" / "cfb_tackle_recovery"


@pytest.fixture
def game():
    plays = pl.read_csv(DATA / "plays.csv", schema_overrides=dict.fromkeys(NAMES, pl.String))
    ncaa = pl.read_csv(DATA / "ncaa.csv", schema_overrides={"contest_id": pl.String, "espn_game_id": pl.String})
    return plays, ncaa, _records(pl.read_csv(DATA / "rosters.csv").to_dicts(), [])


def test_blanked_credit_is_recovered_and_reversed_offenses_are_flagged(game):
    scored = score_game(*game, [])
    assert _summary(scored["rows"]) == {
        "blanked": 101,
        "recovered": 71,
        "coverage": 71 / 101,
        "exact": 71,
        "partial": 0,
        "disagree": 0,
        "disagree_rate": 0.0,
        "wrong_team": 10,
        "ambiguous_rejected": 0,
    }
    assert not scored["added"]


def test_a_changed_answer_is_a_disagreement_so_the_matcher_never_saw_it(game):
    plays, ncaa, records = game
    # The second play is Tyson Williams' tackle (4241617). Name Malik Reed (3124634) as ESPN's answer instead.
    solo = plays["solo_tackle_1_player_id"].to_list()
    assert solo[1] == 4241617
    solo[1] = 3124634
    changed = plays.with_columns(solo_tackle_1_player_id=pl.Series(solo, dtype=pl.Int64))
    summary = _summary(score_game(changed, ncaa, records, [])["rows"])
    assert (summary["exact"], summary["disagree"]) == (70, 1)


def test_a_play_espn_left_empty_counts_as_an_added_credit(game):
    plays, ncaa, records = game
    empty = pl.int_range(pl.len()) == 1
    plays = plays.with_columns(pl.when(~empty).then(pl.col(c)).alias(c) for c in (*SLOTS, *NAMES))
    scored = score_game(plays, ncaa, records, [])
    assert dict(scored["added"]) == {(4241617, 2440): 1}
    assert _summary(scored["rows"])["blanked"] == 100


def _season(recovered: int, disagree: int, wrong: int) -> dict:
    return {"recovered": recovered, "disagree_rate": disagree / recovered if recovered else None, "wrong_team": wrong}


def test_the_rule_on_the_measured_seasons():
    box = {"games": 800, "players": 2098, "gap_before": 7617, "gap_after": 1914, "closer": 2080, "further": 18}
    none = dict.fromkeys(box, 0)
    assert verdict({"all": _season(45211, 150, 0)}, box) == ("pass", [])  # 2023
    assert verdict({"all": _season(13747, 45, 1)}, none)[0] == "fail"  # 2014: no box, one wrong-team flag
    assert verdict({"all": _season(13747, 45, 0)}, none) == ("not testable", ["ESPN has no defensive box"])
    assert verdict({"all": _season(13747, 45, 0)}, {**none, "games": 700})[1] == ["the supplement adds nobody"]
    assert verdict({"all": _season(0, 0, 0)}, none)[0] == "not testable"  # 2013
    assert verdict({"all": _season(45211, 679, 0)}, box)[0] == "fail"  # just over 1.5%
    assert verdict({"all": _season(45211, 150, 0)}, {**box, "gap_after": 7617})[0] == "fail"
