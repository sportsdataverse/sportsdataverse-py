"""Overtime win probability of the ESPN play frame (offline).

``NFLPlayProcess`` scored overtime with the regulation models, which know nothing of its rules: a team in field goal
range of a tied sudden death read as a coin flip. The rows now come from nflfastR's overtime model
(:mod:`sportsdataverse.nfl._ot_wp`), the one behind nflverse's values.

``espn_overtime_wp.csv`` holds our NFL-feed play-by-play's spread-free ``wp`` (equal to nflverse's in overtime) for
the overtimes of ten committed ESPN games: sudden death (2006, 2007), modified sudden death (2012 to 2024, 15- and
10-minute periods) and both teams possess (2025). The spread-free value is compared because ESPN's line differs from
nflverse's on some games.
"""

from __future__ import annotations

import copy
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl import nfl_fourth_down
from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess

FIX = Path(__file__).parent / "fixtures"
GAMES = {
    260917021: "summary_260917021_trimmed.json.gz",
    271209010: "summary_271209010_trimmed.json.gz",
    321014021: "summary_321014021_trimmed.json.gz",
    330915034: "legacy_spots/summary_330915034_trimmed.json.gz",
    401326443: "box_convention/summary_401326443_trimmed.json.gz",
    401547449: "summary_401547449_trimmed.json.gz",
    401671835: "summary_401671835_trimmed.json.gz",
    401772636: "summary_401772636_trimmed.json.gz",
    401772921: "summary_401772921_trimmed.json.gz",
    401772931: "overtime_tries/summary_401772931.json.gz",
}
ODDS = {"gameSpread": 2.5, "overUnder": 45.5, "homeFavorite": True, "gameSpreadAvailable": False}


def _summary(game_id: int) -> dict:
    with gzip.open(FIX / GAMES[game_id], "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _plays(game_id: int, summary: dict) -> pl.DataFrame:
    with pytest.MonkeyPatch.context() as patch:
        # the fourth-down models are fetched on first use; nothing here reads them
        patch.setattr(nfl_fourth_down, "_try_load", lambda name: None)
        proc = NFLPlayProcess(gameId=game_id, join_participants=False, odds_override=ODDS)
        proc.espn_nfl_pbp(summary=summary)
        proc.run_processing_pipeline()
    return proc.plays_frame


@pytest.fixture(scope="module")
def finals() -> dict[int, pl.DataFrame]:
    return {game_id: _plays(game_id, _summary(game_id)) for game_id in GAMES}


def _home(value: str) -> pl.Expr:
    return pl.when(pl.col("start.is_home") == True).then(pl.col(value)).otherwise(1 - pl.col(value))  # noqa: E712


def _against_the_nfl_feed(plays: pl.DataFrame, game_id: int) -> pl.DataFrame:
    truth = pl.read_csv(FIX / "espn_overtime_wp.csv").filter(pl.col("espn_game_id") == game_id)
    ours = plays.filter(pl.col("period") > 4).select(
        play_id=pl.col("id").cast(pl.Utf8).str.strip_prefix(str(game_id)).cast(pl.Int64),
        ours=_home("wp"),
        type="type.text",
    )
    return ours.join(truth, on="play_id").filter(pl.col("play_type") != "extra_point")


@pytest.mark.parametrize("game_id", GAMES)
def test_overtime_matches_the_nfl_feeds_win_probability(finals, game_id):
    both = _against_the_nfl_feed(finals[game_id], game_id)
    assert both.height >= 8
    off = both.with_columns(off=(pl.col("ours") - pl.col("home_wp")).abs()).sort("off", descending=True)
    assert off["off"].mean() < 0.01, off.head(3)
    assert off["off"].max() < 0.05, off.head(3)


def test_a_last_second_field_goal_is_not_played_after_the_period(finals):
    # ESPN stamps Green Bay's tying kick 0:00; valued there, it came after the game was already lost
    kick = finals[401772921].filter(pl.col("type.text") == "Field Goal Good", pl.col("start.TimeSecsRem") == 0)
    row = kick.row(-1, named=True)
    assert row["period"] == 5
    assert 0.3 < row["wp_before"] < 0.6


@pytest.mark.parametrize("game_id", GAMES)
def test_every_overtime_play_hands_over_to_the_next(finals, game_id):
    ot = finals[game_id].filter(pl.col("period") > 4)
    assert ot["wp_before"].is_between(0, 1).all()
    assert ot["wp_after"].is_between(0, 1).all()
    live = ot.filter(~pl.col("type.text").is_in(["Timeout", "End of Game", "End Period", "Two-minute warning"]))
    handed = live.filter(pl.col("scoringPlay") == False).with_columns(  # noqa: E712
        start_next=pl.col("home_wp_before").shift(-1)
    )
    gaps = handed.filter(pl.col("start_next").is_not_null()).select(pl.col("home_wp_after") - pl.col("start_next"))
    # the model's own values chain, but for a scoring play filtered out in between
    assert (gaps.to_series().abs() < 1e-6).sum() >= gaps.height - 2


def test_regulation_keeps_the_regulation_models(finals, monkeypatch):
    from sportsdataverse.nfl import nfl_pbp
    from sportsdataverse.nfl._ot_wp import _EspnOvertime

    monkeypatch.setattr(nfl_pbp, "_espn_overtime", lambda plays, game_id: _EspnOvertime(plays, None))
    without = _plays(401772921, _summary(401772921))
    with_model = finals[401772921]
    regulation = with_model["period"] <= 4
    for column in ("wp", "vegas_wp"):
        assert with_model.filter(regulation)[column].equals(without.filter(regulation)[column])
        assert not with_model.filter(~regulation)[column].equals(without.filter(~regulation)[column])
    assert with_model["EPA"].equals(without["EPA"])


def test_a_feed_without_drive_ids_keeps_the_regulation_value(finals):
    import numpy as np

    from sportsdataverse.nfl._ot_wp import _EspnOvertime

    plays = finals[401772921]
    overtime = _EspnOvertime(plays, np.full(plays.height, np.nan))
    scored = plays["wp"].to_numpy().copy()
    overtime.put(scored, overtime.start(np.zeros(plays.height)))
    assert (scored == plays["wp"].to_numpy()).all()


def _live_after(summary: dict, play_id: int) -> dict:
    """The summary as it stood when ``play_id`` was the newest play."""
    cut = copy.deepcopy(summary)
    drives = []
    for drive in cut["drives"]["previous"]:
        drives.append(drive)
        ids = [int(p["id"]) for p in drive["plays"]]
        if play_id in ids:
            drive["plays"] = drive["plays"][: ids.index(play_id) + 1]
            break
    cut["drives"]["previous"] = drives
    cut["header"]["competitions"][0]["status"]["type"].update(state="in", completed=False)
    return cut


@pytest.mark.parametrize("game_id", [271209010, 401671835, 401772921])
def test_a_live_overtime_reads_as_it_will_once_the_next_play_arrives(finals, game_id):
    # one of each kind: a kickoff, a field goal, a punt, a turnover, a timeout, a snap that kept the ball ...
    ot = finals[game_id].filter(pl.col("period") > 4).unique("type.text", keep="first", maintain_order=True)
    summary = _summary(game_id)
    off = []
    for row in ot.iter_rows(named=True):
        live = _plays(game_id, _live_after(summary, row["id"])).filter(pl.col("id") == row["id"]).row(0, named=True)
        off.append((abs(live["home_wp_after"] - row["home_wp_after"]), row["type.text"], row["text"]))
    off.sort(reverse=True)
    assert sum(o[0] for o in off) / len(off) < 0.02, off[:3]
    assert off[0][0] < 0.11, off[:3]


WAS_TOUCHDOWN, DEN_TIMEOUT = 4017729315062, 4017729315079  # 27-26, its two-point try failed; then a timeout


def _edited(summary: dict, *, text_ends: str | None = None, den: int = 0, was: int = 0) -> dict:
    """The live summary with the touchdown's text cut after ``text_ends`` and points added to the board."""
    edited = copy.deepcopy(summary)
    for drive in edited["drives"]["previous"]:
        for play in drive["plays"]:
            if play["period"]["number"] > 4 and play["awayScore"] == 27:
                play["awayScore"] += den
            if int(play["id"]) in (WAS_TOUCHDOWN, DEN_TIMEOUT):
                play["homeScore"] += was
                if text_ends and text_ends in play["text"]:
                    play["text"] = play["text"].split(text_ends)[0] + text_ends
    return edited


def _washington(summary: dict, play_id: int) -> float:
    row = _plays(401772931, _live_after(summary, play_id)).filter(pl.col("id") == play_id).row(0, named=True)
    return row["home_wp_after"]


def test_a_live_touchdown_is_valued_by_its_try():
    summary = _summary(401772931)
    # the try failed: Washington trails by one after its only answer and has lost, on the touchdown and the timeout
    assert _washington(summary, WAS_TOUCHDOWN) == pytest.approx(0, abs=1e-6)
    assert _washington(summary, DEN_TIMEOUT) == pytest.approx(0, abs=1e-6)
    # the same touchdown before its try: a made kick ties it and Denver gets the ball
    kick_to_come = _washington(_edited(summary, text_ends="TOUCHDOWN."), WAS_TOUCHDOWN)
    assert 0.3 < kick_to_come < 0.5
    # going for two instead: 49% to win at once, not 95% to tie
    declared = _washington(_edited(summary, text_ends="TWO-POINT CONVERSION ATTEMPT."), WAS_TOUCHDOWN)
    assert declared == pytest.approx(0.49, abs=0.02)
    # trailing by eight it needs two
    two_to_come = _washington(_edited(summary, text_ends="TOUCHDOWN.", den=1), WAS_TOUCHDOWN)
    assert 0.4 * kick_to_come < two_to_come < 0.65 * kick_to_come


def test_a_live_timeout_after_a_score_stands_where_the_score_left_it():
    tied = _edited(_summary(401772931), text_ends="TOUCHDOWN.", was=1)
    after_kick = _washington(tied, WAS_TOUCHDOWN)
    assert 0.3 < after_kick < 0.5
    assert _washington(tied, DEN_TIMEOUT) == pytest.approx(after_kick, abs=1e-6)


DEN_TOUCHDOWN, DEN_TRY = 4017729314687, 4017729314710


def _try_play(touchdown: dict, play_id: int, kind: str, text: str, points: int) -> dict:
    """The try of ``touchdown`` on a row of its own, as ESPN files one in its older games and other feeds always do."""
    play = {**copy.deepcopy(touchdown), "id": str(play_id), "sequenceNumber": str(play_id)[-4:] + "00", "text": text}
    play["type"] = {"id": "0", "text": kind}
    side = "homeScore" if touchdown["start"]["team"]["id"] == "28" else "awayScore"
    play[side] += points
    play["scoringPlay"] = points > 0
    line = 98 if side == "homeScore" else 2
    play["start"].update(down=-1, distance=-1, yardLine=line, yardsToEndzone=2)
    play["end"].update(down=-1, distance=-1)
    return play


def _split_try(summary: dict, touchdown_id: int, *tries: tuple[int, str, str, int], on_touchdown: int = 0) -> dict:
    """The summary with ``touchdown_id``'s try taken off its row and ``tries`` filed after it."""
    split = copy.deepcopy(summary)
    for drive in split["drives"]["previous"]:
        for at, play in enumerate(drive["plays"]):
            if int(play["id"]) == touchdown_id:
                play["text"] = play["text"].split("TOUCHDOWN.")[0] + "TOUCHDOWN."
                play["awayScore"] += on_touchdown
                drive["plays"][at + 1 : at + 1] = [_try_play(play, *row) for row in tries]
                return split
    raise AssertionError(touchdown_id)


def _row(plays: pl.DataFrame, play_id: int) -> dict:
    return plays.filter(pl.col("id") == play_id).row(0, named=True)


def test_a_try_on_its_own_row_is_worth_its_odds_not_its_result(finals):
    kick = "W.Lutz extra point is GOOD, Center-M.Fraboni, Holder-J.Crawshaw."
    summary = _split_try(_summary(401772931), DEN_TOUCHDOWN, (DEN_TRY, "Extra Point Good", kick, 1), on_touchdown=-1)
    plays = _plays(401772931, summary)
    truth = pl.read_csv(FIX / "espn_overtime_wp.csv").filter(pl.col("play_type") == "extra_point")["home_wp"].item()
    point = _row(plays, DEN_TRY)
    assert 1 - point["wp"] == pytest.approx(truth, abs=1e-4)
    # the touchdown ends where its try starts, and the try ends where the kickoff does on the unsplit game
    assert _row(plays, DEN_TOUCHDOWN)["home_wp_after"] == pytest.approx(point["home_wp_before"], abs=1e-6)
    kickoff = finals[401772931].filter(pl.col("id") == 4017729314725).row(0, named=True)
    assert point["home_wp_after"] == pytest.approx(kickoff["home_wp_before"], abs=1e-6)
    assert point["home_wp_before"] > point["home_wp_after"]


def test_an_answer_that_needs_its_two_points_is_worth_the_chance_of_them():
    # Denver led by eight: Washington's try decides whether there is a third possession at all
    good = "TWO-POINT CONVERSION ATTEMPT. M.Mariota pass to J.McNichols is complete. ATTEMPT SUCCEEDS."
    summary = _split_try(
        _edited(_summary(401772931), den=1), WAS_TOUCHDOWN, (WAS_TOUCHDOWN + 5, "Two-Point Conversion Good", good, 2)
    )
    kickoff = next(
        copy.deepcopy(p) for d in summary["drives"]["previous"] for p in d["plays"] if int(p["id"]) == 4017729314564
    )
    kickoff.update(
        id=str(WAS_TOUCHDOWN + 9), sequenceNumber="507100", awayScore=28, homeScore=28, clock={"displayValue": "2:47"}
    )
    for drive in summary["drives"]["previous"]:
        ids = [int(p["id"]) for p in drive["plays"]]
        if WAS_TOUCHDOWN + 5 in ids:
            drive["plays"] = [*drive["plays"][: ids.index(WAS_TOUCHDOWN + 5) + 1], kickoff]
    plays = _plays(401772931, _live_after(summary, WAS_TOUCHDOWN + 9))
    touchdown, two = _row(plays, WAS_TOUCHDOWN), _row(plays, WAS_TOUCHDOWN + 5)
    assert two["home_wp_after"] > 0.3
    assert touchdown["home_wp_after"] == pytest.approx(0.49 * two["home_wp_after"], abs=0.01)
    assert two["wp"] == pytest.approx(0.49 * two["home_wp_after"], abs=0.02)


def test_a_live_timeout_reads_past_a_try_a_penalty_wiped_out():
    tied = _edited(_summary(401772931), text_ends="TOUCHDOWN.", was=1)
    wiped = "J.Moody extra point is GOOD. PENALTY on WAS-T.Way, False Start, 5 yards, enforced at DEN 15 - No Play."
    summary = _split_try(tied, WAS_TOUCHDOWN, (WAS_TOUCHDOWN + 5, "Penalty", wiped, 0))
    touchdown = _washington(tied, WAS_TOUCHDOWN)
    timeout = _row(_plays(401772931, _live_after(summary, DEN_TIMEOUT)), DEN_TIMEOUT)
    assert timeout["home_wp_after"] == pytest.approx(touchdown, abs=1e-6)
    assert timeout["home_wp"] == pytest.approx(touchdown, abs=0.02)
