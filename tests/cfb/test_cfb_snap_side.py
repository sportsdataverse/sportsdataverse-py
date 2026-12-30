"""Snaps ESPN starts with the team that did not have the ball (NM-1041), on six real games."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _box_sides, _misfiled_snaps, _prepare_plays, _refiled_snap

# the injected line is a placeholder; test_default_odds_warn asserts the warning (x3a: its colon)
pytestmark = pytest.mark.filterwarnings(
    r"ignore:CFB game \d+\x3a no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
)

FIX = Path(__file__).parent / "fixtures" / "snap_side"
ODDS = {"gameSpread": 2.5, "overUnder": 55.5, "homeFavorite": True, "gameSpreadAvailable": False}
STATE = ("start.down", "start.distance", "start.yardsToEndzone", "end.yardsToEndzone")


def _summary(game_id: int) -> dict:
    return json.loads(gzip.decompress((FIX / f"{game_id}.json.gz").read_bytes()))


@pytest.fixture(scope="module")
def plays(tmp_path_factory):
    folder, done = tmp_path_factory.mktemp("summaries"), {}

    def processed(game_id: int) -> list[dict]:
        if game_id not in done:
            (folder / f"{game_id}.json").write_text(json.dumps(_summary(game_id)))
            game = CFBPlayProcess(game_id, path_to_json=str(folder), join_participants=False, odds_override=ODDS)
            game.cfb_pbp_disk()
            game.run_processing_pipeline()
            done[game_id] = game.plays_json
        return done[game_id]

    return processed


def _snap(rows: list[dict], period: int, clock: str) -> dict:
    (row,) = [r for r in rows if (r["period"], r["clock.displayValue"]) == (period, clock) and r["start.down"] > 0]
    return row


@pytest.mark.parametrize(
    ("game_id", "clock", "period", "team", "state"),
    [
        # two in a row, 22 yards from the wrong goal line
        (401236017, "14:52", 4, 197, [1, 10, 78, 78]),
        (401236017, "14:14", 4, 197, [2, 10, 78, 75]),
        # the teams had just changed ends: the snap starts where the one before left the ball
        (312880154, "14:50", 4, 259, [4, 3, 57, 55]),
        (312460333, "15:00", 2, 2309, [2, 5, 68, 68]),
        # just took over: "2nd & goal" at the wrong goal line is 1st & 10, and the next snap is 2nd & 8
        (401301002, "14:45", 4, 93, [1, 10, 78, 76]),
    ],
)
def test_a_misfiled_snap_goes_back_to_its_offense(plays, game_id, clock, period, team, state):
    row = _snap(plays(game_id), period, clock)
    assert row["start.pos_team.id"] == team
    assert [row[c] for c in STATE] == state


def test_a_sentence_with_the_wrong_player_moves_nothing():
    """252530099 names players of the defense, and the drive and both neighbors side with ESPN."""
    summary = _summary(252530099)
    rows = _prepare_plays(summary["drives"])
    sides, _ = _box_sides(summary["boxscore"])
    wrong = [
        t
        for t, team in rows.select("text", "start.team.id").iter_rows()
        if t.startswith("Rudy Burgess rush") and int(team) != sides["rudy burgess"]
    ]
    assert len(wrong) == 6
    assert _misfiled_snaps(rows, summary["boxscore"]) == {}


def test_the_first_of_two_misfiled_snaps_after_a_takeover_is_first_down(plays):
    """ESPN files Boston College's first snap after a punt, and its next one, as Wake Forest's 4th & 1 and 1st & 10."""
    (row,) = [r for r in plays(312740103) if (r["text"] or "").endswith("to the BC 38 for a 1ST down.")]
    assert row["start.pos_team.id"] == 103
    assert [row[c] for c in STATE] == [1, 10, 58, 62]


def test_the_end_of_a_refiled_snap_follows_who_kept_the_ball():
    """Texas's 14:52 snap in 401236017, with ESPN's "no spot" marker and with a fumble in its sentence."""
    rows = _prepare_plays(_summary(401236017)["drives"])
    fields = ["start.team.id", "end.team.id", "start.distance", "start.yardsToEndzone", "end.yardsToEndzone"]
    rows = rows.select(
        "text", "period.number", "clock.displayValue", "start.down", *(pl.col(c).cast(pl.Int64) for c in fields)
    )
    rows = rows.to_dicts()
    (i,) = [k for k, r in enumerate(rows) if (r["period.number"], r["clock.displayValue"]) == (4, "14:52")]
    taken = _refiled_snap(rows, i, 197, {i: 197, i + 1: 197})
    assert (taken["end.team.id"], taken["end.yardsToEndzone"]) == (197, 78)
    kept = [r | {"text": r["text"] + " fumbled, recovered by OKST"} if k == i else r for k, r in enumerate(rows)]
    assert _refiled_snap(kept, i, 197, {i: 197, i + 1: 197})["end.team.id"] == 197
    assert _refiled_snap(kept, i, 197, {i: 197})["end.team.id"] == rows[i]["end.team.id"]  # the other team's snap next
    fourth = [r | {"start.down": 4} if k == i else r for k, r in enumerate(rows)]
    assert _refiled_snap(fourth, i, 197, {i: 197, i + 1: 197})["end.team.id"] == 197
    assert _refiled_snap(fourth, i, 197, {i: 197})["end.team.id"] == rows[i]["end.team.id"]
    timeout = rows[i] | {"text": "Timeout TEXAS, clock 14:20"}  # with a down, by the other team
    called = [*kept[: i + 1], timeout, *kept[i + 1 :]]
    assert _refiled_snap(called, i, 197, {i: 197, i + 2: 197})["end.team.id"] == 197
    unknown = [r | {"end.yardsToEndzone": -1} if k == i else r for k, r in enumerate(rows)]
    assert _refiled_snap(unknown, i, 197, {i: 197, i + 1: 197})["end.yardsToEndzone"] == -1
