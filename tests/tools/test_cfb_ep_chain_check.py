"""The expected points chain check on real games, mostly Michigan 34, Washington 13 (January 8, 2024)."""

from pathlib import Path

import numpy as np
import pytest

from tools.models.cfb_ep_chain_check.check import (
    N_STATES,
    NO_SCORE,
    POINTS,
    model_chances,
    not_a_down,
    plays_and_moves,
    read_season,
    solve_chain,
    state_index,
)

GAMES = Path(__file__).parents[1] / "fixtures/cfb_ep_chain_check"
GAME = GAMES / "game_401551789.parquet"


@pytest.fixture(scope="module")
def game():
    return read_season(GAME)


@pytest.fixture(scope="module")
def moves(game):
    return plays_and_moves(game)


def test_points_added_make_the_final_score(game):
    assert game["half_ok"].all()
    assert (game["home_add"].sum(), game["away_add"].sum()) == (34, 13)


def test_each_scoring_drive_ends_the_chain_once(game, moves):
    # Five touchdowns and four field goals, all by the team with the ball, and two halves that ran out.
    ended = moves["end_class"][moves["end_class"] >= 0]
    assert np.bincount(ended, minlength=7).tolist() == [5, 0, 4, 0, 0, 0, 2]
    # The opening drive: eight plays, all labelled with the touchdown that ended it.
    assert moves["label"][:8].tolist() == [0] * 8
    assert moves["end_class"][:8].tolist() == [-1] * 7 + [0]
    assert not moves["flip"][:7].any()


def test_labels_name_the_next_score_of_the_half(game, moves):
    home = (game["start.pos_team.id"] == game["homeTeamId"]).to_numpy()
    adds = game.select("half", "home_add", "away_add").rows()
    for row, label in zip(moves["row"], moves["label"]):
        half = adds[row][0]
        following = next(((h, a) for k, h, a in adds[row:] if k == half and (h or a)), None)
        if following is None:
            assert label == NO_SCORE
            continue
        points, by_home = max(following), following[0] > 0
        assert label == {7: 0, 3: 2}[points] + (by_home != home[row])


def test_solved_chances_repeat_themselves_over_one_step(moves):
    keys = ("state", "next_state", "flip", "end_class")
    weight = np.ones(len(moves["state"]))
    chances = solve_chain(*(moves[k] for k in keys), weight, N_STATES)
    seen = np.unique(moves["state"])
    assert np.allclose(chances[seen].sum(axis=1), 1)
    assert np.isnan(np.delete(chances, seen, axis=0)).all()
    swap = [1, 0, 3, 2, 5, 4, 6]
    for s in seen:
        steps = []
        for i in np.flatnonzero(moves["state"] == s):
            if moves["end_class"][i] >= 0:
                steps.append(np.eye(7)[moves["end_class"][i]])
            else:
                after = chances[moves["next_state"][i]]
                steps.append(after[swap] if moves["flip"][i] else after)
        assert np.allclose(np.mean(steps, axis=0), chances[s])


def test_the_scored_model_is_the_published_one(game, moves):
    points = model_chances(game, moves["row"]) @ POINTS
    assert np.abs(points - game["EP_start"].to_numpy()[moves["row"]]).max() < 1e-5


def test_situations_are_told_apart():
    one = np.array([1])
    base = state_index(one, np.array([10]), np.array([75]), np.array([1200]))
    assert base == state_index(one, np.array([10]), np.array([71]), np.array([901]))
    for down, distance, yards, seconds in ((2, 10, 75, 1200), (1, 11, 75, 1200), (1, 10, 81, 1200), (1, 10, 75, 900)):
        assert base != state_index(np.array([down]), np.array([distance]), np.array([yards]), np.array([seconds]))


def test_tries_and_flags_on_kickoffs_are_not_downs(game):
    # Ohio State 43, Maryland 30: a flag on a try, one more before a "Defensive 2pt Conversion", one on a kickoff.
    ohio_state = read_season(GAMES / "game_401405144.parquet")
    dropped = not_a_down(ohio_state).to_numpy()
    assert ohio_state["type.text"].to_numpy()[dropped].tolist() == ["Penalty"] * 3
    assert ohio_state["start.yardsToEndzone"].to_numpy()[dropped].tolist() == [75, 3, 75]
    # UCF 35, TCU 34: a flag between two kickoff rows, and a two point pass filed as first and goal at the 3.
    ucf = read_season(GAMES / "game_401636866.parquet")
    dropped = not_a_down(ucf).to_numpy()
    assert ucf["type.text"].to_numpy()[dropped].tolist() == ["Penalty", "Pass Reception"]
    assert ucf["start.yardsToEndzone"].to_numpy()[dropped].tolist() == [75, 3]
    # A game without such rows loses nothing.
    assert not not_a_down(game).any()
    for d in (ohio_state, ucf):
        rows = plays_and_moves(d)["row"]
        assert not np.isin(rows, np.flatnonzero(not_a_down(d))).any()
        # One of these rows carries the value of a try; every row that is left has the shipped model's points.
        points = model_chances(d, rows) @ POINTS
        assert np.abs(points - d["EP_start"].to_numpy()[rows]).max() < 1e-5
