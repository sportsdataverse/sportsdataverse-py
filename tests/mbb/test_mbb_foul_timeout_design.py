"""The bonus and timeout inputs of ``tools/models/mbb_prediction/foul_timeout_design.py``, on hand-counted plays."""

import polars as pl

from tools.models.mbb_prediction.foul_timeout_design import foul_timeout_state, verdict

HOME, AWAY = 1, 2


def _plays(rows: list[tuple[int, str, int]], game: str = "1") -> pl.DataFrame:
    return pl.DataFrame(
        {
            "game_id": [game] * len(rows),
            "period_number": [r[0] for r in rows],
            "type_text": [r[1] for r in rows],
            "team_id": [r[2] for r in rows],
            "home_team_id": [HOME] * len(rows),
        }
    )


def test_halves_bonus_double_bonus_and_overtime() -> None:
    away = [(2, "PersonalFoul", AWAY)] * 10
    home = [(2, "PersonalFoul", HOME)] * 6
    s = foul_timeout_state(_plays([(1, "PersonalFoul", AWAY)] * 3 + away + home + [(3, "PersonalFoul", HOME)]), 2)
    edge = s["bonus_edge"].to_list()
    assert edge[2] == 0  # three first-half fouls, gone at the half
    assert edge[8] == 0  # the sixth of the second half
    assert edge[9] == 1  # the seventh: the home team shoots the one-and-one
    assert edge[12] == 2  # the tenth: the double bonus
    assert edge[-2] == 2  # the home team's six leave the away team short
    assert edge[-1] == 1  # an overtime foul is its seventh of the half


def test_quarters_have_one_bonus_and_reset() -> None:
    s = foul_timeout_state(_plays([(3, "PersonalFoul", HOME)] * 5 + [(4, "PersonalFoul", HOME)] * 11), 4)
    assert s["bonus_edge"].to_list() == [0] * 4 + [-1] + [0] * 4 + [-1] * 7


def test_timeouts_count_the_teams_own_only_and_restart_each_game() -> None:
    rows = [
        (1, "ShortTimeOut", HOME),
        (1, "OfficialTVTimeOut", HOME),
        (2, "RegularTimeOut", AWAY),
        (2, "ShortTimeOut", AWAY),
        (2, "Technical Foul", AWAY),
    ]
    both = pl.concat([_plays(rows), _plays([(1, "ShortTimeOut", AWAY)], game="2")])
    s = foul_timeout_state(both, 2)
    assert s["timeout_edge"].to_list() == [-1, -1, 0, 1, 1, 1]
    assert s["away_fouls"].sum() == 0  # a technical is no team foul here


def test_the_pass_mark_needs_all_three_checks() -> None:
    late, everything = {"delta": -0.0012, "ci95": [-0.002, -0.0001]}, {"delta": 0.0, "ci95": [-0.001, 0.0005]}
    assert verdict(late, everything, 0.12, 0.11)["passed"]
    assert not verdict(late | {"delta": -0.0009}, everything, 0.12, 0.11)["passed"]
    assert not verdict(late | {"ci95": [-0.003, 0.0001]}, everything, 0.12, 0.11)["passed"]
    assert not verdict(late, everything | {"ci95": [-0.001, 0.0006]}, 0.12, 0.11)["passed"]
    assert not verdict(late, everything, 0.14, 0.11)["passed"]
