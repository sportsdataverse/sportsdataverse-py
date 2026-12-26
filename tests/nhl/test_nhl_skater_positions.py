"""A skater the rosters leave out keeps their line: placed by who they played with, and named in a warning."""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse.nhl._skater_positions import _with_unlisted
from sportsdataverse.nhl.nhl_on_ice import _charts, _prepare, _unlisted_fives, nhl_line_games
from sportsdataverse.nhl.nhl_rapm import build_stints
from sportsdataverse.nhl.nhl_shot_value import _positions, nhl_shot_value
from sportsdataverse.nhl.nhl_team_goalie_games import nhl_shot_shift_context
from sportsdataverse.nhl.nhl_unit_ratings import nhl_unit_ratings
from tests.nhl.test_nhl_unit_ratings import FIX, _shift_chart

#: The defenceman with the most 5v5 time in the four games (1,871 seconds).
DEFENCEMAN = 8476312


@pytest.fixture(scope="module")
def games() -> tuple[pl.DataFrame, pl.DataFrame]:
    """Four real games and their rosters."""
    return pl.read_parquet(FIX / "shot_value_pbp.parquet"), pl.read_parquet(FIX / "shot_value_players.parquet")


def test_an_unlisted_defenceman_costs_no_line_or_pair(games):
    """Read as a forward, he took 31.1 of 397.0 minutes off the lines and off the pairs."""
    pbp, players = games
    short = players.filter(pl.col("player_id") != DEFENCEMAN)
    shots = nhl_shot_value(pbp, xg_scored=True)
    named = rf"1 skater\(s\) have no position .* {DEFENCEMAN} \(D\)"
    with pytest.warns(UserWarning, match="nhl_line_games: " + named):
        lines = nhl_line_games(pbp, shots, short)
    assert lines.equals(nhl_line_games(pbp, shots, players))
    with pytest.warns(UserWarning, match="nhl_shot_shift_context: " + named):
        context = nhl_shot_shift_context(pbp, shots, short)
    assert context.equals(nhl_shot_shift_context(pbp, shots, players))

    changes = _shift_chart(pbp)
    stints = build_stints(changes, pbp)
    rapm = players.select("player_id", xg_rapm=pl.lit(0.1))  # four games are too few to fit one
    for unit_type in ("forward_line", "defense_pair"):
        rated = {"unit_type": unit_type, "min_toi": 1.0, "_stints": stints, "_rapm": rapm}
        with pytest.warns(UserWarning, match="nhl_unit_ratings: " + named):
            units = nhl_unit_ratings(pbp, changes, players=short, **rated)
        assert units.equals(nhl_unit_ratings(pbp, changes, players=players, **rated))


def test_every_skater_of_the_four_games_is_placed_right_when_left_out(games):
    """Each of the 142 alone, and all of one team's three busiest defencemen at once."""
    pbp, players = games
    known = dict(_positions(players).iter_rows())
    plays, changes, goalies = _prepare(pbp, None)
    charts = dict(_charts(plays, changes, goalies))
    skaters = {i for c in charts.values() for i, keeper in zip(c.players, c.goalie, strict=True) if not keeper}
    assert len(skaters) == 142 and {known[i] for i in skaters} == {"F", "D"}
    for i in skaters:
        rest = {k: v for k, v in known.items() if k != i}
        with pytest.warns(UserWarning, match=f"{i}"):
            assert _with_unlisted(rest, _unlisted_fives(charts, rest), "t")[i] == known[i]
    chart = next(iter(charts.values()))
    seconds = {i: int(chart.on[r].sum()) for r, i in enumerate(chart.players) if known[i] == "D" and chart.home[r]}
    out = sorted(seconds, key=lambda i: -seconds[i])[:3]
    rest = {k: v for k, v in known.items() if k not in out}
    with pytest.warns(UserWarning, match=r"3 skater\(s\)"):
        placed = _with_unlisted(rest, _unlisted_fives(charts, rest), "t")
    assert [placed[i] for i in out] == ["D"] * 3


def test_a_skater_nothing_places_is_a_forward_and_says_so():
    """Only a power play, or two unlisted skaters who never part: no 5v5 second settles it."""
    known = {1: "F", 2: "F", 3: "F", 4: "F", 5: "D"}
    with pytest.warns(UserWarning, match=r"9 \(unknown, read as F\)"):
        assert _with_unlisted(known, [([1, 2, 3, 5, 9], 0.0)], "t")[9] == "F"
    with pytest.warns(UserWarning, match=r"8 \(unknown, read as F\), 9 \(unknown, read as F\)"):
        assert _with_unlisted(known, [([1, 2, 3, 8, 9], 60.0)], "t") == {**known, 8: "F", 9: "F"}
    # the second is settled once the first is
    with pytest.warns(UserWarning, match=r"8 \(D\), 9 \(D\)"):
        assert _with_unlisted(known, [([1, 2, 3, 5, 9], 5.0), ([1, 2, 3, 8, 9], 60.0)], "t")[8] == "D"


def test_complete_rosters_add_nothing_and_do_not_warn(recwarn):
    known = {1: "F", 2: "F", 3: "F", 4: "D", 5: "D"}
    assert _with_unlisted(known, [([1, 2, 3, 4, 5], 60.0)], "t") == known
    assert not recwarn.list
