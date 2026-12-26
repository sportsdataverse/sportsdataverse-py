"""PWHL team, goalie and shot-context tables against the league's own box scores, five real 2025 games.

``goalie_box_2025_slice.parquet`` and ``team_box_2025_slice.parquet`` are the published box scores of games 105 to 109,
and of game 161, which has a penalty shot in play at five a side.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nhl.nhl_on_ice import _charted_nets, _charts, _prepare, _present
from sportsdataverse.pwhl import (
    pwhl_goalie_games,
    pwhl_shot_shift_context,
    pwhl_skater_games,
    pwhl_team_games,
)
from sportsdataverse.pwhl._impact_contract import pwhl_goalie_changes
from sportsdataverse.pwhl.pwhl_player_impact import _on_ice_inputs

FIX = Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact"


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"{name}.parquet")


@pytest.fixture(scope="module")
def inputs() -> tuple[pl.DataFrame, pl.DataFrame]:
    return _read("play_by_play_2025_slice"), _read("shifts_2025_slice")


@pytest.fixture(scope="module")
def penalty_shot() -> tuple[pl.DataFrame, pl.DataFrame]:
    return _read("penalty_shot_pbp"), _read("penalty_shot_shifts")


@pytest.fixture(scope="module")
def positions() -> pl.DataFrame:
    return _read("skater_box_2025_slice").select(pl.col("player_id").cast(pl.Int64), "position").unique()


@pytest.fixture(scope="module")
def goalies(inputs, penalty_shot) -> pl.DataFrame:
    """Our whole-game goalie rows beside the box score's, six games."""
    ours = pl.concat([pwhl_goalie_games(*inputs), pwhl_goalie_games(*penalty_shot)])
    clock = pl.col("toi").str.split(":")
    box = _read("goalie_box_2025_slice").with_columns(
        seconds=pl.when(pl.col("toi").str.contains(":"))
        .then(clock.list.get(0, null_on_oob=True).cast(pl.Int64) * 60)
        .otherwise(0)
        + clock.list.get(1, null_on_oob=True).cast(pl.Int64).fill_null(0)
    )
    played = box.filter(pl.col("seconds") > 0)
    out = ours.filter(pl.col("situation") == "all").join(played, on=["game_id", "player_id"], suffix="_box")
    assert out.height == played.height >= 12
    return out


@pytest.mark.parametrize(
    ("ours", "theirs"),
    [
        ("goals", "goals_against"),
        ("shots_on_goal", "shots_against"),
        ("started", "starting"),
        ("penalty_minutes", "penalty_minutes_box"),
    ],
)
def test_goalies_equal_the_box_score(goalies: pl.DataFrame, ours: str, theirs: str) -> None:
    off = goalies.filter(pl.col(ours).cast(pl.Int64) != pl.col(theirs))
    assert off.height == 0, off.select("game_id", "player_id", ours, theirs)


def test_goalie_time_is_the_box_scores(goalies: pl.DataFrame) -> None:
    """But for game 108: nobody at all is charted for the first 18 seconds of the second period, so no table counts it."""
    off = goalies.with_columns(short=pl.col("seconds") - pl.col("ice_time")).filter(pl.col("short") != 0)
    assert set(off.select("game_id", "short").iter_rows()) == {(108, 18)}
    assert off.height == 2


@pytest.mark.parametrize(
    ("ours", "theirs"),
    [
        ("for_goals", "goals"),
        ("for_shots_on_goal", "shots"),
        ("for_hits", "hits"),
        ("for_faceoffs_won", "faceoff_wins"),
        ("for_penalty_minutes", "penalty_minutes"),
        ("for_penalties_taken", "infraction_count"),
    ],
)
def test_teams_equal_the_box_score(inputs, penalty_shot, ours: str, theirs: str) -> None:
    """Montreal won game 106 in a shootout; the box score adds that winner as a goal and a shot, we don't."""
    mine = pl.concat([pwhl_team_games(*inputs), pwhl_team_games(*penalty_shot)]).filter(pl.col("situation") == "all")
    box = _read("team_box_2025_slice")
    both = mine.join(box, left_on=["game_id", "team_abbr"], right_on=["game_id", "team"], suffix="_box")
    assert both.height == box.height == 12
    off = both.filter(pl.col(ours).cast(pl.Int64) != pl.col(theirs))
    off = off.select("game_id", "team_abbr", pl.col(theirs) - pl.col(ours).cast(pl.Int64)).rows()
    assert off == ([(106, "Montréal Victoire", 1)] if ours in ("for_goals", "for_shots_on_goal") else [])


def test_a_penalty_shot_is_not_five_on_five(penalty_shot) -> None:
    """The feed files it under the strength it was called at. Only the shooter is on the ice for it."""
    pbp, shifts = penalty_shot
    shooter = int(pbp.filter(pl.col("event") == "penaltyshot")["player_id"].item())
    key, on = ["player_id", "situation"], ["on_for_shot_attempts", "on_against_shot_attempts"]
    without = pwhl_skater_games(pbp.filter(pl.col("event") != "penaltyshot"), shifts)
    both = pwhl_skater_games(pbp, shifts).join(without, on=key, suffix="_before")
    five = both.filter(pl.col("situation") == "5v5")
    rest = both.filter((pl.col("situation") == "other") & (pl.col("player_id") != shooter))
    mine = both.filter((pl.col("situation") == "other") & (pl.col("player_id") == shooter))
    for c in ("shot_attempts", *on):
        assert five[c].equals(five[f"{c}_before"], null_equal=True, check_names=False), c
        assert rest[c].equals(rest[f"{c}_before"], null_equal=True, check_names=False), c
    assert (mine["shot_attempts"] - mine["shot_attempts_before"]).item() == 1
    assert (mine[on[0]] - mine[f"{on[0]}_before"]).item() == 1


def test_goalie_changes_name_both_starters(inputs) -> None:
    pbp, _ = inputs
    changes = pwhl_goalie_changes(pbp)
    assert changes.height > 0
    first = changes.filter(pl.col("game_seconds") == 0)
    assert first.group_by("game_id").len()["len"].to_list() == [2] * pbp["game_id"].n_unique()


def test_goalie_changes_without_the_goalie_who_came_out() -> None:
    """Three real games in which a goalie was replaced: the change before says who left. A swap can be two rows."""
    plays = pl.read_parquet(FIX / "goalie_changes.parquet")
    at = ["game_id", "game_seconds", "team_abbr"]

    def moves(p: pl.DataFrame) -> list[tuple]:
        by = pwhl_goalie_changes(p).group_by(at).agg(pl.col("ids_on", "ids_off").sort())
        return by.sort(at).rows()

    known = moves(plays)
    assert any(len(on) == 2 for *_, on, off in known)
    assert moves(plays.drop("goalie_out_id")) == known


def test_faceoffs_are_taken_by_players_and_goalies_on_the_ice(inputs) -> None:
    """A line change at a faceoff's own second came before it, and a goalie's return with it."""
    plays, chart, _ = _on_ice_inputs(*inputs, None, "test")
    p, changes, goalies = _prepare(plays, chart)
    charts = dict(_charts(p, changes, goalies))
    nets = _charted_nets(p, charts)
    draws = nets.hstack(_present(p, charts)).filter(pl.col("event_type") == "FACEOFF")
    winners = draws.filter(pl.col("event_player_1_id").is_not_null())
    on = pl.concat_list("ids_home", "ids_away").list.contains(pl.col("event_player_1_id").cast(pl.Int64))
    assert winners.height > 250
    # 86% of them, against 41% a second earlier; the other shifts start a few seconds late in the league's own chart
    assert winners.select(on).to_series().mean() > 0.8


def test_a_short_handed_goal_ends_the_minor(positions) -> None:
    """Game 329 (New York at Boston): a minor at 3269, and at 3296 the short side scores into an empty net.

    The PWHL lets the player out of the box for that, so the shot at 3362 is one at even strength.
    """
    pbp, shifts = _read("late_pull_pbp"), _read("late_pull_shifts")
    with pytest.warns(UserWarning, match=r"12 skater\(s\) have no position"):  # the rosters are three other games
        context = pwhl_shot_shift_context(pbp, shifts, positions)
    shots = context.filter(pl.col("event_id").is_in([827, 840]))
    assert shots.select("for_penalty_length", "for_penalty_time_left").rows() == [(120, 93), (0, 0)]


def test_shot_context_reads_the_group_on_the_ice(inputs, positions) -> None:
    context = pwhl_shot_shift_context(*inputs, positions)
    known = context.filter(pl.col("shooter_time_on_ice").is_not_null())
    assert known.height / context.height > 0.8
    assert (known["shooter_time_on_ice"] >= 0).all()
    assert (known["shooter_time_on_ice_since_faceoff"] <= known["shooter_time_on_ice"]).all()
