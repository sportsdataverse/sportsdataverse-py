"""Shot value columns on four real games, against a row-by-row reference and shots checked by hand.

``shot_value_pbp.parquet`` holds whole games with their line changes: a 2014-15 game and one from 2025-26 with a
penalty shot that scored, one where a penalty shot was called during a scramble, and one that went to a shootout.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nhl import (
    nhl_deserve_to_win,
    nhl_shooting_talent,
    nhl_shot_value,
    nhl_shot_value_summary,
)
from sportsdataverse.nhl.nhl_shot_value import REBOUND_XG, SCORE_VENUE_WEIGHTS

FIX = Path(__file__).parent.parent / "fixtures" / "nhl_player_impact"
SHOTS = {"SHOT", "MISSED_SHOT", "GOAL"}
SKIP = {"CHANGE", "GOALIE_CHANGE", "DELAYED_PENALTY"}


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIX / "shot_value_pbp.parquet")


@pytest.fixture(scope="module")
def shots(pbp: pl.DataFrame) -> pl.DataFrame:
    return nhl_shot_value(pbp, xg_scored=True)


def _shot(shots: pl.DataFrame, game_id: int, event_id: int) -> dict:
    return shots.filter((pl.col("game_id") == game_id) & (pl.col("event_id") == event_id)).row(0, named=True)


def _reference(pbp: pl.DataFrame) -> dict[tuple[int, int], tuple]:
    """Every unblocked shot, one row at a time: how it ended, whether it was a rebound, its flurry-adjusted xG, the
    seconds to the next play and the xG of the rebound it left."""
    out = {}
    for (_, _), g in pbp.filter(pl.col("period_type") != "SHOOTOUT").group_by(["game_id", "period"]):
        rows = g.to_dicts()
        for r in rows:
            r["ps"] = r["event_type"] in SHOTS and r["home_skaters"] + r["away_skaters"] == 1
            r["seen"] = "PENALTY" if r["ps"] else r["event_type"]
            r["side"] = 1 if r["event_team_abbr"] == r["home_abbr"] else -1
        flurry_side, alive = None, 1.0
        for i, r in enumerate(rows):
            if r["event_type"] in SKIP:
                continue
            if r["event_type"] not in SHOTS:
                left = flurry_side is not None and r["x_fixed"] is not None and r["x_fixed"] * flurry_side < 25
                if left or r["event_type"] in {"STOP", "FACEOFF", "PENALTY", "PERIOD_START", "PERIOD_END", "GAME_END"}:
                    flurry_side = None
                continue
            earlier = next((p for p in reversed(rows[:i]) if p["event_type"] not in SKIP), None)
            rebound = (
                earlier is not None
                and not r["ps"]
                and earlier["seen"] in {"SHOT", "MISSED_SHOT"}
                and earlier["side"] == r["side"]
                and r["game_seconds"] - earlier["game_seconds"] <= 3
            )
            later = rows[i + 1 :]
            after = next((n for n in later if n["event_type"] not in SKIP), None)
            gap = None if after is None else after["game_seconds"] - r["game_seconds"]
            if r["event_type"] == "GOAL":
                outcome = "goal"
            elif r["ps"] or after is None or after["event_type"] in {"PERIOD_END", "GAME_END"}:
                outcome = "stopped"
            elif after["seen"] in SHOTS and after["side"] == r["side"] and gap <= 3:
                outcome = "rebound"
            elif after["seen"] in {"STOP", "PENALTY", "FACEOFF"} and gap <= 3:
                held = after["seen"] == "STOP" and any(
                    w in (after["reason"] or "") for w in ("goalie-stopped", "puck-frozen")
                )
                outcome = "frozen" if held else "stopped"
            else:
                changed = any(n["event_type"] == "CHANGE" for n in later[: later.index(after)])
                place = next(
                    (n["x_fixed"] for n in later if n["event_type"] not in SKIP and n["x_fixed"] is not None), None
                )
                here = place is not None and place * r["side"] > 25 and not changed
                outcome = "in_zone" if here else "out_of_zone"
            left = after["xg"] if outcome == "rebound" else 0
            if r["xg"] is None:  # the published xG skips a few shots: not in a flurry, but can end one
                outside = flurry_side is not None and r["x_fixed"] is not None and r["x_fixed"] * flurry_side < 25
                if outside or flurry_side != r["side"]:
                    flurry_side = None
                out[(r["game_id"], r["event_id"])] = (outcome, rebound, None, gap, left)
                continue
            if flurry_side != r["side"] or r["ps"]:
                alive = 1.0
            value = r["xg"] * alive
            alive *= 1 - r["xg"]
            flurry_side = None if r["event_type"] == "GOAL" or r["ps"] else r["side"]
            out[(r["game_id"], r["event_id"])] = (outcome, rebound, value, gap, left)
    return out


def test_every_shot_matches_the_row_by_row_reference(pbp: pl.DataFrame, shots: pl.DataFrame) -> None:
    want = _reference(pbp)
    got = shots.filter("is_unblocked")
    assert got.height == len(want) == 393
    for r in got.iter_rows(named=True):
        outcome, rebound, value, gap, left = want[(r["game_id"], r["event_id"])]
        assert (r["outcome"], r["is_rebound"]) == (outcome, rebound), r
        assert r["flurry_adjusted_xg"] == (None if value is None else pytest.approx(value)), r
        assert (r["seconds_until_next_event"], r["rebound_xg_generated"]) == (gap, left), r
    assert got["rebound_xg_generated"].sum() > 1
    # every kind of ending is in these games
    assert set(got["outcome"]) == {"goal", "rebound", "frozen", "stopped", "in_zone", "out_of_zone"}


def test_a_scramble_that_ends_in_a_penalty_shot(shots: pl.DataFrame) -> None:
    # Seattle, third period of 2025020528: shots at 2865, 2866 and 2866, then Eberle's penalty shot at 2869, which the
    # feed lists before the penalty that gave it
    first, second, third, lone = (_shot(shots, 2025020528, e) for e in (629, 630, 631, 632))
    assert [s["outcome"] for s in (first, second, third, lone)] == ["rebound", "rebound", "stopped", "stopped"]
    assert [s["is_rebound"] for s in (first, second, third, lone)] == [False, True, True, False]
    assert first["flurry_id"] == second["flurry_id"] == third["flurry_id"] != lone["flurry_id"]
    assert third["flurry_adjusted_xg"] < third["xg"]
    assert lone["flurry_adjusted_xg"] == lone["xg"]


def test_the_other_teams_shot_without_an_xg_ends_a_flurry(pbp: pl.DataFrame, shots: pl.DataFrame) -> None:
    """Seattle's first two shots of that scramble, with one of the other team's between them that has no location."""
    first, second = (_shot(shots, 2025020528, e) for e in (629, 630))
    assert first["flurry_id"] == second["flurry_id"]
    at = pbp.with_row_index("_row").row(
        by_predicate=(pl.col("game_id") == 2025020528) & (pl.col("event_id") == 629), named=True
    )["_row"]
    nowhere = pl.lit(None, dtype=pl.Float64)
    for team, value in ((first["opponent_abbr"], second["xg"]), (first["team_abbr"], second["flurry_adjusted_xg"])):
        between = pbp[at].with_columns(
            event_id=pl.lit(9999).cast(pbp.schema["event_id"]),
            event_team_abbr=pl.lit(team),
            x_fixed=nowhere.cast(pbp.schema["x_fixed"]),
            y_fixed=nowhere.cast(pbp.schema["y_fixed"]),
            xg=nowhere.cast(pbp.schema["xg"]),
        )
        crossed = nhl_shot_value(pl.concat([pbp[: at + 1], between, pbp[at + 1 :]]), xg_scored=True)
        assert _shot(crossed, 2025020528, 630)["flurry_adjusted_xg"] == pytest.approx(value)


def test_a_flurry_never_adds_up_to_more_than_a_goal(shots: pl.DataFrame) -> None:
    f = (
        shots.drop_nulls("flurry_id")
        .group_by("flurry_id")
        .agg(
            pl.col("flurry_adjusted_xg").sum(), any=1 - (1 - pl.col("xg")).product(), sides=pl.col("is_home").n_unique()
        )
    )
    np.testing.assert_allclose(f["flurry_adjusted_xg"], f["any"])
    assert f["sides"].max() == 1


def test_blocked_shots_belong_to_the_shooters_team(pbp: pl.DataFrame, shots: pl.DataFrame) -> None:
    blocks = pbp.filter(pl.col("event_type") == "BLOCKED_SHOT").join(
        shots.select("game_id", "event_id", "team_abbr", "xg", "outcome"), on=["game_id", "event_id"]
    )
    own = blocks["reason"] == "teammate-blocked"
    # Kreider's shot blocked by his own teammate Sennecke, listed to Anaheim either way
    assert _shot(shots, 2025020384, 44)["team_abbr"] == "ANA"
    assert own.sum() == 11
    same = blocks["team_abbr"] == blocks["event_team_abbr"]
    assert (same == own.fill_null(False)).all()
    assert blocks["outcome"].null_count() == blocks.height


def test_score_and_venue_weights(shots: pl.DataFrame) -> None:
    five = shots.filter((pl.col("strength_state") == "5v5") & ~pl.col("empty_net") & pl.col("xg").is_not_null())
    other = shots.filter((pl.col("strength_state") != "5v5") | pl.col("empty_net"))
    assert set(other["attempt_weight"]) == {1.0}
    for r in five.iter_rows(named=True):
        lead = r["score_diff"] if r["is_home"] else -r["score_diff"]
        at = min(max(lead, -3), 3) + 3
        side = "home" if r["is_home"] else "away"
        assert r["attempt_weight"] == SCORE_VENUE_WEIGHTS["attempts"][side][at]
        assert r["score_venue_adjusted_xg"] == pytest.approx(r["xg"] * SCORE_VENUE_WEIGHTS["xg"][side][at])


def test_the_score_is_the_one_before_the_shot(pbp: pl.DataFrame, shots: pl.DataFrame) -> None:
    # the feed's own running score, which already counts the goal on a goal's row
    feed = shots.join(pbp.select("game_id", "event_id", "home_score", "away_score"), on=["game_id", "event_id"])
    own = pl.when("is_home").then(1).otherwise(-1)
    want = feed.select((pl.col("home_score") - pl.col("away_score")) * own - pl.col("is_goal").cast(pl.Int64))
    assert feed["score_diff"].to_list() == want.to_series().to_list()
    assert set(feed["score_diff"]) >= {-2, -1, 0, 1, 2}


def test_created_xg_moves_credit_to_the_shot_that_made_the_rebound(pbp: pl.DataFrame) -> None:
    plain = nhl_shot_value(pbp, xg_scored=True)
    assert plain["created_xg"].null_count() == plain.height
    made = nhl_shot_value(pbp.with_columns(x_rebound=pl.lit(0.1)), xg_scored=True).filter("is_unblocked")
    want = pl.when("is_rebound").then(0.0).otherwise(pl.col("xg")) + 0.1 * REBOUND_XG
    np.testing.assert_allclose(made["created_xg"], made.select(want).to_series())
    # the adjusted versions are weighted as xG itself is, and a shot late in a flurry counts for less
    scored = made.filter(pl.col("xg") > 0)
    weight = scored["score_venue_adjusted_xg"] / scored["xg"]
    np.testing.assert_allclose(scored["score_venue_adjusted_created_xg"], scored["created_xg"] * weight)
    late = scored["flurry_adjusted_xg"] / scored["xg"]
    np.testing.assert_allclose(
        scored["flurry_score_venue_adjusted_created_xg"], scored["score_venue_adjusted_created_xg"] * late
    )
    assert weight.n_unique() > 3 and late.min() < 0.95


def test_summary_adds_up_and_keeps_missing_chances_missing(shots: pl.DataFrame) -> None:
    by_team = nhl_shot_value_summary(shots, ["game_id", "team_abbr"])
    assert by_team.height == 8
    for c in ("xg", "flurry_adjusted_xg", "score_venue_adjusted_xg"):
        assert by_team[c].sum() == pytest.approx(shots[c].sum())
    assert by_team["shot_attempts"].sum() == shots.height
    bands = by_team.select(pl.sum_horizontal(pl.col("^.*_danger_shots$"))).to_series()
    assert bands.sum() == by_team["unblocked_attempts"].sum() - 9  # nine shots have no published xG
    assert by_team["x_rebound"].null_count() == by_team["created_xg"].null_count() == 8
    assert (by_team["rebounds_generated"] == by_team["rebound_shots"]).all()
    with pytest.raises(ValueError, match="nope"):
        nhl_shot_value_summary(shots, "nope")
    with pytest.raises(ValueError, match="gets summed"):
        nhl_shot_value_summary(shots, ["team_abbr", "created_xg"])


def test_talent_is_the_shrunk_ratio(shots: pl.DataFrame) -> None:
    who = pl.read_parquet(FIX / "shot_value_players.parquet").rename({"position_code": "position"})
    t = nhl_shooting_talent(shots, who, priors={"F": (10.0, 0.9)})
    assert set(t["position_group"]) == {"F", "D"}
    f = t.filter(pl.col("position_group") == "F")
    np.testing.assert_allclose(f["talent"], (f["goals"] + 10.0) / (f["xg"] + 10.0 / 0.9))
    assert t["goals"].sum() == shots.filter(~pl.col("empty_net") & pl.col("xg").is_not_null())["is_goal"].sum()
    assert set(nhl_shooting_talent(shots)["position_group"]) == {"F"}


def test_talent_reads_either_name_of_the_position_column(shots: pl.DataFrame) -> None:
    roster = pl.read_parquet(FIX / "shot_value_players.parquet")
    named = nhl_shooting_talent(shots, roster.select("player_id", position="position_code"))
    assert nhl_shooting_talent(shots, roster.select("player_id", "position_code")).equals(named)
    # a player traded in the season is on two rosters, and is still one shooter
    twice = pl.concat([roster, roster]).select("player_id", "position_code")
    assert nhl_shooting_talent(shots, twice).equals(named)
    with pytest.raises(ValueError, match="position_code"):
        nhl_shooting_talent(shots, roster.select("player_id"))


def test_deserve_to_win_matches_a_simulation(shots: pl.DataFrame) -> None:
    games = nhl_deserve_to_win(shots)
    assert games["game_id"].to_list() == shots["game_id"].unique(maintain_order=True).to_list()
    np.testing.assert_allclose(games.select(pl.sum_horizontal("home_win_prob", "tie_prob", "away_win_prob")), 1.0)
    rng = np.random.default_rng(37)
    use = shots.filter(pl.col("is_unblocked") & ~pl.col("empty_net") & (pl.col("period") <= 3))
    for g in games.iter_rows(named=True):
        mine = use.filter(pl.col("game_id") == g["game_id"])
        scored = {}
        for home in (True, False):
            side = mine.filter(pl.col("is_home") == home)
            goal = rng.random((40_000, side.height)) < side["xg"].to_numpy()
            ids = side["flurry_id"].to_numpy()
            scored[home] = sum(goal[:, ids == i].any(axis=1).astype(int) for i in np.unique(ids))
        won, tied = (scored[True] > scored[False]).mean(), (scored[True] == scored[False]).mean()
        assert g["home_deserve_to_win"] == pytest.approx(won + tied / 2, abs=0.01)


def test_empty_and_incomplete_input(pbp: pl.DataFrame, shots: pl.DataFrame) -> None:
    empty = nhl_shot_value(pl.DataFrame())
    assert empty.height == 0 and empty.schema == shots.schema
    with pytest.raises(ValueError, match="x_fixed"):
        nhl_shot_value(pbp.drop("x_fixed"), xg_scored=True)
    pandas = nhl_shot_value(pbp, xg_scored=True, return_as_pandas=True)
    assert pandas["flurry_id"].dtype == "Int64"


def test_strength_state_puts_the_shooting_team_first(pbp: pl.DataFrame, shots: pl.DataFrame) -> None:
    """The league's own column starts with the team the play is credited to: the blocker's, on a blocked shot."""
    on = pbp.select("game_id", "event_id", "home_skaters", "away_skaters").unique(["game_id", "event_id"])
    j = shots.join(on, on=["game_id", "event_id"]).filter(pl.col("strength_state").str.contains(r"^\d+v\d+$"))
    own = pl.when("is_home").then("home_skaters").otherwise("away_skaters")
    other = pl.when("is_home").then("away_skaters").otherwise("home_skaters")
    j = j.with_columns(want=pl.format("{}v{}", own, other))
    uneven = j.filter(pl.col("home_skaters") != pl.col("away_skaters"))
    assert uneven.filter(~pl.col("is_unblocked")).height > 10
    assert uneven["strength_state"].to_list() == uneven["want"].to_list()
