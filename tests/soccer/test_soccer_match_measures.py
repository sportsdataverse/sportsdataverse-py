"""Match measures, checked against counts taken straight from the raw StatsBomb file.

The match is France (771) v Croatia (785), the 2018 World Cup final. The expected values are worked out
here from StatsBomb's own events with plain loops, never through SPADL, so a mistake in the conversion or
in a measure shows up as a difference. StatsBomb names every receiver, which checks the pass network too.
"""

from __future__ import annotations

import functools
import gzip
import json
import math
from collections import Counter
from typing import Any

import polars as pl
import pytest

from sportsdataverse.soccer import (
    match_measures,
    soccer_match_measures,
    soccer_pass_network,
    soccer_progressive_actions,
    soccer_spadl,
    soccer_xthreat_rate,
    soccer_xthreat_timeline,
)

from tests.soccer.test_soccer_spadl import FIXTURES, _dataset_full

RAW = FIXTURES / "kloppy" / "statsbomb_8658_events_full.json.gz"
TEAMS = ("771", "785")
SET_PIECE_PASSES = ("Corner", "Free Kick", "Goal Kick", "Throw-in")


@functools.lru_cache(maxsize=1)
def _actions() -> pl.DataFrame:
    return soccer_spadl(_dataset_full())


@functools.lru_cache(maxsize=1)
def _raw() -> list[dict[str, Any]]:
    with gzip.open(RAW) as handle:
        return json.load(handle)


def _point(location: list[float]) -> tuple[float, float]:
    """StatsBomb numbers the cells of a 120 x 80 grid from 1; kloppy reads a cell as its center."""
    return (location[0] - 0.5) * 105 / 120, (location[1] - 0.5) * 68 / 80


def _name(event: dict[str, Any], *path: str) -> str | None:
    node: Any = event
    for key in path:
        node = node.get(key) or {}
    return node.get("name")


def _open_passes(team: str) -> list[dict[str, Any]]:
    mine = [e for e in _raw() if e["type"]["name"] == "Pass" and str(e["team"]["id"]) == team]
    return [
        e for e in mine if _name(e, "pass", "type") not in SET_PIECE_PASSES and _name(e, "pass", "outcome") != "Unknown"
    ]


def _expected(team: str) -> dict[str, int]:
    passes = _open_passes(team)
    starts = [_point(e["location"])[0] for e in passes]
    defended = [
        e
        for e in _raw()
        if str(e["team"]["id"]) == team
        and (e["type"]["name"] in ("Interception", "Foul Committed") or _name(e, "duel", "type") == "Tackle")
    ]
    return {
        "passes": len(passes),
        "passes_completed": sum("outcome" not in e["pass"] for e in passes),
        "final_third_passes": sum(x >= 70 for x in starts),
        "own_zone_passes": sum(x <= 63 for x in starts),
        "press_zone_defensive_actions": sum(_point(e["location"])[0] >= 42 for e in defended),
    }


def test_counts_and_ratios_match_the_raw_events() -> None:
    rows = {r["team_id"]: r for r in soccer_match_measures(_actions()).to_dicts()}
    raw = {team: _expected(team) for team in TEAMS}
    assert set(rows) == set(TEAMS)
    for team, other in (TEAMS, TEAMS[::-1]):
        row, want, opp = rows[team], raw[team], raw[other]
        for column in ("passes", "passes_completed", "final_third_passes", "press_zone_defensive_actions"):
            assert row[column] == want[column], (team, column)
        assert row["opponent_press_zone_passes"] == opp["own_zone_passes"]
        assert row["ppda"] == pytest.approx(opp["own_zone_passes"] / want["press_zone_defensive_actions"])
        tilt = want["final_third_passes"] / (want["final_third_passes"] + opp["final_third_passes"])
        assert row["field_tilt"] == pytest.approx(tilt)
        assert row["pass_share"] == pytest.approx(want["passes"] / (want["passes"] + opp["passes"]))


def _raw_progressive(event: dict[str, Any]) -> bool:
    (x0, y0), (x1, y1) = _point(event["location"]), _point(event["pass"]["end_location"])
    gained = math.dist((x0, y0), (105, 34)) - math.dist((x1, y1), (105, 34))
    starts_in, ends_in = (x >= 88.5 and abs(y - 34) <= 20.16 for x, y in ((x0, y0), (x1, y1)))
    return (x0 >= 42 and gained >= 9.144) or (ends_in and not starts_in)


def test_progressive_passes_match_the_raw_events() -> None:
    flagged = soccer_progressive_actions(_actions())
    passes = flagged.filter(pl.col("type_name").is_in(["pass", "cross"]) & pl.col("is_progressive"))
    completed = [e for team in TEAMS for e in _open_passes(team) if "outcome" not in e["pass"]]
    assert set(passes["original_event_id"]) == {e["id"] for e in completed if _raw_progressive(e)}
    totals = soccer_match_measures(_actions())
    assert passes.height == totals["progressive_passes"].sum() == 55  # observed 2026-12-25
    carries = flagged.filter((pl.col("type_name") == "dribble") & pl.col("is_progressive"))
    assert carries.height == totals["progressive_carries"].sum()
    entries = flagged.filter(pl.col("is_box_entry"))
    assert entries.height == totals["box_entries"].sum() and entries["is_progressive"].all()
    assert (entries["end_x"] >= 88.5).all() and entries.columns[:17] == _actions().columns


def test_high_turnovers_include_the_goal_scored_off_the_goalkeeper() -> None:
    """Croatia's second goal: Mandzukic takes the ball off the goalkeeper, six yards out."""
    spells = match_measures._spells(match_measures._played(_actions()))
    scored = spells.filter(pl.col("type_name").is_in(match_measures.SHOTS) & (pl.col("result_name") == "success"))
    assert scored.height == 5  # the sixth goal is France's first, an own goal
    row = soccer_match_measures(_actions()).filter(pl.col("team_id") == "785").row(0, named=True)
    assert row["high_turnover_goals"] == 1
    own = spells.filter(pl.col("spell").is_in(scored["spell"].to_list()))
    assert (own.group_by("spell").agg(pl.last("type_name"))["type_name"].str.starts_with("shot")).all()
    for spell in spells.partition_by("spell"):
        assert spell["team_id"].n_unique() == spell["period_id"].n_unique() == 1
    rows = soccer_match_measures(_actions())
    assert (rows["high_turnovers"] >= rows["high_turnover_shots"]).all()
    assert rows["high_turnovers"].to_list() == [5, 10]  # observed 2026-12-25


def test_pass_network_finds_the_receivers_statsbomb_names() -> None:
    network = soccer_pass_network(_actions(), starters_only=False)
    named = Counter(
        (str(e["player"]["id"]), str(e["pass"]["recipient"]["id"]))
        for e in _raw()
        if e["type"]["name"] == "Pass" and "outcome" not in e["pass"] and "recipient" in e["pass"]
    )
    links = network["links"]
    ours = Counter({(r["passer_id"], r["receiver_id"]): r["passes"] for r in links.to_dicts()})
    assert sum((ours & named).values()) >= 0.98 * sum(named.values())
    assert sum((ours - named).values()) <= 1  # observed 2026-12-25: 643 of 650 agree, 1 differs, 6 have no link
    assert network["players"]["passes"].sum() == sum(named.values())
    assert network["players"]["received"].sum() == links["passes"].sum()


def test_pass_network_of_the_starters_is_eleven_a_side() -> None:
    network = soccer_pass_network(_actions())
    starters = {
        str(p["player"]["id"]) for e in _raw() if e["type"]["name"] == "Starting XI" for p in e["tactics"]["lineup"]
    }
    assert set(network["players"]["player_id"]) == starters
    assert network["players"].group_by("team_id").len()["len"].to_list() == [11, 11]
    assert set(network["links"]["receiver_id"]) <= starters


def test_xthreat_timeline_adds_up_to_the_action_values() -> None:
    timeline = soccer_xthreat_timeline(_actions(), minutes=15)
    rated = soccer_xthreat_rate(_actions()).filter(pl.col("xt_value") > 0)
    assert timeline["xt_created"].sum() == pytest.approx(rated["xt_value"].sum())
    shots = [e for e in _raw() if e["type"]["name"] == "Shot"]
    assert timeline["shots"].sum() == len(shots)
    assert timeline["goals"].sum() == sum(_name(e, "shot", "outcome") == "Goal" for e in shots) == 5
    assert timeline.group_by("period_id", "minute").len()["len"].unique().to_list() == [2]
    assert timeline.filter(pl.col("period_id") == 1)["minute"].unique().sort().to_list() == [0, 15, 30, 45]


def test_xthreat_timeline_rejects_an_empty_slice() -> None:
    with pytest.raises(ValueError, match="at least 1"):
        soccer_xthreat_timeline(_actions(), minutes=0)


def test_matches_in_one_frame_stay_apart_and_the_shoot_out_is_left_out() -> None:
    second = _actions().with_columns(pl.lit("other").alias("game_id"))
    shoot_out = _actions().filter(pl.col("period_id") == 2).with_columns(period_id=pl.lit(5, dtype=pl.Int64))
    alone, both = _actions(), pl.concat([_actions(), second, shoot_out])
    for measure in (soccer_match_measures, soccer_xthreat_timeline):
        assert measure(both).filter(pl.col("game_id") == "8658").equals(measure(alone))
        assert measure(both).drop("game_id").n_unique() == measure(alone).height
    for frame in ("players", "links"):
        pooled = soccer_pass_network(both)[frame]
        assert pooled.filter(pl.col("game_id") == "8658").equals(soccer_pass_network(alone)[frame])


def test_no_actions_give_the_same_columns() -> None:
    empty = _actions().head(0)
    for measure in (soccer_match_measures, soccer_xthreat_timeline, soccer_progressive_actions):
        out = measure(empty)
        assert out.height == 0 and out.schema == measure(_actions()).schema
    for frame, table in soccer_pass_network(empty).items():
        assert table.height == 0 and table.schema == soccer_pass_network(_actions())[frame].schema


def test_a_team_that_never_defends_high_has_no_ppda() -> None:
    quiet = _actions().filter(
        (pl.col("team_id") == "771") | ~pl.col("type_name").is_in(match_measures.DEFENSIVE_ACTIONS)
    )
    ppda = dict(soccer_match_measures(quiet).select("team_id", "ppda").iter_rows())
    assert ppda["785"] is None and ppda["771"] is not None


def test_pandas_output() -> None:
    pd = pytest.importorskip("pandas")
    for measure in (soccer_match_measures, soccer_xthreat_timeline, soccer_progressive_actions):
        assert isinstance(measure(_actions(), return_as_pandas=True), pd.DataFrame)
    assert all(isinstance(t, pd.DataFrame) for t in soccer_pass_network(_actions(), return_as_pandas=True).values())


def test_sparse_action_ids_do_not_admit_the_first_substitute() -> None:
    # Croatia's pass to player 5460 is followed by his dribble then his first pass.
    # Removing the dribbles leaves a gap in the action ids, not a different starting XI.
    passes = _actions().filter(pl.col("type_name") == "pass")
    network = soccer_pass_network(passes)
    assert "5460" in soccer_pass_network(passes, starters_only=False)["links"]["receiver_id"]
    assert "5460" not in network["players"]["player_id"]
    assert "5460" not in network["links"]["receiver_id"]


def test_a_completed_pass_cannot_link_the_two_halves() -> None:
    france = _actions().filter(
        (pl.col("team_id") == "771") & (pl.col("type_name") == "pass") & (pl.col("result_name") == "success")
    )
    boundary = pl.concat(
        [france.filter(pl.col("period_id") == 1).tail(1), france.filter(pl.col("period_id") == 2).head(1)]
    )
    assert boundary["player_id"].to_list() == ["3604", "5487"]
    network = soccer_pass_network(boundary, starters_only=False)
    assert network["links"].is_empty()
    assert network["players"]["passes"].sum() == 2
