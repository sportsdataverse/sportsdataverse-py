"""Every side has its fifth player, checked on the box score minutes of three real games.

Fixtures: ``tests/fixtures/nba_lineup_fifth_player`` (README there; none synthetic). All three take
the per-period box score path, as hoopR-nba-stats-data builds a game without a usable rotation.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_lineups import (
    _row_lengths,
    _seat_by_minutes,
    boxscore_home_away,
    parse_rotation_resultsets,
    players_on_court_from_quarter_boxscores,
    players_on_court_from_rotation,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
SIDES = {side: [f"{side}_player_{i}" for i in range(1, 6)] for side in ("home", "away")}


def _raw(folder: str, game_id: str, endpoint: str) -> dict:
    return json.loads(gzip.decompress((FIXTURES / folder / game_id / f"{endpoint}.json.gz").read_bytes()))


def _lineups(game_id: str) -> tuple[pl.DataFrame, dict]:
    """The game's on-court frame with each row's clock, and its box score."""
    folder = "nba_lineup_fifth_player"
    box = _raw(folder, game_id, "boxscoretraditionalv3")
    periods = {int(k): v for k, v in _raw(folder, game_id, "boxscoretraditionalv3_period").items()}
    enh = enhanced_pbp_from_payload(_raw(folder, game_id, "playbyplayv3"))
    home, away = boxscore_home_away(box)
    on = players_on_court_from_quarter_boxscores(enh, periods, box, home_team_id=home, away_team_id=away)
    clock = enh.select("order_index", "seconds_remaining", "is_substitution")
    return on.join(clock, on="order_index").sort("order_index"), box


def _seconds(on: pl.DataFrame, side: str) -> dict[int, float]:
    """Seconds each player of *side* is on the floor."""
    after = pl.col("seconds_remaining").shift(-1).over("period").fill_null(0.0)
    # the first substitution row still shows the lineup from before it: the next row has the new one
    new = pl.col("is_substitution") & pl.col("period").shift(-1).eq(pl.col("period")).fill_null(False)
    held = on.with_columns(
        (pl.col("seconds_remaining") - after).alias("held"),
        *(pl.when(new).then(pl.col(c).shift(-1)).otherwise(pl.col(c)).alias(c) for c in SIDES[side]),
    )
    long = held.select("held", *SIDES[side]).unpivot(index="held", value_name="player_id")
    return dict(long.group_by("player_id").agg(pl.col("held").sum()).iter_rows())


def _box_seconds(box: dict, side: str) -> dict[int, int]:
    out = {}
    for p in box["boxScoreTraditional"][f"{side}Team"]["players"]:
        minutes, _, seconds = (p["statistics"]["minutes"] or "0:00").partition(":")
        out[p["personId"]] = 60 * int(minutes) + int(seconds)
    return out


@pytest.mark.parametrize("game_id", ["0020700319", "0021401102", "0021800143"])
def test_every_side_has_five_players_on_every_row(game_id: str) -> None:
    on, _ = _lineups(game_id)
    for cols in SIDES.values():
        assert on.select(pl.any_horizontal(pl.col(cols).is_null()).sum()).item() == 0
        assert on.select(pl.concat_list(cols).list.n_unique().min()).item() == 5


@pytest.mark.parametrize(
    ("game_id", "side", "player_id", "period"),
    [("0020700319", "home", 2410, 4), ("0021800143", "home", 203943, 6)],
)
def test_player_without_a_play_is_seated_by_his_minutes(game_id: str, side: str, player_id: int, period: int) -> None:
    on, box = _lineups(game_id)
    there = on.filter(pl.col("period") == period).select(pl.any_horizontal(pl.col(SIDES[side]) == player_id).all())
    assert there.item()
    assert _seconds(on, side)[player_id] == pytest.approx(_box_seconds(box, side)[player_id], abs=15)


def test_teammates_the_feed_writes_alike_keep_their_own_minutes() -> None:
    on, box = _lineups("0021401102")
    built, listed = _seconds(on, "home"), _box_seconds(box, "home")
    for player_id in (203080, 203922):  # Thomas Robinson, Glenn Robinson III
        assert built[player_id] == pytest.approx(listed[player_id], abs=15)


def _hidden(player_id: int, period: int) -> tuple[list[dict], list[dict], dict, list[tuple[int, str]]]:
    """A game with a good rotation, with one Golden State player taken out of one period."""
    folder, game_id = "nba_lineup_totals", "0022600101"
    box = _raw(folder, game_id, "boxscoretraditionalv3")
    enh = enhanced_pbp_from_payload(_raw(folder, game_id, "playbyplayv3")).sort("order_index")
    home, away = boxscore_home_away(box)
    rotation = parse_rotation_resultsets(_raw(folder, game_id, "gamerotation"))
    on = players_on_court_from_rotation(enh, rotation, home_team_id=home, away_team_id=away).sort("order_index")
    out = on.to_dicts()
    # the rotation sorts each row's five; the walk keeps a player in one slot, so he is moved to the first
    first = SIDES["home"][0]
    at = [(i, c) for i, r in enumerate(out) if r["period"] == period for c in SIDES["home"] if r[c] == player_id]
    for i, c in at:
        out[i][c], out[i][first] = out[i][first], None
    return (
        out,
        enh.select("period", "seconds_remaining", "is_substitution").to_dicts(),
        box,
        [(i, first) for i, _ in at],
    )


def test_hidden_player_comes_back_only_when_the_minutes_name_him() -> None:
    _, _, box, _ = _hidden(0, 1)
    home, away = boxscore_home_away(box)
    player_id = box["boxScoreTraditional"]["homeTeam"]["players"][0]["personId"]
    out, rows, box, at = _hidden(player_id, 1)
    assert at
    _seat_by_minutes(out, rows, box, home, away)
    assert {out[i][c] for i, c in at} == {player_id}

    # a box score that gives him no time there leaves the slot empty
    out, rows, box, at = _hidden(player_id, 1)
    box["boxScoreTraditional"]["homeTeam"]["players"][0]["statistics"]["minutes"] = "0:00"
    _seat_by_minutes(out, rows, box, home, away)
    assert {out[i][c] for i, c in at} == {None}


def test_short_stretch_beside_an_empty_quarter_stays_empty() -> None:
    _, _, box, _ = _hidden(0, 1)
    home, away = boxscore_home_away(box)
    player_id = box["boxScoreTraditional"]["homeTeam"]["players"][0]["personId"]
    out, rows, box, at = _hidden(player_id, 1)
    # the first seconds of his rest in the second quarter: his minutes fit with them or without
    rest = [i for i, r in enumerate(rows) if r["period"] == 2 and player_id not in {out[i][c] for c in SIDES["home"]}]
    short = [i for i in rest if rows[rest[0]]["seconds_remaining"] - rows[i]["seconds_remaining"] <= 12]
    assert 0 < sum(_row_lengths(rows)[i] for i in short) < 60
    for i in short:
        out[i]["home_player_5"] = None
    _seat_by_minutes(out, rows, box, home, away)
    assert {out[i][c] for i, c in at} == {player_id}
    assert {out[i]["home_player_5"] for i in short} == {None}


def test_time_after_a_substitution_belongs_to_the_new_lineup() -> None:
    enh = enhanced_pbp_from_payload(_raw("nba_lineup_fifth_player", "0021800143", "playbyplayv3")).sort("order_index")
    rows = enh.select("period", "seconds_remaining", "is_substitution").to_dicts()
    length = _row_lengths(rows)
    alone = [
        i
        for i in range(1, len(rows) - 1)
        if rows[i]["is_substitution"]
        and not rows[i - 1]["is_substitution"]
        and not rows[i + 1]["is_substitution"]
        and rows[i - 1]["period"] == rows[i]["period"] == rows[i + 1]["period"]
        and rows[i]["seconds_remaining"] > rows[i + 1]["seconds_remaining"]
    ]
    assert alone
    assert all(length[i] < 1 for i in alone if rows[i - 1]["seconds_remaining"] == rows[i]["seconds_remaining"])
    assert all(length[i + 1] >= rows[i]["seconds_remaining"] - rows[i + 1]["seconds_remaining"] for i in alone)
    for period in {r["period"] for r in rows}:  # nothing is lost
        first = next(i for i, r in enumerate(rows) if r["period"] == period)
        spent = sum(length[i] for i, r in enumerate(rows) if r["period"] == period)
        assert spent == pytest.approx(rows[first]["seconds_remaining"])
