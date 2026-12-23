"""The second player on real PWHL plays, one of each kind a season (``pwhl_second_players.json``)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.hockeytech._parsers import _parse_pbp_a, parse_pbp
from sportsdataverse.pwhl._impact_contract import adapt_pwhl_pbp

EVENTS = json.loads(
    (Path(__file__).parent.parent / "fixtures" / "hockeytech" / "pwhl_second_players.json").read_text(encoding="utf-8")
)
# kind -> (feed member, output columns)
SECOND = {
    "faceoff": ("visitingPlayer", "player_two_id", "player_two_name_last"),
    "hit": ("onPlayer", "player_two_id", "player_two_name_last"),
    "goalie_out": ("goalieGoingOut", "goalie_out_id", "goalie_out_last"),
    "served": ("takenBy", "player_two_id", "player_two_name_last"),
}


def _of(kind: str) -> list[dict[str, Any]]:
    return [e for e in EVENTS if e["kind"] == kind]


def test_the_fixture_covers_every_kind_in_more_than_one_season() -> None:
    for kind in (*SECOND, "bench"):
        assert len({e["season_id"] for e in _of(kind)}) >= 3, kind


@pytest.mark.parametrize("kind", sorted(SECOND))
def test_the_second_player_is_named(kind: str) -> None:
    member, pid, last = SECOND[kind]
    for event in _of(kind):
        row, want = _parse_pbp_a([event], game_id=event["game_id"])[0], event["details"][member]
        assert (row[pid], row[last]) == (want["id"], want["lastName"]), event["game_id"]


def test_a_goalie_going_out_leaves_the_goalie_coming_in_empty() -> None:
    assert {_parse_pbp_a([e])[0]["goalie_id"] for e in _of("goalie_out")} == {None}


def test_nobody_took_a_bench_minor() -> None:
    for event in _of("bench"):
        row = _parse_pbp_a([event])[0]
        assert row["player_two_id"] is None and row["player_id"] == event["details"]["servedBy"]["id"]


def test_the_ids_are_integers_in_the_frame() -> None:
    df = parse_pbp(EVENTS, game_id=1)
    assert df.schema["player_two_id"] == df.schema["goalie_out_id"] == pl.Int64


@pytest.mark.parametrize("as_pandas", [False, True])
def test_the_goalie_names_stay_text_when_no_goalie_left(as_pandas: bool) -> None:
    coming_in = json.loads(json.dumps(_of("goalie_out")[0]))
    coming_in["details"]["goalieGoingOut"] = None
    without = parse_pbp([*_of("hit"), coming_in], game_id=1, return_as_pandas=as_pandas)
    if as_pandas:
        assert without["goalie_out_first"].dtype == without["goalie_out_last"].dtype == object
        return
    assert without.schema["goalie_out_first"] == without.schema["goalie_out_last"] == pl.String
    assert pl.concat([without, parse_pbp(EVENTS, game_id=2)], how="diagonal").height == len(EVENTS) + without.height


def _adapted(event: str, taker: pl.Expr) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The published 2025 slice with ``player_two_id`` as this parser fills it, before and after the adapter."""
    path = Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact" / "play_by_play_2025_slice.parquet"
    pbp = pl.read_parquet(path).with_columns(
        player_two_id=pl.when(pl.col("event") == event).then(taker).otherwise(pl.col("player_two_id")).cast(pl.Int64)
    )
    return pbp.filter(pl.col("event") == event), adapt_pwhl_pbp(pbp).filter(pl.col("event_type") == event.upper())


def test_the_impact_contract_names_the_faceoff_winner_and_loser() -> None:
    raw, out = _adapted("faceoff", pl.col("player_id").cast(pl.Int64) + 10_000)
    home, won = raw["player_id"].cast(pl.Int64).to_list(), [w == "1" for w in raw["home_win"]]
    assert 0 < sum(won) < len(won)
    want = [(h, h + 10_000) if w else (h + 10_000, h) for h, w in zip(home, won, strict=True)]
    assert list(zip(out["event_player_1_id"], out["event_player_2_id"], strict=True)) == want


@pytest.mark.parametrize("nobody", [None, 0])  # the parser, and the plays published before it read id 0 as nobody
def test_the_impact_contract_charges_the_player_who_took_the_penalty(nobody: int | None) -> None:
    raw, out = _adapted("penalty", pl.when(pl.int_range(pl.len()) % 2 == 0).then(777).otherwise(nobody))
    assert raw.height == out.height > 1
    assert out["event_player_1_id"].to_list() == [777 if v == 777 else None for v in raw["player_two_id"]]


def test_a_faceoff_without_a_result_credits_nobody() -> None:
    path = Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact" / "play_by_play_2025_slice.parquet"
    pbp = pl.read_parquet(path).with_columns(home_win=pl.lit(None, dtype=pl.String))
    out = adapt_pwhl_pbp(pbp).filter(pl.col("event_type") == "FACEOFF")
    assert out.height > 100
    for column in ("event_player_1_id", "event_player_2_id", "event_team_abbr"):
        assert out[column].null_count() == out.height, column
