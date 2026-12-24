"""The second player on real PWHL plays, one of each kind a season (``pwhl_second_players.json``)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.hockeytech._parsers import _parse_pbp_a, parse_pbp
from sportsdataverse.nhl import nhl_shooting_talent
from sportsdataverse.pwhl import pwhl_shooting_talent, pwhl_shot_value
from sportsdataverse.pwhl._impact_contract import adapt_pwhl_pbp
from sportsdataverse.pwhl.pwhl_player_impact import PWHL_TALENT_PRIORS

EVENTS = json.loads(
    (Path(__file__).parent.parent / "fixtures" / "hockeytech" / "pwhl_second_players.json").read_text(encoding="utf-8")
)
# kind -> (feed member, column prefix of the id, column prefix of the names)
SECOND = {
    "faceoff": ("visitingPlayer", "player_two_", "player_two_name_"),
    "hit": ("onPlayer", "player_two_", "player_two_name_"),
    "goalie_out": ("goalieGoingOut", "goalie_out_", "goalie_out_"),
    "served": ("takenBy", "player_two_", "player_two_name_"),
}


def _of(kind: str) -> list[dict[str, Any]]:
    return [e for e in EVENTS if e["kind"] == kind]


def test_the_fixture_covers_every_kind_in_more_than_one_season() -> None:
    for kind in (*SECOND, "bench"):
        assert len({e["season_id"] for e in _of(kind)}) >= 3, kind


@pytest.mark.parametrize("kind", sorted(SECOND))
def test_the_second_player_is_named(kind: str) -> None:
    member, prefix, name = SECOND[kind]
    for event in _of(kind):
        row, want = _parse_pbp_a([event], game_id=event["game_id"])[0], event["details"][member]
        got = (row[f"{prefix}id"], row[f"{name}first"], row[f"{name}last"])
        assert got == (want["id"], want["firstName"], want["lastName"]), event["game_id"]
        if kind != "goalie_out":
            assert row["player_two_position"] == want["position"], event["game_id"]


@pytest.mark.parametrize("nobody", [0, "0", "", None])
def test_an_empty_id_is_nobody(nobody: Any) -> None:
    event = json.loads(json.dumps(_of("hit")[0]))
    event["details"]["onPlayer"]["id"] = nobody
    assert _parse_pbp_a([event])[0]["player_two_id"] is None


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
def test_a_game_without_a_goalie_change_keeps_the_goalie_out_columns(as_pandas: bool) -> None:
    without = parse_pbp(_of("hit"), game_id=1, return_as_pandas=as_pandas)
    if as_pandas:
        assert without["goalie_out_first"].dtype == without["goalie_out_last"].dtype == object
        return
    assert without.schema["goalie_out_first"] == without.schema["goalie_out_last"] == pl.String
    both = pl.concat([without, parse_pbp(EVENTS, game_id=2)], how="diagonal")
    assert both.height == len(EVENTS) + without.height and both.schema["goalie_out_id"] == pl.Int64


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
    assert out["event_player_2_id"].null_count() == out.height  # the feed never names who drew it


def test_a_faceoff_without_a_result_credits_nobody() -> None:
    path = Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact" / "play_by_play_2025_slice.parquet"
    pbp = pl.read_parquet(path).with_columns(
        home_win=pl.lit(None, dtype=pl.String),
        player_two_id=pl.when(pl.col("event") == "faceoff").then(777).otherwise(pl.col("player_two_id")).cast(pl.Int64),
    )
    out = adapt_pwhl_pbp(pbp).filter(pl.col("event_type") == "FACEOFF")
    assert out.height > 100
    for column in ("event_player_1_id", "event_player_2_id", "event_team_abbr"):
        assert out[column].null_count() == out.height, column


def test_the_impact_contract_needs_the_second_player() -> None:
    path = Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact" / "play_by_play_2025_slice.parquet"
    with pytest.raises(ValueError, match="player_two_id"):
        adapt_pwhl_pbp(pl.read_parquet(path).drop("player_two_id"))


def test_a_blocked_shot_belongs_to_the_team_that_blocked_it() -> None:
    raw, out = _adapted("blocked_shot", pl.col("player_id").cast(pl.Int64) + 10_000)
    # the feed's team is the shooter's; the NHL contract names the blocker's, the shooter first and the blocker second
    shooters = pl.when(pl.col("team_id") == pl.col("home_team_id"))
    want = raw.select(shooters.then(pl.col("away_team")).otherwise(pl.col("home_team"))).to_series().to_list()
    assert raw.height == 107 and out["event_team_abbr"].to_list() == want
    assert out["event_player_1_id"].to_list() == raw["player_id"].cast(pl.Int64).to_list()
    assert out["event_player_2_id"].to_list() == [p + 10_000 for p in out["event_player_1_id"]]


def test_autumn_games_carry_the_season_they_start() -> None:
    path = Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact" / "play_by_play_2025_slice.parquet"
    pbp = pl.read_parquet(path)
    assert set(pbp["game_season"].cast(pl.Int64)) == {2024}  # the year of the game date, 2024-11-30 to 2024-12-04
    assert set(adapt_pwhl_pbp(pbp)["season"]) == {20242025}
    spring = pbp.with_columns(pl.col("game_date").cast(pl.String).str.replace(r"^2024-1[12]", "2024-03"))
    assert set(adapt_pwhl_pbp(spring)["season"]) == {20232024}


def test_pwhl_shot_value_reads_the_feed_and_counts_both_sides_once() -> None:
    path = Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact" / "play_by_play_2025_slice.parquet"
    pbp = pl.read_parquet(path)
    shots = pwhl_shot_value(pbp)
    raw = pbp.filter(pl.col("event").is_in(["shot", "blocked_shot"]))  # a goal has a shot row of its own as well
    shooter = pl.when(pl.col("team_id") == pl.col("home_team_id")).then("home_team").otherwise("away_team")
    want = raw.group_by("game_id", team=shooter).len().sort("game_id", "team")
    got = shots.group_by("game_id", team="team_abbr").len().sort("game_id", "team")
    assert got["len"].to_list() == want["len"].to_list() and got["team"].to_list() == want["team"].to_list()
    assert shots["is_goal"].sum() == 25 and shots["outcome"].drop_nulls().is_in(["frozen"]).sum() == 0
    assert 0 < shots["flurry_adjusted_xg"].sum() < shots["xg"].sum()

    talent, nhl = pwhl_shooting_talent(shots), nhl_shooting_talent(shots)
    k, mean = PWHL_TALENT_PRIORS["F"]
    row = talent.row(0, named=True)
    assert row["talent"] == pytest.approx((row["goals"] + k) / (row["xg"] + k / mean))
    assert talent.height == nhl.height and talent["talent"].to_list() != nhl["talent"].to_list()
