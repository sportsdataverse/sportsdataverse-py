"""``nba_player_possessions_ended`` on real games: one team's 2025-26 NBA and 2026 WNBA seasons.

The fixtures and where they come from are in ``tests/fixtures/bb_possessions_ended/README.md``.
"""

from __future__ import annotations

import inspect
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba import nba_player_possessions_ended as mod_fn
from sportsdataverse.nba.nba_player_possessions_ended import _SCHEMA, _load, _possessions_ended
from sportsdataverse.wnba import wnba_player_possessions_ended

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_possessions_ended"
NO_CHARGES = pl.DataFrame(schema={"season": pl.Int64, "player_id": pl.Int64, "charges_drawn": pl.Int64})
WEMBANYAMA, FOX, WILSON = 1641705, 1628368, 1628932


def _read(league: str, name: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"{league}_{name}_2026_team.parquet")


def _regular(league: str) -> pl.DataFrame:
    return _read(league, "schedule").filter(pl.col("season_type") == "regular-season")


@pytest.fixture(scope="module")
def nba() -> pl.DataFrame:
    return _possessions_ended(
        _read("nba", "pbp"),
        _read("nba", "possessions"),
        _regular("nba"),
        _read("nba", "hustle_player"),
        min_poss=1000,
    )


@pytest.fixture(scope="module")
def wnba() -> pl.DataFrame:
    return _possessions_ended(
        _read("wnba", "pbp"), _read("wnba", "possessions"), _regular("wnba"), NO_CHARGES, min_poss=500
    )


@pytest.mark.parametrize("league", ["nba", "wnba"])
def test_steals_and_blocks_equal_the_box_score(league: str, request: pytest.FixtureRequest) -> None:
    out = request.getfixturevalue(league)
    box = (
        _read(league, "player_boxscores")
        .join(_regular(league), on="game_id", how="semi")
        .group_by(player_id="person_id")
        .agg(box_steals=pl.col("steals").sum(), box_blocks=pl.col("blocks").sum())
    )
    both = out.join(box, on="player_id", how="left")
    assert both["steals"].to_list() == both["box_steals"].to_list()
    assert both["blocks"].to_list() == both["box_blocks"].to_list()
    # nobody with a steal or a block is left out of the table
    assert out["steals"].sum() == box["box_steals"].sum()
    assert out["blocks"].sum() == box["box_blocks"].sum()


@pytest.mark.parametrize("league", ["nba", "wnba"])
def test_recovered_blocks_and_possessions_equal_a_plain_count(league: str, request: pytest.FixtureRequest) -> None:
    out = request.getfixturevalue(league)
    games = set(_regular(league)["game_id"])
    plays = sorted(
        (r for r in _read(league, "pbp").iter_rows(named=True) if r["game_id"] in games),
        key=lambda r: (r["game_id"], r["order_index"]),
    )
    recovered: dict[int, int] = {}
    for play, after in zip(plays, plays[1:]):
        if (
            play["is_block"]
            and after["game_id"] == play["game_id"]
            and after["is_rebound"]
            and not after["is_offensive_rebound"]
        ):
            recovered[play["person_id"]] = recovered.get(play["person_id"], 0) + 1
    defended: dict[int, int] = {}
    for row in _read(league, "possessions").iter_rows(named=True):
        if row["game_id"] in games and row["count_as_possession"]:
            for i in range(1, 6):
                defended[row[f"def_player_{i}"]] = defended.get(row[f"def_player_{i}"], 0) + 1
    defended.pop(None, None)
    assert {r["player_id"]: r["blocks_recovered"] for r in out.iter_rows(named=True) if r["blocks_recovered"]} == (
        recovered
    )
    assert {r["player_id"]: r["def_poss"] for r in out.iter_rows(named=True)} == defended


def test_nba_share_counts_charges(nba: pl.DataFrame) -> None:
    assert nba.schema == _SCHEMA
    first = nba.row(0, named=True)
    assert first["player_id"] == WEMBANYAMA
    assert (first["steals"], first["blocks"], first["blocks_recovered"]) == (66, 197, 123)
    assert (first["charges_drawn"], first["charges_counted"]) == (3, True)
    assert (first["poss_ended"], first["def_poss"]) == (192, 3911)
    assert first["poss_ended_share"] == pytest.approx(192 / 3911)
    # in a tracked season a player with no hustle row drew none
    hustle = _read("nba", "hustle_player")["player_id"].to_list()
    others = nba.filter(~pl.col("player_id").is_in(hustle))
    assert others.height > 0 and set(others["charges_drawn"]) == {0}


def test_ranks_are_among_players_over_the_gate(nba: pl.DataFrame) -> None:
    ranked = nba.filter(pl.col("poss_ended_share_rank").is_not_null())
    assert ranked["def_poss"].min() >= 1000
    assert nba.filter(pl.col("def_poss") >= 1000).height == ranked.height
    # ranked players come first, best first
    assert nba.head(ranked.height).equals(ranked)
    assert ranked["poss_ended_share"].is_sorted(descending=True)
    assert ranked["poss_ended_share_rank"].to_list() == list(range(1, ranked.height + 1))


def test_wnba_share_leaves_charges_null(wnba: pl.DataFrame) -> None:
    assert wnba.schema == _SCHEMA
    assert wnba["charges_drawn"].null_count() == wnba.height
    assert not wnba["charges_counted"].any()
    wilson = wnba.filter(pl.col("player_id") == WILSON).row(0, named=True)
    assert (wilson["steals"], wilson["blocks"], wilson["blocks_recovered"]) == (58, 79, 43)
    assert wilson["poss_ended"] == 58 + 43


def test_a_season_without_charges_is_null_beside_one_with(nba: pl.DataFrame) -> None:
    """The WNBA season stands in for an untracked season next to a tracked one."""
    wnba_poss = _read("wnba", "possessions").with_columns(season=pl.lit(2015, pl.Int64))
    out = _possessions_ended(
        pl.concat([_read("nba", "pbp"), _read("wnba", "pbp")], how="vertical_relaxed"),
        pl.concat([_read("nba", "possessions"), wnba_poss], how="vertical_relaxed"),
        pl.concat([_regular("nba"), _regular("wnba")], how="vertical_relaxed"),
        _read("nba", "hustle_player"),
        min_poss=1000,
    )
    untracked = out.filter(pl.col("season") == 2015)
    assert untracked.height > 0
    assert untracked["charges_drawn"].null_count() == untracked.height
    assert out.filter(pl.col("season") == 2026).equals(nba)


def test_public_functions_filter_the_season_type(monkeypatch: pytest.MonkeyPatch, nba: pl.DataFrame) -> None:
    asked: list[tuple[object, ...]] = []

    def fake(seasons: list[int], league_id: str, season_type: str) -> tuple[pl.DataFrame, ...]:
        asked.append((seasons, league_id, season_type))
        league = {"00": "nba", "10": "wnba"}[league_id]
        charges = _read("nba", "hustle_player") if league == "nba" else NO_CHARGES
        return _read(league, "pbp"), _read(league, "possessions"), _read(league, "schedule"), charges

    monkeypatch.setitem(mod_fn.__globals__, "_load", fake)
    assert mod_fn(2026).equals(nba)
    playoffs = mod_fn([2026], season_type="playoffs", min_poss=1)
    assert playoffs.filter(pl.col("player_id") == WEMBANYAMA)["def_poss"][0] < 3911
    women = wnba_player_possessions_ended(2026, return_as_pandas=True)
    assert type(women).__module__.startswith("pandas")
    assert asked == [([2026], "00", "regular-season"), ([2026], "00", "playoffs"), ([2026], "10", "regular-season")]


def test_load_asks_for_charges_only_where_they_exist(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.nba import nba_loaders, nba_loaders_extra

    asked: dict[str, object] = {}
    for name in ("pbp", "possessions", "schedules"):
        frame = _read("nba", "schedule" if name == "schedules" else name)
        monkeypatch.setattr(
            nba_loaders, f"load_nba_stats_{name}", lambda s, _n=name, _f=frame: asked.update({_n: s}) or _f
        )
    monkeypatch.setattr(
        nba_loaders_extra,
        "load_nba_stats_hustle_player",
        lambda s, t, m: asked.update(hustle=(s, t, m)) or _read("nba", "hustle_player"),
    )
    assert _load([2015, 2026], "00", "regular-season")[3].height > 0
    # the loaders take the start year; the hustle release starts with 2015-16
    assert asked == {
        "pbp": [2014, 2025],
        "possessions": [2014, 2025],
        "schedules": [2014, 2025],
        "hustle": ([2025], "regular-season", "totals"),
    }
    for seasons, season_type in (([2015], "regular-season"), ([2026], "play-in")):
        asked.clear()
        assert _load(seasons, "00", season_type)[3].height == 0
        assert "hustle" not in asked


def test_empty_input_and_bad_arguments() -> None:
    empty = _read("nba", "pbp").clear()
    out = _possessions_ended(empty, _read("nba", "possessions"), _regular("nba"), NO_CHARGES, min_poss=1)
    assert out.height == 0 and out.schema == _SCHEMA
    with pytest.raises(ValueError, match="season_type"):
        mod_fn(2026, season_type="Regular Season")
    with pytest.raises(ValueError, match="league_id"):
        mod_fn(2026, league_id="20")
    assert inspect.signature(wnba_player_possessions_ended).parameters["league_id"].default == "10"


def test_overlapping_pbp_pages_count_each_terminal_event_once(nba: pl.DataFrame) -> None:
    plays = _read("nba", "pbp")
    overlap = plays.filter(pl.col("is_steal") | pl.col("is_block"))
    assert overlap.height > 0
    replay = _possessions_ended(
        pl.concat([plays, overlap]),
        _read("nba", "possessions"),
        _regular("nba"),
        _read("nba", "hustle_player"),
        min_poss=1000,
    )
    assert replay.equals(nba)
