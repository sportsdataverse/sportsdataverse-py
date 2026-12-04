"""ESPN basketball event-order repairs R1 / R2 (``order_repairs=True``) on real stored finals.

Fixtures (``tests/fixtures/espn/basketball_pbp/final/``, provenance in that directory's README):

* ``nba_final_400578460`` (NBA 2014-15): one and-one basket keyed after its free throw (R1) and three
  putback rebounds keyed after their basket (R2);
* ``nba_final_400578320`` (NBA 2014-15): one putback rebound (R2);
* ``mbb_final_401574445`` (MBB 2023-24): one and-one basket (R1); ``release_mbb_2024_401574445.parquet`` is
  the same game as the 2024 release publishes it (score rebuilt in array order);
* ``wbb_final_401582323`` (WBB 2023-24): one and-one basket keyed after its free throw and a turnover (R1;
  a turnover does not stop the search);
* ``wbb_final_401588218`` (WBB 2023-24): an R1 pattern in a game that keeps ESPN's posted scores, so the
  builder leaves it in array order;
* ``mbb_final_401582162`` (MBB 2023-24): an and-one already in order (basket, foul, free throw) followed by
  a turnover, a steal and the same shooter's second basket at the same tick: R1 must not move that basket;
* ``wbb_final_401595026`` (WBB 2023-24): free throw, team rebound, foul, turnover, the shooter's basket at
  one tick: a team rebound stops R1;
* ``mbb_final_401808271``, ``wbb_final_401513491``, ``wnba_final_401230795``: nothing to repair.
"""

from __future__ import annotations

import copy
import gzip
import importlib
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._espn_basketball_pbp import release_frame
from sportsdataverse.basketball.espn_order_repairs import (
    ORDER_COLUMNS,
    REPAIR_ANDONE,
    REPAIR_PUTBACK,
    SOURCE_ARRAY,
    SOURCE_REPAIRED,
    repair_espn_pbp_order,
)

FIX = Path(__file__).parent / "fixtures" / "espn"
FINAL = FIX / "basketball_pbp" / "final"


def _final(name: str) -> dict:
    with gzip.open(FINAL / f"{name}.json.gz", "rt", encoding="utf-8") as f:
        return json.load(f)


def _helper(lg: str):
    return getattr(importlib.import_module(f"sportsdataverse.{lg}.{lg}_play_by_play"), f"helper_{lg}_play_by_play")


def _build(name: str, order_repairs: bool) -> pl.DataFrame:
    return _helper(name.split("_")[0])(_final(name), order_repairs=order_repairs)


def _moved(df: pl.DataFrame) -> list[tuple[int, int, int, str]]:
    """(play id, game_play_number, order_index, order_repair) of every moved row."""
    return (
        df.filter(pl.col("order_repair").is_not_null())
        .select("id", "game_play_number", "order_index", "order_repair")
        .rows()
    )


# The rows each repair moves, read off the real games: (play id, ESPN array position as
# game_play_number, position in the repaired order, repair).
MOVED = {
    "nba_final_400578460": [
        # 3rd 5:45: Shooting Block (259), FT 1 of 1 (260), Finger Roll Layup (261) -> layup first
        (400578460316, 261, 258, REPAIR_ANDONE),
        # 3rd 4:33: Layup Shot Putback (267), Offensive Rebound (268) -> rebound first
        (400578460319, 268, 266, REPAIR_PUTBACK),
        # 3rd 2:15: Dunk Putback Slam (284), Offensive Rebound (285)
        (400578460339, 285, 283, REPAIR_PUTBACK),
        # 4th 6:50: Layup Shot Putback (355), Offensive Rebound (356)
        (400578460424, 356, 354, REPAIR_PUTBACK),
    ],
    "nba_final_400578320": [
        # 3rd 7:33: Tip Shot (269), Offensive Rebound (270)
        (400578320315, 270, 268, REPAIR_PUTBACK),
    ],
    "mbb_final_401574445": [
        # 2nd 8:38: Offensive Rebound (224), PersonalFoul (225), MadeFreeThrow (226), LayUpShot (227)
        (401574445102916104, 227, 224, REPAIR_ANDONE),
    ],
    "wbb_final_401582323": [
        # 2nd 3:57: PersonalFoul (116), MadeFreeThrow (117), Lost Ball Turnover (118), LayUpShot (119)
        (401582323102964206, 119, 115, REPAIR_ANDONE),
    ],
}
CLEAN = [
    "mbb_final_401808271",
    "wbb_final_401513491",
    "wnba_final_401230795",
    # 1st 18:56: LayUpShot (9), PersonalFoul (10), MadeFreeThrow (11), turnover, steal, LayUpShot (14), all
    # by one shooter but the foul and turnover: the and-one is already in order, so 14 must stay put
    "mbb_final_401582162",
    # 1st 3:42: MadeFreeThrow (49), team Defensive Rebound (50), PersonalFoul, turnover, LayUpShot (53):
    # the team rebound between the free throw and the basket stops R1
    "wbb_final_401595026",
]
ALL = [*MOVED, *CLEAN, "wbb_final_401588218"]


@pytest.mark.parametrize("name", list(MOVED))
def test_the_repairs_move_exactly_these_rows(name: str) -> None:
    out = _build(name, True)
    assert _moved(out) == MOVED[name]
    assert out["order_source"].unique().to_list() == [SOURCE_REPAIRED]
    assert out["order_index"].to_list() == list(range(out.height))


def test_r1_puts_the_basket_before_its_foul_and_free_throw() -> None:
    out = _build("mbb_final_401574445", True)
    tick = out.filter((pl.col("period_number") == 2) & (pl.col("clock_display_value") == "8:38"))
    assert tick["type_text"].to_list() == ["Offensive Rebound", "LayUpShot", "PersonalFoul", "MadeFreeThrow"]
    assert tick["game_play_number"].to_list() == [224, 227, 225, 226]
    # the rebuilt score follows the repaired order: basket 72-60, then the free throw 72-61
    assert tick.select("home_score", "away_score").rows()[1:] == [(72, 60), (72, 60), (72, 61)]


def test_r2_puts_the_rebound_before_its_putback() -> None:
    out = _build("nba_final_400578320", True)
    tick = out.filter((pl.col("period_number") == 3) & (pl.col("clock_display_value") == "7:33"))
    assert tick["type_text"].to_list() == ["Layup Shot", "Offensive Rebound", "Tip Shot"]
    assert tick["game_play_number"].to_list() == [268, 270, 269]


@pytest.mark.parametrize("name", ALL)
def test_flag_off_is_todays_frame(name: str) -> None:
    final = _final(name)
    helper = _helper(name.split("_")[0])
    off = helper(copy.deepcopy(final))
    assert off.equals(helper(copy.deepcopy(final), order_repairs=False))
    assert not set(ORDER_COLUMNS) & set(off.columns)
    assert off["game_play_number"].to_list() == sorted(off["game_play_number"].to_list())


@pytest.mark.parametrize("name", ALL)
def test_event_identity_is_unchanged(name: str) -> None:
    off, on = _build(name, False), _build(name, True)
    assert on.columns == [*off.columns, *ORDER_COLUMNS]
    assert on.schema["order_index"] == pl.Int64 and on.schema["order_repair"] == pl.String
    assert sorted(on["id"].to_list()) == sorted(off["id"].to_list())
    assert sorted(on["game_play_number"].to_list()) == sorted(off["game_play_number"].to_list())
    # every column but the rebuilt score is the same row content
    rest = [c for c in off.columns if c not in ("home_score", "away_score")]
    assert on.select(rest).sort("game_play_number").equals(off.select(rest))


@pytest.mark.parametrize("name", ALL)
def test_no_row_leaves_its_tick(name: str) -> None:
    off, on = _build(name, False), _build(name, True)
    tick = ["period_number", "clock_display_value"]
    assert on.select(tick).equals(off.select(tick))  # the tick sequence is the array's, row for row
    joined = on.select("id", *tick).join(off.select("id", *tick), on="id", suffix="_off")
    assert joined.filter(
        (pl.col("period_number") != pl.col("period_number_off"))
        | (pl.col("clock_display_value") != pl.col("clock_display_value_off"))
    ).is_empty()


@pytest.mark.parametrize("name", CLEAN)
def test_a_game_with_nothing_to_repair_is_unchanged(name: str) -> None:
    off, on = _build(name, False), _build(name, True)
    assert on.drop(*ORDER_COLUMNS).equals(off)
    assert on["order_index"].to_list() == list(range(on.height))
    assert on["order_repair"].null_count() == on.height
    assert on["order_source"].unique().to_list() == [SOURCE_ARRAY]


def test_a_game_that_keeps_espn_scores_is_not_repaired() -> None:
    # WBB 401588218 keeps ESPN's posted scores; moving its and-one basket ahead of the free throw
    # would carry the posted 33-29 above the free throw's 33-26 and make the score dip
    off, on = _build("wbb_final_401588218", False), _build("wbb_final_401588218", True)
    assert off["score_source"][0] == "espn"
    assert on.drop(*ORDER_COLUMNS).equals(off)
    assert on["order_source"].unique().to_list() == [SOURCE_ARRAY]
    # the frame-level function finds the pattern; the builder declines it
    assert repair_espn_pbp_order(off)["order_repair"].drop_nulls().to_list() == [REPAIR_ANDONE]


def test_games_filter_and_no_leak_across_games() -> None:
    a, b = _build("nba_final_400578460", False), _build("mbb_final_401574445", False)
    common = [c for c in a.columns if c in b.columns]
    both = pl.concat([a.select(common), b.select(common)], how="vertical_relaxed")
    out = repair_espn_pbp_order(both)
    for name, part in (("nba_final_400578460", a), ("mbb_final_401574445", b)):
        gid = part["game_id"][0]
        one = repair_espn_pbp_order(part.select(common))
        assert out.filter(pl.col("game_id") == gid).equals(one.cast(out.schema))
        assert _moved(one) == MOVED[name]
    only = repair_espn_pbp_order(both, games=[401574445])
    assert _moved(only) == MOVED["mbb_final_401574445"]
    assert only.group_by("game_id").agg(pl.col("order_source").first()).sort("game_id").rows() == [
        (400578460, SOURCE_ARRAY),
        (401574445, SOURCE_REPAIRED),
    ]


@pytest.mark.parametrize("name", list(MOVED))
def test_repair_is_idempotent(name: str) -> None:
    # a second call puts each game back in array order first, so rows, scores and provenance all survive
    once = _build(name, True)
    assert repair_espn_pbp_order(once).equals(once)


def test_a_released_rebuilt_score_is_summed_again_in_the_repaired_order() -> None:
    # the 2024 release rebuilt this game's score in array order; moving the basket ahead of its free throw
    # must re-sum it, or the basket carries 72-61 above the foul's 72-58
    rel = pl.read_parquet(FIX / "basketball_pbp" / "release_mbb_2024_401574445.parquet")
    assert rel["score_source"].unique().to_list() == ["rebuilt"]
    out = repair_espn_pbp_order(rel, games=[401574445])
    assert _moved(out) == MOVED["mbb_final_401574445"]
    tick = out.filter((pl.col("period_number") == 2) & (pl.col("clock_display_value") == "8:38"))
    assert tick.select("game_play_number", "home_score", "away_score").rows() == [
        (224, 72, 58),
        (227, 72, 60),
        (225, 72, 60),
        (226, 72, 61),
    ]
    dips = out.select((pl.col("home_score").diff() < 0) | (pl.col("away_score").diff() < 0)).to_series()
    assert not dips.any()
    assert out.select("home_score", "away_score").row(-1) == rel.select("home_score", "away_score").row(-1)
    assert out.schema["home_score"] == rel.schema["home_score"]
    # an unmoved rebuilt game, and a frame read in array order, keep the release's score as published
    assert repair_espn_pbp_order(rel, games=[]).drop(*ORDER_COLUMNS).equals(rel)


@pytest.mark.parametrize("lg", ["nba", "wnba", "mbb", "wbb"])
def test_empty_frame_schema(lg: str) -> None:
    final = {"header": {"competitions": [{"playByPlaySource": "none"}]}, "plays": []}
    helper = _helper(lg)
    assert helper(final).columns == []
    on = helper(final, order_repairs=True)
    assert on.height == 0 and on.schema == pl.Schema(ORDER_COLUMNS)
    assert repair_espn_pbp_order(pl.DataFrame()).schema == pl.Schema(ORDER_COLUMNS)
    # the release-shaped empty frame puts the order columns after score_source, as a game's frame does
    off_cols = release_frame(helper(final), final, f"load_{lg}_pbp").columns
    at = off_cols.index("score_source") + 1
    assert release_frame(on, final, f"load_{lg}_pbp").columns == [*off_cols[:at], *ORDER_COLUMNS, *off_cols[at:]]


def test_missing_tick_columns_raise() -> None:
    with pytest.raises(ValueError, match="clock_display_value"):
        repair_espn_pbp_order(pl.DataFrame({"period_number": [1]}))
    with pytest.raises(ValueError, match="game_id"):
        repair_espn_pbp_order(pl.DataFrame({"period_number": [1], "clock_display_value": ["1:00"]}), games=[1])


@pytest.mark.parametrize("lg", ["nba", "wnba", "mbb", "wbb"])
def test_espn_pbp_threads_the_keyword(monkeypatch: pytest.MonkeyPatch, lg: str) -> None:
    summary = json.loads((FIX / f"summary_{lg}.json").read_text(encoding="utf-8"))
    mod = importlib.import_module(f"sportsdataverse.{lg}.{lg}_pbp")
    monkeypatch.setattr(mod, "_download_json", lambda *a, **k: copy.deepcopy(summary))
    fn = getattr(mod, f"espn_{lg}_pbp")
    off = fn(game_id=int(summary["header"]["id"]))
    on = fn(game_id=int(summary["header"]["id"]), order_repairs=True)
    assert not set(ORDER_COLUMNS) & set(off.columns)
    assert set(ORDER_COLUMNS) <= set(on.columns)
    assert on.height == off.height
    assert sorted(on["id"].to_list()) == sorted(off["id"].to_list())
    assert on["order_index"].to_list() == list(range(on.height))


def test_a_real_repair_through_the_release_frame_and_roles() -> None:
    # the espn_<lg>_pbp tail (release_frame: names, roles, play_id, release column order) on a game the
    # repairs move: every role and name rides with its row
    final = _final("nba_final_400578460")
    off = release_frame(_build("nba_final_400578460", False), final, "load_nba_pbp")
    on = release_frame(_build("nba_final_400578460", True), final, "load_nba_pbp")
    assert _moved(on) == MOVED["nba_final_400578460"]
    at = off.columns.index("score_source") + 1
    assert on.columns == [*off.columns[:at], *ORDER_COLUMNS, *off.columns[at:]]
    roles = [c for c in off.columns if c.endswith(("_player_id", "_player_name")) or c.startswith("athlete_name")]
    assert len(roles) > 10
    assert on.select("id", "play_id", *roles).sort("id").equals(off.select("id", "play_id", *roles).sort("id"))
    moved = on.filter(pl.col("order_repair") == REPAIR_ANDONE)
    assert moved["shooter_player_id"].to_list() == moved["athlete_id_1"].to_list()
    assert moved["foul_player_id"].null_count() == moved.height  # the foul stays on its own row
