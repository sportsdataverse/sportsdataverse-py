"""ESPN NBA / WNBA in-tick placement by the stats.nba.com v3 event order (``v3_placement=True``).

Real stored finals and real release rows (``tests/fixtures/espn/basketball_pbp/``, provenance in that
directory's README):

* ``final/nba_final_400579399`` (NBA 2014-15): a tip-in keyed before its own offensive rebound, which v3 orders
  first through its ``putback_reb_before_make`` repair (not in the release's ``order_index``);
* ``final/nba_final_400578800`` (NBA 2014-15): two misses a second apart whose v3 numbers cross, kept apart by the
  player pass;
* ``final/nba_final_400578477`` (NBA 2014-15): under the 95% alignment gate, so R1 / R2;
* ``final/nba_final_400579512`` (NBA 2014-15): keeps ESPN's posted scores, so the builder keeps array order;
* ``final/wnba_final_401736152`` (WNBA 2025): a placed WNBA game;
* ``final/wnba_final_400421428`` (WNBA 2012): would pass the gate, but the season rule keeps it on R1 / R2;
* ``v3/nba_play_by_play_2015.parquet`` / ``v3/wnba_play_by_play_{2012,2025}.parquet``: the ``nba_stats_pbp`` /
  ``wnba_stats_pbp`` release rows of those games, as published (``order_index`` included, which predates the
  named v3 repairs, so placement must recompute the order);
* ``v3/<lg>_schedule_crosswalk_<season>.parquet``: their crosswalk rows as published (``espn_game_id`` String).

The builders read both through the release loaders. ``release`` serves these files in place of the download
(``_read_release_parquet``), so nothing here touches the network: an asset with no file is absent (the loader
warns and skips it), and a name in ``failed`` raises ``AssetFetchError`` as a failed download does.
"""

from __future__ import annotations

import gzip
import importlib
import json
import re
from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.nba.nba_loaders as nba_loaders
import sportsdataverse.wnba.wnba_loaders as wnba_loaders
from sportsdataverse._espn_basketball_pbp import release_frame
from sportsdataverse.basketball import espn_v3_placement as placement
from sportsdataverse.basketball.espn_order_repairs import (
    _POSITIONAL,
    SOURCE_SCORES_KEPT,
    SOURCE_V3,
    repair_espn_pbp_order,
)
from sportsdataverse.basketball.espn_v3_placement import PLACEMENT_COLUMNS, V3_COLUMNS, place_espn_by_v3
from sportsdataverse.errors import AssetFetchError, V3PlacementWarning

FIX = Path(__file__).parent / "fixtures" / "espn" / "basketball_pbp"


def _final(lg: str, game_id: int) -> dict:
    with gzip.open(FIX / "final" / f"{lg}_final_{game_id}.json.gz", "rt", encoding="utf-8") as f:
        return json.load(f)


def _build(lg: str, game_id: int, **kwargs: bool) -> pl.DataFrame:
    helper = getattr(importlib.import_module(f"sportsdataverse.{lg}.{lg}_play_by_play"), f"helper_{lg}_play_by_play")
    return helper(_final(lg, game_id), **kwargs)


def _v3(lg: str, season: int) -> pl.DataFrame:
    return pl.read_parquet(FIX / "v3" / f"{lg}_play_by_play_{season}.parquet")


def _crosswalk(lg: str, season: int) -> pl.DataFrame:
    return pl.read_parquet(FIX / "v3" / f"{lg}_schedule_crosswalk_{season}.parquet")


class _Release:
    """Serves ``v3/<asset>`` in place of the release download; records every asset it is asked for."""

    def __init__(self, missing: tuple[str, ...] = (), failed: tuple[str, ...] = ()) -> None:
        self.missing, self.failed = set(missing), set(failed)
        self.read: list[str] = []

    def __call__(self, url: str) -> pl.DataFrame | None:
        name = url.rsplit("/", 1)[1]
        self.read.append(name)
        if name in self.failed:
            raise AssetFetchError(f"{name}: HTTP 503 after the retry budget")
        path = FIX / "v3" / name
        return pl.read_parquet(path) if path.exists() and name not in self.missing else None


@pytest.fixture(autouse=True)
def _fresh_release_cache():
    placement._v3_season.cache_clear()
    placement._crosswalk_season.cache_clear()
    yield
    placement._v3_season.cache_clear()
    placement._crosswalk_season.cache_clear()


@pytest.fixture
def release(monkeypatch):
    def serve(missing: tuple[str, ...] = (), failed: tuple[str, ...] = ()) -> _Release:
        fake = _Release(missing, failed)
        monkeypatch.setattr(nba_loaders, "_read_release_parquet", fake)
        monkeypatch.setattr(wnba_loaders, "_read_release_parquet", fake)
        return fake

    return serve


def _ticks(df: pl.DataFrame) -> pl.DataFrame:
    """``game_play_number`` -> its tick (a run of equal period and clock in array order)."""
    arr = df.sort("game_play_number")
    new = (pl.col("period_number") != pl.col("period_number").shift()) | (
        pl.col("clock_display_value") != pl.col("clock_display_value").shift()
    )
    return arr.select("game_play_number", new.fill_null(True).cum_sum().alias("tick"))


# NBA 2014-15 (ESPN season 2015): a putback placed (400579399), a game the player pass keeps in array order
# (400578800), a game below the 95% gate (400578477), a game that keeps ESPN's posted scores (400579512).
PUTBACK, PLAYER, BELOW_GATE, SCORES_KEPT = 400579399, 400578800, 400578477, 400579512
NBA_2015 = (PUTBACK, PLAYER, BELOW_GATE, SCORES_KEPT)
WNBA_2025, WNBA_2012 = 401736152, 400421428


def _place(lg: str, game_id: int, season: int, frame: pl.DataFrame | None = None, **kwargs) -> pl.DataFrame:
    return place_espn_by_v3(
        _build(lg, game_id) if frame is None else frame, _v3(lg, season), _crosswalk(lg, season), **kwargs
    )


@pytest.mark.parametrize("game_id", NBA_2015)
def test_default_off_reads_nothing_and_adds_nothing(release, game_id):
    fake = release()
    out = _build("nba", game_id)
    assert fake.read == []
    assert not set(PLACEMENT_COLUMNS) & set(out.columns)
    assert out.equals(_build("nba", game_id, v3_placement=False))


def test_putback_rebound_placed_ahead_of_its_basket(release):
    fake = release()
    out = _build("nba", PUTBACK, v3_placement=True)
    # ESPN season 2015 is v3 season 2014-15: the 2015 assets, through load_nba_stats_pbp(2014)
    assert sorted(set(fake.read)) == ["nba_play_by_play_2015.parquet", "nba_schedule_crosswalk_2015.parquet"]
    assert out["order_source"].unique().to_list() == [SOURCE_V3]
    assert out["v3_game_id"].unique().to_list() == ["0021401107"]
    assert out["order_repair"].null_count() == out.height
    assert out["v3_action_number"].is_not_null().mean() >= 0.95
    # 3rd 7:52: ESPN keys P.J. Tucker's tip-in (gpn 228) before his own offensive rebound (gpn 229); v3 orders
    # the rebound first (its putback_reb_before_make repair, which the release's order_index predates)
    tick = out.filter((pl.col("period_number") == 3) & (pl.col("clock_display_value") == "7:52"))
    assert tick["game_play_number"].to_list() == [229, 228]
    assert tick["v3_action_number"].to_list() == [255, 254]
    moved = out.filter(pl.int_range(pl.len()) + 1 != pl.col("game_play_number"))
    assert moved["game_play_number"].to_list() == [229, 228]
    # re-scored from the score entering the tick: the rebound now carries 72-53, the basket 72-55
    assert tick.select("home_score", "away_score").rows() == [(72, 53), (72, 55)]
    assert out["order_index"].to_list() == list(range(out.height))


def test_player_pass_keeps_a_rebound_and_its_tip_in_their_own_v3_actions(release):
    release()
    out = _build("nba", PLAYER, v3_placement=True)
    assert out["order_source"].unique().to_list() == [SOURCE_V3]
    # 2nd 0:25-0:24: v3 numbers Ed Davis's miss 258, Jordan Hill's rebound 257 and his tip 254. By number and
    # clock alone Davis's miss takes 254 and Hill's tip 258, so the tip would sort ahead of its own rebound;
    # Hill's other shots map his ESPN id to his v3 person, and the second pass gives the tip 254.
    rows = out.filter(pl.col("game_play_number").is_between(204, 206)).sort("game_play_number")
    assert rows["v3_action_number"].to_list() == [None, 257, 254]
    assert out.filter(pl.int_range(pl.len()) + 1 != pl.col("game_play_number")).height == 0


def test_below_the_gate_falls_back_to_r1_r2(release):
    release()
    out = _build("nba", BELOW_GATE, v3_placement=True)
    repaired = _build("nba", BELOW_GATE, order_repairs=True)
    assert SOURCE_V3 not in out["order_source"].to_list()
    assert out["v3_game_id"].null_count() == out["v3_action_number"].null_count() == out.height
    assert out["game_play_number"].to_list() == repaired["game_play_number"].to_list()
    assert out["order_source"].to_list() == repaired["order_source"].to_list()
    # the gate, not a missing match: the crosswalk names its v3 game and the release has that game's rows
    v3_id = _crosswalk("nba", 2015).filter(pl.col("espn_game_id") == str(BELOW_GATE))["nba_game_id"].to_list()
    assert v3_id == ["0021400185"] and _v3("nba", 2015).filter(pl.col("game_id") == v3_id[0]).height > 400


def test_posted_scores_game_stays_in_array_order(release):
    release()
    out = _build("nba", SCORES_KEPT, v3_placement=True)
    assert out["score_source"][0] == "espn"
    assert out["game_play_number"].to_list() == list(range(1, out.height + 1))
    assert out["order_source"].unique().to_list() == [SOURCE_SCORES_KEPT]
    # placement would move rows in this game (that is why it is marked)
    placed = _place("nba", SCORES_KEPT, 2015)
    assert placed["game_play_number"].to_list() != list(range(1, placed.height + 1))


def test_posted_scores_game_is_marked_without_game_play_number(release):
    # the builders' last step compares the two orders by the built row's position, not game_play_number
    release()
    built = _build("nba", SCORES_KEPT).drop("game_play_number")
    out = placement._place_built_game(built, "nba")
    assert out["order_source"].unique().to_list() == [SOURCE_SCORES_KEPT]
    assert out.drop(*PLACEMENT_COLUMNS).equals(built)


@pytest.mark.parametrize("game_id", NBA_2015)
def test_rows_stay_in_their_tick_and_none_is_added_or_dropped(game_id):
    # place_espn_by_v3 itself, so the posted-scores game (which the builder leaves alone) is placed too
    base = _build("nba", game_id)
    out = _place("nba", game_id, 2015)
    assert out.height == base.height
    assert sorted(out["game_play_number"].to_list()) == base["game_play_number"].to_list()
    # every row comes back unchanged, but for the score (re-summed) and the positional columns (by position)
    rides = [c for c in base.columns if c not in ("home_score", "away_score") and not re.match(_POSITIONAL, c)]
    assert out.sort("game_play_number").select(rides).equals(base.select(rides))
    ticks = out.select("game_play_number").join(_ticks(base), on="game_play_number", how="left", maintain_order="left")
    assert ticks["tick"].diff().drop_nulls().min() >= 0
    # one ESPN row per v3 action: no action is matched twice (the below-gate game carries none)
    actions = out["v3_action_number"].drop_nulls()
    assert (actions.len() == 0) == (game_id == BELOW_GATE)
    assert actions.n_unique() == actions.len()


def test_scores_never_dip_and_end_on_the_final(release):
    release()
    base = _build("nba", PUTBACK)
    out = _build("nba", PUTBACK, v3_placement=True)
    for side in ("home_score", "away_score"):
        assert out[side].diff().drop_nulls().min() >= 0
        assert out[side][-1] == base[side][-1]


def test_positional_columns_keep_their_array_sequence(release):
    release()
    base = _build("nba", PUTBACK)
    out = _build("nba", PUTBACK, v3_placement=True)
    positional = [c for c in base.columns if c.startswith(("end_", "lag_", "lead_"))]
    assert "end_quarter_seconds_remaining" in positional and "lag_qtr" in positional
    assert out.select(positional).equals(base.select(positional))


def test_a_second_call_returns_the_same_frame(release):
    release()
    out = _build("nba", PUTBACK, v3_placement=True)
    again = _place("nba", PUTBACK, 2015, frame=out)
    assert again.columns == out.columns
    assert again.equals(out)
    i = out.columns.index("score_source")
    assert out.columns[i + 1 : i + 6] == list(PLACEMENT_COLUMNS)


def test_a_release_shaped_frame_keeps_its_column_order(release):
    # in the release layout the placement columns sit mid-frame, ahead of the athlete names and roles
    release()
    final = _final("nba", PUTBACK)
    shaped = release_frame(_build("nba", PUTBACK, v3_placement=True), final, "load_nba_pbp")
    assert shaped.columns[-1] not in PLACEMENT_COLUMNS
    again = _place("nba", PUTBACK, 2015, frame=shaped)
    assert again.columns == shaped.columns
    assert again.equals(shaped)


def test_a_frame_starting_mid_game_is_placed_and_rescored_from_its_entering_score(release):
    release()
    full = _build("nba", PUTBACK, v3_placement=True)
    second_half = _build("nba", PUTBACK).filter(pl.col("period_number") >= 3)
    out = _place("nba", PUTBACK, 2015, frame=second_half)
    keep = ["game_play_number", "home_score", "away_score", "order_source", "v3_action_number"]
    assert out.select(keep).equals(full.filter(pl.col("period_number") >= 3).select(keep))


def test_wnba_game_is_placed_from_the_same_season_assets(release):
    fake = release()
    out = _build("wnba", WNBA_2025, v3_placement=True)
    assert sorted(set(fake.read)) == ["wnba_play_by_play_2025.parquet", "wnba_schedule_crosswalk_2025.parquet"]
    assert out["order_source"].unique().to_list() == [SOURCE_V3]
    assert out["v3_game_id"].unique().to_list() == ["1022500041"]


def test_before_2013_the_builder_reads_nothing_and_repairs(release):
    fake = release()
    out = _build("wnba", WNBA_2012, v3_placement=True)
    assert fake.read == []
    assert (
        out["game_play_number"].to_list() == _build("wnba", WNBA_2012, order_repairs=True)["game_play_number"].to_list()
    )
    assert out["v3_game_id"].null_count() == out.height


def test_before_2013_place_espn_by_v3_does_not_place_an_aligned_game(monkeypatch):
    base = _build("wnba", WNBA_2012)
    out = _place("wnba", WNBA_2012, 2012, frame=base)
    assert SOURCE_V3 not in out["order_source"].to_list()
    # without a season column the rule reads the season the v3 game id (1041200203) encodes
    assert SOURCE_V3 not in _place("wnba", WNBA_2012, 2012, frame=base.drop("season"))["order_source"].to_list()
    # the season rule is what stops it: this game would pass the 95% gate
    monkeypatch.setattr(placement, "FIRST_V3_SEASON", 2012)
    assert _place("wnba", WNBA_2012, 2012, frame=base)["order_source"][0] == SOURCE_V3
    assert _place("wnba", WNBA_2012, 2012, frame=base.drop("season"))["order_source"][0] == SOURCE_V3


@pytest.mark.parametrize(("lg", "season"), [("nba", 2015), ("wnba", 2025), ("wnba", 2012)])
def test_the_v3_game_id_encodes_the_espn_season(lg, season):
    ids = _crosswalk(lg, season).select(pl.col(f"{lg}_game_id"))
    assert ids.select(placement._v3_id_season(pl.col(f"{lg}_game_id")).unique())[:, 0].to_list() == [season]


def _warned(record) -> list[str]:
    return [str(w.message) for w in record]


@pytest.mark.parametrize(
    ("asset", "loader", "message", "read"),
    [
        (
            "nba_play_by_play_2015.parquet",
            "load_nba_stats_pbp: no data for season(s) [2014] (skipped)",
            "v3 placement: nba 2015 v3 game 0021401107 (ESPN 400579399) has no rows in the nba_stats_pbp release",
            ["nba_schedule_crosswalk_2015.parquet", "nba_play_by_play_2015.parquet"],
        ),
        (
            "nba_schedule_crosswalk_2015.parquet",
            "load_nba_schedule_crosswalk: no data for season(s) [2015] (skipped)",
            "v3 placement: nba 2015 ESPN game 400579399 has 0 nba schedule crosswalk match(es), not 1",
            ["nba_schedule_crosswalk_2015.parquet"],
        ),
    ],
)
def test_missing_v3_release_warns_and_builds_with_r1_r2(release, asset, loader, message, read):
    fake = release(missing=(asset,))
    with pytest.warns(UserWarning) as record:
        out = _build("nba", PUTBACK, v3_placement=True)
    ours = [w for w in record if w.category is V3PlacementWarning]
    assert [str(w.message).split(";")[0] for w in ours] == [message]
    # both warnings: the loader's own skipped-season one, then ours
    assert [str(w.message) for w in record if w.category is not V3PlacementWarning] == [loader]
    # the warning points at the public caller (this module), not inside the package
    assert ours[0].filename == __file__
    assert fake.read == read
    repaired = _build("nba", PUTBACK, order_repairs=True)
    assert out["game_play_number"].to_list() == repaired["game_play_number"].to_list()
    assert out["order_source"].to_list() == repaired["order_source"].to_list()
    assert out["v3_game_id"].null_count() == out.height


def test_missing_crosswalk_row_warns_and_builds_with_r1_r2(release):
    # nba_final_400578460 (2014-15, the R1 / R2 fixture of test_espn_bb_order_repairs) has no row in the
    # crosswalk fixture, as a game the crosswalk missed would not
    fake = release()
    with pytest.warns(UserWarning, match=r"v3 placement: nba 2015 ESPN game 400578460 has 0 nba schedule crosswalk"):
        out = _build("nba", 400578460, v3_placement=True)
    assert fake.read == ["nba_schedule_crosswalk_2015.parquet"]
    repaired = _build("nba", 400578460, order_repairs=True)
    assert out["game_play_number"].to_list() == repaired["game_play_number"].to_list()
    assert out["order_source"].to_list() == repaired["order_source"].to_list()


@pytest.mark.parametrize("asset", ["nba_play_by_play_2015.parquet", "nba_schedule_crosswalk_2015.parquet"])
def test_a_failed_release_read_raises(release, asset):
    release(failed=(asset,))
    with pytest.raises(AssetFetchError, match=asset):
        _build("nba", PUTBACK, v3_placement=True)


def test_crosswalk_ids_are_parsed_at_the_boundary_and_floats_refused():
    xw = _crosswalk("nba", 2015)
    assert xw.schema["espn_game_id"] == pl.String and xw.schema["nba_game_id"] == pl.String
    as_int = xw.with_columns(pl.col("espn_game_id").cast(pl.Int32))  # what load_nba_schedule_crosswalk returns
    a = _place("nba", PUTBACK, 2015)
    b = place_espn_by_v3(_build("nba", PUTBACK), _v3("nba", 2015), as_int)
    assert a.equals(b) and a["order_source"][0] == SOURCE_V3
    with pytest.raises(ValueError, match="espn_game_id"):
        place_espn_by_v3(
            _build("nba", PUTBACK), _v3("nba", 2015), xw.with_columns(pl.col("espn_game_id").cast(pl.Float64))
        )
    with pytest.raises(ValueError, match="game_id"):
        place_espn_by_v3(_build("nba", PUTBACK), _v3("nba", 2015).with_columns(pl.col("game_id").cast(pl.Int64)), xw)


def test_an_espn_game_the_crosswalk_names_twice_is_not_placed():
    # No published crosswalk names one ESPN game twice (NBA 2013-2026 and WNBA 2013-2025 checked), so this
    # pairs PUTBACK's ESPN id with a second real v3 game id, PLAYER's.
    xw = _crosswalk("nba", 2015)
    twice = pl.concat(
        [xw, xw.filter(pl.col("espn_game_id") == str(PUTBACK)).with_columns(pl.lit("0021400508").alias("nba_game_id"))]
    )
    out = place_espn_by_v3(_build("nba", PUTBACK), _v3("nba", 2015), twice)
    assert out.height == _build("nba", PUTBACK).height
    assert SOURCE_V3 not in out["order_source"].to_list()
    assert out["order_source"].to_list() == _build("nba", PUTBACK, order_repairs=True)["order_source"].to_list()


def test_a_placed_frame_returned_to_array_order_is_rescored(release):
    # a placed frame put back in array order (no v3 inputs, no repair allowed) gets its rebuilt score summed again
    release()
    base = _build("nba", PUTBACK)
    placed = _place("nba", PUTBACK, 2015)
    again = place_espn_by_v3(placed, None, None, games=[])
    assert again.equals(place_espn_by_v3(base, None, None, games=[]))
    assert again["home_score"].diff().drop_nulls().min() >= 0 and again["away_score"].diff().drop_nulls().min() >= 0
    repaired = repair_espn_pbp_order(placed.drop(*V3_COLUMNS), games=[])
    assert repaired.equals(repair_espn_pbp_order(base, games=[]))


def test_an_order_repairs_frame_keeps_its_order_columns_in_place(release):
    release()
    final = _final("nba", PUTBACK)
    shaped = release_frame(_build("nba", PUTBACK, order_repairs=True), final, "load_nba_pbp")
    out = _place("nba", PUTBACK, 2015, frame=shaped)
    at = shaped.columns.index("order_source") + 1
    assert out.columns == [*shaped.columns[:at], *V3_COLUMNS, *shaped.columns[at:]]
    assert out["order_source"][0] == SOURCE_V3


@pytest.mark.parametrize("lg", ["nba", "wnba"])
def test_a_game_with_ten_or_fewer_plays_is_the_typed_empty_frame(release, lg):
    fake = release()
    final = _final(lg, PUTBACK if lg == "nba" else WNBA_2025)
    final["plays"] = final["plays"][:10]
    helper = getattr(importlib.import_module(f"sportsdataverse.{lg}.{lg}_play_by_play"), f"helper_{lg}_play_by_play")
    out = helper(final, v3_placement=True)
    assert fake.read == []
    assert out.height == 0 and out.schema == pl.Schema(PLACEMENT_COLUMNS)
    shaped = release_frame(out, final, f"load_{lg}_pbp")
    at = shaped.columns.index("score_source") + 1
    assert shaped.columns[at : at + 5] == list(PLACEMENT_COLUMNS)
    # place_espn_by_v3's zero-row branch: the five typed columns after score_source
    empty = _build(lg, PUTBACK if lg == "nba" else WNBA_2025).head(0)
    placed = place_espn_by_v3(empty, None, None)
    assert placed.height == 0
    assert placed.columns == [*empty.columns, *PLACEMENT_COLUMNS] and empty.columns[-1] == "score_source"
    assert {c: placed.schema[c] for c in PLACEMENT_COLUMNS} == PLACEMENT_COLUMNS


def test_a_games_filter_error_names_place_espn_by_v3():
    with pytest.raises(ValueError, match=r"^place_espn_by_v3\(games=\.\.\.\) has ids"):
        place_espn_by_v3(_build("nba", PUTBACK), None, None, games=["not an id"])


def test_a_steal_or_block_half_takes_no_class_so_its_typed_action_aligns():
    # v3 files a steal / block as a blank-typed action sharing the turnover's / missed shot's actionNumber
    v3 = _v3("nba", 2015)
    ranked = placement._v3_ranked(v3)
    shared = ranked.filter(pl.len().over("__v3gid", "__an") > 1)
    assert shared.height > 0
    per = shared.group_by("__v3gid", "__an").agg(pl.col("__cls").drop_nulls().alias("cls"))
    assert per["cls"].list.len().unique().to_list() == [1]
    assert set(per["cls"].list.first().to_list()) == {"tov", "miss"}
