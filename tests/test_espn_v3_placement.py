"""ESPN NBA / WNBA in-tick placement by the stats.nba.com v3 event order (``v3_placement=True``).

Real stored finals and real release rows (``tests/fixtures/espn/basketball_pbp/``, provenance in that
directory's README):

* ``final/nba_final_400579399`` (NBA 2014-15): a tip-in keyed before its own offensive rebound, which v3 orders
  first through its ``putback_reb_before_make`` repair (not in the release's ``order_index``);
* ``final/nba_final_400578800`` (NBA 2014-15): two misses a second apart whose v3 numbers cross, kept apart by the
  player pass;
* ``final/nba_final_400578477`` (NBA 2014-15): under the 95% alignment gate, so R1 / R2;
* ``final/nba_final_400579512`` (NBA 2014-15): is missing scoring plays and follows ESPN's scores, so the builder
  keeps array order;
* ``final/nba_final_400578575`` (NBA 2014-15): free throws 1 and 2 of 2 at one tick (OT 4:01) whose action numbers
  sit so that, under one free throw class, ESPN's 1 of 2 takes v3's 2 of 2 and the pair is placed backwards;
* ``final/nba_final_400579380`` (NBA 2014-15): a placed game whose 4th 1:38 tick (a tip shot, then its own
  offensive rebound) has no aligned row, so R2 orders it;
* ``final/nba_final_400578898`` (NBA 2014-15): a putback at the 1st-quarter buzzer, where the end of the period
  sorts after the putback only through its own (``period``) class;
* ``final/wnba_final_401736152`` (WNBA 2025): a placed WNBA game;
* ``final/wnba_final_401736318`` (WNBA 2025): three players ejected after technical fouls (2nd 6:35), where
  each ejection sorts after its technical only through its own (``ejection``) class;
* ``final/wnba_final_400421428`` (WNBA 2012): would pass the gate, but the season rule keeps it on R1 / R2;
* ``final/nba_final_400579359``, ``final/nba_final_400579382`` (NBA 2014-15), ``final/nba_final_401810422``
  (NBA 2025-26) and ``final/wnba_final_401736182`` (WNBA 2025): runs of substitutions the two sides number with a
  constant shift, paired by the player going out;
* ``final/nba_final_400899895``, ``final/nba_final_400899619`` (NBA 2016-17): a player going out whose single
  rebound the two feeds credit to different players, which must not map him to the other player's person;
* ``final/nba_final_401307787`` (NBA 2020-21): a Coach's Challenge (4th 0:09.4) that v3 types before two free
  throws, placed before them only when the v3 posted score is read;
* ``final/nba_final_{401160736,401160773,401161038,401161325,401161610,401197813,401242802}`` (NBA 2019-20): coach's
  challenge requests, four that v3 files where they belong and three it files too late;
* ``final/nba_final_401585658`` (NBA 2023-24): a request v3 files where it belongs, with a ``"(replaycenter)"`` row
  before the foul it is about;
* ``final/nba_final_400828881`` (NBA 2015-16, v3 0021500994): an offensive rebound (2nd 10:37) that v3 lists
  before its own miss, placed after the miss only when the v3 ``team_id`` is read (``reb_after_its_miss``);
* ``v3/nba_play_by_play_{2015,2016,2017,2020,2021,2024,2026}.parquet`` / ``v3/wnba_play_by_play_{2012,2025}.parquet``: the
  ``nba_stats_pbp`` / ``wnba_stats_pbp`` release rows of those games, as published (``order_index`` included, which predates the
  named v3 repairs, so placement must recompute the order);
* ``v3/<lg>_schedule_crosswalk_<season>.parquet``: their crosswalk rows as published (``espn_game_id`` String or Int32).

The builders read both through the release loaders. ``release`` serves these files in place of the download
(``_read_release_parquet``), so nothing here touches the network: an asset with no file is absent (the loader
warns and skips it), and a name in ``failed`` raises ``AssetFetchError`` as a failed download does.
"""

from __future__ import annotations

import copy
import gzip
import importlib
import json
import re
import unicodedata
from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.nba.nba_loaders as nba_loaders
import sportsdataverse.wnba.wnba_loaders as wnba_loaders
from sportsdataverse._espn_basketball_pbp import FREE_THROW, release_frame
from sportsdataverse.basketball import espn_order_repairs
from sportsdataverse.basketball import espn_v3_placement as placement
from sportsdataverse.basketball.espn_order_repairs import (
    _POSITIONAL,
    REPAIR_PUTBACK,
    SOURCE_SCORES_KEPT,
    SOURCE_V3,
    repair_espn_pbp_order,
)
from sportsdataverse.basketball.espn_v3_placement import PLACEMENT_COLUMNS, V3_COLUMNS, place_espn_by_v3
from sportsdataverse.basketball.sources.parity import _FT_OR_TECH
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
# (400578800), a game below the 95% gate (400578477), a game that follows ESPN's scores (400579512).
PUTBACK, PLAYER, BELOW_GATE, SCORES_KEPT = 400579399, 400578800, 400578477, 400579512
NBA_2015 = (PUTBACK, PLAYER, BELOW_GATE, SCORES_KEPT)
WNBA_2025, WNBA_2012 = 401736152, 400421428
# NBA 2014-15: free throws 1 / 2 of 2 a single class would swap (OT 4:01); a placed game with a tick no row aligns in
FT_PAIR, UNALIGNED_TICK = 400578575, 400579380
# NBA 2014-15: a putback at the 1st-quarter buzzer; WNBA 2025: ejections after technical fouls (2nd 6:35)
PERIOD_END, EJECTIONS = 400578898, 401736318
# NBA 2020-21 (v3 0022000984): a Coach's Challenge typed before the free throws at its tick (4th 0:09.4)
CHALLENGE = 401307787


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


# Runs of substitutions the two sides number with a constant shift, so the zero-offset pairs trade players:
# (league, game, season, period, clock, {game_play_number: the v3 action of the same substitution}).
SUB_SHIFTS = [
    # NBA 2014-15, OT 0:0.0: ESPN 538-539, v3 539-540 (+1); the +0 edge gave Kelly v3 539 (Brown's) and the
    # end of the overtime sorted between the two subs
    ("nba", 400579359, 2015, 5, "0:0.0", {455: 539, 456: 540}),
    # NBA 2014-15, 1st 4:24: four subs ESPN 70-73, v3 73-76 (+3); two took the wrong player, two went unpaired
    ("nba", 400579382, 2015, 1, "4:24", {66: 73, 67: 74, 68: 75, 69: 76}),
    # NBA 2025-26, 2nd 5:38: four subs ESPN 218-221, v3 217-220 (-1); three took the next sub's player
    ("nba", 401810422, 2026, 2, "5:38", {156: 217, 157: 218, 158: 219, 159: 220}),
    # WNBA 2025, 4th 0:46.0: two subs ESPN 590-591, v3 588-589 (-2), paired crosswise and placed backwards
    ("wnba", 401736182, 2025, 4, "0:46.0", {401: 588, 402: 589}),
]
# Where the per-game player map, built from a single rebound the two feeds credit to different players, would map
# the player going out to another player's person: (league, game, season, game_play_number, v3 action, ESPN's
# player going out, his athlete id, his v3 person, the athlete whose person he would take, that person).
MAP_FAULTS = [
    # NBA 2016-17, 2nd 4:58: "TJ Warren enters the game for Leandro Barbosa" = v3 251 "SUB: Warren FOR Barbosa";
    # ESPN credits Barbosa with the rebound v3 credits to Alex Len (2nd 8:56)
    ("nba", 400899895, 2017, 204, 251, "Leandro Barbosa", 2166, 2571, 2596107, 203458),
    # NBA 2016-17, 3rd 6:37: "Courtney Lee enters the game for Sasha Vujacic" = v3 339 "SUB: Lee FOR Vujacic";
    # ESPN credits Vujacic with the rebound v3 credits to Joakim Noah (3rd 8:00)
    ("nba", 400899619, 2017, 259, 339, "Sasha Vujacic", 2421, 2756, 3224, 201149),
]
# Every aligned row of these games, so a pair the substitution filter dropped would show (401810422: 466 with its
# 4th-quarter "Challenge" request, a timeout since ACC-0318).
SUB_ALIGNED = {400579359: 457, 400579382: 504, 401810422: 466, 401736182: 399, 400899895: 496, 400899619: 422}
# The substitutions of these games left unpaired (game_play_number), so a lost sub cannot hide behind a gain elsewhere.
# Each set is the unpaired subs without the substitution filter, less those the filter pairs (400579382: 66, 67;
# 401810422: 159): the filter leaves no sub unpaired that was paired without it.
SUB_UNPAIRED: dict[int, set[int]] = {
    400579359: set(),
    400579382: set(),
    401810422: {55, 93, 94, 95, 96, 226, 227, 359, 360, 361},
    401736182: {101, 102, 206, 207, 208, 308, 309},
    400899895: set(),
    400899619: set(),
}
_NAME_SUFFIXES = {"jr.", "jr", "sr.", "sr", "ii", "iii", "iv"}


def _family(name: str) -> str:
    """The family name, folded: last word other than a suffix, accents stripped (v3 ``Porziņģis`` = ``Porzingis``)."""
    plain = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()
    return [w for w in plain.split() if w not in _NAME_SUFFIXES][-1]


def _unpaired_subs(out: pl.DataFrame) -> set[int]:
    """``game_play_number`` of the game's substitutions with no v3 action."""
    subs = out.filter(pl.col("type_text").str.contains("(?i)substitution") & pl.col("v3_action_number").is_null())
    return set(subs["game_play_number"].to_list())


def _incoming_mismatches(out: pl.DataFrame, v3: pl.DataFrame) -> list[int]:
    """``game_play_number`` of each paired substitution whose v3 incoming player (``SUB: <in> FOR <out>``, which no
    filter reads) is not the one ESPN names (``<in> enters the game for <out>``), by side (home / away) and family
    name.

    That identifies a player only when no teammate carries the same family name, so the check first asserts that
    each (side, family name) it compares belongs to one ESPN athlete of the game (every athlete its substitutions
    name) and to at most one v3 person (every person on its v3 actions). Without the side, NBA 400579359 fails it:
    Lorenzo Brown (Minnesota) and Jabari Brown (the Lakers) both sub in."""
    v3_subs = v3.filter(pl.col("action_type") == "Substitution").select(
        pl.col("game_id").alias("v3_game_id"),
        pl.col("action_number").cast(pl.Int64).alias("v3_action_number"),
        "description",
        pl.col("location").alias("v3_side"),
    )
    all_subs = out.filter(pl.col("type_text").str.contains("(?i)substitution")).with_columns(
        pl.when(pl.col("team_id") == pl.col("home_team_id")).then(pl.lit("h")).otherwise(pl.lit("v")).alias("side")
    )
    subs = all_subs.filter(pl.col("v3_action_number").is_not_null()).join(
        v3_subs, on=["v3_game_id", "v3_action_number"], how="left"
    )
    assert subs.height > 0 and subs["description"].null_count() == 0 and subs["v3_game_id"].n_unique() == 1
    espn_ids: dict[tuple[str, str], set[int]] = {}
    for side, in_id, out_id, text in all_subs.select("side", "athlete_id_1", "athlete_id_2", "text").iter_rows():
        espn_in, espn_out = text.split(" enters the game for ")
        espn_ids.setdefault((side, _family(espn_in)), set()).add(in_id)
        espn_ids.setdefault((side, _family(espn_out)), set()).add(out_id)
    persons: dict[tuple[str, str], set[int]] = {}
    for side, pid, name in (
        v3.filter(
            (pl.col("game_id") == subs["v3_game_id"][0])
            & pl.col("person_id").cast(pl.Int64).is_between(1, 999_999_999)
            & (pl.col("player_name").str.strip_chars() != "")
        )
        .select("location", pl.col("person_id").cast(pl.Int64), "player_name")
        .unique()
        .iter_rows()
    ):
        persons.setdefault((side, _family(name)), set()).add(pid)
    bad = []
    for gpn, side, v3_side, text, desc in subs.select(
        "game_play_number", "side", "v3_side", "text", "description"
    ).iter_rows():
        key = (v3_side, _family(desc.removeprefix("SUB: ").split(" FOR ")[0]))
        assert len(espn_ids.get(key, ())) == 1 and len(persons.get(key, ())) <= 1, (
            f"{key} names more than one player of the game"
        )
        if key != (side, _family(text.split(" enters the game for ")[0])):
            bad.append(gpn)
    return bad


@pytest.mark.parametrize(
    ("lg", "game_id", "season", "period", "clock", "pairs"), SUB_SHIFTS, ids=[str(s[1]) for s in SUB_SHIFTS]
)
def test_substitutions_pair_by_the_player_going_out(release, lg, game_id, season, period, clock, pairs):
    release()
    out = _build(lg, game_id, v3_placement=True)
    assert out["order_source"].unique().to_list() == [SOURCE_V3]
    tick = out.filter((pl.col("period_number") == period) & (pl.col("clock_display_value") == clock))
    subs = tick.filter(pl.col("game_play_number").is_in(list(pairs)))
    assert subs["type_text"].unique().to_list() == ["Substitution"]
    # each sub takes the v3 action of the same substitution, and they sort in v3's order (here ESPN's too)
    assert dict(subs.select("game_play_number", "v3_action_number").iter_rows()) == pairs
    assert subs["game_play_number"].to_list() == sorted(pairs)
    if game_id == 400579359:
        # the end of the overtime (gpn 457) sorts after both subs, as v3 541 follows 539-540
        assert tick["game_play_number"].to_list()[-5:] == [455, 456, 457, 458, 459]
    # every paired substitution of the game names one incoming player on both sides, and no pair is lost
    assert _incoming_mismatches(out, _v3(lg, season)) == []
    assert out["v3_action_number"].is_not_null().sum() == SUB_ALIGNED[game_id]
    assert _unpaired_subs(out) == SUB_UNPAIRED[game_id]


@pytest.mark.parametrize(
    ("lg", "game_id", "season", "gpn", "action", "name", "athlete", "own", "other", "person"),
    MAP_FAULTS,
    ids=[str(m[1]) for m in MAP_FAULTS],
)
def test_the_player_map_gives_a_person_to_one_athlete(
    monkeypatch, release, lg, game_id, season, gpn, action, name, athlete, own, other, person
):
    release()
    maps: list[pl.DataFrame] = []
    real = placement._player_map

    def spy(matched: pl.DataFrame) -> pl.DataFrame:
        maps.append(real(matched))
        return maps[-1]

    monkeypatch.setattr(placement, "_player_map", spy)
    out = _build(lg, game_id, v3_placement=True)
    assert out["order_source"].unique().to_list() == [SOURCE_V3]
    (player_map,) = maps
    # the player going out has one player-class row, a rebound v3 credits to `other`'s person: he stays unmapped,
    # and `other` keeps his person, matched to him on every one of his rows
    assert player_map.filter(pl.col("__ath") == athlete).height == 0
    assert player_map.filter(pl.col("__ath") == other)["__map"].to_list() == [person]
    assert player_map["__map"].n_unique() == player_map.height
    # so the substitution filter keeps his correct pair: v3's person going out is him, not `other`'s person
    row = out.filter(pl.col("game_play_number") == gpn)
    assert row["text"].item().endswith(f"enters the game for {name}") and row["athlete_id_2"].item() == athlete
    assert row["v3_action_number"].to_list() == [action]
    v3 = _v3(lg, season)
    going_out = v3.filter((pl.col("game_id") == row["v3_game_id"].item()) & (pl.col("action_number") == action))
    assert going_out.height == 1
    assert going_out["description"].item().endswith(f"FOR {name.split()[-1]}")
    assert going_out["person_id"].cast(pl.Int64).to_list() == [own] != [person]
    assert _incoming_mismatches(out, v3) == []
    assert out["v3_action_number"].is_not_null().sum() == SUB_ALIGNED[game_id]
    assert _unpaired_subs(out) == SUB_UNPAIRED[game_id]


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


def test_patched_score_game_stays_in_array_order(release):
    # its feed is missing scoring plays, so its score follows ESPN's per-play one, row by row
    release()
    out = _build("nba", SCORES_KEPT, v3_placement=True)
    assert out["score_source"][0] == "patched"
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


def _free_throws_in_order(df: pl.DataFrame) -> list[tuple[int, str, int, list[int]]]:
    """(period, clock, shooter, n of each of the shooter's n-of-m free throws at the tick, in frame order)."""
    trip = pl.col("type_text").str.extract(r"(\d+) of \d+", 1).cast(pl.Int64)
    return (
        df.with_columns(trip.alias("n"))
        .filter(pl.col("n").is_not_null() & (pl.col("type_text").str.contains("(?i)technical") == False))
        .group_by("period_number", "clock_display_value", "athlete_id_1", maintain_order=True)
        .agg(pl.col("n"))
        .rows()
    )


def test_free_throw_one_of_two_is_placed_before_two_of_two(release):
    out = _place("nba", FT_PAIR, 2015)
    assert out["order_source"][0] == SOURCE_V3
    trips = _free_throws_in_order(out)
    # the tick a single free throw class placed backwards is here, and in order
    assert [t[3] for t in trips if t[:2] == (5, "4:01")] == [[1, 2]]
    assert all(t[3] == sorted(t[3]) for t in trips)
    assert _free_throws_in_order(_build("nba", FT_PAIR, v3_placement=True)) == trips


@pytest.mark.parametrize(
    ("text", "cls"),
    [
        # ESPN type_text (with the dash; WNBA 2016 without) and v3 sub_type, as they appear in the releases
        ("Free Throw - 1 of 2", "ft:1:2"),
        ("Free Throw 1 of 2", "ft:1:2"),
        ("Free Throw - 3 of 3", "ft:3:3"),
        ("Free Throw - Clear Path 2 of 2", "ft:2:2"),
        ("Free Throw Clear Path 2 of 2", "ft:2:2"),
        ("Free Throw - Flagrant 1 of 2", "ft:flagrant:1:2"),
        ("Free Throw Flagrant 1 of 2", "ft:flagrant:1:2"),
        ("Free Throw - Technical", "ft:technical"),
        ("Free Throw Technical 1 of 2", "ft:technical"),
    ],
)
def test_a_free_throw_class_carries_its_place_in_the_trip(text, cls):
    assert pl.select(placement._ft_class(pl.lit(text))).item() == cls


def test_every_fixture_free_throw_parses_to_a_trip_class():
    ranked = placement._v3_ranked(_v3("nba", 2015))
    ft = ranked.filter(pl.col("__cls").str.starts_with("ft"))
    assert ft.height > 0 and "ft" not in ft["__cls"].to_list()


def test_a_placed_tick_with_no_aligned_row_gets_r1_r2(release):
    out = _place("nba", UNALIGNED_TICK, 2015)
    assert out["order_source"][0] == SOURCE_V3
    tick = out.filter((pl.col("period_number") == 4) & (pl.col("clock_display_value") == "1:38"))
    assert tick["v3_action_number"].null_count() == tick.height
    # R2: the rebound goes before its own tip shot, and is named as moved
    assert tick.select("game_play_number", "type_text", "order_repair").rows() == [
        (401, "Offensive Rebound", REPAIR_PUTBACK),
        (400, "Tip Shot", None),
    ]
    # a repair is named only in a tick no row aligns in: the v3 order decides every other tick
    aligned_tick = pl.col("v3_action_number").is_not_null().any().over("period_number", "clock_display_value")
    assert out.filter(pl.col("order_repair").is_not_null() & aligned_tick).height == 0
    assert _build("nba", UNALIGNED_TICK, v3_placement=True).equals(out)


def _tick(df: pl.DataFrame, period: int, clock: str) -> pl.DataFrame:
    return df.filter((pl.col("period_number") == period) & (pl.col("clock_display_value") == clock))


def test_a_period_end_aligns_to_the_v3_period_end(release):
    """Without a ``period`` class the End Period row aligns to nothing and follows the rebound, ahead of the dunk."""
    out = _place("nba", PERIOD_END, 2015)
    tick = _tick(out, 1, "0:0.0")
    assert out["order_source"][0] == SOURCE_V3
    assert tick["type_text"].to_list() == ["Offensive Rebound", "Putback Dunk Shot", "End Period"]
    assert tick["v3_action_number"].to_list() == [136, 135, 139]


def test_an_ejection_is_placed_after_the_technical_foul_that_caused_it(release):
    """Without an ``ejection`` class both ejections follow the loose ball foul, ahead of Hartley's technical."""
    out = _place("wnba", EJECTIONS, 2025)
    assert out["order_source"][0] == SOURCE_V3
    at = {i % 1000: n for n, i in enumerate(_tick(out, 2, "6:35")["id"].to_list())}
    # 233 Hartley technical, 183 Hartley ejected, 184 Mabrey enters for Hartley; 235 Atkins technical, 190 ejected;
    # 182 Allen ejected, 186 Nurse enters for Allen
    assert at[233] < at[183] < at[184]
    assert at[235] < at[190]
    assert at[182] < at[186]


@pytest.mark.parametrize("game_id", [*NBA_2015, FT_PAIR, UNALIGNED_TICK])
@pytest.mark.parametrize("order", ["shuffled", "reversed"])
def test_placement_does_not_depend_on_the_input_row_order(game_id, order):
    base = _build("nba", game_id)
    frame = base.sample(fraction=1.0, shuffle=True, seed=7) if order == "shuffled" else base.reverse()
    assert _place("nba", game_id, 2015, frame=frame).equals(_place("nba", game_id, 2015))


def test_two_espn_games_mapped_to_one_v3_game_are_each_placed():
    # every ESPN game matches the v3 game on its own: PUTBACK's rows under a second ESPN id, the crosswalk naming
    # PUTBACK's v3 game for both
    base = _build("nba", PUTBACK)
    twin = 999999999
    xw = _crosswalk("nba", 2015)
    xw = pl.concat(
        [xw, xw.filter(pl.col("espn_game_id") == str(PUTBACK)).with_columns(pl.lit(str(twin)).alias("espn_game_id"))]
    )
    frame = pl.concat([base, base.with_columns(pl.lit(twin).cast(base.schema["game_id"]).alias("game_id"))])
    out = place_espn_by_v3(frame, _v3("nba", 2015), xw)
    alone = _place("nba", PUTBACK, 2015)
    assert out.filter(pl.col("game_id") == PUTBACK).equals(alone)
    second = out.filter(pl.col("game_id") == twin).with_columns(
        pl.lit(PUTBACK).cast(base.schema["game_id"]).alias("game_id")
    )
    assert second.equals(alone) and alone["order_source"][0] == SOURCE_V3


def test_an_unpadded_v3_game_id_is_refused():
    xw = _crosswalk("nba", 2015).with_columns(pl.col("nba_game_id").str.strip_chars_start("0"))
    assert xw["nba_game_id"].str.len_chars().max() == 8
    with pytest.raises(ValueError, match="ten-character"):
        place_espn_by_v3(_build("nba", PUTBACK), _v3("nba", 2015), xw)


def test_a_missing_release_is_read_again_and_a_found_one_once(release):
    fake = release(missing=("nba_play_by_play_2015.parquet",))
    for _ in range(2):
        with pytest.warns(UserWarning) as record:
            _build("nba", PUTBACK, v3_placement=True)
        assert V3PlacementWarning in [w.category for w in record]
    # the missing release is asked for again; the crosswalk, found, is read once
    assert fake.read == ["nba_schedule_crosswalk_2015.parquet", *["nba_play_by_play_2015.parquet"] * 2]
    again = release()
    _build("nba", PUTBACK, v3_placement=True)
    _build("nba", PLAYER, v3_placement=True)
    assert again.read == ["nba_play_by_play_2015.parquet"]


@pytest.mark.parametrize("lg", ["nba", "wnba"])
def test_espn_pbp_threads_v3_placement(monkeypatch, release, lg):
    # espn_<lg>_pbp -> _<lg>_pbp_from_summary -> helper_<lg>_play_by_play: the real 2024 summary, whose season
    # has no release fixture, so the crosswalk read finds nothing and the game warns and falls back
    summary = json.loads((FIX.parent / f"summary_{lg}.json").read_text(encoding="utf-8"))
    mod = importlib.import_module(f"sportsdataverse.{lg}.{lg}_pbp")
    monkeypatch.setattr(mod, "_download_json", lambda *a, **k: copy.deepcopy(summary))
    fake = release()
    fn = getattr(mod, f"espn_{lg}_pbp")
    game_id = int(summary["header"]["id"])
    off = fn(game_id=game_id)
    assert fake.read == [] and not set(PLACEMENT_COLUMNS) & set(off.columns)
    with pytest.warns(UserWarning) as record:
        on = fn(game_id=game_id, v3_placement=True)
    ours = [w for w in record if w.category is V3PlacementWarning]
    assert [str(w.message).split(";")[0] for w in ours] == [
        f"v3 placement: {lg} 2024 ESPN game {game_id} has 0 {lg} schedule crosswalk match(es), not 1"
    ]
    assert ours[0].filename == __file__
    assert fake.read == [f"{lg}_schedule_crosswalk_2024.parquet"]
    assert set(PLACEMENT_COLUMNS) <= set(on.columns) and on.height == off.height
    assert SOURCE_V3 not in on["order_source"].to_list()


def test_v3_ranked_reads_the_posted_score_for_the_score_confirmed_repairs():
    # 0021700520 4th 0:14: the replay typed 642 sorts before the free throws typed 643-644 only when the score is read
    import gzip
    import json
    import pathlib

    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    path = pathlib.Path("tests/fixtures/nba_engine/0021700520/playbyplayv3.json.gz")
    v3 = enhanced_pbp_from_payload(json.loads(gzip.decompress(path.read_bytes())))

    def order(frame: pl.DataFrame) -> list[int]:
        ranked = placement._v3_ranked(frame).filter(pl.col("__an").is_between(642, 644))
        return ranked.sort("__rank")["__an"].to_list()

    assert order(v3) == [642, 643, 644]
    assert order(v3.drop("score_home", "score_away")) == [643, 644, 642]


@pytest.mark.parametrize(("lg", "game_id", "season"), [("nba", PUTBACK, 2015), ("wnba", WNBA_2025, 2025)])
def test_v3_inputs_carry_the_posted_score_from_the_release(release, lg, game_id, season):
    # the builders' own v3 read must keep score_home / score_away, or the score-confirmed repairs never run
    release()
    v3, _ = placement._v3_inputs(lg, season, game_id)
    assert v3 is not None
    assert {"score_home", "score_away"} <= set(v3.columns)
    assert all(v3[c].drop_nulls().len() > 0 for c in ("score_home", "score_away"))


def test_the_builders_pass_the_posted_score_to_the_event_order(monkeypatch, release):
    # helper_nba_play_by_play(v3_placement=True) -> _v3_inputs -> _v3_ranked -> _event_order: the score must arrive
    from sportsdataverse.nba import nba_enhanced_pbp

    seen: list[pl.DataFrame] = []
    real = nba_enhanced_pbp._event_order

    def spy(df, *args, **kwargs):
        seen.append(df)
        return real(df, *args, **kwargs)

    monkeypatch.setattr(nba_enhanced_pbp, "_event_order", spy)
    release()
    _build("nba", PUTBACK, v3_placement=True)
    assert seen
    for df in seen:
        assert {"score_home", "score_away"} <= set(df.columns)
        rows = df.select("score_home", "score_away").cast(pl.Utf8).iter_rows(named=True)
        assert any(nba_enhanced_pbp._posted_score(r) is not None for r in rows)


def test_a_placed_challenge_moves_only_when_the_release_score_is_read(monkeypatch, release):
    # 0022000984 4th 0:09.4: v3 types the Coach's Challenge 690 (posting 98-100) before the free throws 692 and 700,
    # so the score-confirmed replay repair puts ESPN's challenge row before them; without the score it sorts last
    release()
    challenge = "Coach's Challenge (Stands)"
    v3 = _v3("nba", 2021)
    assert v3.filter(pl.col("action_number") == 690)["action_type"].to_list() == ["Instant Replay"]

    def tick() -> list[tuple[str, int]]:
        out = _build("nba", CHALLENGE, v3_placement=True)
        assert out["order_source"].unique().to_list() == [SOURCE_V3]
        at = out.filter((pl.col("period_number") == 4) & (pl.col("clock_display_value") == "0:9.4"))
        return at.select("type_text", "v3_action_number").rows()

    def order(rows: list[tuple[str, int]]) -> list[str]:
        return [t for t, _ in rows if t == challenge or t.startswith("Free Throw")]

    placed = tick()
    assert (challenge, 690) in placed
    assert order(placed) == [challenge, "Free Throw - 1 of 2", "Free Throw - 2 of 2"]

    monkeypatch.setattr(placement, "_V3_OPTIONAL", ())
    placement._v3_season.cache_clear()
    assert order(tick()) == ["Free Throw - 1 of 2", "Free Throw - 2 of 2", challenge]


def test_the_v3_rank_reads_team_id_for_reb_after_its_miss():
    """0029800075 4th 7:40 (``tests/fixtures/nba_engine``): with ``team_id`` read, Gill's rebound (typed 434) ranks
    after his miss (typed 433), as ``enhanced_pbp_from_payload`` orders it; without it the v3 rank keeps the
    rebound first."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = json.loads(
        gzip.decompress(
            (Path(__file__).parent / "fixtures" / "nba_engine" / "0029800075" / "playbyplayv3.json.gz").read_bytes()
        )
    )
    v3 = enhanced_pbp_from_payload(payload)

    def ranks(frame: pl.DataFrame) -> list[int]:
        return placement._v3_ranked(frame).filter(pl.col("__an").is_in([433, 434])).sort("__rank")["__an"].to_list()

    assert ranks(v3) == [433, 434]
    assert ranks(v3.drop("team_id")) == [434, 433]


@pytest.mark.parametrize("col", ["team_id", "person_id"])
@pytest.mark.parametrize(("dtype", "unknown"), [(pl.Utf8, "0"), (pl.Float64, float("nan"))])
def test_the_v3_rank_casts_ids_so_an_unknown_id_never_reads_as_a_player(col, dtype, unknown):
    """A v3 frame whose ``team_id`` or ``person_id`` arrives as String or Float (the release ships Int64): with
    Gill's rebound given an unknown id ("0", or a NaN, both truthy uncast) it must not move, so ``_v3_ranked``
    casts the ids to Int64 before ``_event_order`` reads them; known ids cast back and the rebound still moves."""
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    payload = json.loads(
        gzip.decompress(
            (Path(__file__).parent / "fixtures" / "nba_engine" / "0029800075" / "playbyplayv3.json.gz").read_bytes()
        )
    )
    v3 = enhanced_pbp_from_payload(payload).with_columns(pl.col(col).cast(dtype))

    def ranks(frame: pl.DataFrame) -> list[int]:
        return placement._v3_ranked(frame).filter(pl.col("__an").is_in([433, 434])).sort("__rank")["__an"].to_list()

    assert ranks(v3) == [433, 434]  # the known ids, cast back: the rebound follows its miss
    row = pl.when(pl.col("action_number") == 434).then(pl.lit(unknown, dtype)).otherwise(pl.col(col))
    assert ranks(v3.with_columns(row.alias(col))) == [434, 433]


# NBA 2015-16 (v3 0021500994): 2nd 10:37, v3 lists Favors' offensive rebound (typed after his missed jumper) first
REB_AFTER_MISS = 400828881


def test_a_placed_rebound_follows_its_miss_only_when_the_release_team_id_is_read(monkeypatch, release):
    """400828881 2nd 10:37 end to end, through the release loaders: v3 0021500994 lists Favors' offensive rebound
    before his missed jumper, so without ``team_id`` the placed rebound follows Frye's dunk at 11:00; read from the
    release, ``team_id`` lets ``reb_after_its_miss`` put it after the miss. Those 2 rows are all that changes."""
    release()

    def placed() -> pl.DataFrame:
        out = _build("nba", REB_AFTER_MISS, v3_placement=True)
        assert out["order_source"].unique().to_list() == [SOURCE_V3]
        return out

    def tick(out: pl.DataFrame) -> list[str]:
        at = out.filter((pl.col("period_number") == 2) & (pl.col("clock_display_value") == "10:37"))
        return at["type_text"].to_list()

    with_team = placed()
    assert tick(with_team) == ["Jump Shot", "Offensive Rebound", "Defensive Rebound"]

    monkeypatch.setattr(placement, "_V3_OPTIONAL", ("score_home", "score_away"))
    placement._v3_season.cache_clear()
    without = placed()
    assert tick(without) == ["Offensive Rebound", "Jump Shot", "Defensive Rebound"]
    a, b = with_team["game_play_number"].to_list(), without["game_play_number"].to_list()
    assert sorted(a) == sorted(b) and sum(x != y for x, y in zip(a, b, strict=True)) == 2


def test_a_challenge_request_is_the_timeout_v3_files_and_its_ruling_a_replay():
    """ACC-0318: ESPN's "Challenge" row is the timeout a coach spends on it (v3 ``Timeout: Coach Challenge``);
    the ruling ("Coach's Challenge (Overturned)", "Ref-Initiated Review (Stands)") is v3's ``Instant Replay``.
    Classed as a replay, the request had no v3 action of its class and fell out of the alignment."""
    types = ["Challenge", "Coach's Challenge (Overturned)", "Ref-Initiated Review (Stands)", "Full Timeout"]
    df = pl.DataFrame({"type_text": types})
    assert df.select(placement._espn_class(df))[:, 0].to_list() == ["timeout", "replay", "replay", "timeout"]


# NBA 2019-20 coach's challenge requests: (game, request, row before, row after, (away, home) at the request), the
# neighbors by play id. v3 has the first four where they belong, and ESPN's array misplaces them. It files the last
# three after their ruling (401160736) or after the free throws the overturned call gave (the other two).
CHALLENGE_REQUESTS = [
    (401161325, 671, 660, 663, (111, 104)),  # before the free throws at 4th 0:34.7; ESPN lists it after them
    (401160773, 601, 585, 589, (103, 108)),  # the same, 4th 1:16
    (401161610, 449, 452, 450, (82, 78)),  # after the basket and the foul it contests; ESPN lists it before
    (401197813, 809, 788, 781, (152, 152)),  # before its ruling; ESPN lists it 17 rows later, at 154-153
    (401160736, 363, 358, 364, (62, 57)),  # v3 lists the ruling, the basket, the foul, then the request
    (401161038, 500, 571, 516, (89, 80)),  # v3 lists both free throws, then the request
    (401242802, 476, 473, 492, (89, 87)),  # the same
    (401585658, 442, 440, 443, (60, 73)),  # v3 has it right; its "(replaycenter)" row, before the foul, is no ruling
]


@pytest.mark.parametrize(("game_id", "request_", "before", "after", "score"), CHALLENGE_REQUESTS)
def test_a_challenge_request_comes_before_its_ruling_and_the_free_throws(
    release, game_id, request_, before, after, score
):
    release()
    out = _build("nba", game_id, v3_placement=True)
    assert out["order_source"].unique().to_list() == [SOURCE_V3]
    plays = [int(str(i).removeprefix(str(game_id))) for i in out["id"].to_list()]
    at = plays.index(request_)
    assert out["type_text"][at] == "Challenge"
    assert out["v3_action_number"][at] == request_
    assert (plays[at - 1], plays[at + 1]) == (before, after)
    assert out.select("away_score", "home_score").row(at) == score


@pytest.mark.parametrize(
    ("types", "ranks", "expected"),
    [
        (["Challenge", "Coach's Challenge (Overturned)", "Free Throw - 1 of 2"], [13, 14, 12], [12, 14, 12]),
        # none of these is a row the request has to come before
        (["Challenge", "Coach's Challenge (Overturned)", "Free Throw - Technical"], [13, 14, 12], [13, 14, 12]),
        (
            ["Challenge", "Coach's Challenge (Overturned)", "Coach's Challenge (replaycenter)"],
            [13, 14, 12],
            [13, 14, 12],
        ),
        (["Challenge", "Coach's Challenge (replaycenter)"], [13, 12], [13, 12]),
        # its own ruling is the next one, aligned or not; a later ruling belongs to another request
        (
            ["Challenge", "Coach's Challenge (Stands)", "Challenge", "Coach's Challenge (Overturned)"],
            [3, 4, 2, 1],
            [3, 4, 1, 1],
        ),
        (["Challenge", "Coach's Challenge (Stands)", "Coach's Challenge (Overturned)"], [3, None, 1], [3, None, 1]),
        (["Challenge", "Coach's Challenge (Stands)"], [None, 1], [None, 1]),
    ],
)
def test_a_challenge_request_moves_only_for_its_ruling_and_the_free_throws(types, ranks, expected) -> None:
    df = pl.DataFrame({"type_text": types, "__v3_rank": ranks, "__pos": range(len(types))})
    df = df.with_columns(pl.lit(1).alias(placement._GAME), pl.lit(1).alias("__tick"))
    assert placement._requests_first(df)["__v3_rank"].to_list() == expected


def test_a_clear_path_free_throw_is_a_free_throw_in_every_reader() -> None:
    """WNBA 2013-2018 type it ``Free_Throw_Clear_Path_1_of_2``: underscores, not spaces."""
    label = "Free_Throw_Clear_Path_1_of_2"
    df = pl.DataFrame(
        {
            "type_text": [label, "Free Throw - 1 of 2"],
            "text": ["A B makes free throw clear path 1 of 2", "A B makes free throw 1 of 2"],
            "scoring_play": [True, True],
            "shooting_play": [True, True],
            "score_value": [0, 0],
        }
    )
    assert df.select(placement._espn_class(df).alias("c"))["c"].to_list() == ["ft:1:2", "ft:1:2"]
    assert df.select(espn_order_repairs.scoring_points().alias("p"))["p"].to_list() == [1, 1]
    assert re.search(FREE_THROW, label) and re.search(_FT_OR_TECH, label)
