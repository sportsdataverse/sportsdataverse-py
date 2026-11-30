"""ESPN participant slots on the ``NFLPlayProcess`` frame (``nfl_participant_slots``), on real captures.

Two capture sets, provenance in ``fixtures/README.md``:

- the nflverse view's 2014-2024 captures (``test_nfl_espn_nflverse_view.py``): trimmed ESPN summaries, the
  ``espn_nfl_play_participants`` release rows (JSON-text ids), the nflverse players table and nflverse's pbp;
- ``fixtures/participant_slots/``: 2026_03_LAC_BUF (ESPN 401872953), with the live participants (list ids) that carry
  holders and snappers, two fumbles ESPN lists no fumbler for, nflverse's pbp rows and the players they need.

The native frame carries ESPN athlete ids; the check maps them to GSIS through the players table's ``espn_id``.
"""

from __future__ import annotations

import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.espn_nflverse_view import _players_map, espn_nfl_pbp_nflverse
from sportsdataverse.nfl.nfl_participant_slots import NATIVE_SLOTS, add_participant_slots
from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess

FIX = Path(__file__).parent / "fixtures"
VIEW = FIX / "espn_nflverse_view"
SLOTS = FIX / "participant_slots"
#: ESPN game id -> (nflverse game id, summary, participants, players, nflverse pbp).
GAMES = {
    401671740: ("2024_04_PHI_TB", FIX, VIEW / "play_participants.parquet", VIEW / "players.parquet", None),
    400554340: ("2014_11_MIN_CHI", FIX, VIEW / "play_participants.parquet", VIEW / "players.parquet", None),
    401128067: ("2019_13_OAK_KC", VIEW, VIEW / "play_participants.parquet", VIEW / "players.parquet", None),
    401671696: ("2024_01_NYJ_SF", VIEW, VIEW / "play_participants.parquet", VIEW / "players.parquet", None),
    401872953: (
        "2026_03_LAC_BUF",
        SLOTS,
        SLOTS / "participants_401872953.parquet",
        SLOTS / "players_401872953.parquet",
        SLOTS / "nflverse_2026_03_LAC_BUF.parquet",
    ),
}
LIVE = 401872953
#: The slots the view and nflverse also carry: holder and long_snapper are SDV extensions (nflverse has no column
#: for them), and tackle_for_loss_2 is null in nflverse and here (checked on its own).
SHARED = [s for s in NATIVE_SLOTS if s not in ("holder", "long_snapper", "tackle_for_loss_2")]
#: nflverse agreement floor per slot (null == null counts): the lowest game, rounded down. The view's floors.
FLOORS = {"tackle_with_assist_1": 0.95, "blocked": 0.95}


@functools.cache
def _read(path: Path) -> pl.DataFrame:
    return pl.read_parquet(path)


def _summary(espn_id: int) -> dict:
    path = GAMES[espn_id][1] / f"summary_{espn_id}_trimmed.json.gz"
    return json.load(gzip.open(path, "rt", encoding="utf-8"))


@functools.cache
def _plays(espn_id: int, participants: bool = True) -> pl.DataFrame:
    proc = NFLPlayProcess(gameId=espn_id, participants=_read(GAMES[espn_id][2]) if participants else None)
    proc.espn_nfl_pbp(summary=_summary(espn_id))
    proc.run_processing_pipeline()
    return proc.plays_frame


def _nflverse(espn_id: int) -> pl.DataFrame:
    game_id, *_, path = GAMES[espn_id]
    return _read(path or FIX / "nflverse" / "espn_nflverse_view.parquet").filter(pl.col("game_id") == game_id)


def _joined(espn_id: int) -> pl.DataFrame:
    """Native slots (as GSIS ids) beside the view's and nflverse's, one row per joined play."""
    plays, parts, players = _plays(espn_id), _read(GAMES[espn_id][2]), _read(GAMES[espn_id][3])
    e2g, _ = _players_map(players)
    view = espn_nfl_pbp_nflverse(plays, participants=parts, players=players)
    view = view.filter(pl.col("pat_of_id").is_null()) if "pat_of_id" in view.columns else view
    native = plays.select(
        pl.col("id").cast(pl.Int64).alias("espn_play_id"),
        *[
            pl.col(f"{s}_player_id").cast(pl.Utf8).replace_strict(e2g, default=None, return_dtype=pl.Utf8).alias(s)
            for s in NATIVE_SLOTS
        ],
    )
    assert native.schema["espn_play_id"] == view.schema["espn_play_id"] == pl.Int64
    nv = _nflverse(espn_id).select("game_id", "play_id", *[pl.col(f"{s}_player_id").alias(f"{s}__nv") for s in SHARED])
    view = view.select(
        "espn_play_id", "game_id", "play_id", *[pl.col(f"{s}_player_id").alias(f"{s}__view") for s in SHARED]
    )
    assert view.schema["play_id"] == nv.schema["play_id"] == pl.Int64
    return native.join(view, on="espn_play_id", how="inner").join(nv, on=["game_id", "play_id"], how="inner")


def _agree(a: pl.Expr, b: pl.Expr) -> pl.Expr:
    return ((a == b) | (a.is_null() & b.is_null())).fill_null(False).mean()


@pytest.mark.parametrize("espn_id", list(GAMES))
def test_native_slots_agree_with_nflverse_and_the_view(espn_id):
    """Each shared slot meets the view's nflverse floor and equals the view's own slot on every joined play."""
    j = _joined(espn_id)
    assert j.height > 100
    rates = j.select(*[_agree(pl.col(s), pl.col(f"{s}__nv")).alias(s) for s in SHARED]).row(0, named=True)
    low = {s: round(r, 4) for s, r in rates.items() if r < FLOORS.get(s, 0.97)}
    assert low == {}, f"{GAMES[espn_id][0]}: slots below their nflverse floor: {low}"
    same = j.select(*[_agree(pl.col(s), pl.col(f"{s}__view")).alias(s) for s in SHARED]).row(0, named=True)
    assert {s: r for s, r in same.items() if r < 1.0} == {}
    assert j["tackle_for_loss_2"].is_null().all()
    # and they are there: tacklers and penalized players are filled
    assert j["solo_tackle_1"].is_not_null().sum() > 30
    assert j["penalty"].is_not_null().sum() > 3


def test_holder_and_snapper_are_espns():
    """Every kick ESPN lists a holder and snapper for carries them, with names; no other play does."""
    plays = _plays(LIVE)
    parts = _read(GAMES[LIVE][2]).select(
        pl.col("play_id").cast(pl.Int64).alias("id"),
        pl.col("holder_player_ids").list.first().cast(pl.Int64).alias("h"),
        pl.col("snapper_player_ids").list.first().cast(pl.Int64).alias("ls"),
    )
    assert plays.schema["id"] == parts.schema["id"] == pl.Int64
    j = plays.join(parts, on="id", how="left")
    listed = j.filter(pl.col("h").is_not_null())
    assert listed.height >= 4
    assert (listed["holder_player_id"] == listed["h"]).all() and (
        listed["long_snapper_player_id"] == listed["ls"]
    ).all()
    assert listed["holder_player_name"].is_not_null().all() and listed["long_snapper_player_name"].is_not_null().all()
    assert j.filter(pl.col("h").is_null())["holder_player_id"].is_null().all()


@pytest.mark.parametrize("espn_id", list(GAMES))
def test_fumbler_is_espns_and_every_fumble_has_one(espn_id):
    """ESPN's fumbler wins over the text, and every fumble names a fumbler with an id."""
    plays = _plays(espn_id)
    parts = _read(GAMES[espn_id][2])
    first = parts["fumbler_player_ids"]
    first = first.list.first() if isinstance(first.dtype, pl.List) else first.str.extract(r"(\d+)", 1)
    parts = parts.select(pl.col("play_id").cast(pl.Int64).alias("id"), first.cast(pl.Int64).alias("f"))
    j = plays.join(parts, on="id", how="left")
    listed = j.filter(pl.col("f").is_not_null())
    assert (listed["fumble_player_id"] == listed["f"]).all()
    # a fumble the replay took away is no fumble (ESPN lists no fumbler, nflverse none): the ruling that stands counts
    standing = pl.col("text").str.split("REVERSED.").list.last().str.contains("FUMBLES", literal=True)
    fumbles = plays.filter(pl.col("fumble_vec") == True, standing)  # noqa: E712
    assert fumbles["fumble_player_id"].is_not_null().all(), fumbles.filter(pl.col("fumble_player_id").is_null())["text"]


def test_a_reversed_fumble_takes_no_fumbler_from_the_text():
    """2026_03_LAC_BUF: "J.Herbert sacked ... FUMBLES ... the play was REVERSED. J.Herbert pass incomplete": ESPN
    types it "Pass Incompletion" and lists no fumbler, nflverse has none, and the text fallback names none."""
    plays = _plays(LIVE)
    reversed_sack = plays.filter(
        pl.col("fumble_vec") == True,  # noqa: E712
        pl.col("text").str.contains("Herbert sacked", literal=True),
        pl.col("text").str.contains("REVERSED", literal=True),
    )
    assert reversed_sack.height == 1
    assert reversed_sack["fumble_player_id"].is_null().all()
    nv = _nflverse(LIVE).filter(pl.col("desc").str.contains(r"Herbert sacked .*FUMBLES"))
    assert nv.height == 1 and nv["fumbled_1_player_id"].is_null().all()


def test_without_participants_the_slots_are_null_with_their_dtypes():
    plays = _plays(401671740, participants=False)
    for s in NATIVE_SLOTS:
        assert plays.schema[f"{s}_player_id"] == pl.Int64
        assert plays.schema[f"{s}_player_name"] == pl.Utf8
        assert plays[f"{s}_player_id"].is_null().all()


def test_a_no_play_keeps_only_the_penalized_player():
    plays = _plays(LIVE)
    no_play = plays.filter(pl.col("penalty_no_play") == True, pl.col("penalty_player_id").is_not_null())  # noqa: E712
    assert no_play.height > 0
    others = [f"{s}_player_id" for s in NATIVE_SLOTS if s != "penalty"]
    assert no_play.select(pl.all_horizontal(pl.col(others).is_null())).to_series().all()


def test_a_return_fumbler_is_the_returner_not_the_forcer():
    """2008 text, no participants: "B.Witherspoon to JAX 28 ... (C.Griffin). FUMBLES (C.Griffin)" is Witherspoon's."""
    summary = json.load(gzip.open(FIX / "summary_281123030_trimmed.json.gz", "rt", encoding="utf-8"))
    proc = NFLPlayProcess(gameId=281123030, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    returns = proc.plays_frame.filter(pl.col("id").is_in([2811230300105, 2811230301343]))
    assert returns["fumble_player_name"].to_list() == ["B.Witherspoon", "B.Witherspoon"]
    assert returns["fumble_player_id"].is_not_null().all()


def test_the_release_json_text_and_list_ids_give_the_same_slots():
    """The live list form, written out as the release's JSON text, fills the same ids and names."""
    plays, parts = _plays(LIVE), _read(GAMES[LIVE][2])
    lists = [c for c in parts.columns if c.endswith(("_player_ids", "_player_names"))]
    # '["4039007","4568624"]' and '[]', as the release writes them
    text = parts.with_columns(
        pl.when(pl.col(c).list.len() > 0)
        .then(pl.format('["{}"]', pl.col(c).list.join('","')))
        .when(pl.col(c).is_not_null())
        .then(pl.lit("[]"))
        .alias(c)
        for c in lists
    )
    cols = [f"{s}_player_{k}" for s in NATIVE_SLOTS for k in ("id", "name")] + ["fumble_player_id"]
    a = add_participant_slots(plays.drop(cols), parts).select(cols)
    b = add_participant_slots(plays.drop(cols), text).select(cols)
    assert a.equals(b) and a["solo_tackle_1_player_name"].is_not_null().sum() > 30


def test_unreadable_participants_leave_the_slots_null_with_a_warning(caplog):
    """Float athlete ids (``"123.0"`` would never match) are refused: the slots stay null, the processor carries on."""
    parts = _read(GAMES[LIVE][2]).with_columns(pl.col("tackler_player_ids").cast(pl.List(pl.Float64)))
    proc = NFLPlayProcess(gameId=LIVE, participants=parts)
    proc.espn_nfl_pbp(summary=_summary(LIVE))
    with caplog.at_level("WARNING", logger="sdv.nfl_pbp"):
        proc.run_processing_pipeline()
    assert "participant slots left null" in caplog.text
    assert proc.plays_frame["solo_tackle_1_player_id"].is_null().all()
