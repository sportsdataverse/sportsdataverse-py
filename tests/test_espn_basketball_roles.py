"""The labeled actor roles and ``shot_distance`` on ``espn_{nba,wnba,mbb,wbb}_pbp``, offline.

Every committed ESPN summary in ``tests/fixtures/espn/basketball_pbp/`` (real games, 2004-2026, provenance
in its README) runs through the release frame. A role is read from the play type and the slot; the play
text is the check: where both name a player, the text never names a different box-score player than the
role (a name the box does not carry, such as a married or middle name, is a spelling variant, not a
contradiction).
"""

from __future__ import annotations

import copy
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._espn_basketball_pbp import box_names, box_teams
from sportsdataverse._espn_basketball_roles import ROLE_COLUMNS, ROLES, TEXT_NAMES, add_roles, name_key, text_name
from sportsdataverse.mbb import mbb_pbp
from sportsdataverse.nba import nba_pbp
from sportsdataverse.wbb import wbb_pbp
from sportsdataverse.wnba import wnba_pbp

BB = Path(__file__).parent / "fixtures" / "espn" / "basketball_pbp"
MODULES = {"nba": nba_pbp, "mbb": mbb_pbp, "wbb": wbb_pbp, "wnba": wnba_pbp}
FIXTURES = sorted(p.name for p in BB.glob("*.json.gz"))


class _Resp:
    def __init__(self, payload: dict) -> None:
        self._payload = payload

    def json(self) -> dict:
        return copy.deepcopy(self._payload)


def _game(monkeypatch: pytest.MonkeyPatch, name: str) -> tuple[pl.DataFrame, dict]:
    lg = name.split("_")[0]
    with gzip.open(BB / name, "rt", encoding="utf-8") as f:
        raw = json.load(f)
    monkeypatch.setattr(MODULES[lg], "download", lambda url, **kwargs: _Resp(raw))
    return getattr(MODULES[lg], f"espn_{lg}_pbp")(game_id=int(raw["header"]["id"])), raw


@pytest.mark.parametrize("name", FIXTURES)
def test_role_columns_and_dtypes(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    df, _ = _game(monkeypatch, name)
    for r in ROLES:
        assert df.schema[f"{r}_player_id"] == df.schema["athlete_id_1"] == pl.Int32
        assert df.schema[f"{r}_player_name"] == pl.String
    assert df.schema["shot_distance"] == pl.Float64
    # every role id is one of the play's slots (no fixture needs the text fallback)
    slots = [c for c in ("athlete_id_1", "athlete_id_2", "athlete_id_3") if c in df.columns]
    for r in ROLES:
        rid = pl.col(f"{r}_player_id")
        off_slot = rid.is_not_null() & ~pl.any_horizontal([(rid == pl.col(s)).fill_null(False) for s in slots])
        assert df.filter(off_slot).height == 0, r


@pytest.mark.parametrize("name", FIXTURES)
def test_roles_never_contradict_the_text(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    df, raw = _game(monkeypatch, name)
    keys: dict[str, int] = {}
    for aid, nm in box_names(raw).items():
        keys.setdefault(name_key(nm), aid)
    for r in TEXT_NAMES:
        rows = df.filter(pl.col(f"{r}_player_name").is_not_null() & text_name(r).is_not_null()).select(
            pl.col(f"{r}_player_id"), pl.col(f"{r}_player_name"), text_name(r).alias("_text")
        )
        clash = [
            (r, sn, tn)
            for aid, sn, tn in rows.iter_rows()
            if name_key(sn) != name_key(tn) and keys.get(name_key(tn), aid) != aid
        ]
        assert clash == []


@pytest.mark.parametrize("name", FIXTURES)
def test_roles_sit_on_their_plays(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    df, _ = _game(monkeypatch, name)
    shooting, scoring = pl.col("shooting_play") == True, pl.col("scoring_play") == True
    assert df.filter(pl.col("shooter_player_id").is_not_null() & ~shooting).height == 0
    assert df.filter(pl.col("assist_player_id").is_not_null() & ~(shooting & scoring)).height == 0
    for r in ("sub_in", "sub_out"):
        assert (
            df.filter(pl.col(f"{r}_player_id").is_not_null() & ~pl.col("type_text").str.contains("Substitution")).height
            == 0
        )
    # a substitution never puts one player both in and out
    assert df.filter(pl.col("sub_in_player_id") == pl.col("sub_out_player_id")).height == 0
    assert df.filter(pl.col("steal_player_id") == pl.col("turnover_player_id")).height == 0


@pytest.mark.parametrize("name", FIXTURES)
def test_shot_distance_reads_the_text_first(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    df, _ = _game(monkeypatch, name)
    feet = pl.col("text").str.extract(r"(\d+)-foot", 1).cast(pl.Float64)
    fga = (pl.col("shooting_play") == True) & ~pl.col("type_text").str.contains(r"(?i)free ?throw")
    text_rows = df.filter(fga & feet.is_not_null())
    assert text_rows["shot_distance"].eq_missing(text_rows.select(feet).to_series()).all()
    assert df.filter(~fga & pl.col("shot_distance").is_not_null()).height == 0
    # the coordinate fallback is within a foot of the text where both exist, bar ESPN's odd misplaced shot
    # (2017 WNBA 400927398: one "18-foot" jumper plotted 16 feet out)
    x, y = pl.col("coordinate_x_raw"), pl.col("coordinate_y_raw")
    both = df.filter(fga & feet.is_not_null() & (x > -1000) & (y > -1000)).select(
        feet.alias("t"), ((x - 25.0) ** 2 + y**2).sqrt().floor().alias("xy")
    )
    off = (pl.col("t") - pl.col("xy")).abs()
    assert both.filter(off > 1).height <= 0.05 * both.height
    assert both.filter(off > 3).height == 0


def test_nba_counts_match_the_text(monkeypatch: pytest.MonkeyPatch) -> None:
    # 2025 play-in ATL @ ORL: every assist / block / steal the text names is labeled, and nothing else
    df, _ = _game(monkeypatch, "nba_401766458.json.gz")
    txt = pl.col("text")
    assert df["assist_player_id"].is_not_null().sum() == df.filter(txt.str.contains(r"assists\)")).height == 51
    assert df["block_player_id"].is_not_null().sum() == df.filter(txt.str.contains(" blocks ")).height == 14
    assert df["steal_player_id"].is_not_null().sum() == df.filter(txt.str.contains(r"steals\)")).height == 11
    jb = df.filter(pl.col("jump_ball_recoverer_player_id").is_not_null()).row(0, named=True)
    assert jb["text"].startswith(jb["jump_ball_winner_player_name"]) or jb["text"].startswith(
        jb["jump_ball_loser_player_name"]
    )
    assert f"({jb['jump_ball_recoverer_player_name']} gains possession)" in jb["text"]


def test_college_steal_block_and_sub_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    # 2026 national championship CONN @ MICH: the steal, the block and each sub are their own rows
    df, _ = _game(monkeypatch, "mbb_401856600.json.gz")
    steal = df.filter(pl.col("type_text") == "Steal")
    assert steal.height > 0 and steal["steal_player_id"].eq_missing(steal["athlete_id_1"]).all()
    block = df.filter(pl.col("type_text") == "Block Shot")
    assert block.height > 0 and block["block_player_id"].eq_missing(block["athlete_id_1"]).all()
    subs = df.filter(pl.col("type_text") == "Substitution")
    ins = subs.filter(pl.col("text").str.contains("subbing in"))
    outs = subs.filter(pl.col("text").str.contains("subbing out"))
    assert ins.height + outs.height == subs.height
    assert ins["sub_in_player_id"].eq_missing(ins["athlete_id_1"]).all() and ins["sub_out_player_id"].is_null().all()
    assert outs["sub_out_player_id"].eq_missing(outs["athlete_id_1"]).all() and outs["sub_in_player_id"].is_null().all()


def test_stealer_in_slot_one(monkeypatch: pytest.MonkeyPatch) -> None:
    # 2005 WNBA: "A Lost Ball. Stolen by B." ships B in slot 1
    df, _ = _game(monkeypatch, "wnba_250603003.json.gz")
    row = df.filter(pl.col("text") == "Elaine Powell Lost Ball. Stolen by Becky Hammon.").row(0, named=True)
    assert row["athlete_name_1"] == row["steal_player_name"] == "Becky Hammon"
    assert row["athlete_name_2"] == row["turnover_player_name"] == "Elaine Powell"
    # older WBB steals typed "Lost Ball Turnover" ("X Steal.", one slot): a steal, no turnover
    df, _ = _game(monkeypatch, "wbb_273130043.json.gz")
    st = df.filter(pl.col("type_text").str.contains("Turnover") & pl.col("text").str.ends_with(" Steal."))
    assert st.height > 0
    assert st["steal_player_id"].eq_missing(st["athlete_id_1"]).all() and st["turnover_player_id"].is_null().all()


def test_assister_alone_in_slot_one(monkeypatch: pytest.MonkeyPatch) -> None:
    df, _ = _game(monkeypatch, "mbb_401829435.json.gz")
    row = df.filter(pl.col("text").str.starts_with("team  makes")).row(0, named=True)
    assert row["athlete_id_2"] is None
    assert row["shooter_player_id"] is None
    assert row["assist_player_id"] == row["athlete_id_1"] and row["assist_player_name"] == "Derek Curtis"
    assert row["shot_distance"] == 23.0


def test_an_existing_shot_distance_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    # the live CDN path carries its own two-decimal shotDistance; add_roles keeps it and fills only nulls
    df, raw = _game(monkeypatch, "nba_401766458.json.gz")
    fga = df.filter(pl.col("shot_distance").is_not_null()).head(2)
    base = fga.drop(list(ROLE_COLUMNS)).with_columns(pl.Series("shot_distance", [12.34, None]))
    out = add_roles(base, box_names(raw))
    assert out["shot_distance"].to_list() == [12.34, fga["shot_distance"][1]]


@pytest.mark.parametrize("name", FIXTURES)
def test_jump_ball_winner_is_on_the_recoverers_team(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    # older games (2005 / 2006 / 2017 here) do not list the winner first, so the team decides
    df, raw = _game(monkeypatch, name)
    teams = box_teams(raw)
    jb = df.filter(pl.col("jump_ball_recoverer_player_id").is_not_null() & pl.col("athlete_id_2").is_not_null())
    for w, lo, r in jb.select(
        "jump_ball_winner_player_id", "jump_ball_loser_player_id", "jump_ball_recoverer_player_id"
    ).iter_rows():
        if teams.get(r) is None:
            continue
        assert w is not None and teams.get(w) == teams[r] and lo is not None and teams.get(lo) != teams[r]


def test_blocking_fouls_are_fouls_not_blocks(monkeypatch: pytest.MonkeyPatch) -> None:
    df, _ = _game(monkeypatch, "nba_400829116.json.gz")
    rows = df.filter(pl.col("type_text") == "Shooting Block")
    assert rows.height > 0
    assert rows["foul_player_id"].eq_missing(rows["athlete_id_1"]).all()
    assert rows["block_player_id"].is_null().all()


def test_wbb_2009_to_2013_personal_block_is_the_blocked_shot_row(monkeypatch: pytest.MonkeyPatch) -> None:
    # WBB 2010-13 types the block row "PersonalBlock" (text "X Block." or none), right after the missed shot
    df, _ = _game(monkeypatch, "wbb_293170052.json.gz")
    rows = df.filter(pl.col("type_text") == "PersonalBlock")
    assert rows.height > 0
    assert rows["block_player_id"].eq_missing(rows["athlete_id_1"]).all()
    assert rows["foul_player_id"].is_null().all()
    prev = df.with_columns(pl.col("shooting_play").shift(1).alias("_prev_shot")).filter(
        pl.col("type_text") == "PersonalBlock"
    )
    assert prev["_prev_shot"].all()
