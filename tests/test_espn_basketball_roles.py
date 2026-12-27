"""The labeled actor roles and ``shot_distance`` on ``espn_{nba,wnba,mbb,wbb}_pbp``, offline.

Every committed ESPN summary in ``tests/fixtures/espn/basketball_pbp/`` and its ``eras/`` folder (real games,
2002-2026, provenance in its README) runs through the release frame. A role is read from the play type and the slot; the play
text is the check: where both name a player, the text never names a different box-score player than the
role (a name the box does not carry, such as a married or middle name, is a spelling variant, not a
contradiction).
"""

from __future__ import annotations

import copy
import functools
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._basketball_pbp_flags import espn_descriptor_flags
from sportsdataverse._espn_basketball_pbp import box_names, box_teams
from sportsdataverse._espn_basketball_roles import (
    ROLE_COLUMNS,
    ROLES,
    TEXT_NAMES,
    add_roles,
    name_key,
    shot_distance,
    text_kind,
    text_name,
    with_flags,
)
from sportsdataverse.mbb import mbb_pbp
from sportsdataverse.nba import nba_pbp
from sportsdataverse.wbb import wbb_pbp
from sportsdataverse.wnba import wnba_pbp

BB = Path(__file__).parent / "fixtures" / "espn" / "basketball_pbp"
MODULES = {"nba": nba_pbp, "mbb": mbb_pbp, "wbb": wbb_pbp, "wnba": wnba_pbp}
ERAS = sorted(f"eras/{p.name}" for p in (BB / "eras").glob("*.json.gz"))
FIXTURES = sorted(p.name for p in BB.glob("*.json.gz")) + ERAS

# Plays where ESPN's slot and its text name two different box-score players. The slot stands: five published
# seasons (NBA 2014, 2021, 2024, WNBA 2022, MBB 2021) have 46 such plays, and neither side is always right.
KNOWN_CLASHES = {"eras/nba_401267363.json.gz": [("assist", "James Ennis III", "Aaron Gordon")]}


class _Resp:
    def __init__(self, payload: dict) -> None:
        self._payload = payload

    def json(self) -> dict:
        return copy.deepcopy(self._payload)


@functools.lru_cache(maxsize=None)
def _parsed(name: str) -> tuple[pl.DataFrame, dict]:
    lg = Path(name).name.split("_")[0]
    with gzip.open(BB / name, "rt", encoding="utf-8") as f:
        raw = json.load(f)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(MODULES[lg], "download", lambda url, **kwargs: _Resp(raw))
        return getattr(MODULES[lg], f"espn_{lg}_pbp")(game_id=int(raw["header"]["id"])), raw


def _game(monkeypatch: pytest.MonkeyPatch, name: str) -> tuple[pl.DataFrame, dict]:
    """One fixture game, parsed once: the frame is immutable and no test edits the payload."""
    return _parsed(name)


@pytest.mark.parametrize("name", FIXTURES)
def test_role_columns_and_dtypes(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    df, _ = _game(monkeypatch, name)
    for r in ROLES:
        assert df.schema[f"{r}_player_id"] == df.schema["athlete_id_1"] == pl.Int32
        assert df.schema[f"{r}_player_name"] == pl.String
    assert df.schema["shot_distance"] == pl.Float64
    # every role id is one of the play's slots, or the box-score player the text names
    slots = [c for c in ("athlete_id_1", "athlete_id_2", "athlete_id_3") if c in df.columns]
    for r in ROLES:
        rid = pl.col(f"{r}_player_id")
        off_slot = rid.is_not_null() & ~pl.any_horizontal([(rid == pl.col(s)).fill_null(False) for s in slots])
        named = pl.col("text").str.contains(pl.col(f"{r}_player_name"), literal=True).fill_null(False)
        assert df.filter(off_slot & ~named).height == 0, r


@pytest.mark.parametrize("name", FIXTURES)
def test_roles_never_contradict_the_text(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    df, raw = _game(monkeypatch, name)
    keys: dict[str, int] = {}
    for aid, nm in box_names(raw).items():
        keys.setdefault(name_key(nm), aid)
    clash = []
    for r in TEXT_NAMES:
        rows = df.filter(pl.col(f"{r}_player_name").is_not_null() & text_name(r).is_not_null()).select(
            pl.col(f"{r}_player_id"), pl.col(f"{r}_player_name"), text_name(r).alias("_text")
        )
        clash += [
            (r, sn, tn)
            for aid, sn, tn in rows.iter_rows()
            if name_key(sn) != name_key(tn) and keys.get(name_key(tn), aid) != aid
        ]
    assert clash == KNOWN_CLASHES.get(name, [])


@pytest.mark.parametrize("name", FIXTURES)
def test_roles_sit_on_their_plays(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    df, _ = _game(monkeypatch, name)
    # read from the text, not from the flags the roles share (ESPN's shooting_play is false on a mistyped shot)
    shot = pl.col("text").str.contains(r"(?i)\b(?:makes?|made|miss(?:es|ed)?|blocks|blocked by)\b")
    makes = pl.col("text").str.contains(r"(?i)\b(?:makes?|made)\b")
    assert df.filter(pl.col("shooter_player_name").is_not_null() & ~shot)["text"].to_list() == []
    assert df.filter(pl.col("assist_player_name").is_not_null() & ~makes)["text"].to_list() == []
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
    fga = pl.col("is_field_goal") == True  # the text decides it: NBA 2013 types some dunks "Offensive Rebound"
    text_rows = df.filter(fga & feet.is_not_null())
    assert text_rows["shot_distance"].eq_missing(text_rows.select(feet).to_series()).all()
    assert df.filter(~fga & pl.col("shot_distance").is_not_null()).height == 0
    # the coordinate fallback is within a foot of the text where both exist, bar ESPN's odd misplaced shot
    # (2017 WNBA 400927398: one "18-foot" jumper plotted 16 feet out)
    x, y = pl.col("coordinate_x_raw"), pl.col("coordinate_y_raw")
    # nor on the NBA 2013 dunks and layups typed "Offensive Rebound", which ESPN plots behind the backboard
    typed = ~pl.col("type_text").str.contains("Rebound")
    both = df.filter(fga & typed & feet.is_not_null() & (x > -1000) & (y > -1000)).select(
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


@pytest.mark.parametrize("name", ["mbb_320140036.json.gz", "wbb_293170052.json.gz", "wbb_310630130.json.gz"])
def test_a_foul_typed_as_a_turnover_starts_no_possession(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    """Through 2013 a college foul ("Foul on X") is typed "Foul Turnover": it is not the fouler's possession."""
    df, _ = _game(monkeypatch, name)
    df = df.sort("game_play_number").with_columns(pl.col("possession_number").shift(1).alias("before"))
    fouls = df.filter((pl.col("type_text") == "Foul Turnover") & pl.col("text").str.starts_with("Foul on"))
    inside = fouls.filter(pl.col("possession_number").is_not_null() & pl.col("before").is_not_null())
    assert inside.height >= 20
    assert (inside["possession_number"] == inside["before"]).all()
    # a turnover still names the offense
    real = df.filter(pl.col("type_text").str.contains("Turnover") & pl.col("text").str.ends_with(" Turnover."))
    assert real.height >= 5 and (real["offense_team_id"] == real["team_id"]).all()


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
    if "athlete_id_2" not in df.columns:  # college through 2007 ships one player a play
        assert df["jump_ball_recoverer_player_id"].is_null().all()
        return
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


# One real play per text form the parser misread or did not read before 2026-12, with its season. The text
# decides where ``type_text`` disagrees with it. (fixture, type_text, start of the text, {column: value})
READ_FROM_TEXT = [
    # WNBA, 2012-09-12 to 10-02: 41 games type their fouls and turnovers as shots
    ("wnba_320913006", "JumpShot", "Sonja Petrovic personal foul", {"is_foul": True, "foul_player_name": "Sonja Petrovic"}),
    ("wnba_320913006", "JumpShot", "Courtney Vandersloot  bad pass", {"is_turnover": True, "is_steal": True, "turnover_player_name": "Courtney Vandersloot", "steal_player_name": "DeLisha Milton-Jones"}),
    ("wnba_320913006", "TipShot", "Alana Beard  travelling", {"turnover_player_name": "Alana Beard", "turnover_type_std": "traveling"}),
    # NBA 2013: shots typed as rebounds, and free throws with another trip's numbers
    ("nba_400277783", "Offensive Rebound", "DeMarcus Cousins makes slam dunk", {"is_rebound": False, "is_made_shot": True, "shot_value": 2, "shooter_player_name": "DeMarcus Cousins", "rebound_player_name": None}),
    # free-throw numbers are the type's: where the two disagree, the text's do not make a whole trip
    ("nba_400277783", "Free Throw - Flagrant 1 of 2", "DeMarcus Cousins makes free throw 1 of 1", {"ft_number": 1, "ft_attempts": 2}),
    # MBB 2018: 244 games type every play "Not Available"
    ("mbb_400991199", "Not Available", "Foul on Thomas Huerter Jr", {"is_foul": True, "foul_player_name": "Thomas Huerter Jr."}),
    ("mbb_400991199", "Not Available", "Austin Tilghman Turnover", {"is_turnover": True, "turnover_player_name": "Austin Tilghman"}),
    ("mbb_400991199", "Not Available", "Siena  Timeout", {"is_timeout": True, "is_foul": False}),
    # college 2008-2013: free throws, rebounds, fouls and turnovers under another play's type
    ("mbb_320140036", "End Game", "Craig Williams made Free Throw", {"is_free_throw": True, "is_field_goal": False}),
    ("wbb_320320251", "JumpShot", "Brittany Chambers Defensive Rebound", {"is_rebound": True, "is_field_goal": False, "rebound_player_name": "Brittany Chambers"}),
    ("wbb_320320251", "Foul Turnover", "Branshea Brown Offensive Rebound", {"is_offensive_rebound": True, "is_turnover": False, "is_foul": False}),
    # WBB 2025: "MadeFreeThrow" rows ship shooting_play false
    ("wbb_401720128", "MadeFreeThrow", "Ally Criddle made Free Throw", {"shooter_player_name": "Ally Criddle", "is_free_throw": True}),
    # WBB through 2013: the box score lists part of the team, so the name comes from the text
    ("wbb_310630130", "JumpShot", "Adrienne Godbold made Two Point Jumper", {"shooter_player_name": "Adrienne Godbold", "shot_value": 2}),
    ("wbb_310630130", "Defensive Rebound", "Kate Thompson Defensive Rebound", {"rebound_player_name": "Kate Thompson", "rebound_player_id": 12156}),
    ("wbb_310630130", "Offensive Rebound", "Michigan Offensive Rebound", {"rebound_player_name": None}),
    # NBA 2006: ESPN leaves out the first player, so the second one sits in slot 1
    ("nba_260110030", "Substitution", "Bernard Robinson Jr enters the game for Primoz Brezec", {"sub_in_player_id": None, "sub_in_player_name": "Bernard Robinson Jr", "sub_out_player_name": "Primoz Brezec"}),
    ("nba_260110030", "Personal Foul", "Bernard Robinson Jr personal foul (David Wesley", {"foul_player_id": None, "foul_player_name": "Bernard Robinson Jr"}),
    # a player the text names only in a foul and a rebound: "Foul on X" names no team through 2013
    ("wbb_290232368", "Foul Turnover", "Foul on Taryn Johnson", {"foul_player_name": "Taryn Johnson"}),
    ("wbb_290232368", "Defensive Rebound", "Taryn Johnson Defensive Rebound", {"rebound_player_name": "Taryn Johnson"}),
    # NBA and WNBA 2018-20: the player coming in is left out, so the one slot is the player going out
    ("nba_400974443", "Substitution", "enters the game for LeBron James", {"sub_in_player_id": None, "sub_in_player_name": None, "sub_out_player_name": "LeBron James"}),
    ("wnba_401104923", "Substitution", "enters the game for Nneka Ogwumike", {"sub_in_player_id": None, "sub_out_player_id": 1068, "sub_out_player_name": "Nneka Ogwumike"}),
    # a mistyped row's slots belong to the event it is typed as (here a substitution of Neal for Parker)
    ("nba_400278496", "Substitution", "Manu Ginobili misses jump shot", {"shooter_player_name": "Manu Ginobili", "block_player_name": None, "is_blocked": False}),
    # the box score's "Michael Sweetney" and "Jake Tsakalidis": a shared first name is no swap
    ("nba_260424014", "Personal Foul", "Michael Doleac personal foul (Mike Sweetney", {"foul_player_name": "Michael Doleac"}),
    ("nba_220416024", "Substitution", "Iakovos Tsakalidis enters the game for Jake Voskuhl", {"sub_in_player_name": "Jake Tsakalidis", "sub_out_player_name": "Jake Voskuhl"}),
    ("mbb_401174992", "JumpShot", "Matthew Mims made Three Point Jumper. Assisted by Matt Dentlinger", {"shooter_player_name": "Matt Mims", "assist_player_name": "Matt Dentlinger"}),
    # a team under a name its own columns lack ("Cal State Northridge") is no player
    ("mbb_401373733", "PersonalFoul", "Foul on CSU Northridge", {"is_foul": True, "foul_player_name": None}),
    # NBA 2013-17 and WNBA 2012-17: the name after "turnover" stole the ball
    ("nba_400578573", "Lost Ball Turnover", "Kyle Lowry possession lost ball turnoverLeBron James", {"is_steal": True, "is_live_ball_turnover": True, "steal_player_name": "LeBron James"}),
    ("wbb_283212509", "Offensive Rebound", "Foul on Nicole James", {"is_foul": True, "is_offensive_foul": False, "foul_player_name": "Nicole James"}),
    # violations, and the value of a missed three
    ("wnba_230830006", "Kicked Ball Violation", "Kicked Ball", {"violation_type": "kicked_ball"}),
    ("wnba_230830006", "Lane Violation", "Nikki Teasley Lane Violation", {"violation_type": "lane"}),
    ("nba_271118019", "Defensive Goaltending", "Kevin Garnett illegal defense", {"violation_type": "illegal_defense"}),
    ("nba_271118019", "Jump Shot", "Keith Bogans misses three point jumper", {"is_missed_shot": True, "shot_value": 3}),
    ("nba_271118019", "Jump Shot", "Ray Allen misses 16-foot jumper", {"is_missed_shot": True, "shot_value": None}),
]  # fmt: skip


@pytest.mark.parametrize("name", sorted({c[0] for c in READ_FROM_TEXT}))
def test_the_text_decides_the_play(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    df, _ = _game(monkeypatch, f"{name}.json.gz")
    for _, type_text, text, want in (c for c in READ_FROM_TEXT if c[0] == name):
        row = df.filter(pl.col("type_text") == type_text, pl.col("text").str.starts_with(text)).row(0, named=True)
        assert {c: row[c] for c in want} == want, (type_text, text)


def test_a_bracket_after_a_space_still_names_the_player() -> None:
    """NBA 2013 and WNBA 2012 write "(Y assists )"."""
    df = pl.DataFrame({"text": ["A Bee makes layup (Jordan Hamilton assists )", "A Bee  bad pass (Swin Cash steals )"]})
    assert df.select(text_name("assist"))["text"][0] == "Jordan Hamilton"
    assert df.select(text_name("steal"))["text"][1] == "Swin Cash"


def test_a_player_whose_name_starts_with_the_team_is_kept() -> None:
    """Charlotte Smith-Taylor of Charlotte (WNBA 2004, game 240904001), had the box score left her out."""
    df = pl.DataFrame(
        {
            "game_id": [240904001] * 2,
            "season": [2004] * 2,
            "type_text": ["JumpShot", "Turnover"],
            "text": ["Charlotte Smith-Taylor missed 15 ft Jumper.", "Charlotte Sting Turnover."],
            "shooting_play": [True, False],
            "scoring_play": [False, False],
            "home_team_location": ["Charlotte"] * 2,
            "home_team_mascot": ["Sting"] * 2,
            "home_team_abbrev": ["CHA"] * 2,
        }
    )
    out = add_roles(df, {})
    assert out["shooter_player_name"].to_list() == ["Charlotte Smith-Taylor", None]
    assert out["turnover_player_name"].to_list() == [None, None]


@pytest.mark.parametrize(
    ("type_text", "text", "slot", "box", "want"),
    [
        # WBB through 2013 types a steal as a turnover; its slot is the stealer, whatever first name the text uses
        ("Lost Ball Turnover", "Nnemkadi Ogwumike Steal.", "Nneka Ogwumike", {1: "Nneka Ogwumike"}, ("steal", 1)),
        # a row typed as another event keeps a slot that shares the text's first or last name ...
        ("Substitution", "Moe Harkless misses jumper", "Maurice Harkless", {1: "Maurice Harkless"}, ("shooter", 1)),
        ("Substitution", "Hamchetou Maiga misses jumper", "Hamchetou Maiga-Ba", {1: "Hamchetou Maiga-Ba"}, ("shooter", 1)),
        # ... unless the box score has the text's own player, and never another name's
        ("Substitution", "Michael Beasley misses jumper", "Michael Doleac", {1: "Michael Doleac", 2: "Michael Beasley"}, ("shooter", 2)),
        ("Substitution", "Ed Davis misses jumper", "Kyle Lowry", {1: "Kyle Lowry"}, ("shooter", None)),
        # the text turns the name around (WBB 2013)
        ("Lost Ball Turnover", "Ockenden Leanne Steal.", "Leanne Ockenden", {1: "Leanne Ockenden"}, ("steal", 1)),
        # ESPN's own slip (WBB 2013, 12 plays): the slot holds another player altogether
        ("Lost Ball Turnover", "Stephanie Geehan Steal.", "Brittany  Obi-Tabot", {1: "Brittany  Obi-Tabot"}, ("steal", None)),
    ],
)  # fmt: skip
def test_the_slot_on_a_row_typed_as_another_event(
    type_text: str, text: str, slot: str, box: dict[int, str], want: tuple[str, int | None]
) -> None:
    df = pl.DataFrame(
        {
            "game_id": [1],
            "season": [2012],
            "type_text": [type_text],
            "text": [text],
            "shooting_play": [False],
            "scoring_play": [False],
            "athlete_id_1": [1],
            "athlete_name_1": [slot],
        }
    )
    role, player = want
    assert add_roles(df, box)[f"{role}_player_id"].to_list() == [player]


def test_two_teammates_the_text_calls_by_other_first_names_are_not_swapped() -> None:
    """WBB 2025 (401717474, 401717469): the box score has "Katie Dike" and "Kate Novik"."""
    box = {5242663: "Katie Dike", 5178415: "Kate Novik", 7: "Lee Ann Dike", 8: "Katie Dike"}
    box |= {11: "Derrick Jones Jr.", 12: "Timothy Hardaway Jr.", 21: "Kateryna Dike"}
    plays = [
        ("Kateryna Dike made Layup. Assisted by Katie Novik.", 5242663, 5178415, (5242663, 5178415)),
        ("Katie Novik made Three Point Jumper. Assisted by Kateryna Dike.", 5178415, 5242663, (5178415, 5242663)),
        # two of one surname: the surname settles nothing, and slot 1 is the text's second player
        ("Katie Dike made Layup. Assisted by Lee Ann Dike.", 7, 8, (8, 7)),
        # "Jr." is no surname
        ("Tim Hardaway Jr. made Layup. Assisted by Derrick Jones.", 11, 12, (12, 11)),
        # a slot that is the other text name whole is swapped, whatever the surnames say
        ("Kateryna Smith made Layup. Assisted by Katie Dike.", 8, 21, (21, 8)),
    ]
    df = pl.DataFrame(
        {
            "game_id": [1] * 5,
            "season": [2025] * 5,
            "type_text": ["LayUpShot"] * 5,
            "text": [p[0] for p in plays],
            "shooting_play": [True] * 5,
            "scoring_play": [True] * 5,
            "athlete_id_1": [p[1] for p in plays],
            "athlete_id_2": [p[2] for p in plays],
            "athlete_name_1": [box[p[1]] for p in plays],
            "athlete_name_2": [box[p[2]] for p in plays],
        }
    )
    out = add_roles(df, box)
    assert out.select("shooter_player_id", "assist_player_id").rows() == [p[3] for p in plays]


def test_a_made_shot_in_free_throw_words_is_the_shot_the_score_says() -> None:
    """MBB 2025 401700284: "Jadis Jones made Free Throw.", typed JumpShot, takes the score from 5-4 to 7-4."""
    rows = [
        ("MadeFreeThrow", "Marko Maletic made Free Throw.", 5, 4),
        ("JumpShot", "Jadis Jones made Free Throw.", 7, 4),
        ("JumpShot", "Jadis Jones made Free Throw.", 8, 4),  # a free throw typed as a shot: the score rises by 1
        ("JumpShot", "Jadis Jones made Free Throw.", 8, 4),  # ... or stands still
        ("JumpShot", "Jadis Jones made 2 Free Throws.", 10, 4),
        ("MadeFreeThrow", "Jadis Jones made Free Throw.", 12, 4),  # the type says free throw too
        ("JumpShot", "Jadis Jones missed Free Throw.", 14, 4),
        ("Driving Layup Shot", "DeMarre Carroll makes driving layup. Carroll makes free throw", 17, 4),  # NBA 2013
        ("JumpShot", "Jadis Jones made Free Throw.", 20, 4),  # MBB 2012: a free throw after a make posted late
        ("Jump Shot", "Jarrett Jack makes free throw 1 of 1", 22, 4),  # NBA 400579430: the texts are a row off
    ]
    df = pl.DataFrame(rows, schema=["type_text", "text", "home_score", "away_score"], orient="row").with_columns(
        pl.lit(401700284).alias("game_id"),
        pl.lit(True).alias("shooting_play"),
        pl.lit(True).alias("scoring_play"),
        pl.lit(25.0).alias("coordinate_x_raw"),
        pl.lit(12.0).alias("coordinate_y_raw"),
    )
    out, _ = with_flags(df)
    assert out["_is_fga"].to_list() == [False, True, *[False] * 8]
    assert out["_is_ft"].to_list() == [not x for x in out["_is_fga"]]
    assert add_roles(df, {})["shot_distance"].to_list() == [None, 12.0, *[None] * 8]
    valued = espn_descriptor_flags(df.with_columns(pl.lit(1).alias("score_value")))
    assert valued["shot_value"].to_list() == [None, 2, *[None] * 8]
    three = df.with_columns(pl.lit(3).alias("points_attempted"))
    assert espn_descriptor_flags(three)["shot_value"][1] == 2
    # rows out of play order: the score still rises from the play before
    mixed = df.with_row_index("game_play_number", 1).sample(fraction=1.0, shuffle=True, seed=3)
    assert with_flags(mixed)[0].sort("game_play_number")["_is_fga"].to_list() == out["_is_fga"].to_list()
    # the type decides even where the feed has no shooting_play, and the text still says "made"
    bare, _ = with_flags(df.drop("shooting_play", "scoring_play"))
    assert (bare["_is_fga"][1], bare["_is_made"][1]) == (True, True)
    # another game's last score is no score before this row
    two = df[:2].with_columns(pl.Series("game_id", [401700283, 401700284]))
    assert with_flags(two)[0]["_is_ft"].to_list() == [True, True]


def test_a_mangled_team_name_is_no_player() -> None:
    """WBB 2008 273170104: the feed's name for one side is ";' team"."""
    df = pl.DataFrame(
        {
            "game_id": [273170104] * 2,
            "season": [2008] * 2,
            "type_text": ["LayUpShot", "Offensive Rebound"],
            "text": [";' team missed Two Point Layup.", ";' team Offensive Rebound."],
            "shooting_play": [True, False],
            "scoring_play": [False] * 2,
        }
    )
    out = add_roles(df, {})
    assert out.select("shooter_player_name", "rebound_player_name").rows() == [(None, None), (None, None)]


def test_a_cut_off_rebound_text_still_names_the_player() -> None:
    """ESPN cut long college texts through 2013 (WBB 313170059): "Danielle Hamilton-Carter Offensive Reboun."."""
    df = pl.DataFrame({"text": ["Danielle Hamilton-Carter Offensive Reboun.", "Chris Douglas-Roberts Defensive Rebo."]})
    assert df.select(text_name("rebound"))["text"].to_list() == ["Danielle Hamilton-Carter", "Chris Douglas-Roberts"]


def test_a_2018_blocking_foul_with_no_type() -> None:
    """NBA and WNBA 2018 type "Kevin Love personal blocking foul" as "Not Available"."""
    df = pl.DataFrame({"type_text": ["Not Available"], "text": ["Kevin Love personal blocking foul"]})
    assert df.select(text_kind(df.columns).alias("k"), text_name("foul").alias("n")).row(0) == ("foul", "Kevin Love")


def test_a_college_free_throw_type_is_a_shot_type() -> None:
    """ "MadeFreeThrow" has no space. No released row pairs it with such a text; "Free Throw" rows do."""
    df = pl.DataFrame({"type_text": ["MadeFreeThrow", "Free Throw - 1 of 2"], "text": ["Bob Lee technical foul"] * 2})
    assert df.select(text_kind(df.columns).alias("k"))["k"].to_list() == ["foul", "foul"]


def test_wnba_2012_distance_with_a_space_after_the_dash() -> None:
    df = pl.DataFrame({"type_text": ["JumpShot"], "text": ["Lauren Jackson  misses 4- foot jumper"]})
    assert df.select(shot_distance(df.columns))["shot_distance"].to_list() == [4.0]


def test_a_free_throw_whose_text_is_on_the_challenge_row() -> None:
    """NBA 401197813, 4th 0:00.0: the challenge row holds the free throw's text, its row the rebound's."""
    path = BB / "final" / "nba_final_401197813.json.gz"
    plays = json.loads(gzip.decompress(path.read_bytes()))["plays"]
    df = pl.DataFrame(
        [
            {
                "game_id": p["game_id"],
                "type_text": p["type.text"],
                "text": p["text"],
                "clock_display_value": p["clock.displayValue"],
            }
            for p in plays
        ],
        infer_schema_length=None,
    )
    out, _ = with_flags(df)
    end = out.filter(pl.col("clock_display_value") == "0:0.0").tail(5).head(3)
    assert end["type_text"].to_list() == ["Coach's Challenge (Supported)", "Free Throw - 1 of 2", "Free Throw - 2 of 2"]
    assert end["_is_ft"].to_list() == [False, True, True]
    assert end["_is_rebound"].to_list() == [False] * 3
    # without that challenge row the text decides, as everywhere else
    alone, _ = with_flags(df.filter(pl.col("type_text") != "Coach's Challenge (Supported)"))
    row = alone.filter(pl.col("type_text") == "Free Throw - 1 of 2", pl.col("text").str.contains("team rebound"))
    assert row.select("_is_ft", "_is_rebound").rows() == [(False, True)]


def test_a_challenge_is_not_read_as_the_call_it_quotes() -> None:
    df = pl.DataFrame(
        {"type_text": ["Coach's Challenge (Overturned)"], "text": ["Coach's Challenge (foul on Bob Lee) overturned"]}
    )
    assert df.select(text_kind(df.columns).alias("k"))["k"].to_list() == [None]


# ESPN's box score key of each role's count
BOX_KEYS = {
    "assist": "assists",
    "steal": "steals",
    "block": "blocks",
    "turnover": "turnovers",
    "rebound": "rebounds",
    "foul": "fouls",
}


# What the plays of a game lack or name differently from its box score: ``{player: (plays, box)}``
BOX_GAPS = {
    # three turnovers of 28 have no play
    "eras/nba_240118002.json.gz": {
        "turnover": {"Bruce Bowen": (0, 1), "Mark Blount": (1, 2), "Marcus Banks": (1, 2)},
    },
    # the text and the box name Gordon, ESPN's slot names Ennis (KNOWN_CLASHES)
    "eras/nba_401267363.json.gz": {"assist": {"James Ennis III": (3, 2), "Aaron Gordon": (9, 10)}},
    # the slot and the text both name Talbot
    "eras/wnba_401391786.json.gz": {"steal": {"Stephanie Talbot": (1, 0), "Epiphanny Prince": (0, 1)}},
}


def _box_gaps(name: str) -> dict[str, dict[str, tuple[int, int]]]:
    """Per role, each player whose labeled plays and box score differ: ``{player: (plays, box)}``."""
    df, raw = _parsed(name)
    # a technical is no personal foul in the box score
    df = df.filter(~pl.col("type_text").str.contains("Technical"))
    names = box_names(raw)
    gaps: dict[str, dict[str, tuple[int, int]]] = {}
    for role, key in BOX_KEYS.items():
        box = {
            int(a["athlete"]["id"]): int(dict(zip(block["keys"], a["stats"]))[key])
            for team in raw["boxscore"]["players"]
            for block in team["statistics"]
            if key in block["keys"]
            for a in block["athletes"]
            if a["stats"]
        }
        ids = df[f"{role}_player_id"].drop_nulls().value_counts()
        plays = dict(ids.iter_rows())
        off = {names[p]: (plays.get(p, 0), n) for p, n in box.items() if plays.get(p, 0) != n}
        if off:
            gaps[role] = off
    return gaps


@pytest.mark.parametrize("name", [n for n in ERAS if n != "eras/mbb_270402083.json.gz"])
def test_role_counts_match_the_box_score(name: str) -> None:
    """Every player's assists, steals, blocks, turnovers, rebounds and fouls, in games of 2004 to 2024."""
    assert _box_gaps(name) == BOX_GAPS.get(name, {})


@pytest.mark.parametrize("name", ERAS)
def test_only_an_early_wbb_box_score_misses_players(name: str) -> None:
    df, raw = _parsed(name)
    boxed = list(box_names(raw))
    missing = {
        role: df.filter(pl.col(f"{role}_player_id").is_not_null() & ~pl.col(f"{role}_player_id").is_in(boxed)).height
        for role in BOX_KEYS
    }
    # WBB 2006 lists five players a team; the plays of the others keep ESPN's id
    expected = {"rebound": 14, "foul": 13} if name == "eras/wbb_260430258.json.gz" else {}
    assert {r: n for r, n in missing.items() if n} == expected


def test_college_2007_plays_name_one_player_and_no_turnover() -> None:
    """MBB 2007 lists shots, rebounds and fouls only: the box score's other counts have no play to label."""
    name = "eras/mbb_270402083.json.gz"
    df, _ = _parsed(name)
    assert "athlete_id_2" not in df.columns
    assert df.filter(pl.col("text").str.contains(r"(?i)assist|steal|block|turnover")).height == 0
    for role in ("assist", "steal", "block", "turnover"):
        assert df[f"{role}_player_id"].is_null().all()
    gaps = _box_gaps(name)
    assert set(gaps) == set(BOX_KEYS)
    # the feed and the box score credit three rebounds and fouls to other players
    assert gaps["rebound"] == {"Eric Meister": (6, 5), "Greg McCarthy": (1, 2)}
    assert gaps["foul"] == {
        "Torey Thomas": (1, 2),
        "Colin Cunningham": (2, 1),
        "John Griffin III": (1, 0),
        "Stephen Tyree": (1, 2),
    }
