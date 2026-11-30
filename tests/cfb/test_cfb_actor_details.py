"""``{role}_player_jersey`` / ``{role}_player_position`` on the CFB actor slots, and the ids a jersey recovers.

The jersey comes from the play text's "#N X.Surname" token for the slot's player, else the game roster's or
box score's for the slot's athlete id; the position from the play participant's ``position.$ref``, else the
roster's (``sportsdataverse.cfb.cfb_actor_details``).

Fixtures (real ESPN captures; ``tests/cfb/fixtures/README.md`` and ``actor_details/README.md``), one game per
name form the text uses:

- ``#N F.Last``: ``summary_401856682.json`` (Ohio State @ Texas, 2026) with ``participants_401856682.json``;
  ``summary_401754579.json`` (2025) with ``qb_hurry/game_roster_401754579.json.gz`` for an onside kick;
  ``actor_details/401752766`` (2025, Z.Branch's fair catches) with its roster.
- ``First Last`` (ESPN-plain): ``summary_401752671_trimmed.json.gz`` (2025); ``actor_details/401752738`` (2025, a
  kickoff "fair catch by Peyton Lewis") with its roster.
- ``Last,First``: ``summary_401752844.json`` (2025, "Patel,Jai field goal attempt") with
  ``actor_details/participants_401752844.json.gz``.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_actor_details import (
    ACTOR_ROLES,
    _cols,
    _jersey_key,
    _name_key,
    _text_jerseys,
    add_actor_jersey_position,
)
from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

# Five fixtures carry no market spread, so processing warns DefaultOddsWarning with exactly this message
# (asserted by test_cfb_pbp_offline.py::test_default_odds_warn); these tests read player columns, not odds.
# The message is matched whole, ids and values included; the regex escape x3a is its colon (a filter
# splits on a bare one).
_NO_SPREAD = (
    r"CFB game (401752671|401752738|401752766|401752844|401754579)\x3a no pregame spread is available "
    r"\(odds_source='default', gameSpreadAvailable=False\); EPA/WP use spread 2\.5 / total 55\.5, which no "
    r"market set\. Make it an error with warnings\.simplefilter\('error', DefaultOddsWarning\)\.$"
)
pytestmark = pytest.mark.filterwarnings(f"ignore:{_NO_SPREAD}:sportsdataverse.errors.DefaultOddsWarning")

FIX = Path(__file__).parent / "fixtures"
AD = FIX / "actor_details"


def _load(path: Path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _plays(path: Path, **kwargs) -> pl.DataFrame:
    game_id = int(path.name.removeprefix("summary_").split("_")[0].split(".")[0])
    proc = CFBPlayProcess(gameId=game_id, join_participants=False, **kwargs)
    proc.espn_cfb_pbp(summary=_load(path))
    proc.run_processing_pipeline()
    return proc.plays_frame  # the polars frame, documented dtypes (a dict round trip types an all-null column Null)


def _box_jerseys(path: Path) -> dict[int, str]:
    out = {}
    for team in _load(path)["boxscore"]["players"]:
        for stat in team["statistics"]:
            for entry in stat["athletes"]:
                out[int(entry["athlete"]["id"])] = entry["athlete"].get("jersey")
    return out


def _slots(df: pl.DataFrame) -> pl.DataFrame:
    """One row per filled actor slot: role, name, id, jersey, position."""
    frames = []
    for role in ACTOR_ROLES:
        name, aid, jersey, pos = _cols(role)
        frames.append(
            df.filter(pl.col(name).is_not_null()).select(
                pl.col("id").alias("play_id"),
                pl.lit(role).alias("role"),
                pl.col(name).alias("name"),
                pl.col(aid).cast(pl.Int64).alias("aid"),
                pl.col(jersey).alias("jersey"),
                pl.col(pos).alias("pos"),
            )
        )
    return pl.concat(frames)


@pytest.fixture(scope="module")
def osu_tex() -> pl.DataFrame:
    return _plays(FIX / "summary_401856682.json", participants=_load(FIX / "participants_401856682.json"))


def test_the_name_key_reads_all_three_name_forms():
    # the same real players in the forms the feed writes them
    assert _name_key("A.Manning") == _name_key("Arch Manning") == ("a", "manning")
    assert _name_key("Patel,Jai") == _name_key("Jai Patel") == _name_key("J.Patel") == ("j", "patel")
    assert _name_key("R.Aguirre, Jr.") == ("r", "aguirre")  # a suffix after a comma is not "Last,First"
    # "#10 J.Malau<U+2019>ulu": the vendor text writes a curly apostrophe
    assert _name_key("J.Malau" + chr(0x2019) + "ulu") == _name_key("Jonah Malau'ulu") == ("j", "malauulu")
    assert _name_key("TEAM") is None


def test_the_jersey_key_strips_leading_zeros_but_keeps_all_zero_jerseys_apart():
    """ "07" meets "7", while "0" and "00" (two players on one roster can wear them) stay distinct keys."""
    got = pl.DataFrame({"j": ["07", "7", "0", "00", "10", None]}).select(_jersey_key(pl.col("j")))["j"].to_list()
    assert got == ["7", "7", "0", "00", "10", None]


def test_participant_slots_get_jerseys_and_positions(osu_tex):
    """The tackle / TFL / touchdown / XP-kicker slots (cfb_player_slots) get the same two columns; a slot
    suffixed ``_2`` is its own slot, not the ``..._name2`` family (``sack2`` is)."""
    assert _cols("assist_tackle_2") == (
        "assist_tackle_2_player_name",
        "assist_tackle_2_player_id",
        "assist_tackle_2_player_jersey",
        "assist_tackle_2_player_position",
    )
    assert _cols("sack2")[0] == "sack_player_name2"
    # an interception return's tackler is the throwing team's (Texas's #83 S.Shannon stops OSU's returner): the
    # text names him (#1420) and the team defending at the play's end finds his id
    row = osu_tex.filter(pl.col("id") == 40185668274).select(
        "solo_tackle_1_player_name", "solo_tackle_1_player_jersey", "solo_tackle_1_player_id"
    )
    assert row.row(0) == ("S.Shannon", "83", 4921318)
    for slot in ("solo_tackle_1", "tackle_for_loss_1", "td", "xp_kicker"):
        named = osu_tex.filter(pl.col(f"{slot}_player_name").is_not_null())
        assert named.height > 0, slot
        assert named[f"{slot}_player_jersey"].null_count() == 0, slot
        assert named[f"{slot}_player_position"].null_count() == 0, slot


def test_text_tokens_map_each_player_to_a_jersey(osu_tex):
    # "(14:55) No Huddle-Shotgun #16 A.Manning pass complete short right to #0 R.Brown ... fumbled by #0 R.Brown at
    # TEX18 forced by #25 J.Timmons recovered by OSU #25 J.Timmons at TEX18, End Of Play. ..."
    real = osu_tex.filter(pl.col("text").str.contains("#16 A.Manning pass complete short right to #0 R.Brown")).item(
        0, "text"
    )
    assert _text_jerseys(real) == {("a", "manning"): "16", ("r", "brown"): "0", ("j", "timmons"): "25"}


def test_vendor_form_every_slot_gets_a_jersey_and_every_participant_a_position(osu_tex):
    slots = _slots(osu_tex)
    assert slots.height > 250
    # every slot has a jersey, except a participant the text does not name and the box score does not list
    # (no game roster here): "(#28 J.Cryer)" tackles while ESPN credits Jett Walker with the assist
    box = _box_jerseys(FIX / "summary_401856682.json")
    missing = slots.filter(pl.col("jersey").is_null())
    assert missing.select("role", "name").rows() == [("assist_tackle_1", "Jett Walker")]
    assert missing["aid"].item() not in box
    with_id = slots.filter(pl.col("aid").is_not_null())
    # the participants feed's position.$ref, for every participant but the assisting tacklers: the feed keeps
    # one position per role, the first assistedBy's, which from 2025 is the tackler listed again, so an
    # assistant's position comes from the game roster (absent here)
    assists = pl.col("role").str.starts_with("assist_tackle_")
    assert with_id.filter(~assists)["pos"].null_count() == 0
    assert with_id.filter(assists)["pos"].null_count() <= 6
    row = osu_tex.filter(pl.col("text").str.contains("#16 A.Manning pass complete short right to #0 R.Brown"))
    got = row.select("passer_player_name", "passer_player_jersey", "passer_player_position").row(0)
    assert got == ("Arch Manning", "16", "QB")
    assert row.select("receiver_player_jersey", "fumble_forced_player_jersey").row(0) == ("0", "25")


def test_the_text_jersey_agrees_with_the_box_score(osu_tex):
    box = _box_jerseys(FIX / "summary_401856682.json")
    slots = _slots(osu_tex).filter(pl.col("aid").is_in(list(box)))
    assert slots.height > 200
    assert all(box[aid] == jersey for aid, jersey in slots.select("aid", "jersey").iter_rows())


def test_jersey_and_position_columns_are_text(osu_tex):
    for role in ACTOR_ROLES:
        _, _, jersey, pos = _cols(role)
        assert osu_tex.schema[jersey] == pl.Utf8 and osu_tex.schema[pos] == pl.Utf8


def test_plain_form_jersey_comes_from_the_box_score_by_id():
    path = FIX / "summary_401752671_trimmed.json.gz"
    df, box = _plays(path), _box_jerseys(path)
    assert not df["text"].str.contains("#").any()
    slots = _slots(df).filter(pl.col("aid").is_in(list(box)))
    assert slots.height > 200
    assert slots["jersey"].null_count() == sum(box[aid] is None for aid in slots["aid"])  # no jersey in the box either
    assert all(box[aid] == jersey for aid, jersey in slots.select("aid", "jersey").iter_rows())
    nuss = df.filter(pl.col("passer_player_name") == "Garrett Nussmeier")
    assert nuss["passer_player_jersey"].unique().to_list() == ["18"]


def test_last_first_form_jersey_comes_from_the_box_score_by_id():
    path = FIX / "summary_401752844.json"
    df = _plays(path, participants=_load(AD / "participants_401752844.json.gz"))
    fg = df.filter(pl.col("text").str.contains("Patel,Jai field goal attempt"))
    assert fg.height > 0
    box = _box_jerseys(path)
    for aid, jersey in fg.select(pl.col("fg_kicker_player_id").cast(pl.Int64), "fg_kicker_player_jersey").iter_rows():
        assert aid is not None and jersey == box[aid]


def test_a_fair_catcher_the_participants_omit_gets_an_id_from_jersey_and_surname():
    df = _plays(AD / "401752766_trimmed.json.gz", game_roster=_load(AD / "roster_401752766.json.gz"))
    roster = {r["athlete_id"]: r for r in _load(AD / "roster_401752766.json.gz")}
    fc = df.filter(pl.col("text").str.contains("fair catch by #1 Z.Branch"))
    assert fc.height == 3  # one kickoff, two punts
    for row in fc.iter_rows(named=True):
        aid = row["kickoff_return_player_id"] or row["punt_return_player_id"]
        assert aid is not None and roster[aid]["jersey"] == "1" and roster[aid]["last_name"] == "Branch"
        assert "1" in (row["kickoff_return_player_jersey"], row["punt_return_player_jersey"])


def test_the_kick_crew_gets_jersey_id_and_position_from_the_text_and_roster():
    """ "(H: #19 J.Bouwmeester, LS: #48 L.St. Louis)": the holder and long snapper the text names are the kicking
    team's roster athletes with that jersey and surname, on field goals and on the extra point riding a touchdown
    row (whose kicking_team is null, so the team with the ball is read)."""
    df = _plays(AD / "401752766_trimmed.json.gz", game_roster=_load(AD / "roster_401752766.json.gz"))
    roster = {r["athlete_id"]: r for r in _load(AD / "roster_401752766.json.gz")}
    for slot in ("holder", "long_snapper"):
        crew = df.filter(pl.col(f"{slot}_player_name").is_not_null())
        assert crew.height == 6, slot
        assert crew.filter(pl.col("kicking_team").is_null()).height > 0  # extra points on touchdown rows
        for row in crew.iter_rows(named=True):
            athlete = roster[row[f"{slot}_player_id"]]
            assert athlete["jersey"] == row[f"{slot}_player_jersey"]
            assert _name_key(row[f"{slot}_player_name"])[1] == _name_key(athlete["full_name"])[1]
            assert row[f"{slot}_player_position"] is not None
    assert df.schema["holder_player_id"] == df.schema["long_snapper_player_id"] == pl.Int64


def test_a_plain_form_kickoff_fair_catcher_is_named_and_matched():
    roster = _load(AD / "roster_401752738.json.gz")
    df = _plays(AD / "401752738_trimmed.json.gz", game_roster=roster)
    fc = df.filter(pl.col("text").str.contains("kickoff for 40 yds fair catch by Peyton Lewis"))
    assert fc.height == 2
    lewis = next(r for r in roster if r["full_name"] == "Peyton Lewis")
    got = fc.select("kickoff_return_player_name", "kickoff_return_player_id", "kickoff_return_player_jersey").unique()
    assert got.rows() == [("Peyton Lewis", int(lewis["athlete_id"]), lewis["jersey"])]


def test_an_onside_kicker_is_named_with_jersey_and_id():
    roster = _load(FIX / "qb_hurry" / "game_roster_401754579.json.gz")
    df = _plays(FIX / "summary_401754579.json", game_roster=roster)
    row = df.filter(pl.col("text").str.contains("#33 A.Birr onside kickoff"))
    assert row.select("kickoff_player_name", "kickoff_player_jersey").row(0) == ("A.Birr", "33")
    birr = {int(r["athlete_id"]) for r in roster if r.get("jersey") == "33" and "Birr" in r["full_name"]}
    assert row.item(0, "kickoff_player_id") in birr


def test_a_role_whose_columns_are_absent_is_skipped(osu_tex):
    out = add_actor_jersey_position(osu_tex, {"solo_tackle_1": "def_pos_team"})
    assert out.columns == osu_tex.columns
