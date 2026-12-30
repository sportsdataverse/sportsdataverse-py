"""CFB player slots (tackles, penalty, touchdown, two-point, XP kicker) from ESPN participants (offline).

Fixtures (real ESPN captures, see ``tests/cfb/fixtures/README.md``):

* ``player_slots/plays.json``: 20 real plays from 2025-26 games (one per rule), each with the processed play
  columns the rules read (``cfb_text_features``' text tacklers and penalized player among them), the game's core-v2 participants for the play (list form) and the same play's row in
  the ``espn_cfb_play_participants`` release (its text form).
* ``player_slots/xp_kickers.json``: every extra point of three 2026 games, with the kicker participants of the game.
* ``summary_401856682.json`` + ``participants_401856682.json`` (Ohio State @ Texas, 2026) for the whole pipeline,
  and ``summary_332570254.json`` (2013, before ESPN's participants) for the null era.
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.cfb.cfb_player_slots import CFB_SLOTS, _add_cfb_player_slots

# Processing a default-odds capture warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it.
pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")

FIX = Path(__file__).parent / "fixtures"
DOC = json.loads((FIX / "player_slots" / "plays.json").read_text(encoding="utf-8"))
_PLAY_SCHEMA = {
    "case": pl.Utf8,
    "game_id": pl.Int64,
    "id": pl.Int64,
    "text": pl.Utf8,
    "pointAfterAttempt.text": pl.Utf8,
    "td_play": pl.Boolean,
    "rush": pl.Boolean,
    "completion": pl.Boolean,
    "statYardage": pl.Int64,
    "penalty_flag": pl.Boolean,
    "penalty_no_play": pl.Boolean,
    "text_tackler_1_player_name": pl.Utf8,
    "text_tackler_2_player_name": pl.Utf8,
    "text_penalty_player_name": pl.Utf8,
}


_XP_DOC = json.loads((FIX / "player_slots" / "xp_kickers.json").read_text(encoding="utf-8"))


def _xp_ids(game_id: int, without: str | None = None) -> tuple[dict[int, int | None], dict[int, int]]:
    """Play id -> (the slot's kicker id, ESPN's ``patScorer``), optionally without one kicker's participants."""
    parts = [p for p in _XP_DOC["participants"] if str(p["play_id"]).startswith(str(game_id))]
    if without:
        parts = [p for p in parts if without not in (p["kicker_player_ids"] or []) + (p["pat_scorer_player_ids"] or [])]
    plays = pl.from_dicts([p for p in _XP_DOC["plays"] if p["game_id"] == game_id], infer_schema_length=None)
    out = _add_cfb_player_slots(plays, pl.from_dicts(parts, infer_schema_length=None))
    espn = {p["play_id"]: int(p["pat_scorer_player_ids"][0]) for p in parts if p["pat_scorer_player_ids"]}
    return dict(out.select("id", "xp_kicker_player_id").iter_rows()), espn


def test_xp_filed_under_the_other_teams_kicker():
    """Wake Forest's second try carries Louisville's Hilbert (5296134); ESPN's box has Calvert (5228152) 3 of 3."""
    got, espn = _xp_ids(401858243)
    assert espn[401858243209] == 5296134
    assert {k: v for k, v in got.items() if v != espn[k]} == {401858243209: 5228152}
    assert list(got.values()).count(5228152) == list(got.values()).count(5296134) == 3


def test_xp_of_the_other_teams_kicker_is_null_without_his_own_kicker():
    """No participant is named Calvert: the wrong id still goes, and nobody is guessed."""
    got, _ = _xp_ids(401858243, without="5228152")
    assert got[401858243209] is None


@pytest.mark.parametrize(
    "game_id",
    [
        401858207,  # the text has the other team's Chadha on a try ESPN rightly gives McLaughlin
        401866469,  # the text has a teammate (Saltarelli) on two of Hautanen's tries
    ],
)
def test_xp_keeps_espns_kicker_where_only_the_text_differs(game_id):
    got, espn = _xp_ids(game_id)
    assert got == espn


def _slots(parts_key: str = "participants") -> dict[str, dict]:
    plays = pl.DataFrame(DOC["plays"], schema=_PLAY_SCHEMA)
    parts = pl.from_dicts(DOC[parts_key], infer_schema_length=None) if parts_key else None
    out = _add_cfb_player_slots(plays, parts)
    return {r["case"]: r for r in out.to_dicts()}


@pytest.fixture(scope="module")
def slots():
    return _slots()


def _ids(row: dict) -> dict[str, int]:
    return {s: row[f"{s}_player_id"] for s in CFB_SLOTS if row[f"{s}_player_id"] is not None}


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        # (Gunner Stockton pass to Zachariah Branch for Two-Point Conversion)
        ("two_point_pass_good", {"td": 5078453, "two_point_passer": 4685578, "two_point_receiver": 4870612}),
        # (Two-Point Conversion failed): ESPN names only the passer
        ("two_point_pass_failed", {"td": 4870808, "two_point_passer": 4431513}),
        # #14 A.Daniels rushes for the touchdown and the two points
        ("two_point_rush", {"td": 4838679, "two_point_rusher": 4838679}),
        ("extra_point_good", {"td": 4869748, "xp_kicker": 4893639}),
        ("extra_point_missed", {"td": 4921110, "xp_kicker": 5156239}),
        ("rushing_touchdown", {"td": 5151948, "xp_kicker": 5150450}),
        # one tackler, ESPN repeating him under assistedBy: a two-man tackle, him once
        ("three_man_tackle", {"tackle_with_assist_1": 4870625, "assist_tackle_1": 5079711}),
        (
            "split_sack",
            {
                "assist_tackle_1": 5079550,
                "assist_tackle_2": 4596679,
                "tackle_for_loss_1": 5079550,
                "tackle_for_loss_2": 4596679,
            },
        ),
        ("lone_sack", {"solo_tackle_1": 4429124, "tackle_for_loss_1": 4429124}),
        # Jerrick Gibson run for a loss of 2: two assistedBy, no tackler
        (
            "shared_tackle_for_loss",
            {
                "assist_tackle_1": 5151177,
                "assist_tackle_2": 5219858,
                "tackle_for_loss_1": 5151177,
                "tackle_for_loss_2": 5219858,
            },
        ),
        # a NO PLAY keeps only the penalized player, not the tackler of the wiped-out run
        ("no_play_with_tackler", {"penalty": 4873418}),
        ("penalty_participant", {"penalty": 4871034}),
        # TOUCHDOWN, then a penalty on the try marked "NO PLAY": the touchdown stood, so its scorer stays
        ("touchdown_with_pat_no_play", {"td": 5121664}),
    ],
)
def test_slot_ids(slots, case, expected):
    assert _ids(slots[case]) == expected


@pytest.mark.parametrize(
    ("case", "name"),
    [
        ("penalty_vendor_text", "J.Mateer"),  # PENALTY OU  Intentional Grounding (#10 J.Mateer)
        ("penalty_plain_text", "Joey Aguilar"),  # Tennessee Penalty, Intentional Grounding (Joey Aguilar)
        ("penalty_last_first", "Platt,Jaden"),  # PENALTY ARK Pass Interference (Platt,Jaden) ... NO PLAY.
        ("penalty_plain_yards", None),  # Tennessee Penalty, Substitution Infraction (5 Yards)
        # ESPN names the player but its box lacks his name; the text's "(Whit Weeks)" is not borrowed, since
        # beside a participant's id a text name can be another flag's player
        ("penalty_participant", None),
    ],
)
def test_penalized_name_from_the_text(slots, case, name):
    row = slots[case]
    assert row["penalty_player_name"] == name
    if case != "penalty_participant":
        assert row["penalty_player_id"] is None  # a text name never invents an id


@pytest.mark.parametrize(
    ("case", "names"),
    [
        # "(#4 K.Bolden)" on a kickoff return ESPN gave no tackler: one text name is the solo tackler
        ("text_solo_tackle", {"solo_tackle_1": "K.Bolden"}),
        # "(#0 D.Lawson; #11 J.Renaud)": two names are the assisting pair
        ("text_shared_tackle", {"assist_tackle_1": "D.Lawson", "assist_tackle_2": "J.Renaud"}),
        # "rush right for 3 yards loss ... (#1 A.McCarty)": he also has the tackle for loss
        ("text_tackle_for_loss", {"solo_tackle_1": "A.McCarty", "tackle_for_loss_1": "A.McCarty"}),
        # ESPN names the tacklers here, so their names stand, not the text's "P.Bowen" / "D.Stone"
        ("three_man_tackle", {"tackle_with_assist_1": "Peyton Bowen", "assist_tackle_1": "David Stone"}),
    ],
)
def test_text_tacklers_fill_only_what_participants_leave(slots, case, names):
    row = slots[case]
    tackle = ("solo_tackle_1", "tackle_with_assist_1", "assist_tackle_1", "assist_tackle_2", "tackle_for_loss_1")
    assert {s: row[f"{s}_player_name"] for s in tackle if row[f"{s}_player_name"]} == names
    if case.startswith("text_"):
        assert not {s for s in tackle if row[f"{s}_player_id"] is not None}  # a text name never invents an id


def test_a_no_play_takes_no_text_tackler(slots):
    """PENALTY ... NO PLAY: the wiped-out run's "(#41 N.Hill-Green)" is no tackle."""
    row = slots["no_play_with_tackler"]
    assert row["text_tackler_1_player_name"] == "N.Hill-Green"
    assert row["solo_tackle_1_player_name"] is None


def test_names_follow_the_ids(slots):
    row = slots["two_point_pass_good"]
    assert (row["two_point_passer_player_name"], row["two_point_receiver_player_name"]) == (
        "Gunner Stockton",
        "Zachariah Branch",
    )


def test_release_text_lists_give_the_same_slots(slots):
    """The release stores the id lists as numpy-repr text ("['4717725' '5163075']"); a caller may pass it."""
    release = _slots("participants_release")
    cases = {r["case"] for r in DOC["plays"] if r["id"] in {p["play_id"] for p in DOC["participants_release"]}}
    assert len(cases) >= 12
    for case in cases:
        assert _ids(release[case]) == _ids(slots[case]), case
    # names come from the release's own text lists: one name, and the second / first of two
    assert release["two_point_pass_good"]["two_point_receiver_player_name"] == "Zachariah Branch"
    assert release["split_sack"]["assist_tackle_2_player_name"] == "Patrick Payton"
    assert release["shared_tackle_for_loss"]["assist_tackle_1_player_name"] == "KD Johnson"


def test_no_participants_leaves_slots_null_but_reads_the_penalty_text():
    out = _slots(parts_key="")
    assert all(not _ids(r) for r in out.values())
    assert out["penalty_vendor_text"]["penalty_player_name"] == "J.Mateer"


def _pipeline(gid: int, participants=None) -> pl.DataFrame:
    summary = json.loads((FIX / f"summary_{gid}.json").read_text(encoding="utf-8"))
    proc = CFBPlayProcess(gameId=gid, participants=participants)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


@pytest.fixture(scope="module")
def osu_texas():
    parts = json.loads((FIX / "participants_401856682.json").read_text(encoding="utf-8"))
    return _pipeline(401856682, participants=parts), {r["play_id"]: r for r in parts}


def test_pipeline_columns_and_dtypes(osu_texas):
    df, _ = osu_texas
    for s in CFB_SLOTS:
        assert df.schema[f"{s}_player_id"] == pl.Int64
        if s != "xp_kicker":
            assert df.schema[f"{s}_player_name"] == pl.String


def test_pipeline_agrees_with_the_participants(osu_texas):
    """Every penalized, scoring and PAT-kicking participant lands in its slot, and nothing else does."""
    df, parts = osu_texas

    def one(pid: int, role: str):
        return (parts.get(pid, {}).get(f"{role}_player_ids") or [None])[0]

    rows = df.select(
        "id", "td_play", "pointAfterAttempt.text", "penalty_player_id", "td_player_id", "xp_kicker_player_id"
    ).to_dicts()
    for r in rows:
        pen, sc, pat = one(r["id"], "penalized"), one(r["id"], "scorer"), one(r["id"], "pat_scorer")
        assert r["penalty_player_id"] == (int(pen) if pen else None)
        assert r["td_player_id"] == (int(sc) if sc and r["td_play"] else None)
        xp = (r["pointAfterAttempt.text"] or "").startswith("Extra Point")
        assert r["xp_kicker_player_id"] == (int(pat) if pat and xp else None)
    assert df["penalty_player_id"].drop_nulls().len() == 5
    assert df["xp_kicker_player_id"].drop_nulls().len() == 5


def test_pipeline_tackles(osu_texas):
    df, parts = osu_texas
    no_play = set(df.filter(pl.col("penalty_no_play") == True)["id"].to_list())

    def others(p: dict) -> list[str]:
        tackler = p.get("tackler_player_ids") or []
        return [a for a in p.get("assisted_by_player_ids") or [] if a not in tackler]

    # 34 plays list two assistedBy; on one of them the second is the tackler himself
    assert sum(1 for p in parts.values() if len(p.get("assisted_by_player_ids") or []) == 2) == 34
    two = {pid for pid, p in parts.items() if (len(others(p)) == 2 or len(p.get("sacked_by_player_ids") or []) == 2)}
    got = set(df.filter(pl.col("assist_tackle_2_player_id").is_not_null())["id"].to_list())
    assert got == two - no_play
    assert len(got) == 33
    solo = df.filter(pl.col("solo_tackle_1_player_id").is_not_null())
    assert solo.filter(pl.col("tackle_with_assist_1_player_id").is_not_null()).height == 0
    assert solo.filter(pl.col("assist_tackle_1_player_id").is_not_null()).height == 0
    assert solo["solo_tackle_1_player_name"].null_count() < solo.height


def test_before_2014_every_participant_slot_is_null():
    df = _pipeline(332570254)
    assert df.select(pl.col([f"{s}_player_id" for s in CFB_SLOTS]).is_not_null().sum()).row(0) == (0,) * len(CFB_SLOTS)


def test_participant_slots_do_not_cross_games_on_reused_play_keys():
    plays = pl.DataFrame(DOC["plays"], schema=_PLAY_SCHEMA)
    parts = pl.from_dicts(DOC["participants"], infer_schema_length=None)
    first = parts.head(1)
    foreign = parts.filter(pl.col("game_id") != first["game_id"][0]).head(1)
    assert foreign.height == 1
    collision = foreign.with_columns(first["play_id"])
    original = _add_cfb_player_slots(plays, parts)
    replay = _add_cfb_player_slots(plays, pl.concat([collision, parts]))
    assert replay.equals(original)
