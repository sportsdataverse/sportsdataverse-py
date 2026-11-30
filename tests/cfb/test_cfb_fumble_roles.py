"""CFB fumble roles (fumbler, forcer, recoverer) from ESPN participants, where ESPN files them right (offline).

ESPN sends ``fumbler`` from 2025 and ``forcedBy`` / ``recoverer`` from 2014. In 2025-26 its ``recoverer`` is mostly a
copy of the fumbler, and in 2025 a caught pass's fumbler is the passer (``cfb_player_slots._trusted_fumble_parts``).

Fixtures (real ESPN captures, see ``tests/cfb/fixtures/README.md``): ``summary_401856682.json`` +
``participants_401856682.json`` (Ohio State @ Texas, 2026), whose three fumbles all carry a ``recoverer`` that is the
fumbler; the two participant rows in ``_RELEASE_2025`` are 2025 game 401752746's, copied from its
``play_participants`` block in cfbfastR-cfb-raw ``cfb/json/final`` (the roles the rule reads, verbatim).
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.cfb.cfb_player_slots import _add_cfb_fumbler, _trusted_fumble_parts

pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")

FIX = Path(__file__).parent / "fixtures"
COLS = ("fumble_player_id", "fumble_forced_player_id", "fumble_recovered_player_id")


@pytest.fixture(scope="module")
def osu_texas() -> dict[int, dict]:
    parts = json.loads((FIX / "participants_401856682.json").read_text(encoding="utf-8"))
    summary = json.loads((FIX / "summary_401856682.json").read_text(encoding="utf-8"))
    proc = CFBPlayProcess(gameId=401856682, participants=parts)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return {r["id"]: r for r in proc.plays_frame.filter(pl.col("fumble_vec")).to_dicts()}


@pytest.mark.parametrize(
    ("play_id", "lost", "ids", "fumbler"),
    [
        # #0 R.Brown (TEX) fumbled, forced by #25 J.Timmons, recovered by OSU #25 J.Timmons: lost. ESPN's recoverer
        # is Brown again.
        (40185668214, True, (4685268, 5276976, 5276976), "R.Brown"),
        # #3 E.Mosley V fumbled, forced by #26 P.Pierce, recovered by TEX #8 C.Coleman: Texas keeps it. ESPN's
        # recoverer is Mosley.
        (401856682625, False, (5079613, 5079667, 5079376), "E.Mosley V"),
        # #2 H.Smothers fumbled, forced by #94 J.Moore, recovered by TEX #0 R.Brown. ESPN's recoverer is Smothers.
        (401856682824, False, (4871053, 4870950, 4685268), "H.Smothers"),
    ],
)
def test_fumble_roles(osu_texas, play_id, lost, ids, fumbler):
    row = osu_texas[play_id]
    assert row["fumble_lost"] is lost
    assert tuple(row[c] for c in COLS) == ids
    assert row["fumble_player_name"] == fumbler  # the text's name (the pre-2025 style); the id is ESPN's


def test_recoverer_name_comes_from_the_text(osu_texas):
    assert [osu_texas[p]["fumble_recovered_player_name"] for p in (40185668214, 401856682625, 401856682824)] == [
        "J.Timmons",
        "C.Coleman",
        "R.Brown",
    ]


#: Two rows of the ``espn_cfb_play_participants`` release (its text form) for 2025 game 401752746.
_RELEASE_2025 = [
    {  # kickoff returned 0 yards, fumbled and recovered by the returner: recoverer == fumbler, a copy either way
        "play_id": "401752746485",
        "returner_player_id": "4868900",
        "recoverer_player_id": "4868900",
        "recoverer_player_name": "Rayshawn Pleasant",
        "fumbler_player_id": "4868900",
        "fumbler_player_name": "Rayshawn Pleasant",
        "passer_player_id": None,
        "receiver_player_id": None,
    },
    {  # T.Green pass complete to #9 O.Blake ... fumbled by #9 O.Blake ... recovered by AUB #19 S.Smith
        "play_id": "401752746577",
        "recoverer_player_id": "4871006",
        "recoverer_player_name": "Sylvester Smith-Reed",
        "fumbler_player_id": "4431325",
        "fumbler_player_name": "Taylen Green",
        "passer_player_id": "4431325",
        "receiver_player_id": "4684173",
    },
]


#: The same two plays' text, type and completion (cfb-raw final 401752746).
_PLAYS_2025 = pl.DataFrame(
    {
        "id": [401752746485, 401752746577],
        "type.text": ["Kickoff", "Fumble Recovery (Opponent)"],
        "completion": [False, True],
        "text": [
            "(00:57) #37 D.Bale kickoff 59 yards to the AUB06 #14 R.Pleasant return 2 yards to the AUB06 fumbled by"
            " #14 R.Pleasant at AUB06 recovered by AUB #14 R.Pleasant at AUB08 (#99 K.James; #47 M.Lassiter)",
            "(08:42) No Huddle-Shotgun #10 T.Green pass complete short left to #9 O.Blake caught at AUB48, for 16"
            " yards to the AUB43 fumbled by #9 O.Blake at AUB44 forced by #17 X.Atkins recovered by AUB #19 S.Smith"
            " at AUB43 #19 S.Smith return 23 yards to the ARK34 (#3 C.Brown)",
        ],
    }
)


def test_a_real_self_recovery_keeps_espns_recoverer_and_the_passer_fumbler_goes():
    out = _trusted_fumble_parts(pl.DataFrame(_RELEASE_2025, infer_schema_length=None), _PLAYS_2025).to_dicts()
    # R.Pleasant really did recover his own fumble (the text names him): ESPN's id stays
    assert (out[0]["recoverer_player_id"], out[0]["fumbler_player_id"]) == ("4868900", "4868900")
    # the passer filed as a completed pass's fumbler goes, the real recoverer stays
    assert (out[1]["fumbler_player_id"], out[1]["fumbler_player_name"]) == (None, None)
    assert out[1]["recoverer_player_id"] == "4871006"


def _one(text: str, ptype: str = "Fumble Recovery (Own)", completion: bool = False) -> list[dict]:
    parts = pl.DataFrame(
        {
            "play_id": ["9"],
            "recoverer_player_id": ["5"],
            "recoverer_player_name": ["Omari Blake"],
            "fumbler_player_id": ["5"],
            "fumbler_player_name": ["Omari Blake"],
            "passer_player_id": ["5"],
            "receiver_player_id": ["6"],
        }
    )
    plays = pl.DataFrame({"id": [9], "type.text": [ptype], "completion": [completion], "text": [text]})
    return _trusted_fumble_parts(parts, plays).to_dicts()


def test_a_copied_recoverer_goes_when_the_text_names_someone_else():
    out = _one("fumbled by #9 O.Blake at AUB44 recovered by AUB #19 S.Smith at AUB43")
    assert out[0]["recoverer_player_id"] is None and out[0]["recoverer_player_name"] is None


def test_a_copied_recoverer_goes_on_an_opponent_recovery_even_without_text():
    assert _one("fumbled at the 44", ptype="Fumble Recovery (Opponent)")[0]["recoverer_player_id"] is None


def test_the_passer_fumbler_is_kept_when_the_pass_was_not_completed():
    # a QB who fumbles the snap and throws incomplete: ESPN still sets a receiver
    out = _one("#9 O.Blake fumbled, recovered by AUB #9 O.Blake, pass incomplete", completion=False)
    assert out[0]["fumbler_player_id"] == "5"


def test_without_the_plays_nothing_is_dropped():
    parts = pl.DataFrame(_RELEASE_2025, infer_schema_length=None)
    assert _trusted_fumble_parts(parts).equals(parts)


def test_a_full_recoverer_name_is_never_cut_and_a_team_is_never_the_player():
    from sportsdataverse.cfb.cfb_pbp import _RECOVERED_BY_NAME_RE
    from sportsdataverse.cfb.cfb_player_slots import _RECOVERED_BY_JERSEY_RE

    text = pl.col("text")
    got = (
        pl.DataFrame(
            {
                "text": [
                    "fumbled recovered by OSU #25 Jalen Timmons at TEX18",
                    "fumbled recovered by TEX #5 J. Smith at TEX40",
                    "fumbled recovered by OSU #25 J.Timmons at TEX18",
                    "fumbled recovered by Mizzou #1 M.Burks",
                    "fumbled recovered by NC St. #90 J.Victor at NCS20",  # 401778307570: main gave "NC St."
                    "fumbled recovered by Mizzou #1 Marcus Burks at TEX18",  # mixed-case team, full name
                    "fumbled recovered by TEX Leroy Smith at the 30",  # no jersey: main's capture, unchanged
                ]
            }
        )
        .select(pl.coalesce(text.str.extract(_RECOVERED_BY_JERSEY_RE, 1), text.str.extract(_RECOVERED_BY_NAME_RE, 1)))
        .to_series()
        .to_list()
    )
    assert got == ["Jalen Timmons", "J. Smith", "J.Timmons", "M.Burks", "J.Victor", "Marcus Burks", "Leroy Smith"]


def test_a_correct_recoverer_stays_when_espns_fumbler_is_the_copy():
    # 401762865782: ESPN files Doty (the recoverer) as both; the text's first recoverer is Doty, so he stays
    parts = pl.DataFrame(
        {
            "play_id": ["1"],
            "recoverer_player_id": ["4608737"],
            "recoverer_player_name": ["Tyler Doty"],
            "fumbler_player_id": ["4608737"],
            "fumbler_player_name": ["Tyler Doty"],
        }
    )
    plays = pl.DataFrame(
        {
            "id": [1],
            "type.text": ["Fumble Recovery (Opponent)"],
            "completion": [False],
            "text": ["fumble by #2 T.Roberson recovered by BUF #78 T.Doty at BUF40"],
        }
    )
    assert _trusted_fumble_parts(parts, plays)["recoverer_player_id"].to_list() == ["4608737"]


def test_a_fumbler_named_later_in_the_text_does_not_keep_a_wrong_copy():
    # the fumbler's name in a later injury note must not read as the recoverer
    out = _one("fumbled by #9 O.Blake recovered by TEX #8 C.Coleman at TEX30 (#9 O.Blake injured on the play)")
    assert out[0]["recoverer_player_id"] is None


def test_before_2025_parts_pass_through():
    parts = pl.DataFrame({"play_id": ["1"], "recoverer_player_id": ["7"], "forced_by_player_id": ["8"]})
    assert _trusted_fumble_parts(parts).equals(parts)


def _fumbler_after(
    text_name, espn_id, espn_name, espn_recoverer, text="fumble by #2 T.Roberson recovered by BUF #78 T.Doty"
):
    play = pl.DataFrame(
        {
            "id": [7],
            "fumble_vec": [True],
            "type.text": ["Fumble Recovery (Opponent)"],
            "text": [text],
            "fumble_player_name": pl.Series([text_name], dtype=pl.Utf8),
            "fumble_player_id": pl.Series([None], dtype=pl.Int64),
        }
    )
    parts = pl.DataFrame(
        {
            "play_id": ["7"],
            "fumbler_player_id": [espn_id],
            "fumbler_player_name": [espn_name],
            "recoverer_player_id": [espn_recoverer],
        }
    )
    return _add_cfb_fumbler(play, parts, parts).select("fumble_player_name", "fumble_player_id").row(0)


def test_espns_fumbler_that_is_a_copy_of_the_recoverer_never_overwrites_the_text():
    # 401762865782: ESPN files the recoverer (Tyler Doty, 4608737) as both fumbler and recoverer
    assert _fumbler_after("T.Roberson", "4608737", "Tyler Doty", "4608737") == ("T.Roberson", None)


def test_an_agreeing_fumbler_gives_espns_id_and_keeps_the_text_name():
    assert _fumbler_after("T.Roberson", "4427313", "Tevin Roberson", "4608737") == ("T.Roberson", 4427313)


def test_a_missing_text_fumbler_is_filled_unless_espns_could_be_the_copy():
    assert _fumbler_after(None, "4427313", "Tevin Roberson", "4608737") == ("Tevin Roberson", 4427313)
    assert _fumbler_after(None, "4608737", "Tyler Doty", "4608737") == (None, None)


def test_a_surname_inside_another_name_is_not_a_match():
    # fumbler Omari Blake, ESPN copies him as recoverer, the text names J.Blakely: the copy must go
    assert _one("fumbled by #9 O.Blake recovered by TEX #8 J.Blakely at TEX30")[0]["recoverer_player_id"] is None
    assert _one("fumbled by #9 O.Blake, recovered by J.Blakely at the 30")[0]["recoverer_player_id"] is None
    # ... while the fumbler recovering his own fumble keeps ESPN's id
    assert _one("fumbled by #9 O.Blake recovered by AUB #9 O.Blake at AUB30")[0]["recoverer_player_id"] == "5"
