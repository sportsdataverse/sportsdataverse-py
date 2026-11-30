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
from sportsdataverse.cfb.cfb_player_slots import _trusted_fumble_parts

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
        (40185668214, True, (4685268, 5276976, 5276976), "Raleek Brown"),
        # #3 E.Mosley V fumbled, forced by #26 P.Pierce, recovered by TEX #8 C.Coleman: Texas keeps it. ESPN's
        # recoverer is Mosley.
        (401856682625, False, (5079613, 5079667, 5079376), "Emmett Mosley V"),
        # #2 H.Smothers fumbled, forced by #94 J.Moore, recovered by TEX #0 R.Brown. ESPN's recoverer is Smothers.
        (401856682824, False, (4871053, 4870950, 4685268), "Hollywood Smothers"),
    ],
)
def test_fumble_roles(osu_texas, play_id, lost, ids, fumbler):
    row = osu_texas[play_id]
    assert row["fumble_lost"] is lost
    assert tuple(row[c] for c in COLS) == ids
    assert row["fumble_player_name"] == fumbler  # ESPN's fumbler, id and name together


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


def test_trusted_parts_drop_the_copied_recoverer_and_the_passer_fumbler():
    out = _trusted_fumble_parts(pl.DataFrame(_RELEASE_2025, infer_schema_length=None)).to_dicts()
    # the copy goes, the fumbler stays
    assert (out[0]["recoverer_player_id"], out[0]["fumbler_player_id"]) == (None, "4868900")
    # the passer filed as a caught pass's fumbler goes, the real recoverer stays
    assert (out[1]["fumbler_player_id"], out[1]["fumbler_player_name"]) == (None, None)
    assert out[1]["recoverer_player_id"] == "4871006"


def test_before_2025_parts_pass_through():
    parts = pl.DataFrame({"play_id": ["1"], "recoverer_player_id": ["7"], "forced_by_player_id": ["8"]})
    assert _trusted_fumble_parts(parts).equals(parts)
