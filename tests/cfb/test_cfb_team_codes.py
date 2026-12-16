"""The feed's own team codes, on real published rows.

Each fixture row holds one play's text, both teams' payload names and the side the code means. The side comes from the
game, not from the code table: its yard lines, the opponent's own code, or the next snap.
"""

import json
import re
from pathlib import Path

import pytest

from sportsdataverse.cfb import cfb_pbp as m

ROWS = json.loads((Path(__file__).parents[1] / "fixtures" / "cfb" / "team_codes.json").read_text(encoding="utf-8"))
_NAMES = ("Abbrev", "Name", "NameAlt", "Mascot")


def _read(row):
    names = {f"{side}Team{k}": v for side in ("home", "away") for k, v in zip(_NAMES, row[side])}
    text = row["text"]
    if row["kind"] == "foul":
        return m._parse_penalty_team_side({**names, "text": text})
    if row["kind"] == "spot":
        return m._spot_from_text(text, names)
    if row["kind"] == "timeout":
        token = re.sub(r"(?i)\btimeout\b", "", re.split("[,;]", text)[0]).strip().lower()
        return m._timeout_team_side({**names, "_timeout_token": token})
    return (m._parse_recovery_sides({**names, "_clean_text": text}) or [None])[-1]


@pytest.mark.parametrize("row", ROWS, ids=lambda r: f"{r['change']}-{r['kind']}-{r['id']}".replace(" ", "-"))
def test_team_code_names_its_team(row):
    assert _read(row) == row["expected"]


_OREGON_ST = ["ORST", "Oregon State", "Oregon State", "Beavers"]


@pytest.mark.parametrize(
    ("home", "side"),
    [
        (["OSU", "Ohio State", "Ohio State", "Buckeyes"], "home"),  # Ohio State's own abbreviation
        (["OKST", "Oklahoma State", "Oklahoma State", "Cowboys"], None),  # both schools' code
    ],
)
def test_misread_code_yields_to_the_opponents_own_spelling(home, side):
    """No published game pairs these schools, so the text is made up and the names are the payload's."""
    text = "PENALTY OSU Holding (#1 A.Bell) 10 yards from OSU30 to OSU20. NO PLAY"
    assert _read({"kind": "foul", "text": text, "home": home, "away": _OREGON_ST}) == side


def test_text_feature_spot_reads_a_misread_code():
    """2026, 401869952683: holding to the GSU17 leaves Georgia State 83 yards to go, where its next snap starts."""
    from sportsdataverse.cfb.cfb_text_features import _yards_to_endzone

    row = next(r for r in ROWS if r["id"] == "401869952683")
    names = {f"{side}Team{k}": v for side in ("home", "away") for k, v in zip(_NAMES, row[side])}
    assert _yards_to_endzone({**names, "_tok": "GSU", "_yd": 17, "start.pos_team.id": 2247, "homeTeamId": 2247}) == 83
