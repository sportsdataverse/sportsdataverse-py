"""The feed's own team codes, on real published rows.

Each fixture row holds one play's text, both teams' payload names and the side to read. The side comes from the game,
not from the code table: its yard lines, the opponent's own code, or the next snap. Two kinds of row are the exception:
"left alone" (the game does not settle the code, so None) and "known misread" (the code stays wrong on purpose: "Kent"
is Kentucky, but it is also Kent State's abbreviation; 401404140's text names the wrong recovering team).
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
        (["OSU", "Ohio State", "Ohio State", "Buckeyes"], "home:20"),  # Ohio State's own abbreviation
        (["OKST", "Oklahoma State", "Oklahoma State", "Cowboys"], None),  # both schools' code
    ],
)
def test_misread_code_yields_to_the_opponents_own_spelling(home, side):
    """No published game pairs these schools, so the text is made up and the names are the payload's."""
    text = "rush for 4 yards to the OSU20"
    assert _read({"kind": "spot", "text": text, "home": home, "away": _OREGON_ST}) == side
    flipped = side and side.replace("home", "away")
    assert _read({"kind": "spot", "text": text, "home": _OREGON_ST, "away": home}) == flipped


_FLA = ["FLA", "Florida", "Florida", "Gators"]
_FSU = ["FSU", "Florida State", "Florida State", "Seminoles"]
_MICH = ["MICH", "Michigan", "Michigan", "Wolverines"]
_MSU = ["MSU", "Michigan State", "Michigan State", "Spartans"]


@pytest.mark.parametrize(("school", "state"), [(_FLA, _FSU), (_MICH, _MSU)], ids=["florida", "michigan"])
@pytest.mark.parametrize("ending", ["at the 39.", "Sam Hill at the 39."])
def test_a_school_and_its_state_school_are_told_apart(school, state, ending):
    """Made up, in the wording of 293320057 and 400547949: the short name is the short school, with "ST" it is not."""
    name = school[1].upper()
    for home, away, short, long in ((school, state, "home", "away"), (state, school, "away", "home")):
        for who, side in ((name, short), (f"{name} ST", long), (f"{name} STATE", long)):
            text = f"on-side kick recovered by {who} {ending}"
            assert _read({"kind": "recovery", "text": text, "home": home, "away": away}) == side, (who, home[1])


@pytest.mark.parametrize(
    ("opponent", "side"),
    [
        (["TEX", "Texas", "Texas", "Longhorns"], None),  # both schools' initials
        (["UTAH", "Utah", "Utah", "Utes"], "away:20"),  # the loose match still reads it as Utah
        (["UTEP", "UTEP", "UTEP", "Miners"], "home:20"),
    ],
)
def test_a_code_the_opponent_could_derive_is_not_exact(opponent, side):
    """Made up but for UTEP: "UT" is Tennessee's code only where the opponent's initials are other letters."""
    home = ["TENN", "Tennessee", "Tennessee", "Volunteers"]
    assert _read({"kind": "spot", "text": "rush for 4 yards to the UT20", "home": home, "away": opponent}) == side


def test_a_listed_recoverer_does_not_undo_the_interference():
    """400934561104849904: the box score lists the recoverer for Tulane, the penalized kicking team."""
    text = "fumbled, recovered by Tulan Donnie Lewis Jr. TULANE Penalty, kick catching interference (Devin Glenn)"
    home, away = ["TULN", "Tulane", "Tulane", "Green Wave"], ["ARMY", "Army", "Army", "Black Knights"]
    names = {f"{side}Team{k}": v for side, t in (("home", home), ("away", away)) for k, v in zip(_NAMES, t)}
    parse = m._recovery_sides_by_recoverer({m._norm_player_name("Donnie Lewis Jr."): "home"})
    assert parse({**names, "_clean_text": text}) == [None]
    assert parse({**names, "_clean_text": text.split(" TULANE")[0]}) == ["home"]


def test_a_run_that_spells_a_school_is_not_a_shorter_code():
    """Made up: no published row writes "PENALTY NC State", and "NC" alone is North Carolina."""
    home, away = ["UNC", "North Carolina", "North Carolina", "Tar Heels"], ["NCST", "NC State", "NC State", "Wolfpack"]
    for code, side in (("NC State", "away"), ("NC", "home")):
        assert _read({"kind": "foul", "text": f"PENALTY {code} Holding", "home": home, "away": away}) == side


def test_text_feature_spot_reads_a_misread_code():
    """2026, 401869952683: holding to the GSU17 leaves Georgia State 83 yards to go, where its next snap starts."""
    from sportsdataverse.cfb.cfb_text_features import _yards_to_endzone

    row = next(r for r in ROWS if r["id"] == "401869952683")
    names = {f"{side}Team{k}": v for side in ("home", "away") for k, v in zip(_NAMES, row[side])}
    assert _yards_to_endzone({**names, "_tok": "GSU", "_yd": 17, "start.pos_team.id": 2247, "homeTeamId": 2247}) == 83
