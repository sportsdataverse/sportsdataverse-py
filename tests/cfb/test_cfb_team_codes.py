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


def _names(row):
    return {f"{side}Team{k}": v for side in ("home", "away") for k, v in zip(_NAMES, row[side])}


def _read(row):
    names = _names(row)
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


def _row(play_id):
    return next(r for r in ROWS if r["id"] == play_id)


def test_misread_code_yields_to_the_opponents_own_spelling():
    """Ohio State lists OSU. Oklahoma State and Oregon State share the same short code."""
    osu = _row("401012682101865401")["home"][0]
    assert m._token_side(osu, _names(_row("401012682101865401"))) == "home"
    assert m._token_side(osu, _names(_row("401112122101888001"))) is None


@pytest.mark.parametrize("play_id", ["293320057205", "400547949104965903"])
def test_a_school_and_its_state_school_are_told_apart(play_id):
    """The feed names Florida State and Michigan State as FLORIDA ST and MICHIGAN ST."""
    row = _row(play_id)
    token = row["text"].split("recovered by ")[1].split()[:2]
    assert token[1] == "ST"
    names = _names(row)
    school = m._squash_team(row[row["expected"]][1])
    assert school in m._school_spellings("".join(token))
    assert m._spelled_side("".join(token), names) == row["expected"]
    assert m._spelled_side(token[0], names) == ("away" if row["expected"] == "home" else "home")


@pytest.mark.parametrize(
    ("play_id", "side"),
    [
        ("40185670473", None),  # Tennessee and Texas share initials
        ("400548178101867401", None),  # Utah State starts with UT
        ("401012281101867403", "home"),  # UTEP has its own code in the same text
    ],
)
def test_a_code_the_opponent_could_derive_is_not_exact(play_id, side):
    """Check the UT code from the UTEP game against real Tennessee opponent lists."""
    token = _row("401012281101867403")["text"].split("PENALTY ")[1].split()[0]
    assert m._code_side(token, _names(_row(play_id))) == side


@pytest.mark.parametrize("play_id", ["401110859103944301", "322592348187"])
def test_interference_distinguishes_the_foul_from_the_recovery(play_id):
    """Arkansas and Rice were penalized. The receivers kept the ball in both games."""
    row = _row(play_id)
    text = row["text"]
    match = m._CATCH_INTERFERENCE_RE.search(text)
    assert match is not None
    assert m._interference_side(_names(row), text, match.start()) == "away"
    assert m._parse_recovery_sides({**_names(row), "_clean_text": text}) == ["home"]


def test_a_listed_recoverer_does_not_undo_the_interference():
    """400934561104849904: the box score lists the recoverer for Tulane, the penalized kicking team."""
    row = _row("400934561104849904")
    parse = m._recovery_sides_by_recoverer({m._norm_player_name("Donnie Lewis Jr."): "home"})
    assert parse({**_names(row), "_clean_text": row["text"]}) == [None]
    assert parse({**_names(row), "_clean_text": row["text"].split(" TULANE")[0]}) == ["home"]


@pytest.mark.parametrize("play_id", ["401856805171", "401234623103918306"])
def test_declined_kick_interference_keeps_the_recovery(play_id):
    row = _row(play_id)
    assert "declined" in row["text"]
    assert not m._CATCH_INTERFERENCE_RE.search(row["text"])
    assert _read(row) == row["expected"]


def test_a_run_that_spells_a_school_is_not_a_shorter_code():
    """The NC STATE recovery and the NC foul in the same matchup refer to opposite teams."""
    recovery = _row("303240153203")
    school = recovery["text"].split("recovered by ")[1].split(" at ")[0]
    foul = _row("400547801102867206")
    code = foul["text"].split("PENALTY ")[1].split()[0]
    assert m._penalty_run_side(school.split(), "prefix", _names(recovery)) == recovery["expected"]
    assert m._penalty_run_side([code], "prefix", _names(foul)) == foul["expected"]


def test_text_feature_spot_reads_a_misread_code():
    """2026, 401869952683: holding to the GSU17 leaves Georgia State 83 yards to go, where its next snap starts."""
    from sportsdataverse.cfb.cfb_text_features import _yards_to_endzone

    row = next(r for r in ROWS if r["id"] == "401869952683")
    names = {f"{side}Team{k}": v for side in ("home", "away") for k, v in zip(_NAMES, row[side])}
    assert _yards_to_endzone({**names, "_tok": "GSU", "_yd": 17, "start.pos_team.id": 2247, "homeTeamId": 2247}) == 83


def test_geo_is_settled_against_tech_and_southern_only():
    row = _row("400603925103935904")
    token = row["text"].split("recovered by ")[1].split()[0].upper()
    assert token not in m._team_alias_initialisms(row["home"][1])
    assert m._code_side(token, _names(row)) == "home"
    assert m._code_side(token, _names(_row("401403959101939201"))) == "home"


def test_interference_disposition_stops_at_the_next_penalty():
    row = _row("400935292104887407")
    assert row["text"].count("PENALTY") == 2
    assert not m._CATCH_INTERFERENCE_RE.search(row["text"])
    assert _read(row) == row["expected"]
