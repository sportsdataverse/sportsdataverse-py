"""``odds_espn_team_crosswalk``: The Odds API's college team names to ESPN ids, offline on the bundled crosswalk."""

from __future__ import annotations

import warnings

import pandas as pd
import polars as pl
import pytest

import sportsdataverse.mbb.mbb_ncaa_espn_crosswalk as xw
from sportsdataverse.mbb import odds_espn_team_crosswalk


@pytest.fixture(autouse=True)
def _offline(monkeypatch):
    monkeypatch.setattr(xw, "_release_crosswalk", lambda league: None)


def _ids(*names: str, league: str = "mbb") -> dict:
    return dict(odds_espn_team_crosswalk(names, league).select("odds_team", "espn_team_id").iter_rows())


def test_look_alike_schools_stay_apart() -> None:
    """Names as the feed writes them, with the ESPN ids of the games those teams played."""
    want = {
        "Miami Hurricanes": 2390,
        "Miami (OH) RedHawks": 193,
        "USC Trojans": 30,
        "South Carolina Gamecocks": 2579,
        "South Carolina St Bulldogs": 2569,
        "South Carolina Upstate Spartans": 2908,
        "Saint Mary's Gaels": 2608,
        "Mt. St. Mary's Mountaineers": 116,
        "St. Francis (PA) Red Flash": 2598,
        "St. Francis BKN Terriers": 2597,
        "Loyola (Chi) Ramblers": 2350,
        "Loyola (MD) Greyhounds": 2352,
        "Loyola Marymount Lions": 2351,
        "CSU Northridge Matadors": 2463,
        "CSU Fullerton Titans": 2239,
        "CSU Bakersfield Roadrunners": 2934,
        "Colorado St Rams": 36,
        "UT-Arlington Mavericks": 250,
        "UTSA Roadrunners": 2636,
        "Tenn-Martin Skyhawks": 2630,
        "San Diego Toreros": 301,
        "San Diego St Aztecs": 21,
        "UC San Diego Tritons": 28,
        "Boston Univ. Terriers": 104,
        "Boston College Eagles": 103,
        "Mississippi St Bulldogs": 344,
        "Miss Valley St Delta Devils": 2400,
    }
    assert _ids(*want) == want


def test_a_renamed_school_keeps_its_id() -> None:
    pairs = [
        ("IUPUI Jaguars", "IU Indy Jaguars"),
        ("Dixie State Trailblazers", "Utah Tech Trailblazers"),
        ("Houston Baptist Huskies", "Houston Christian Huskies"),
        ("Texas A&M-Commerce Lions", "East Texas A&M Lions"),
        ("George Washington Colonials", "GW Revolutionaries"),
        ("Valparaiso Crusaders", "Valparaiso Beacons"),
        ("LIU Brooklyn Blackbirds", "LIU Sharks"),
    ]
    for old, new in pairs:
        ids = _ids(old, new)
        assert ids[old] is not None and ids[old] == ids[new], (old, new, ids)


#: Every aliased name with the ESPN team that met its opponents on its dates (2020-21 to 2026-12-15 schedules).
ALIASED = {
    "Albany Great Danes": 399,  # UAlbany Great Danes
    "Appalachian St Mountaineers": 2026,  # App State Mountaineers
    "Arkansas-Little Rock Trojans": 2031,  # Little Rock Trojans
    "Army Knights": 349,  # Army Black Knights
    "Boston Univ. Terriers": 104,  # Boston University Terriers
    "CSU Bakersfield Roadrunners": 2934,  # Cal State Bakersfield Roadrunners
    "CSU Fullerton Titans": 2239,  # Cal State Fullerton Titans
    "CSU Northridge Matadors": 2463,  # Cal State Northridge Matadors
    "Cal Baptist Lancers": 2856,  # California Baptist Lancers
    "Central Connecticut St Blue Devils": 2115,  # Central Connecticut Blue Devils
    "Dixie State Trailblazers": 3101,  # Utah Tech Trailblazers
    "Florida Int'l Golden Panthers": 2229,  # Florida International Panthers
    "Fort Wayne Mastodons": 2870,  # Purdue Fort Wayne Mastodons
    "GW Revolutionaries": 45,  # George Washington Revolutionaries
    "Gardner-Webb Bulldogs": 2241,  # Gardner-Webb Runnin' Bulldogs
    "George Washington Colonials": 45,  # George Washington Revolutionaries
    "Grambling St Tigers": 2755,  # Grambling Tigers
    "Grand Canyon Antelopes": 2253,  # Grand Canyon Lopes
    "Houston Baptist Huskies": 2277,  # Houston Christian Huskies
    "IU Indy Jaguars": 85,  # IU Indianapolis Jaguars
    "IUPUI Jaguars": 85,  # IU Indianapolis Jaguars
    "LIU Brooklyn Blackbirds": 112358,  # Long Island University Sharks
    "LIU Sharks": 112358,  # Long Island University Sharks
    "Long Beach St 49ers": 299,  # Long Beach State Beach
    "Loyola (Chi) Ramblers": 2350,  # Loyola Chicago Ramblers
    "Loyola (MD) Greyhounds": 2352,  # Loyola Maryland Greyhounds
    "Massachusetts Minutewomen": 113,  # Massachusetts Minutemen
    "McNeese Cowgirls": 2377,  # McNeese Cowboys
    "Mcneese St Mcneese": 2377,  # McNeese Cowboys
    "Miss Valley St Delta Devilettes": 2400,  # Mississippi Valley State Delta Devils
    "Miss Valley St Delta Devils": 2400,  # Mississippi Valley State Delta Devils
    "Mt. St. Mary's Mountaineers": 116,  # Mount St. Mary's Mountaineers
    "N Colorado Bears": 2458,  # Northern Colorado Bears
    "New Orleans Privateers": 2443,  # LSU New Orleans Privateers
    "Nicholls St Colonels": 2447,  # Nicholls Colonels
    "Oklahoma St Cowgirls": 197,  # Oklahoma State Cowboys
    "Prairie View Panthers": 2504,  # Prairie View A&M Panthers
    "SE Missouri St Redhawks": 2546,  # Southeast Missouri State Redhawks
    "Sam Houston St Bearkats": 2534,  # Sam Houston Bearkats
    "Seattle Redhawks": 2547,  # Seattle U Redhawks
    "St. Francis BKN Terriers": 2597,  # St. Francis Brooklyn Terriers
    "St. Thomas (MN) Tommies": 2900,  # St. Thomas Tommies
    "Tenn-Martin Skyhawks": 2630,  # UT Martin Skyhawks
    "Texas A&M-CC Islanders": 357,  # Texas A&M-Corpus Christi Islanders
    "Texas A&M-Commerce Lions": 2837,  # East Texas A&M Lions
    "UMKC Kangaroos": 140,  # Kansas City Roos
    "Valparaiso Crusaders": 2674,  # Valparaiso Beacons
    "Wyoming Cowgirls": 2751,  # Wyoming Cowboys
}


def test_every_alias_is_the_team_that_played() -> None:
    assert {xw.normalize_college_team(n) for n in ALIASED} == set(xw._ODDS_TEAM_ALIASES)
    df = odds_espn_team_crosswalk(ALIASED)
    assert dict(df.select("odds_team", "espn_team_id").iter_rows()) == ALIASED
    assert df["match_method"].unique().to_list() == ["alias"]


@pytest.mark.parametrize("league", ["mbb", "wbb"])
def test_every_alias_is_needed_and_points_at_a_team(league) -> None:
    """An alias whose name ESPN adopts is dead weight, and one that then disagrees would make the name ambiguous."""
    teams = xw.ncaa_espn_team_crosswalk(league).drop_nulls("espn_team_id")
    keys = {xw.normalize_college_team(n) for n in teams["espn_display_name"]}
    assert set(xw._ODDS_TEAM_ALIASES.values()) <= set(teams["espn_team_id"])
    assert not set(xw._ODDS_TEAM_ALIASES) & keys
    assert all(xw.normalize_college_team(k) == k for k in xw._ODDS_TEAM_ALIASES)  # else the key can never be looked up


def test_womens_names() -> None:
    assert _ids("Oklahoma St Cowgirls", "Wyoming Cowgirls", "UConn Huskies", league="wbb") == {
        "Oklahoma St Cowgirls": 197,
        "Wyoming Cowgirls": 2751,
        "UConn Huskies": 41,
    }
    with pytest.warns(UserWarning, match="no ESPN wbb team id"):  # VMI has no women's team
        assert _ids("VMI Keydets", league="wbb") == {"VMI Keydets": None}


def test_an_unknown_name_is_kept_and_warned_about() -> None:
    with pytest.warns(UserWarning, match=r"1 name\(s\): 'Miami' \(unmatched\)"):
        df = odds_espn_team_crosswalk(["Duke Blue Devils", "Miami", "Duke Blue Devils"])
    assert df.rows() == [("Duke Blue Devils", 150, "Duke Blue Devils", "exact"), ("Miami", None, None, "unmatched")]
    assert df.schema == xw._ODDS_SCHEMA


def test_a_name_two_teams_share_is_ambiguous(monkeypatch) -> None:
    monkeypatch.setitem(xw._ODDS_TEAM_ALIASES, "duke blue devils", 153)
    with pytest.warns(UserWarning, match="ambiguous"):
        df = odds_espn_team_crosswalk(["Duke Blue Devils"])
    assert df.rows() == [("Duke Blue Devils", None, None, "ambiguous")]


@pytest.mark.parametrize("dtype", ["object", "string"])
def test_a_missing_name_in_pandas_stays_missing(dtype) -> None:
    names = pd.Series(["Duke Blue Devils", None, float("nan")], dtype=dtype)
    with pytest.warns(UserWarning, match="1 name"):
        df = odds_espn_team_crosswalk(names)
    assert df.rows() == [("Duke Blue Devils", 150, "Duke Blue Devils", "exact"), (None, None, None, "unmatched")]
    with pytest.warns(UserWarning, match="1 name"):
        ids = odds_espn_team_crosswalk(names, return_as_pandas=True)["espn_team_id"]
    assert str(ids.dtype) == "Int32"  # a missing id must not turn the others into floats


def test_inputs() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert odds_espn_team_crosswalk("Duke Blue Devils").height == 1  # one name, not its letters
        assert odds_espn_team_crosswalk(pl.Series(["Duke Blue Devils"]), return_as_pandas=True).shape == (1, 4)
        assert odds_espn_team_crosswalk([]).schema == xw._ODDS_SCHEMA
    with pytest.raises(ValueError, match="league must be one of"):
        odds_espn_team_crosswalk(["Duke Blue Devils"], "nba")
    for bad in (
        [b"Duke Blue Devils"],
        [("Duke Blue Devils", "UConn Huskies")],
        pl.DataFrame({"t": ["Duke Blue Devils"]}),
    ):
        with pytest.raises(TypeError, match="must hold team names"):
            odds_espn_team_crosswalk(bad)
