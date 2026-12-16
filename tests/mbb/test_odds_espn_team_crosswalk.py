"""``odds_espn_team_crosswalk``: The Odds API's college team names to ESPN ids, offline on the bundled crosswalk."""

from __future__ import annotations

import warnings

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


def test_inputs() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert odds_espn_team_crosswalk("Duke Blue Devils").height == 1  # one name, not its letters
        assert odds_espn_team_crosswalk(pl.Series(["Duke Blue Devils"]), return_as_pandas=True).shape == (1, 4)
        assert odds_espn_team_crosswalk([]).schema == xw._ODDS_SCHEMA
    with pytest.raises(ValueError, match="league must be one of"):
        odds_espn_team_crosswalk(["Duke Blue Devils"], "nba")
