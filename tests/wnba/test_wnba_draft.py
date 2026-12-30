"""Tests for sportsdataverse.wnba.wnba_draft and the NBA release helper that shares its parser."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_draft import helper_nba_draft
from sportsdataverse.wnba import espn_wnba_draft
from sportsdataverse.wnba.wnba_draft import helper_wnba_draft
from tests.conftest import skip_if_no_live

_ESPN_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "espn"

CORE_COLUMNS: set[str] = {
    "season",
    "round_number",
    "pick_number",
    "overall_pick",
    "team_id",
    "athlete_id",
    "athlete_display_name",
    "headshot_href",
    "link_web",
}


@skip_if_no_live
def test_espn_wnba_draft_returns_polars_by_default():
    df = espn_wnba_draft(season=2024)
    assert isinstance(df, pl.DataFrame)
    assert df.shape[0] > 0
    missing = CORE_COLUMNS - set(df.columns)
    assert not missing, f"missing columns: {missing}"
    assert df["season"].unique().to_list() == [2024]


@skip_if_no_live
def test_espn_wnba_draft_pandas_round_trip():
    import pandas as pd

    df = espn_wnba_draft(season=2024, return_as_pandas=True)
    assert isinstance(df, pd.DataFrame)
    assert len(df) > 0
    missing = CORE_COLUMNS - set(df.columns)
    assert not missing, f"missing columns: {missing}"


@skip_if_no_live
def test_espn_wnba_draft_raw_returns_dict():
    raw = espn_wnba_draft(season=2024, raw=True)
    assert isinstance(raw, dict)
    # ESPN modern endpoint inlines picks at the top level; legacy nests
    # under rounds[].picks. Accept either.
    assert "picks" in raw or "rounds" in raw


# --- offline: real ESPN 2024 payloads (tests/fixtures/espn/README.md) ---


def _draft_payload(league: str) -> dict:
    return json.loads((_ESPN_FIXTURES / f"draft_{league}.json").read_text(encoding="utf-8"))


def _pick(df: pl.DataFrame, overall: int, *cols: str) -> tuple:
    return df.filter(pl.col("overall_pick") == overall).select(*cols).row(0)


@pytest.mark.parametrize(("league", "rows"), [("wnba", 36), ("nba", 58)])
def test_release_helper_names_every_team_and_position(league: str, rows: int):
    """ESPN puts only ids on a pick; the names are in the payload's own ``teams[]`` / ``positions[]``."""
    helper = helper_wnba_draft if league == "wnba" else helper_nba_draft
    df = helper(_draft_payload(league), season=2024)
    assert df.height == rows
    filled = ["team_uid", "team_location", "team_name", "team_abbreviation", "team_display_name", "team_logo"]
    filled += ["team_short_display_name", "athlete_position_name", "athlete_position_abbreviation"]
    assert df.select(filled).null_count().row(0) == (0,) * len(filled)


def test_release_helper_reads_the_college_and_leaves_it_null_for_internationals():
    college = ("college_name", "college_short_name", "college_abbreviation")
    wnba = helper_wnba_draft(_draft_payload("wnba"), season=2024)
    assert _pick(wnba, 1, "athlete_display_name", "team_display_name", *college) == (
        "Caitlin Clark", "Indiana Fever", "Iowa", "Iowa", "IOWA"
    )  # fmt: skip
    # pick 9 is a French player: ESPN repeats the country in athlete.team
    assert _pick(wnba, 9, *college) == (None, None, None)
    assert wnba["college_name"].null_count() == 6

    nba = helper_nba_draft(_draft_payload("nba"), season=2024)
    assert _pick(nba, 1, "athlete_display_name", *college) == ("Zaccharie Risacher", None, None, None)
    assert _pick(nba, 9, "athlete_display_name", "team_abbreviation", *college) == (
        "Zach Edey", "MEM", "Purdue", "Purdue", "PUR"
    )  # fmt: skip


def test_release_helper_reads_a_college_that_is_only_a_reference():
    """hoopR-nba-raw adds the core API's prospect record to each pick; its college is a bare ``$ref``."""
    path = _ESPN_FIXTURES.parent / "nba_draft" / "espn_draft_2025_with_prospects.json"
    nba = helper_nba_draft(json.loads(path.read_text(encoding="utf-8")), season=2025)
    cols = ("athlete_first_name", "team_abbreviation", "college_id", "college_name", "college_abbreviation")
    assert _pick(nba, 1, *cols) == ("Cooper", "DAL", 150, "Duke", "DUKE")
    assert _pick(nba, 2, *cols) == ("Dylan", "SA", 164, "Rutgers", "RUTG")
    assert _pick(nba, 58, *cols) == ("Saliou", "CLE", None, None, None)


def test_release_helper_reads_the_trade_note():
    wnba = helper_wnba_draft(_draft_payload("wnba"), season=2024)
    assert _pick(wnba, 1, "pick_notes") == (None,)
    assert _pick(wnba, 8, "pick_notes") == ("From CHI via ATL and LAS",)


@pytest.mark.parametrize("helper", [helper_wnba_draft, helper_nba_draft])
def test_release_helper_refuses_another_years_draft(helper):
    """ESPN answers the current draft for a season parameter it ignores (``?year=``)."""
    league = "wnba" if helper is helper_wnba_draft else "nba"
    with pytest.raises(ValueError, match="draft payload is for 2024, not 2013"):
        helper(_draft_payload(league), season=2013)


def test_live_wrapper_names_the_team_position_and_school(monkeypatch):
    payload = _draft_payload("wnba")

    class _Response:
        status_code = 200
        text = json.dumps(payload)

        @staticmethod
        def json() -> dict:
            return payload

    monkeypatch.setattr(sys.modules["sportsdataverse.wnba.wnba_draft"], "download", lambda *a, **k: _Response())
    df = espn_wnba_draft(season=2024)
    named = ("team_abbreviation", "team_display_name", "athlete_position_name", "school_name", "school_abbreviation")
    assert _pick(df, 1, *named) == ("IND", "Indiana Fever", "Point Guard", "Iowa", "IOWA")
    assert df.select(named).null_count().row(0) == (0,) * len(named)


def test_mixed_rounds_and_flat_supplements_preserve_espn_pick_identity():
    from sportsdataverse.wnba.wnba_draft import _iter_pick_rows

    payload = _draft_payload("wnba")
    expected = helper_wnba_draft(payload, season=2024)
    picks = payload["picks"]
    assert [pick["overall"] for pick in picks if pick["pick"] in (1, 12)] == [1, 12, 13, 24, 25, 36]
    # Repartition the real draft. One traded selection occurs in both lists.
    payload["rounds"] = [{"number": n, "picks": [pick for pick in picks if pick["round"] == n]} for n in (1, 2)]
    payload["rounds"][1]["picks"][8] = {**picks[20], "teamId": None, "athlete": {}}
    payload["picks"] = [picks[20], *reversed(picks[24:])]
    assert payload["picks"][0]["traded"]
    live = list(_iter_pick_rows(payload, 2024))
    assert [(r["overall_pick"], r["round_number"], r["pick_number"], r["team_id"]) for r in live] == [
        (p["overall"], p["round"], p["pick"], int(p["teamId"])) for p in picks
    ]
    assert helper_wnba_draft(payload, season=2024).equals(expected)


def test_repeated_wnba_pick_cannot_silently_change_the_traded_team():
    from sportsdataverse.wnba.wnba_draft import _iter_pick_rows

    payload = _draft_payload("wnba")
    third, fourth = payload["picks"][2:4]
    assert third["traded"] and third["teamId"] != fourth["teamId"]
    payload["rounds"] = [{"number": 1, "picks": [{**third, "teamId": fourth["teamId"]}]}]
    with pytest.raises(ValueError, match="overall pick 3"):
        helper_wnba_draft(payload, season=2024)
    with pytest.raises(ValueError, match="overall pick 3"):
        list(_iter_pick_rows(payload, 2024))


def test_conflicting_alternative_athlete_ids_do_not_merge():
    from sportsdataverse.wnba.wnba_draft import _iter_pick_rows

    payload = _draft_payload("wnba")
    first, second = payload["picks"][:2]
    first["athlete"].pop("id")
    other = {**first["athlete"], "alternativeId": second["athlete"]["alternativeId"]}
    payload["rounds"] = [{"number": 1, "picks": [{**first, "athlete": other}]}]
    with pytest.raises(ValueError, match="overall pick 1"):
        list(_iter_pick_rows(payload, 2024))
