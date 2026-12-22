"""Offline tests for the ESPN motorsport family: ``racing_espn_parsers`` and the ``espn_racing_*`` allowlist.

The payloads under ``fixtures/espn/racing`` are real captures (its README names each URL and what was trimmed).
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.racing import racing_espn_parsers as rp
from tools.codegen import spec

FIXTURES = Path(__file__).parent / "fixtures" / "espn" / "racing"
ENDPOINTS = Path(__file__).parent.parent / "tools" / "codegen" / "endpoints"
SERIES = ["f1", "irl", "nascar-premier"]


def _load(series: str, name: str) -> dict:
    return json.loads((FIXTURES / series / f"{name}.json").read_text(encoding="utf-8"))


#: parser -> (its schema, the capture it reads); the two standings parsers add columns after their schema
PARSERS = {
    rp.parse_racing_scoreboard: (rp.RACING_SCOREBOARD_SCHEMA, "site-v2/scoreboard"),
    rp.parse_racing_results: (rp.RACING_RESULTS_SCHEMA, "core-v2/event"),
    rp.parse_racing_standings: (rp.RACING_STANDINGS_SCHEMA, "site-v2/standings"),
    rp.parse_racing_standings_table: (rp.RACING_STANDINGS_TABLE_SCHEMA, "core-v2/season_type_standing"),
}
_IDS = [p.__name__ for p in PARSERS]


@pytest.mark.parametrize("series", SERIES)
@pytest.mark.parametrize("parser", PARSERS, ids=_IDS)
def test_every_parser_reads_every_series(parser, series):
    schema, name = PARSERS[parser]
    payload = _load(series, name)
    df = parser(payload)
    assert df.height > 0
    assert list(df.schema.items())[: len(schema)] == list(pl.Schema(schema).items())
    assert set(df.dtypes[len(schema) :]) <= {pl.Float64()}
    pdf = parser(payload, return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame)
    assert pdf.shape == df.shape
    assert list(pdf.columns) == df.columns
    ids = [c for c, dtype in schema.items() if c.endswith("_id") and dtype == pl.Int64]
    assert ids and all(str(pdf[c].dtype) == "Int64" for c in ids)  # a null id must not turn ids to floats


@pytest.mark.parametrize(
    "payload", [None, {}, [], "x", {"events": [None]}, {"items": [None, 3]}, {"children": "x"}, {"standings": [None]}]
)
@pytest.mark.parametrize("parser", PARSERS, ids=_IDS)
def test_empty_or_malformed_payload_is_zero_rows_with_schema(parser, payload):
    df = parser(payload)
    assert df.height == 0
    assert df.schema == pl.Schema(PARSERS[parser][0])


def test_formula_1_weekend_is_one_row_per_driver_per_session():
    df = rp.parse_racing_scoreboard(_load("f1", "site-v2/scoreboard"))
    assert df["session"].unique(maintain_order=True).to_list() == ["FP1", "FP2", "FP3", "Qual", "Race"]
    race = df.filter(pl.col("session") == "Race")
    assert race["position"].to_list() == [1, 2, 3]
    assert race["laps"].to_list() == [58, 58, 58]
    assert race["event_name"][0] == "Etihad Airways Abu Dhabi Grand Prix"
    assert race["session_id"][0] != race["event_id"][0]


@pytest.mark.parametrize("series", ["irl", "nascar-premier"])
def test_one_race_series_reuse_the_event_id_and_label_no_session(series):
    df = rp.parse_racing_scoreboard(_load(series, "site-v2/scoreboard"))
    assert (df["session_id"] == df["event_id"]).all()
    assert df["session"].null_count() == df.height
    assert df.filter(pl.col("winner") == True)["position"].to_list() == [1]


def test_canceled_weekend_keeps_a_row_per_session():
    df = rp.parse_racing_scoreboard(_load("f1", "site-v2/scoreboard_canceled"))
    assert df.height == 5
    assert df["session_status"].unique().to_list() == ["STATUS_CANCELED"]
    assert not df["completed"].any()
    for col in ("position", "athlete_id", "athlete_name", "winner"):
        assert df[col].null_count() == 5, col


def test_finished_race_espn_flags_nobody_as_winner():
    df = rp.parse_racing_scoreboard(_load("nascar-premier", "site-v2/scoreboard_no_winner"))
    assert df["completed"].all()
    assert not df["winner"].any()
    assert df.filter(pl.col("position") == 1)["athlete_name"].to_list() == ["Denny Hamlin"]


@pytest.mark.parametrize("series", SERIES)
def test_core_results_agree_with_the_scoreboard(series):
    keys = ["session_id", "position", "athlete_id", "winner"]
    core = rp.parse_racing_results(_load(series, "core-v2/event_competitions"))
    site = rp.parse_racing_scoreboard(_load(series, "site-v2/scoreboard"))
    assert core.select(keys).equals(site.select(keys))
    assert core["session"].equals(site["session"])


def test_results_read_every_node_that_lists_drivers():
    event = rp.parse_racing_results(_load("f1", "core-v2/event"))
    race = event.filter(pl.col("session") == "Race")
    assert rp.parse_racing_results(_load("f1", "core-v2/event_competition")).equals(race)
    without_session = race.with_columns(
        pl.lit(None, pl.String).alias("session"), pl.lit(None, pl.String).alias("session_date")
    )
    assert rp.parse_racing_results(_load("f1", "core-v2/event_competitors")).equals(without_session)
    assert rp.parse_racing_results(_load("f1", "core-v2/event_competitor")).height == 1


def test_results_carry_the_grid_and_the_car():
    row = rp.parse_racing_results(_load("nascar-premier", "core-v2/event")).row(2, named=True)
    assert (row["position"], row["start_position"], row["athlete_id"]) == (3, 8, 4721)
    assert (row["vehicle_number"], row["manufacturer"], row["team"]) == ("24", "Chevrolet", "Hendrick Motorsports")
    assert (row["owner"], row["crew_chief"]) == ("Rick Hendrick", "Alan Gustafson")


def test_entered_driver_without_a_place_has_null_positions():
    df = rp.parse_racing_results(_load("nascar-secondary", "core-v2/event_competitors"))
    assert df.select("athlete_id", "position", "start_position").rows() == [(4803, None, None), (4601, 1, 8)]


def test_results_warn_when_pages_are_left():
    payload = {**_load("nascar-premier", "core-v2/event_competitors"), "pageCount": 2, "count": 40}
    with pytest.warns(UserWarning, match=r"page 1 of 2 \(3 of 40 rows\)"):
        rp.parse_racing_results(payload)


@pytest.mark.parametrize("series", SERIES)
def test_the_two_standings_agree(series):
    site = rp.parse_racing_standings(_load(series, "site-v2/standings")).filter(pl.col("athlete_id").is_not_null())
    core = rp.parse_racing_standings_table(_load(series, "core-v2/season_type_standing"))
    assert core.select("season", "table_id", "table", "athlete_id").equals(
        site.select("season", "table_id", "table", "athlete_id")
    )
    assert core["championship_pts"].to_list() == site["points"].to_list()
    assert core["rank"].to_list() == site["rank"].to_list() == [1, 2, 3, 4, 5]
    assert core["season_type"].unique().to_list() == [2]


def test_formula_1_race_columns_add_up_to_the_drivers_points():
    df = rp.parse_racing_standings(_load("f1", "site-v2/standings"))
    races = [c for c in df.columns if c.startswith("race_")]
    assert len(races) == 25
    drivers = df.filter(pl.col("table") == "Driver Standings")
    assert drivers.select(pl.sum_horizontal(races)).to_series().to_list() == drivers["points"].to_list()
    constructors = df.filter(pl.col("table") == "Constructor Standings")
    assert constructors["athlete_id"].null_count() == constructors.height
    assert constructors["team_name"].to_list()[:2] == ["Mercedes", "Ferrari"]


def test_only_nascar_fills_the_season_totals_of_the_site_standings():
    totals = ["wins", "poles", "top5", "top10"]
    nascar = rp.parse_racing_standings(_load("nascar-premier", "site-v2/standings"))
    assert nascar.select(totals).row(0) == (3, 0, 15, 21)
    indycar = rp.parse_racing_standings(_load("irl", "site-v2/standings"))
    assert all(indycar[c].null_count() == indycar.height for c in totals)
    assert not [c for c in indycar.columns if c.startswith("race_")]
    # the Core table has them for IndyCar too
    core = rp.parse_racing_standings_table(_load("irl", "core-v2/season_type_standing"))
    assert core.select("wins", "poles", "top5", "top10").row(0) == (6.0, 8.0, 12.0, 15.0)


def test_racing_family_exposes_only_allowlisted_wrappers():
    import sportsdataverse.racing as racing

    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    row = next(lg for lg in cfg.leagues if lg.prefix == "racing")
    names = {n for n in dir(racing) if n.startswith("espn_racing_")}
    assert len(names) == len(row.endpoints)
    assert {"espn_racing_scoreboard", "espn_racing_standings", "espn_racing_season_type_standing"} <= names
    # ESPN answers 404 for a racing summary and has no play-by-play or lap data
    assert not names & {"espn_racing_summary", "espn_racing_game_plays", "espn_racing_game_odds"}
