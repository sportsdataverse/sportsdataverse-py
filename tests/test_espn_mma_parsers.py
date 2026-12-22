"""Offline tests for the ESPN mixed martial arts family: ``mma_espn_parsers`` and the ``espn_mma_*`` allowlist.

The payloads under ``fixtures/espn/mma`` are real captures (its README names each URL and what was trimmed).
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.mma import mma_espn_parsers as mp
from tools.codegen import spec

FIXTURES = Path(__file__).parent / "fixtures" / "espn" / "mma"
ENDPOINTS = Path(__file__).parent.parent / "tools" / "codegen" / "endpoints"


def _load(promotion: str, name: str) -> dict:
    return json.loads((FIXTURES / promotion / f"{name}.json").read_text(encoding="utf-8"))


#: parser -> (its schema, the capture it reads)
PARSERS = {
    mp.parse_mma_scoreboard: (mp.MMA_SCOREBOARD_SCHEMA, "site-v2/scoreboard"),
    mp.parse_mma_bouts: (mp.MMA_BOUTS_SCHEMA, "core-v2/event_competitions"),
    mp.parse_mma_fights: (mp.MMA_FIGHTS_SCHEMA, "web-v3/athlete"),
    mp.parse_mma_record: (mp.MMA_RECORD_SCHEMA, "core-v2/athlete_record"),
    mp.parse_mma_scorecard: (mp.MMA_SCORECARD_SCHEMA, "core-v2/event_competitor_linescores"),
}
_IDS = [p.__name__ for p in PARSERS]


@pytest.mark.parametrize("promotion", ["ufc", "pfl"])
@pytest.mark.parametrize("parser", PARSERS, ids=_IDS)
def test_every_parser_reads_both_promotions(parser, promotion):
    schema, name = PARSERS[parser]
    if promotion == "pfl" and parser in (mp.parse_mma_scorecard, mp.parse_mma_record):
        pytest.skip("no PFL capture: ESPN answers 404 for scorecards, and a record is the same under either slug")
    payload = _load(promotion, name)
    df = parser(payload)
    assert df.height > 0
    assert df.schema == pl.Schema(schema)
    pdf = parser(payload, return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame)
    assert pdf.shape == df.shape
    assert list(pdf.columns) == list(schema)
    ids = [c for c, dtype in schema.items() if c.endswith("_id") and dtype == pl.Int64]
    assert ids and all(str(pdf[c].dtype) == "Int64" for c in ids)  # a null id must not turn ids to floats


@pytest.mark.parametrize(
    "payload", [None, {}, [], "x", {"events": [None]}, {"items": [None, 3]}, {"events": ["u"], "eventsMap": "x"}]
)
@pytest.mark.parametrize("parser", PARSERS, ids=_IDS)
def test_empty_or_malformed_payload_is_zero_rows_with_schema(parser, payload):
    df = parser(payload)
    assert df.height == 0
    assert df.schema == pl.Schema(PARSERS[parser][0])


def _bout(bout_id: int) -> dict:
    df = mp.parse_mma_scoreboard(_load("ufc", "site-v2/scoreboard"))
    return df.filter(pl.col("bout_id") == bout_id).row(0, named=True)


def test_scoreboard_decision_row():
    m = _bout(401913646)  # UFC 334 main event
    assert (m["event_id"], m["event_short_name"], m["season"]) == (600061400, "UFC 334", 2026)
    assert (m["fighter_1_id"], m["fighter_1_name"]) == (4426000, "Ciryl Gane")
    assert (m["fighter_2_id"], m["fighter_2_name"]) == (4049391, "Josh Hokit")
    assert (m["winner"], m["method"], m["scheduled_rounds"], m["end_round"], m["end_time"]) == (
        1,
        "decision",
        5,
        5,
        "5:00",
    )
    assert [m[f"fighter_1_judge_{n}"] for n in (1, 2, 3)] == [48, 48, 48]
    assert [m[f"fighter_2_judge_{n}"] for n in (1, 2, 3)] == [47, 47, 47]


@pytest.mark.parametrize(
    "bout_id, winner, method, end_round, end_time",
    [(401922645, 2, "submission", 1, "3:23"), (401931773, 2, "ko_tko", 1, "3:20")],
)
def test_scoreboard_finishes_have_no_scorecards(bout_id, winner, method, end_round, end_time):
    m = _bout(bout_id)
    assert (m["winner"], m["method"], m["end_round"], m["end_time"]) == (winner, method, end_round, end_time)
    assert all(m[f"fighter_{side}_judge_{n}"] is None for side in (1, 2) for n in (1, 2, 3))


def test_a_draw_has_scorecards_and_no_winner():
    m = _bout(401922640)  # Medić v Holland
    assert (m["completed"], m["winner"], m["method"]) == (True, None, None)
    assert m["fighter_1_judge_1"] is not None and m["fighter_2_judge_3"] is not None
    log = mp.parse_mma_fights(_load("ufc", "web-v3/athlete")).filter(pl.col("bout_id") == 401922640)
    assert log.select("result", "method", "opponent_id").rows() == [("D", "draw", m["fighter_1_id"])]


def test_pfl_bouts_have_no_method_or_judges():
    df = mp.parse_mma_scoreboard(_load("pfl", "site-v2/scoreboard"))
    assert df["winner"].null_count() == 0
    assert df["method"].null_count() == df.height
    assert df["fighter_1_judge_1"].null_count() == df.height
    # ESPN leaves the weight class of some PFL bouts out
    assert df["weight_class"].null_count() == 1


@pytest.mark.parametrize("promotion", ["ufc", "pfl"])
def test_core_bouts_agree_with_the_scoreboard(promotion):
    keys = ["event_id", "bout_id", "weight_class_id", "scheduled_rounds", "fighter_1_id", "fighter_2_id", "winner"]
    core = mp.parse_mma_bouts(_load(promotion, "core-v2/event_competitions"))
    site = mp.parse_mma_scoreboard(_load(promotion, "site-v2/scoreboard"))
    assert core.select(keys).equals(site.select(keys))
    assert core["venue_id"].equals(site["venue_id"])
    assert mp.parse_mma_bouts(_load(promotion, "core-v2/event")).equals(core)


def test_match_number_one_is_the_main_event():
    df = mp.parse_mma_bouts(_load("ufc", "core-v2/event_competitions"))
    main = df.filter(pl.col("match_number") == 1)
    assert main.select("bout_id", "card_segment", "round_seconds").rows() == [(401913646, "Main Card", 300)]
    assert mp.parse_mma_bouts(_load("ufc", "core-v2/event_competition")).equals(main)


def test_bouts_warn_when_pages_are_left():
    payload = {**_load("ufc", "core-v2/event_competitions"), "pageCount": 2, "count": 13}
    with pytest.warns(UserWarning, match=r"page 1 of 2 \(5 of 13 bouts\)"):
        mp.parse_mma_bouts(payload)


def test_scorecard_is_the_scoreboards_three_judges():
    m = _bout(401913646)
    df = mp.parse_mma_scorecard(_load("ufc", "core-v2/event_competitor_linescores"))  # Hokit, the loser
    assert df["judge"].to_list() == [1, 2, 3]
    assert df["score"].to_list() == [m[f"fighter_2_judge_{n}"] for n in (1, 2, 3)]
    assert df["total"].unique().to_list() == [df["score"].sum()]
    assert df["official_id"].n_unique() == 3


def test_fights_file_a_no_contest_under_d():
    df = mp.parse_mma_fights(_load("ufc", "web-v3/athlete"))
    assert df["athlete_name"].unique().to_list() == ["Kevin Holland"]
    assert df["event_date"].is_sorted(descending=True)
    row = df.filter(pl.col("method") == "no-contest").row(0, named=True)
    assert (row["result"], row["method_name"], row["league_id"], row["end_time"]) == ("D", "No Contest", 3321, "3:43")


def test_fights_unknown_clock_is_null():
    # ESPN sends "-" for the clock of some early bouts
    row = mp.parse_mma_fights(_load("ufc", "web-v3/athlete_no_clock")).row(0, named=True)
    assert (row["end_round"], row["end_time"], row["league_id"]) == (1, None, 3359)


def test_record_counts_add_up():
    row = mp.parse_mma_record(_load("ufc", "core-v2/athlete_record")).row(0, named=True)
    assert (row["athlete_id"], row["record_type"], row["record"]) == (4049391, "total", "10-1-0")
    assert row["record"] == f"{row['wins']}-{row['losses']}-{row['draws']}"
    assert (row["ko_tko_wins"], row["submission_wins"], row["title_losses"]) == (6, 3, 1)
    assert row["ko_tko_wins"] + row["submission_wins"] <= row["wins"]
    assert row["win_percentage"] == pytest.approx(row["wins"] / (row["wins"] + row["losses"]))


def test_mma_family_exposes_only_allowlisted_wrappers():
    import sportsdataverse.mma as mma

    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    row = next(lg for lg in cfg.leagues if lg.prefix == "mma")
    names = {n for n in dir(mma) if n.startswith("espn_mma_")}
    assert len(names) == len(row.endpoints)
    assert {"espn_mma_scoreboard", "espn_mma_game_competitions", "espn_mma_player_fights"} <= names
    # no summary (404), no standings (empty) and no rankings (frozen since 2021)
    assert not names & {"espn_mma_summary", "espn_mma_standings", "espn_mma_rankings"}
