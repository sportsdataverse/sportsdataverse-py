"""Yahoo tennis matches: one row per match, checked against real Yahoo responses.

The bodies are in ``tests/fixtures/yahoo_shangrila/tennis`` (captured 2026-12-23; its README lists the calls). The
expected values are read off those bodies, not off the parser.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.providers.yahoo import yahoo_shangrila
from sportsdataverse.providers.yahoo.yahoo_tennis_parsers import (
    YAHOO_TENNIS_MATCHES_SCHEMA,
    parse_yahoo_tennis_matches,
)

FIXTURES = Path(__file__).parents[1] / "fixtures" / "yahoo_shangrila" / "tennis"
BODIES = {
    "matches_by_date_20260701": 5,
    "tournaments_by_date_20260701": 5,
    "tournament_wimbledon_2026": 12,
    "tournaments_by_date_20261014": 21,
    "tournament_wimbledon_2012": 0,
}


def _load(name: str) -> dict:
    return json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))


def _match(name: str, match_id: str) -> dict:
    return parse_yahoo_tennis_matches(_load(name)).row(by_predicate=pl.col("match_id") == match_id, named=True)


@pytest.mark.parametrize(("name", "rows"), BODIES.items())
def test_every_match_is_one_row_with_the_same_columns(name, rows):
    df = parse_yahoo_tennis_matches(_load(name))
    assert df.height == rows
    assert dict(df.schema) == YAHOO_TENNIS_MATCHES_SCHEMA
    assert df["match_id"].n_unique() == rows


def test_a_singles_match_reads_as_yahoo_sent_it():
    row = _match("matches_by_date_20260701", "ten.g.15753055")
    assert row["tournament_id"] == "65" and row["tournament_name"] == "Wimbledon"
    assert row["season"] == 2026 and row["level"] == "GRAND_SLAM"
    assert (row["event_id"], row["event_name"]) == ("ten.e.2179", "Men's Singles")
    assert (row["round"], row["match_status"], row["match_date"]) == ("Round of 64", "FINAL", "2026-07-01")
    assert (row["player_1_name"], row["player_2_name"]) == ("Stefanos Tsitsipas", "Novak Djokovic")
    assert row["player_2_id"] == "ten.p.1068" and row["winner"] == 2
    assert [row[f"player_1_set_{n}"] for n in range(1, 6)] == [3, 4, 2, None, None]
    assert [row[f"player_2_set_{n}"] for n in range(1, 6)] == [6, 6, 6, None, None]
    assert (row["player_1_sets_won"], row["player_2_sets_won"]) == (0, 3)
    assert row["player_1_partner_id"] is None and row["player_2_partner_name"] is None


def test_a_doubles_side_keeps_both_players_and_a_tiebreak_keeps_both_scores():
    row = _match("matches_by_date_20260701", "ten.g.15753081")
    assert (row["player_1_name"], row["player_1_partner_name"]) == ("Maximo Gonzalez", "Santiago Gonzalez")
    assert (row["player_2_name"], row["player_2_partner_name"]) == ("Thanasi Kokkinakis", "Aleksandar Kovacevic")
    assert (row["player_1_set_2"], row["player_2_set_2"]) == (6, 7)
    assert (row["player_1_set_2_tiebreak"], row["player_2_set_2_tiebreak"]) == (7, 9)
    assert row["player_1_set_1_tiebreak"] is None and row["winner"] == 2


def test_a_cancelled_match_has_no_winner_and_a_forfeited_one_has():
    cancelled = _match("tournament_wimbledon_2026", "ten.g.15752874")
    assert cancelled["match_status"] == "CANCELLED"
    assert cancelled["winner"] is None and cancelled["player_1_sets_won"] is None
    # Ugo Carabelli was two sets to one up, stopped at 0-3 in the fourth, and lost.
    stopped = _match("tournament_wimbledon_2026", "ten.g.15752884")
    assert stopped["match_status"] == "FORFEITED" and stopped["winner"] == 2
    assert (stopped["player_1_set_4"], stopped["player_2_set_4"]) == (0, 3)
    assert stopped["player_1_sets_won"] is None and stopped["player_2_sets_won"] is None


def test_the_two_by_date_calls_agree_on_every_match_they_share():
    """``tennisTournamentsByDate`` sends no sets-won count and a different event id key; the rows still match."""
    left = parse_yahoo_tennis_matches(_load("matches_by_date_20260701")).sort("match_id")
    right = parse_yahoo_tennis_matches(_load("tournaments_by_date_20260701")).sort("match_id")
    not_sent = ["tournament_start", "tournament_end", "venue_city", "venue_country", "season", "level", "event_name"]
    assert [c for c in left.columns if not left[c].equals(right[c])] == not_sent
    assert right.select(pl.col(not_sent).is_null().all()).row(0) == (True,) * len(not_sent)


def test_sets_won_counted_from_the_scores_equals_the_count_yahoo_sends():
    body = _load("tournament_wimbledon_2026")
    sent = parse_yahoo_tennis_matches(body)
    for tournament in body["data"]["tennisTournaments"]:
        for event in tournament["events"]:
            for match in event["matches"]:
                match["side1SetsWon"] = match["side2SetsWon"] = None
    counted = parse_yahoo_tennis_matches(body)
    finals = pl.col("match_status") == "FINAL"
    assert sent.filter(finals)["player_1_sets_won"].null_count() == 0
    assert counted.equals(sent)


def test_a_day_of_several_tournaments_keeps_them_apart():
    df = parse_yahoo_tennis_matches(_load("tournaments_by_date_20261014"))
    assert df["tournament_id"].n_unique() == 8
    assert df.group_by("tournament_id").agg(pl.col("tournament_name").n_unique())["tournament_name"].max() == 1


@pytest.mark.parametrize(
    "body", [None, {}, [], "x", {"data": None}, {"data": {"tennisTournaments": [{"events": [None, {"matches": 1}]}]}}]
)
def test_a_body_without_matches_gives_no_rows_and_every_column(body):
    df = parse_yahoo_tennis_matches(body)
    assert df.height == 0 and dict(df.schema) == YAHOO_TENNIS_MATCHES_SCHEMA


def test_pandas_output_has_the_same_rows_and_columns():
    pdf = parse_yahoo_tennis_matches(_load("tournament_wimbledon_2026"), return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame) and len(pdf) == 12
    assert list(pdf.columns) == list(YAHOO_TENNIS_MATCHES_SCHEMA)


@pytest.mark.parametrize(
    ("function", "body"),
    [
        ("yahoo_tennis_tournament", "tournament_wimbledon_2026"),
        ("yahoo_tennis_matches_by_date", "matches_by_date_20260701"),
        ("yahoo_tennis_tournaments_by_date", "tournaments_by_date_20261014"),
    ],
)
def test_the_three_match_functions_return_match_rows(monkeypatch, function, body):
    raw = _load(body)
    monkeypatch.setattr(yahoo_shangrila, "_get", lambda url, params=None, **kwargs: raw)
    wrapper = getattr(yahoo_shangrila, function)
    frame = wrapper()
    assert frame.schema == pl.Schema(YAHOO_TENNIS_MATCHES_SCHEMA)
    assert frame.height == BODIES[body]
    assert wrapper(return_parsed=False) is raw


def test_the_tournament_list_is_one_row_per_event(monkeypatch):
    raw = _load("tournaments_atp_2026")
    monkeypatch.setattr(yahoo_shangrila, "_get", lambda url, params=None, **kwargs: raw)
    events = raw["data"]["tennisTournaments"]
    frame = yahoo_shangrila.yahoo_tennis_tournaments(league_id="atp", season="2026")
    assert frame["match_type"].to_list() == [event["matchType"] for event in events]
    assert frame["gender"].to_list() == [event["gender"] for event in events]


def test_one_match_is_one_row_with_its_surface_and_no_statistics(monkeypatch):
    raw = _load("playbook_match_15753055")
    monkeypatch.setattr(yahoo_shangrila, "_get", lambda url, params=None, **kwargs: raw)
    frame = yahoo_shangrila.yahoo_playbook_tennis_match(game_id="ten.g.15753055")
    assert frame.height == 1
    # The docstring says Yahoo sends neither; if a new capture has them, the function has more to offer.
    assert not [c for c in frame.columns if "statistic" in c or "point_by_point" in c or "aces" in c]
