"""Offline tests for the ESPN tennis family: ``tennis_espn_parsers`` and the ``espn_tennis_*`` allowlist.

The payloads under ``fixtures/espn/tennis`` are real captures (its README names each URL and what was trimmed).
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.tennis import tennis_espn_parsers as tp
from tools.codegen import spec

FIXTURES = Path(__file__).parent / "fixtures" / "espn" / "tennis"
ENDPOINTS = Path(__file__).parent.parent / "tools" / "codegen" / "endpoints"


def _load(tour: str, name: str) -> dict:
    return json.loads((FIXTURES / tour / f"{name}.json").read_text(encoding="utf-8"))


#: parser -> (its schema, the capture it reads)
PARSERS = {
    tp.parse_tennis_scoreboard: (tp.TENNIS_SCOREBOARD_SCHEMA, "site-v2/scoreboard"),
    tp.parse_tennis_rankings: (tp.TENNIS_RANKINGS_SCHEMA, "site-v2/rankings"),
    tp.parse_tennis_tourschedule: (tp.TENNIS_TOURSCHEDULE_SCHEMA, "site-v2/tourschedule"),
    tp.parse_tennis_event: (tp.TENNIS_EVENT_SCHEMA, "core-v2/event"),
    tp.parse_tennis_matches: (tp.TENNIS_MATCHES_SCHEMA, "core-v2/event_competitions"),
    tp.parse_tennis_competitors: (tp.TENNIS_COMPETITORS_SCHEMA, "core-v2/event_competitors"),
    tp.parse_tennis_roster: (tp.TENNIS_ROSTER_SCHEMA, "core-v2/event_doubles_roster"),
    tp.parse_tennis_eventlog: (tp.TENNIS_EVENTLOG_SCHEMA, "core-v2/athlete_eventlog"),
    tp.parse_tennis_week_ranking: (tp.TENNIS_WEEK_RANKING_SCHEMA, "core-v2/season_week_ranking"),
    tp.parse_tennis_tournament_season: (tp.TENNIS_TOURNAMENT_SEASON_SCHEMA, "core-v2/tournament_season"),
}
_IDS = [p.__name__ for p in PARSERS]


#: The event-log captures are page 1 of 3 or 4; test_eventlog_warns_when_pages_are_left asserts the warning.
_PAGED = pytest.mark.filterwarnings("ignore:ESPN returned page 1 of:UserWarning")


@_PAGED
@pytest.mark.parametrize("tour", ["atp", "wta"])
@pytest.mark.parametrize("parser", PARSERS, ids=_IDS)
def test_every_parser_reads_both_tours(parser, tour):
    schema, name = PARSERS[parser]
    payload = _load(tour, name)
    df = parser(payload)
    assert df.height > 0
    assert df.schema == pl.Schema(schema)
    pdf = parser(payload, return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame)
    assert pdf.shape == df.shape
    assert list(pdf.columns) == list(schema)
    ids = [c for c, dtype in schema.items() if c.endswith("_id") and dtype == pl.Int64]
    assert ids and all(str(pdf[c].dtype) == "Int64" for c in ids)  # a null partner id must not turn ids to floats


@pytest.mark.parametrize("payload", [None, {}, [], "x", {"events": [None]}, {"items": [None, 3]}, {"seasons": "x"}])
@pytest.mark.parametrize("parser", PARSERS, ids=_IDS)
def test_empty_or_malformed_payload_is_zero_rows_with_schema(parser, payload):
    df = parser(payload)
    assert df.height == 0
    assert df.schema == pl.Schema(PARSERS[parser][0])


def _match(match_id: int, name: str = "scoreboard") -> dict:
    df = tp.parse_tennis_scoreboard(_load("atp", f"site-v2/{name}"))
    return df.filter(pl.col("match_id") == match_id).row(0, named=True)


def test_scoreboard_final_row():
    m = _match(182677)  # 2026 US Open men's final
    assert (m["event_id"], m["tournament_id"], m["season"], m["major"]) == ("189-2026", 189, 2026, True)
    assert (m["draw"], m["match_status"], m["completed"]) == ("mens-singles", "STATUS_FINAL", True)
    assert (m["player_1_id"], m["player_1_name"], m["player_1_seed"]) == (2375, "Alexander Zverev", 1)
    assert (m["player_2_id"], m["player_2_name"], m["player_2_seed"]) == (9250, "Ben Shelton", 8)
    assert (m["winner"], m["player_1_sets_won"], m["player_2_sets_won"]) == (1, 3, 1)
    assert (m["player_1_set_2"], m["player_1_set_2_tiebreak"]) == (7, 7)
    assert (m["player_2_set_2"], m["player_2_set_2_tiebreak"]) == (6, 2)
    assert m["player_1_set_1_tiebreak"] is None and m["player_1_set_5"] is None


def test_scoreboard_doubles_ids_and_names_are_in_the_same_order():
    m = _match(182906)  # 2026 US Open men's doubles final
    assert (m["player_2_id"], m["player_2_name"]) == (1627, "Kevin Krawietz")
    assert (m["player_2_partner_id"], m["player_2_partner_name"]) == (2695, "Tim Puetz")
    assert m["player_2_partner_country"] == "Germany"
    singles = _match(182677)
    assert singles["player_1_partner_id"] is None and singles["player_1_partner_name"] is None


@pytest.mark.parametrize("tour", ["atp", "wta"])
def test_scoreboard_set_columns_agree_with_espns_score_line(tour):
    """The set columns rebuild the games ESPN writes in ``score`` (winner first): two parts of the payload."""
    df = tp.parse_tennis_scoreboard(_load(tour, "site-v2/scoreboard"))
    checked = 0
    for m in df.filter(pl.col("match_status") != "STATUS_WALKOVER").iter_rows(named=True):
        won, lost = m["winner"], 3 - m["winner"]
        sets = [(m[f"player_{won}_set_{n}"], m[f"player_{lost}_set_{n}"]) for n in range(1, 6)]
        text = re.sub(r"\([^)]*\)", "", m["score"])
        assert re.findall(r"(\d+)-(\d+)", text) == [(str(a), str(b)) for a, b in sets if a is not None], m["score"]
        checked += 1
    assert checked >= 3


def test_scoreboard_walkover_and_retirement():
    walkover = _match(184769)
    assert (walkover["match_status"], walkover["winner"], walkover["completed"]) == ("STATUS_WALKOVER", 2, True)
    assert walkover["player_1_sets_won"] is None and walkover["player_1_set_1"] is None
    assert walkover["court"] is None  # ESPN sends "" for a match without a court
    retired = _match(184599)
    assert retired["match_status"] == "STATUS_RETIRED"
    # the unfinished third set is counted for neither side
    assert (retired["player_1_sets_won"], retired["player_2_sets_won"], retired["player_2_set_3"]) == (1, 1, 3)


def test_scoreboard_undecided_sides_have_null_ids():
    df = tp.parse_tennis_scoreboard(_load("atp", "site-v2/scoreboard_upcoming"))
    tbd = df.filter(pl.col("player_1_name") == "TBD")
    assert tbd.height == 2
    for col in ("player_1_id", "player_2_id", "player_1_partner_id", "winner", "score", "player_1_sets_won"):
        assert tbd[col].null_count() == 2, col
    assert tbd["time_valid"].to_list() == [False, False]
    assert tbd["completed"].to_list() == [False, False]


def test_a_bye_is_named_but_is_not_a_player():
    # ESPN sends this empty slot of the 2027 Brisbane draw as two sides, both id 0 and both order 1
    row = tp.parse_tennis_matches(_load("atp", "core-v2/event_competition_bye")).row(0, named=True)
    assert (row["match_id"], row["player_1_name"], row["player_1_id"]) == (187769, "Bye", None)
    assert (row["player_2_name"], row["player_2_id"], row["winner"]) == (None, None, None)


def test_scoreboard_carries_both_tours_draws():
    draws = set(tp.parse_tennis_scoreboard(_load("atp", "site-v2/scoreboard"))["draw"])
    assert draws == set(tp.TENNIS_DRAWS)


def test_core_matches_agree_with_the_scoreboard():
    keys = ["match_id", "draw", "round_id", "round", "winner", "score", "court", "player_1_id", "player_1_partner_id"]
    core = tp.parse_tennis_matches(_load("atp", "core-v2/event_competitions"))
    site = tp.parse_tennis_scoreboard(_load("atp", "site-v2/scoreboard"))
    both = core.select(keys).join(site.select(keys), on="match_id", suffix="_site")
    assert both.height == 3
    for col in keys[1:]:
        assert both[col].eq_missing(both[f"{col}_site"]).all(), col
    assert core["count"].unique().to_list() == [323]


def test_core_match_and_competitors_of_one_match():
    one = tp.parse_tennis_matches(_load("wta", "core-v2/event_competition"))
    assert one.height == 1
    assert one["count"].to_list() == [None]  # not a page
    sides = tp.parse_tennis_competitors(_load("wta", "core-v2/event_competitors"))
    assert sides["order"].to_list() == [1, 2]
    assert sides["player_id"].to_list() == [one["player_1_id"][0], one["player_2_id"][0]]
    assert sides.filter(pl.col("winner") == True)["order"].to_list() == one["winner"].to_list()
    single = tp.parse_tennis_competitors(_load("wta", "core-v2/event_competitor"))
    assert single.row(0) in sides.rows()


def test_matches_warn_when_pages_are_left():
    payload = {**_load("atp", "core-v2/event_competitions"), "pageCount": 3, "count": 700}
    with pytest.warns(UserWarning, match=r"page 1 of 3 \(5 of 700 matches\)"):
        df = tp.parse_tennis_matches(payload)
    assert df["page_count"].unique().to_list() == [3]


def test_eventlog_warns_when_pages_are_left():
    with pytest.warns(UserWarning, match=r"page 1 of 4 \(4 of 91 matches\)"):
        tp.parse_tennis_eventlog(_load("atp", "core-v2/athlete_eventlog"))


@_PAGED
def test_eventlog_puts_the_logs_own_player_first():
    payload = _load("atp", "core-v2/athlete_eventlog")  # athlete 9250
    item = payload["events"]["items"][0]
    ref = item["competitor"]["$ref"]
    for pair in ("2375-9250", "9250-2375"):
        item["competitor"]["$ref"] = ref.replace("/competitors/9250", f"/competitors/{pair}")
        row = tp.parse_tennis_eventlog(payload).row(0, named=True)
        assert (row["competitor_id"], row["player_id"], row["partner_id"]) == (pair, 9250, 2375)


@pytest.mark.parametrize("tour, ranking_id", [("atp", 1), ("wta", 2)])
def test_week_ranking_agrees_with_the_current_ranking(tour, ranking_id):
    # both captures are of the 2026-12-17 list
    cols = ["ranking_id", "rank", "previous_rank", "points", "trend", "player_id"]
    now = tp.parse_tennis_rankings(_load(tour, "site-v2/rankings"))
    week = tp.parse_tennis_week_ranking(_load(tour, "core-v2/season_week_ranking"))
    assert now.select(cols).equals(week.select(cols))
    assert now["ranking_id"].unique().to_list() == [ranking_id]
    assert now["rank"].to_list() == [1, 2, 3, 4, 5]


def test_tourschedule_champions():
    df = tp.parse_tennis_tourschedule(_load("atp", "site-v2/tourschedule"))
    row = df.filter(pl.col("event_id") == "970-2026").row(0, named=True)
    assert (row["tournament_id"], row["season"], row["location"]) == (970, 2026, "Brisbane, Australia")
    assert row["mens_singles_champion"] == "Daniil Medvedev"
    assert (row["mens_doubles_champion"], row["mens_doubles_champion_partner"]) == ("Francisco Cabral", "Lucas Miedler")
    assert row["womens_singles_champion"] is None  # the atp calendar lists the men's draws
    # defendingChampions sends the draw as text only ("Women's Singles"), and names both tours' champions
    assert row["womens_singles_defending_champion"] == "Aryna Sabalenka"
    assert row["womens_singles_defending_champion_id"] == 3038
    wta = tp.parse_tennis_tourschedule(_load("wta", "site-v2/tourschedule"))
    assert wta.filter(pl.col("event_id") == "970-2026")["womens_singles_champion"].to_list() == ["Aryna Sabalenka"]


def test_tournament_season_finalists_agree_with_the_finals():
    df = tp.parse_tennis_tournament_season(_load("atp", "core-v2/tournament_season"))
    assert set(df["draw"]) == set(tp.TENNIS_DRAWS)
    singles, doubles = _match(182677), _match(182906)
    for final in (singles, doubles):
        row = df.filter(pl.col("draw") == final["draw"]).row(0, named=True)
        assert (row["champion_id"], row["champion_partner_id"]) == (final["player_1_id"], final["player_1_partner_id"])
        assert (row["runner_up_id"], row["runner_up_partner_id"]) == (
            final["player_2_id"],
            final["player_2_partner_id"],
        )


def test_tennis_family_exposes_only_allowlisted_wrappers():
    import sportsdataverse.tennis as tennis

    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    row = next(lg for lg in cfg.leagues if lg.prefix == "tennis")
    names = {n for n in dir(tennis) if n.startswith("espn_tennis_")}
    assert len(names) == len(row.endpoints)
    assert {"espn_tennis_scoreboard", "espn_tennis_tourschedule", "espn_tennis_season_week_ranking"} <= names
    # ESPN has no tennis standings, summary, odds or point-by-point: no wrapper is generated for them
    assert not names & {
        "espn_tennis_standings",
        "espn_tennis_summary",
        "espn_tennis_game_odds",
        "espn_tennis_game_plays",
    }


def test_tennis_examples_carry_no_shared_placeholder_ids():
    import ast
    import inspect

    from sportsdataverse.tennis import tennis_espn_ext as ext

    for name, fn in inspect.getmembers(ext, inspect.isfunction):
        if not name.startswith("espn_tennis_"):
            continue
        call = re.search(r"Quick start::\s+(espn_tennis_\w+\(.*\))", fn.__doc__ or "")
        assert call, name
        kwargs = {k.arg: ast.literal_eval(k.value) for k in ast.parse(call.group(1), mode="eval").body.keywords}
        assert kwargs["league"] == "atp", name
        if "event_id" in kwargs:
            assert kwargs["event_id"] == "189-2026", name
        if "cid" in inspect.signature(fn).parameters:
            assert kwargs.get("cid") in {"182677", "182906"}, name  # the default, event_id, is no tennis match


def test_doubles_final_records_both_rosters_and_one_winning_side():
    raw = _load("atp", "site-v2/scoreboard")
    final = next(c for group in raw["events"][0]["groupings"] for c in group["competitions"] if c["id"] == "182906")
    match = tp.parse_tennis_scoreboard(raw).filter(pl.col("match_id") == int(final["id"]))
    assert match.height == 1
    row = match.row(0, named=True)
    for side in final["competitors"]:
        prefix = f"player_{side['order']}"
        assert [row[prefix + "_id"], row[prefix + "_partner_id"]] == [int(i) for i in side["id"].split("-")]
        assert [row[prefix + "_name"], row[prefix + "_partner_name"]] == [
            player["displayName"] for player in side["roster"]["athletes"]
        ]
        assert (row["winner"] == side["order"]) == side.get("winner", False)
