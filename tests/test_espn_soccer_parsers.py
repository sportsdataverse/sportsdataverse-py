"""Offline tests for the ESPN soccer parsers (payload-agnostic against captured fixtures)."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

FIX = Path(__file__).parent / "fixtures" / "espn" / "soccer"


def _load(slug: str, host: str, name: str) -> dict:
    return json.loads((FIX / slug / host / f"{name}.json").read_text(encoding="utf-8"))


def test_parse_soccer_scoreboard_returns_one_row_per_match():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_scoreboard

    payload = _load("eng.1", "site-v2", "scoreboard")
    df = parse_soccer_scoreboard(payload)
    assert isinstance(df, pl.DataFrame)
    expected = {"event_id", "date", "home_team", "away_team", "home_score", "away_score", "status"}
    assert expected <= set(df.columns), f"missing {expected - set(df.columns)}"
    assert df.height == len(payload.get("events", []))


@pytest.mark.parametrize("side", ["home", "away"])
def test_scoreboard_keeps_the_available_side(side):
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_scoreboard

    payload = _load("eng.1", "site-v2", "scoreboard")
    match = payload["events"][0]["competitions"][0]
    team = next(c for c in match["competitors"] if c["homeAway"] == side)
    match["competitors"] = [team]
    row = parse_soccer_scoreboard(payload).row(0, named=True)
    other = "away" if side == "home" else "home"
    assert row[f"{side}_team_id"] == int(team["team"]["id"])
    assert row[f"{side}_score"] == team["score"]
    assert row[f"{other}_team_id"] is None
    assert row[f"{other}_score"] is None


def test_parse_soccer_scoreboard_empty_payload_zero_rows():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_scoreboard

    df = parse_soccer_scoreboard({})
    assert isinstance(df, pl.DataFrame) and df.height == 0


def test_parse_soccer_scoreboard_pandas_flag():
    import pandas as pd
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_scoreboard

    out = parse_soccer_scoreboard(_load("eng.1", "site-v2", "scoreboard"), return_as_pandas=True)
    assert isinstance(out, pd.DataFrame)


def test_parse_soccer_standings_flattens_table_with_group_column():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_standings

    df = parse_soccer_standings(_load("eng.1", "site-v2", "standings"))
    assert isinstance(df, pl.DataFrame)
    assert {"team", "group"} <= set(df.columns)
    assert df.height >= 18  # 20 EPL clubs (>=18 tolerates a mid-season capture)
    assert any(c in df.columns for c in ("points", "rank", "games_played", "overall"))


def test_parse_soccer_standings_multi_group_mls_has_two_groups():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_standings

    df = parse_soccer_standings(_load("usa.1", "site-v2", "standings"))
    assert df["group"].n_unique() >= 2  # Eastern + Western conferences


def test_parse_soccer_standings_keeps_a_stat_first_seen_after_row_100():
    # polars infers a list-of-dicts schema from the first 100 rows: 2.0 dropped a later key, 2.2 raises.
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_standings

    payload = _load("eng.1", "site-v2", "standings")
    child = payload["children"][0]
    entries = child["standings"]["entries"]
    late = json.loads(json.dumps(entries[0]))
    late["stats"].append({"name": "lateStat", "value": 7})
    child["standings"]["entries"] = [entries[0]] * 100 + [late]
    payload["children"] = [child]

    df = parse_soccer_standings(payload)
    assert df.height == 101
    assert df["late_stat"].to_list() == [None] * 100 + [7]


def test_parse_soccer_standings_empty_zero_rows():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_standings

    assert parse_soccer_standings({}).height == 0


def test_parse_soccer_summary_dispatch_all_sections_returns_dict():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    out = parse_soccer_summary(_load("eng.1", "site-v2", "summary"))
    assert isinstance(out, dict)
    for sec in ("header", "lineups", "key_events", "team_stats"):
        assert sec in out and isinstance(out[sec], pl.DataFrame), sec


def test_parse_soccer_summary_dict_honors_return_as_pandas():
    import pandas as pd

    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    raw = _load("eng.1", "site-v2", "summary")
    frames = parse_soccer_summary(raw)
    out = parse_soccer_summary(raw, return_as_pandas=True)
    assert list(out) == list(frames)
    for sec, frame in frames.items():
        assert isinstance(out[sec], pd.DataFrame) and out[sec].shape == frame.shape, sec


def test_parse_soccer_summary_key_events_has_rows_and_columns():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    ke = parse_soccer_summary(_load("eng.1", "site-v2", "summary"), section="key_events")
    assert isinstance(ke, pl.DataFrame)
    assert {"type", "clock", "team_id"} <= set(ke.columns)
    assert ke.height >= 1


def test_parse_soccer_summary_lineups_one_row_per_player():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    lu = parse_soccer_summary(_load("eng.1", "site-v2", "summary"), section="lineups")
    assert {"athlete", "team_id", "starter"} <= set(lu.columns)
    assert lu.height >= 22


def test_parse_soccer_summary_unknown_section_returns_empty_frame():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    assert parse_soccer_summary(_load("eng.1", "site-v2", "summary"), section="nope").height == 0


def test_parse_soccer_summary_empty_payload():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    out = parse_soccer_summary({})
    assert isinstance(out, dict) and out["key_events"].height == 0


def test_parse_soccer_summary_remaining_sections_present():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    out = parse_soccer_summary(_load("eng.1", "site-v2", "summary"))
    for sec in ("commentary", "leaders", "standings", "head_to_head", "last_five", "game_info"):
        assert sec in out and isinstance(out[sec], pl.DataFrame), sec


def test_parse_soccer_summary_commentary_has_rows():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    c = parse_soccer_summary(_load("eng.1", "site-v2", "summary"), section="commentary")
    assert c.height >= 1 and "text" in c.columns


def test_summary_preserves_play_and_kick_order_with_partial_rows():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    payload = _load("uefa.champions", "site-v2", "summary")
    commentary, teams = payload["commentary"], payload["shootout"]
    commentary[0].pop("play", None)
    plays = [
        (item["sequence"], int(play_id) if (play_id := (item.get("play") or {}).get("id")) else None)
        for item in commentary
    ]
    kicks = [(int(team["id"]), int(shot["id"])) for team in teams for shot in team["shots"]]
    assert len(plays) == 155 and len(kicks) == 10
    commentary.insert(1, None)
    teams[0]["shots"].insert(1, None)
    teams.insert(1, None)
    frames = parse_soccer_summary(payload)
    assert frames["commentary"].select("sequence", "play_id").rows() == plays
    assert frames["shootout"].select("team_entry_id", "shot_id").rows() == kicks


def test_parse_soccer_summary_shootout_section_for_knockout():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    out = parse_soccer_summary(_load("uefa.champions", "site-v2", "summary"))
    assert "shootout" in out and isinstance(out["shootout"], pl.DataFrame)


def test_parse_soccer_teams_one_row_per_team():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_teams

    df = parse_soccer_teams(_load("eng.1", "site-v2", "teams"))
    assert {"team_id", "display_name", "abbreviation"} <= set(df.columns)
    assert df.height >= 18


def test_parse_soccer_team_roster_one_row_per_player():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_team_roster

    df = parse_soccer_team_roster(_load("eng.1", "site-v2", "team_roster"))
    assert isinstance(df, pl.DataFrame)
    assert "athlete_id" in df.columns or "id" in df.columns


def test_parse_soccer_teams_empty_zero_rows():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_teams

    assert parse_soccer_teams({}).height == 0


# --- W1: event coordinates + play details ----------------------------------

_COORD_COLS = [
    "field_position_x",
    "field_position_y",
    "field_position2_x",
    "field_position2_y",
    "goal_position_x",
    "goal_position_y",
]


def _summary(league: str) -> dict:
    return json.loads((FIX / league / "site-v2" / "summary.json").read_text(encoding="utf-8"))


def test_key_events_keep_coordinates_float64():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    ke = parse_soccer_summary(_summary("eng.1"), section="key_events")
    for c in _COORD_COLS + ["source_id", "source_description"]:
        assert c in ke.columns
    for c in _COORD_COLS:
        assert ke.schema[c] == pl.Float64
    # end location sits on the goal line (x = 0) with y > 0
    assert ke.filter(pl.col("field_position2_y") > 0).height >= 1


def test_key_events_penalty_spot_coordinates():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    found = 0
    for lg in ("eng.1", "uefa.champions"):
        ke = parse_soccer_summary(_summary(lg), section="key_events")
        pen = ke.filter(pl.col("type").str.starts_with("Penalty"))
        for r in pen.iter_rows(named=True):
            # ESPN's (0, 0) placeholder is kept faithfully; located ones sit on the spot.
            if r["field_position_x"] > 0:
                assert r["field_position_x"] == 0.23
                assert r["field_position_y"] == 0.5
                found += 1
    assert found >= 1


def test_commentary_play_block_columns():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    raw = _summary("eng.1")
    cm = parse_soccer_summary(raw, section="commentary")
    for c in ["play_id", "play_type", "team_name", "field_position_x", "athlete_id", "athlete_name"]:
        assert c in cm.columns
    assert cm.columns[:4] == ["sequence", "time_display", "time_value", "text"]
    with_play = [i for i in raw["commentary"] if i.get("play")]
    assert len(with_play) >= 70
    assert cm.filter(pl.col("play_id").is_not_null()).height == len(with_play)
    assert cm.filter(pl.col("play_id").is_null()).height == len(raw["commentary"]) - len(with_play)
    expected = sum(
        1 for i in with_play if (i["play"].get("fieldPositionX") or 0) > 0 or (i["play"].get("fieldPositionY") or 0) > 0
    )
    got = cm.filter((pl.col("field_position_x") > 0) | (pl.col("field_position_y") > 0)).height
    assert got == expected > 0


def test_key_events_and_commentary_coordinates_agree():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    raw = _summary("eng.1")
    ke = parse_soccer_summary(raw, section="key_events")
    cm = parse_soccer_summary(raw, section="commentary")
    j = ke.join(cm.drop_nulls("play_id"), left_on="id", right_on="play_id", suffix="_cm")
    assert j.height > 0
    for c in ("field_position_x", "field_position_y"):
        # ESPN's (0.0, 0.0) "no location" pairs are null in BOTH frames (rules/epl.yaml
        # epl-2009-espn-commentary-coverage-start); located values must agree exactly.
        assert (j[c].is_null() == j[c + "_cm"].is_null()).all()
        located = j.filter(pl.col(c).is_not_null())
        assert located.height > 0
        assert (located[c] == located[c + "_cm"]).all()


# -- era-aware fixes (EPL rule eras) ------------------------------------------------
def _commentary_payload() -> dict:
    return {
        "commentary": [
            {
                "sequence": 1,
                "text": "unlocated era row",
                "play": {
                    "id": "1",
                    "fieldPositionX": 0.0,
                    "fieldPositionY": 0.0,
                    "goalPositionX": 0.0,
                    "goalPositionY": 0.0,
                    "team": {"displayName": "Augsburg "},
                    "participants": [{"athlete": {"id": "9", "displayName": "Caiuby "}}],
                },
            },
            {
                "sequence": 2,
                "text": "located row",
                "play": {
                    "id": "2",
                    "fieldPositionX": 0.42,
                    "fieldPositionY": 0.0,
                    "goalPositionX": 0.51,
                    "goalPositionY": 0.33,
                    "team": {"displayName": "Augsburg"},
                    "participants": [{"athlete": {"id": "9", "displayName": "Caiuby"}}],
                },
            },
        ]
    }


def test_commentary_zero_pair_is_unlocated_not_a_position() -> None:
    """epl-2009-espn-commentary-coverage-start: ESPN's (0.0, 0.0) means 'no location'."""
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    df = parse_soccer_summary(_commentary_payload(), section="commentary").sort("sequence")
    assert df["field_position_x"].to_list() == [None, 0.42]
    assert df["field_position_y"].to_list() == [None, 0.0]  # a lone 0.0 beside a real x survives
    assert df["goal_position_x"].to_list() == [None, 0.51]
    assert df["goal_position_y"].to_list() == [None, 0.33]


def test_summary_names_are_stripped() -> None:
    """epl-2002-espn-athlete-names-trailing-space: 'Caiuby ' and 'Caiuby' are one player."""
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    df = parse_soccer_summary(_commentary_payload(), section="commentary")
    assert set(df["athlete_name"].to_list()) == {"Caiuby"}
    assert set(df["team_name"].to_list()) == {"Augsburg"}
    frames = parse_soccer_summary(_commentary_payload())
    assert set(frames["commentary"]["athlete_name"].to_list()) == {"Caiuby"}


# ---------------------------------------------------------------------------
# Rule-catalog era fixes: empty-detail warning (NWSL 2014-2018) + split-season tournament
# ---------------------------------------------------------------------------


def test_parse_soccer_summary_warns_when_match_detail_is_empty() -> None:
    import pytest

    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    # Real capture: NWSL 2016-07-01 (event 445418) -- a season ESPN lists but ships no detail
    # for (rules/nwsl.yaml#nwsl-2013-espn-season-coverage-start): header, team rows with no
    # statistics, rosters with no players, no keyEvents / commentary.
    payload = json.loads((FIX / "usa.nwsl" / "site-v2" / "summary_445418.json").read_text(encoding="utf-8"))
    with pytest.warns(UserWarning, match=r"event 445418 .*key_events, commentary, lineups are all empty"):
        frames = parse_soccer_summary(payload)
    assert frames["header"].height == 1
    assert frames["header"]["season_year"][0] == 2016
    assert frames["header"]["tournament"][0] is None
    assert all(frames[s].height == 0 for s in ("key_events", "commentary", "lineups"))


def test_parse_soccer_summary_populated_capture_does_not_warn() -> None:
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    # pytest.ini turns warnings into errors: a populated capture that warned would fail here.
    for league in ("eng.1", "usa.1", "uefa.champions"):
        frames = parse_soccer_summary(_summary(league))
        assert frames["key_events"].height > 0
        assert frames["header"]["tournament"][0] is None


def test_parse_soccer_scoreboard_tournament_from_season_slug() -> None:
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_scoreboard

    # Real Liga MX capture (?dates=20241110): season.slug == "torneo-apertura" on every event
    # (rules/ligamx.yaml#ligamx-1996-two-short-tournaments-per-season).
    payload = json.loads((FIX / "mex.1" / "site-v2" / "scoreboard_20241110.json").read_text(encoding="utf-8"))
    df = parse_soccer_scoreboard(payload)
    assert df.height == 3
    assert df["season_type"].to_list() == [12640] * 3
    assert df["season_slug"].to_list() == ["torneo-apertura"] * 3
    assert df["tournament"].to_list() == ["apertura"] * 3


def test_parse_soccer_scoreboard_tournament_null_for_single_tournament_leagues() -> None:
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_scoreboard

    for league in ("eng.1", "usa.1", "uefa.champions"):
        df = parse_soccer_scoreboard(_load(league, "site-v2", "scoreboard"))
        assert df["season_slug"].null_count() == 0
        assert df["tournament"].null_count() == df.height


def test_tournament_helper_reads_slugs_and_names() -> None:
    from sportsdataverse.soccer.soccer_espn_parsers import _tournament

    assert _tournament("torneo-clausura") == "clausura"
    assert _tournament("apertura-2024-quarterfinals") == "apertura"
    assert _tournament("Clausura 2025 - Finals") == "clausura"
    assert _tournament("2025-26 English Premier League") is None
    assert _tournament(None) is None


@pytest.mark.parametrize(
    "slug, name, final_round",
    [
        ("eng.1", "summary", False),
        ("usa.1", "summary", False),
        ("usa.nwsl", "summary_445418", False),
        ("uefa.champions", "summary", True),
    ],
)
def test_soccer_header_says_the_match_is_over(slug, name, final_round):
    """``is_final`` marks the competition's final, not a finished match: all four are over, one is a final."""
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    header = parse_soccer_summary(_load(slug, "site-v2", name), section="header")
    assert header["is_final"].item() is final_round
    assert header["status_state"].item() == "post"
    assert header["status_completed"].item() is True


# -- commentary rows, one real match per era (2005 and 2009 text only, 2023 and 2025 with coded plays) -----
@pytest.mark.parametrize(
    "event, starts, want",
    [
        ("192152", "Second yellow card to Phillip Cocu", ("red-card", 148, 12692, None)),
        ("192152", "Offside, PSV.", ("offside", 148, 76732, 69148)),  # the player caught, then the passer
        ("273103", "Goal!  1. FC Köln 0", ("goal", 268, 122356, 32709)),  # the "1." is not the score
        ("273103", "Substitution, 1. FC Köln.", ("substitution", 122, 102270, 121222)),
        ("659926", "Foul by Rafael Navarro", ("foul", 184, 288791, 231192)),
        ("659926", "Timothy Tillman (Los Angeles Football Club) wins", ("free-kick-won", 18966, 231192, 288791)),
        ("659926", "Corner,  Los Angeles Football Club.", ("corner-awarded", 18966, 238233, None)),
        ("401862584", "Foul by Ole Didrik Blomberg (Bodø/Glimt)", ("foul", 2980, 307798, 287025)),
    ],
)
def test_commentary_event_team_and_players_by_era(event, starts, want):
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    matches = json.loads((FIX / "commentary_by_era.json").read_text(encoding="utf-8"))
    summary = next(m["summary"] for m in matches if m["event"] == event)
    df = parse_soccer_summary(summary, section="commentary").filter(pl.col("text").str.starts_with(starts))
    assert df.select("event_slug", "team_id", "athlete_id", "athlete2_id").row(0) == want


@pytest.mark.parametrize(
    "event, starts, want",
    [  # event_slug, team_id, athlete_id, athlete_name, athlete2_id
        # the play is another event's: the player named in the text keeps the name and gets nobody else's id
        ("336157", "Foul by Jan Gunnar Solli", ("foul", 190, None, "Jan Gunnar Solli", None)),
        ("351996", "Second yellow card to Neto", ("red-card", 2735, None, "Neto", None)),
        ("359663", "Hand ball by Oscar Boniek", ("handball", 6077, None, "Oscar Boniek García", None)),
        ("760499", "Mohamed Salah (Egypt) wins", ("free-kick-won", 2620, 173896, "Mohamed Salah", None)),
        ("369822", "Goal!  Eintracht", ("goal", 3067, 128824, "Orhan Ademi", 137134)),  # "FC Schalke 04 0."
        ("273104", "Goal!  Borussia", ("goal", 124, 137655, "Lucas Barrios", 102200)),  # "VfL Bochum 1848 0."
        ("383254", "Penalty saved.", ("penalty---saved", 207, 68420, "Mauricio Pinilla", None)),
        ("383254", "Penalty missed.", ("penalty---missed", 205, 178487, "Willian", None)),
        ("760488", "Penalty missed! Still", ("penalty---missed", 2869, 323807, "Neil El Aynaoui", None)),
        ("761622", "Own Goal by Osaze", ("own-goal", 9727, 268731, "Osaze Urhoghide", None)),  # the side it helps
    ],
)
def test_commentary_with_another_events_play_or_odd_wording(event, starts, want):
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    matches = json.loads((FIX / "commentary_other_events_play.json").read_text(encoding="utf-8"))
    summary = next(m["summary"] for m in matches if m["event"] == event)
    df = parse_soccer_summary(summary, section="commentary").filter(pl.col("text").str.starts_with(starts))
    assert df.select("event_slug", "team_id", "athlete_id", "athlete_name", "athlete2_id").row(0) == want


@pytest.mark.parametrize(
    "text, names",
    [
        (
            "Substitution, D.C. United. Danny Cruz replaces Chris Pontius.",
            ("D.C. United", "Danny Cruz", "Chris Pontius"),
        ),
        ("Offside, D.C. United. Danny Cruz is caught offside.", ("D.C. United", "Danny Cruz", None)),
        ("Corner, St. Louis CITY SC. Conceded by Danny Cruz.", ("St. Louis CITY SC", "Danny Cruz", None)),
        (
            "Attempt saved. A B (C) shot is saved. Assisted by Frank Lampard from a direct free kick.",
            ("C", "A B", "Frank Lampard"),
        ),
        ("Attempt saved. Y. Hyon Hui (C) shot is saved. Assisted by K. Su Gyong.", ("C", "Y. Hyon Hui", "K. Su Gyong")),
    ],
)
def test_commentary_wording_names_club_and_players(text, names):
    from sportsdataverse.soccer.soccer_espn_parsers import _read_form

    said = _read_form(text)[0]
    assert (said["t"], said["p"], said.get("p2")) == names


def test_commentary_two_players_of_one_name_and_a_shared_first_name():
    from sportsdataverse.soccer.soccer_espn_parsers import _shares_name, parse_soccer_summary

    people = [{"athlete": {"id": i, "displayName": "Danilo"}} for i in ("5", "6")]
    row = {
        "text": "Danilo (FC Schalke 04) wins a free kick.",
        "play": {"type": {"type": "foul"}, "participants": people},
    }
    df = parse_soccer_summary({"commentary": [row]}, section="commentary")
    assert df.select("athlete_id", "athlete2_id").row(0) == (6, 5)  # the fouler is listed first
    assert _shares_name("Chris Durkin", "Christopher Durkin") and _shares_name("Nosa", "Nosa Igiebor")
    assert not _shares_name("Luis Suárez", "Luis García") and not _shares_name("Ángel Di María", "Marco Di Vaio")


def test_one_broken_entry_does_not_empty_a_section():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    row = {"text": "Foul by A B (C)."}
    for broken in (
        {"header": {"competitions": [None]}},
        {"header": {"competitions": [{"competitors": [None]}]}},
        {"header": "x"},
        {"rosters": [None, {"roster": [None, {"athlete": "x"}]}]},
        {"header": {"competitions": [{"competitors": [{"team": "x"}]}]}},
        {"commentary": [None, row]},
        {"rosters": [{"roster": [{"athlete": {"id": [1], "displayName": "Al Bo"}}]}]},
        *({"commentary": [{**row, "play": {key: "x"}}]} for key in ("type", "period", "clock", "team", "participants")),
        {"commentary": [{**row, "play": "x", "time": "12"}]},
        {"commentary": [{**row, "play": {"type": {"type": 7}, "participants": ["x", None]}}]},
    ):
        df = parse_soccer_summary({"commentary": [row], **broken}, section="commentary")
        assert df["athlete_name"].to_list() == ["A B"], broken
    player = {
        "athlete": {"id": "1", "displayName": "A B"},
        "stats": [None, {"name": "saves", "value": "-"}, {"name": "totalShots", "value": 2.0}],
    }
    df = parse_soccer_summary({"rosters": [{"team": {"id": "9"}, "roster": [player]}]}, section="lineups")
    assert df.select("saves", "total_shots").row(0) == (None, 2)
    df = parse_soccer_summary({"keyEvents": [{"id": "1", "participants": ["x"]}]}, section="key_events")
    assert df.height == 1


def _rows(rows: list, players: dict | None = None) -> list:
    """Parsed (slug, team, player id, second player id) of made-up (text, play, second) rows, Home (1) v Bodo/Glimt (2)."""
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    clubs = {"1": "Home", "2": "Bodo/Glimt"}
    summary = {
        "header": {
            "competitions": [{"competitors": [{"team": {"id": i, "displayName": n}} for i, n in clubs.items()]}]
        },
        "rosters": [
            {"team": {"id": club}, "roster": [{"athlete": {"id": i, "displayName": n}} for i, n in names]}
            for club, names in (players or {}).items()
        ],
        "commentary": [
            {"text": t, "time": {"value": at[0] if at else 60.0}, **({"play": p} if p else {})} for t, p, *at in rows
        ],
    }
    df = parse_soccer_summary(summary, section="commentary")
    return df.select("event_slug", "team_id", "athlete_id", "athlete2_id").rows()


def _play(kind: str, *people: tuple, play_id: str = "9") -> dict:
    return {
        "id": play_id,
        "type": {"type": kind},
        "participants": [{"athlete": {"id": i, "displayName": n}} for i, n in people],
    }


def test_commentary_half_and_delay_rows_take_nothing_from_another_events_play():
    foul = _play("foul", ("5", "Al Bo"), ("6", "Cy Di"))
    assert _rows([("Second Half begins Home 0, Bodo/Glimt 0.", foul)]) == [(None, None, None, None)]
    rows = [("Delay in match Ed Fo (Home) because of an injury.", foul)]
    assert _rows(rows, {"1": [("7", "Ed Fo")]}) == [("start-delay", 1, 7, None)]


_FOUL, _WON = "Foul by Al Bo (Home).", "Ed Fo (Bodo/Glimt) wins a free kick."
_BOTH = {"1": [("5", "Al Bo")], "2": [("7", "Ed Fo"), ("6", "Cy Di")]}


def test_commentary_foul_takes_the_other_player_from_the_row_beside_it():
    play = _play("foul", ("5", "Al Bo"), ("6", "Cy Di"))  # ESPN's play lists Cy Di, its text Ed Fo
    assert _rows([(_FOUL, play), (_WON, play)], _BOTH) == [("foul", 1, 5, 7), ("free-kick-won", 2, 7, 5)]
    assert _rows([(_FOUL, play, 60), (_WON, play, 62)], _BOTH)[0][3] == 7  # one play, seconds apart
    # a minute apart on one play they are two fouls, and so are rows seconds apart on two plays
    assert _rows([(_FOUL, play, 60), (_WON, play, 120)], _BOTH)[0][3] == 6
    assert _rows([(_FOUL, play, 60), (_WON, {**play, "id": "10"}, 62)], _BOTH)[0][3] == 6
    # both rows are about Home: not the two halves of one foul
    assert _rows([(_FOUL, play), ("Ed Fo (Home) wins a free kick.", play)], _BOTH)[0][3] == 6
    # no play joins these two rows
    assert [r[3] for r in _rows([(_FOUL, None), (_WON, None)], _BOTH)] == [None, None]
    # a row without a play beside the pair does not make it unclear (mex.1 2013, event 366767)
    rows = _rows([("Cy Di (Bodo/Glimt) wins a free kick.", None), (_FOUL, play), (_WON, play)], _BOTH)
    assert [r[3] for r in rows] == [None, 7, 5]
    # a foul play about two other people says nothing about who was fouled here
    assert _rows([(_FOUL, _play("foul", ("8", "Gu Ha"), ("6", "Cy Di")))], _BOTH) == [("foul", 1, 5, None)]
    twice = _play("foul", ("5", "Al Bo"), ("5", "Al Bo"))
    assert _rows([(_FOUL, twice)]) == [("foul", 1, 5, None)]
    hand = ("Hand ball by Al Bo (Home).", _play("handball", ("5", "Al Bo")))
    assert _rows([hand, (_WON, hand[1])], _BOTH) == [("handball", 1, 5, None), ("free-kick-won", 2, 7, 5)]


def test_commentary_fouls_on_one_play_pair_by_the_second():
    """usa.1 2013, event 359536: ESPN hangs a free kick of 1131 s on the play of a foul of 1314 s."""
    play = _play("foul", ("5", "Al Bo"), ("7", "Ed Fo"))
    earlier = ("Cy Di (Bodo/Glimt) wins a free kick.", play, 1131)
    rows = _rows([earlier, (_FOUL, play, 1314), (_WON, play, 1314)], _BOTH)
    assert [r[3] for r in rows] == [None, 7, 5]
    # three rows of one second: either free kick could be the foul's, so ESPN's play decides
    rows = _rows([(earlier[0], play, 1314), (_FOUL, play, 1314), (_WON, play, 1314)], _BOTH)
    assert [r[3] for r in rows] == [None, 7, 5]


def test_commentary_row_that_names_only_the_club_has_no_player():
    play = _play("foul", ("5", "Al Bo"), ("6", "Cy Di"))
    assert _rows([("(Bodo/Glimt) wins a free kick on the left wing.", play)]) == [("free-kick-won", 2, None, None)]


def test_commentary_player_of_the_other_club_is_not_the_one_named():
    away = {"2": [("6", "Al Bo"), ("8", "Pedro Silva")]}
    assert _rows([(_FOUL, None)], away)[0][2] is None
    listed = _play("foul", ("6", "Al Bo"))
    assert _rows([(_FOUL, listed)], away)[0][2] is None
    assert _rows([(_FOUL, listed)], {"1": [("5", "Al Bo")], **away})[0][2] == 5
    assert _rows([("Foul by Juan Silva (Home).", _play("foul", ("8", "Pedro Silva")))], away)[0][2] is None
    own = _play("foul", ("5", "Al Bo"), ("9", "Gu Ha"))  # a teammate is not who was fouled
    assert _rows([(_FOUL, own)], {"1": [("5", "Al Bo"), ("9", "Gu Ha")]})[0][3] is None
    # the assist is by the scorer's club, the paired player by the other one
    names = {"1": [("5", "Al Bo"), ("11", "Jo Ka")], "2": [("7", "Ed Fo"), ("12", "Jo Ka")]}
    goal = "Goal!  Home 1, Bodo/Glimt 0. Al Bo (Home) header. Assisted by Jo Ka with a cross."
    assert _rows([(goal, None)], names)[0][3] == 11
    play = _play("foul", ("5", "Al Bo"))
    assert _rows([(_FOUL, play), ("Jo Ka (Bodo/Glimt) wins a free kick.", play)], names)[0][3] == 12


def test_commentary_one_name_on_both_sides_and_one_player_listed_twice():
    players = {"1": [("5", "Al Bo"), ("5", "Al Bo")], "2": [("6", "Cy Di")]}
    assert _rows([("Foul by Al Bo (Home).", None)], players)[0][2] == 5
    players = {"1": [("5", "Al Bo")], "2": [("6", "Al Bo")]}
    rows = [
        ("Foul by Al Bo (Home).", None),
        ("Foul by Al Bo (Bodø/Glimt).", None),
        ("Corner, Home. Conceded by Al Bo.", None),
    ]
    assert [r[2] for r in _rows(rows, players)] == [5, 6, 6]
    assert _rows([rows[0]], {"1": [("5", "Al Bo"), ("6", "Al Bo")]})[0][2] is None  # two in one club


def test_commentary_spelling_settled_by_one_row_serves_the_others():
    rows = [
        ("Offside, Home. Sam Sarver is caught offside.", None),
        ("Attempt missed. Sam Sarver (Home) shot misses.", _play("shot-off-target", ("5", "Samuel Sarver"))),
    ]
    assert [r[2] for r in _rows(rows)] == [5, 5]


def test_commentary_spelling_is_reused_only_when_it_is_one_player_of_one_club():
    miss = "Attempt missed. {} ({}) shot misses."
    first = (miss.format("J. Silva", "Home"), _play("shot-off-target", ("5", "Joao Silva")))
    second = (miss.format("J. Silva", "Home"), _play("shot-off-target", ("6", "Jose Silva")))
    asked = ("Offside, Home. J. Silva is caught offside.", None)
    assert _rows([first, asked])[1][2] == 5
    assert _rows([first, second, asked])[2][2] is None
    assert _rows([first, ("Offside, Bodo/Glimt. J. Silva is caught offside.", None)])[1][2] is None
    # clubs of another match: nothing says the two are one club
    foreign = (miss.format("J. Silva", "Foo"), first[1])
    assert _rows([foreign, ("Offside, Bar. J. Silva is caught offside.", None)])[1][2] is None


@pytest.mark.parametrize(
    "text, play, want",
    [
        # the play's player counts only under a shared name and in a play of the row's kind
        ("Foul by Al Bo (Home).", _play("foul", ("5", "Cy Di")), ("foul", 1, None, None)),
        ("Foul by Al Bo (Home).", _play("corner-awarded", ("5", "Alan Bo")), ("foul", 1, None, None)),
        (
            "Attempt missed. Al Bo (Home) misses.",
            _play("free-kick", ("5", "Alan Bo")),
            ("shot-off-target", 1, 5, None),
        ),
        ("Attempt saved. Al Bo (Bodø/Glimt) saved.", None, ("shot-on-target", 2, None, None)),
        (
            "Penalty missed! Still Home 1, Bodø/Glimt 1! Al Bo (Home) misses.",
            None,
            ("penalty---missed", 1, None, None),
        ),
        (
            "Goal!  Home 1, Bodø/Glimt 0. Al Bo (Home) header.",
            _play("goal---header", ("5", "Al Bo")),
            ("goal---header", 1, 5, None),
        ),
        (
            "Delay over. They are ready to continue.",
            {"id": "9", "type": {"type": "end-delay"}},
            ("end-delay", None, None, None),
        ),
        (" Second Half begins Home 0, Bodo/Glimt 0.", _play("foul", ("5", "Al Bo")), (None, None, None, None)),
        ("Delay in match because of an injury (Home).", None, (None, None, None, None)),
        (
            "Al Bo crosses the ball",
            {**_play("cross", ("5", "Al Bo")), "team": {"displayName": "Home"}},
            ("cross", 1, 5, None),
        ),
    ],
)
def test_commentary_play_player_team_and_slug(text, play, want):
    assert _rows([(text, play)]) == [want]


def test_commentary_substitution_because_of_an_injury():
    from sportsdataverse.soccer.soccer_espn_parsers import _read_form

    said = _read_form("Substitution, Home. Al Bo replaces Cy Di because of an injury.")[0]
    assert (said["p"], said["p2"]) == ("Al Bo", "Cy Di")


def test_commentary_penalty_missed_with_the_score_in_between():
    from sportsdataverse.soccer.soccer_espn_parsers import _read_form

    said = _read_form("Penalty missed! Still Home 1, Bodø/Glimt 1! Al Bo (Home) misses.")[0]
    assert (said["p"], said["t"]) == ("Al Bo", "Home")


def test_key_events_second_player():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    goal = {"id": "1", **_play("goal", ("5", "Al Bo"), ("6", "Cy Di"))}
    df = parse_soccer_summary({"keyEvents": [goal, {"id": "2"}]}, section="key_events")
    assert df.select("athlete_id", "athlete2_id", "athlete2_name").rows() == [(5, 6, "Cy Di"), (None, None, None)]
    alone = parse_soccer_summary({"keyEvents": [{"id": "2"}]}, section="key_events")
    assert alone.schema["athlete2_id"] == pl.Int64  # not Null when no event has a second player


def test_missing_commentary_preserves_stoppage_time_and_play_links():
    from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary

    raw = _load("eng.1", "site-v2", "summary")
    items = raw["commentary"]
    items[len(items) // 2].pop("text", None)
    rows = parse_soccer_summary(raw, section="commentary")
    expected = [
        (
            i.get("sequence"),
            (i.get("time") or {}).get("displayValue"),
            int(i["play"]["id"]) if (i.get("play") or {}).get("id") is not None else None,
        )
        for i in items
    ]
    assert any("+" in str(t) for _, t, _ in expected)
    assert rows.select("sequence", "time_display", "play_id").rows() == expected
