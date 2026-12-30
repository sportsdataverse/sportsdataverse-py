import json
from pathlib import Path
import polars as pl
from sportsdataverse.nba.nba_stats_parsers import parse_nba_stats_result_sets

FIX = Path(__file__).parent / "fixtures"


def _load(name):
    return json.loads((FIX / name).read_text(encoding="utf-8"))


def test_parse_single_result_set_to_polars():
    raw = _load("cap_leaguedashplayerstats_nba.json")
    df = parse_nba_stats_result_sets(raw, result_set="LeagueDashPlayerStats")
    assert isinstance(df, pl.DataFrame)
    assert df.height > 0
    assert "player_id" in df.columns and "player_name" in df.columns


def test_explicit_result_sets_win_over_alternative_envelopes():
    """A response with more than one recognized shape must not replace the requested table."""
    raw = _load("cap_leaguedashplayerstats_nba.json")
    career = _load("cap_playercareerstats_nba.json")
    result = parse_nba_stats_result_sets({**raw, "resultSet": career["resultSets"]})
    expected = parse_nba_stats_result_sets(raw)
    assert result.equals(expected)


def test_parse_all_result_sets_returns_dict():
    raw = _load("cap_playercareerstats_nba.json")
    out = parse_nba_stats_result_sets(raw)
    assert isinstance(out, dict)
    assert "SeasonTotalsRegularSeason" in out
    assert isinstance(out["SeasonTotalsRegularSeason"], pl.DataFrame)


def test_parse_highs_stats_value_renamed_to_stat_value():
    # The capture's SeasonHighs / CareerHighs use the older layout (no GAME_ID,
    # STATS_VALUE); the parser emits the documented ``stat_value`` either way.
    out = parse_nba_stats_result_sets(_load("cap_playercareerstats_nba.json"))
    for name in ("SeasonHighs", "CareerHighs"):
        df = out[name]
        assert df.height == 1
        assert "stat_value" in df.columns
        assert "stats_value" not in df.columns
        assert df["stat_value"].null_count() == 0


def test_parse_highs_keeps_both_spellings_when_both_sent():
    raw = {
        "resultSets": [
            {"name": "SeasonHighs", "headers": ["STAT", "STAT_VALUE", "STATS_VALUE"], "rowSet": [["PTS", 30, 31]]},
            {"name": "NextGame", "headers": ["GAME_ID", "STATS_VALUE"], "rowSet": []},
        ]
    }
    out = parse_nba_stats_result_sets(raw)
    assert out["SeasonHighs"].columns == ["stat", "stat_value", "stats_value"]
    assert out["SeasonHighs"].row(0) == ("PTS", 30, 31)
    assert out["NextGame"].columns == ["game_id", "stat_value"]
    assert out["NextGame"].height == 0


def test_parse_empty_payload_zero_row_frame():
    df = parse_nba_stats_result_sets({}, result_set="X")
    assert isinstance(df, pl.DataFrame) and df.height == 0


def test_return_as_pandas():
    import pandas as pd

    raw = _load("cap_leaguedashplayerstats_wnba.json")
    df = parse_nba_stats_result_sets(raw, result_set="LeagueDashPlayerStats", return_as_pandas=True)
    assert isinstance(df, pd.DataFrame)


def test_parse_empty_payload_no_result_set_zero_row_frame():
    df = parse_nba_stats_result_sets({})  # no result_set, zero sets
    assert isinstance(df, pl.DataFrame) and df.height == 0


def test_parse_shotlocations_nested_headers():
    # leaguedash*shotlocations ship resultSets as a dict with 2-level (grouped) headers;
    # the parser must flatten them into composite columns with real rows.
    raw = _load("cap_shotlocations_nba.json")
    df = parse_nba_stats_result_sets(raw)
    assert isinstance(df, pl.DataFrame)
    assert df.height == 2
    assert "player_id" in df.columns
    assert any(c.startswith("less_than_5_ft_fgm") for c in df.columns)  # grouped + snake-cased


def test_parse_scoreboardv3_game_feed():
    # scoreboardv3 has no resultSets envelope — one row per game from scoreboard.games.
    raw = _load("cap_scoreboardv3_nba.json")
    df = parse_nba_stats_result_sets(raw)
    assert isinstance(df, pl.DataFrame)
    assert df.height == 2
    assert any(c.startswith("hometeam") for c in df.columns)
    assert any(c.startswith("awayteam") for c in df.columns)


def test_parse_single_set_without_name_returns_frame():
    raw = _load("cap_leaguedashplayerstats_nba.json")  # exactly one result-set
    df = parse_nba_stats_result_sets(raw)  # no result_set -> single-frame short-circuit
    assert isinstance(df, pl.DataFrame) and df.height > 0


def test_parse_multi_set_return_as_pandas():
    import pandas as pd

    raw = _load("cap_playercareerstats_nba.json")  # 14 result-sets
    out = parse_nba_stats_result_sets(raw, return_as_pandas=True)
    assert isinstance(out, dict)
    assert all(isinstance(v, pd.DataFrame) for v in out.values())


def test_parse_ragged_rows_returns_zero_row_frame():
    raw = {"resultSets": [{"name": "X", "headers": ["A", "B"], "rowSet": [[1]]}]}  # row width != headers
    df = parse_nba_stats_result_sets(raw, result_set="X")
    assert isinstance(df, pl.DataFrame) and df.height == 0


def test_parse_drops_only_the_rows_of_another_width():
    raw = _load("cap_leaguedashplayerstats_nba.json")
    rs = raw["resultSets"][0]
    whole = parse_nba_stats_result_sets(raw, result_set=rs["name"])
    cut = {"resultSets": [{**rs, "rowSet": [rs["rowSet"][0][:-1], *rs["rowSet"]]}]}
    assert parse_nba_stats_result_sets(cut, result_set=rs["name"]).equals(whole)


def test_parse_headers_that_are_not_strings():
    raw = _load("cap_leaguedashplayerstats_nba.json")
    rs = raw["resultSets"][0]
    whole = parse_nba_stats_result_sets(raw, result_set=rs["name"])
    odd = {"resultSets": [{**rs, "headers": [None, 7, *rs["headers"][2:]]}]}
    df = parse_nba_stats_result_sets(odd, result_set=rs["name"])
    assert df.columns == ["column_1", "7", *whole.columns[2:]]
    assert df.rows() == whole.rows()
    assert parse_nba_stats_result_sets({"resultSets": [{**rs, "headers": None}]}, result_set=rs["name"]).width == 0


def test_parse_video_envelope_videodetailsasset():
    # video endpoints ship resultSets as {Meta: {videoUrls: [...]}, playlist: [...]}
    # (a dict, not the tabular list) — the 2026-08 capture sweep misread that as dead.
    raw = _load("cap_videodetailsasset_nba.json")
    out = parse_nba_stats_result_sets(raw)
    assert isinstance(out, dict)
    assert set(out) == {"videoUrls", "playlist"}
    assert isinstance(out["videoUrls"], pl.DataFrame) and out["videoUrls"].height == 3
    assert isinstance(out["playlist"], pl.DataFrame) and out["playlist"].height == 3
    assert {"uuid", "surl"} <= set(out["videoUrls"].columns)
    assert {"gi", "ei", "dsc"} <= set(out["playlist"].columns)


def test_parse_video_envelope_named_set():
    raw = _load("cap_videoevents_nba.json")
    df = parse_nba_stats_result_sets(raw, result_set="playlist")
    assert isinstance(df, pl.DataFrame) and df.height == 1
    assert "gi" in df.columns


def test_parse_video_envelope_return_as_pandas():
    import pandas as pd

    raw = _load("cap_videoeventsasset_nba.json")
    out = parse_nba_stats_result_sets(raw, return_as_pandas=True)
    assert isinstance(out, dict)
    assert all(isinstance(v, pd.DataFrame) for v in out.values())
    assert out["videoUrls"].shape[0] == 1


def test_parse_video_envelope_empty_lists_zero_row_frames():
    raw = {"resultSets": {"Meta": {"videoUrls": []}, "playlist": []}}
    out = parse_nba_stats_result_sets(raw)
    assert isinstance(out, dict)
    assert out["videoUrls"].height == 0 and out["playlist"].height == 0


def test_parse_null_prefix_column_keeps_all_rows():
    # A column that is null for the first 100+ rows and numeric later must not
    # collapse the whole set to an empty frame (polars' default
    # infer_schema_length=100 inferred Null, then errored on the late number
    # and the never-raise contract swallowed it — observed on the WNBA 1998
    # leaguegamelog player capture, PLUS_MINUS null until late in the season).
    rows = [[i, None] for i in range(150)] + [[150, 3.5]]
    raw = {"resultSets": [{"name": "X", "headers": ["A", "PLUS_MINUS"], "rowSet": rows}]}
    df = parse_nba_stats_result_sets(raw, result_set="X")
    assert df.height == 151
    assert df["plus_minus"][150] == 3.5


def test_schema_drift_warns_instead_of_reading_as_no_data():
    """Headers polars cannot build a frame from (here a duplicated name) warn instead of reading as no data (A-L60)."""
    import pytest

    from sportsdataverse.errors import SchemaDriftWarning

    raw = _load("cap_leaguedashplayerstats_nba.json")
    rs = raw["resultSets"][0]
    assert parse_nba_stats_result_sets(raw, result_set=rs["name"]).height > 0
    drifted = {"resultSets": [{**rs, "headers": [rs["headers"][0], *rs["headers"][:-1]]}]}
    with pytest.warns(SchemaDriftWarning, match=f"parse_nba_stats_result_sets: {rs['name']}.rowSet"):
        assert parse_nba_stats_result_sets(drifted, result_set=rs["name"]).height == 0


def test_a_result_set_that_is_not_an_object_warns():
    """R907-2: a non-object entry in resultSets is dropped with a SchemaDriftWarning; the real sets still parse."""
    import pytest

    from sportsdataverse.errors import SchemaDriftWarning

    raw = _load("cap_leaguedashplayerstats_nba.json")
    rs = raw["resultSets"][0]
    want = parse_nba_stats_result_sets(raw, result_set=rs["name"])
    with pytest.warns(SchemaDriftWarning, match=r"parse_nba_stats_result_sets: resultSets\[\]"):
        got = parse_nba_stats_result_sets({"resultSets": [str(rs), *raw["resultSets"]]}, result_set=rs["name"])
    assert got.equals(want)


def test_playbyplayv3_game_actions_become_one_row_per_action():
    """``playbyplayv3`` is ``{meta, game: {gameId, videoAvailable, actions}}``, not a resultSets envelope.

    It parsed to a (0, 0) frame before the shape was read; the raw payload (``return_parsed=False``) was fine.
    """
    raw = json.loads((Path(__file__).parents[1] / "fixtures/nba_engine/0022100001/playbyplayv3.json").read_text())
    df = parse_nba_stats_result_sets(raw)
    assert df.height == len(raw["game"]["actions"]) == 511
    assert df.columns[:3] == ["game_id", "video_available", "action_number"]
    assert df["game_id"].unique().to_list() == ["0022100001"]
    assert df["action_number"].to_list() == [a["actionNumber"] for a in raw["game"]["actions"]]
    assert {"person_id", "shot_distance", "action_type", "sub_type", "description"} <= set(df.columns)


_CUP = Path(__file__).parents[1] / "fixtures" / "nba_stats" / "endpoints" / "iststandings.json"


def test_cup_standings_are_one_row_per_team_with_its_games_side_by_side():
    from sportsdataverse.nba import nba_stats

    text = _CUP.read_text(encoding="utf-8")
    sent = {}

    def transport(url, params, headers, proxy_url):
        sent.update(url=url, params=params)
        return 200, text

    df = nba_stats.nba_stats_iststandings(season="2023-24", transport=transport)
    assert sent["url"] == "https://stats.nba.com/stats/iststandings"
    assert sent["params"] == {"LeagueID": "00", "Season": "2023-24", "Section": "group"}
    assert df.height == 30 and df["team_id"].n_unique() == 30
    # every team's four games land in their own columns, numbered by the payload's gameNumber
    for team, row in zip(json.loads(text)["teams"], df.to_dicts()):
        assert row["team_id"] == team["teamId"]
        assert len(team["games"]) == 4
        for game in team["games"]:
            n = game["gameNumber"]
            assert row[f"game_id{n}"] == game["gameId"]
            assert row[f"outcome{n}"] == game["outcome"]
        outcomes = [row[f"outcome{n}"] for n in range(1, 5)]
        assert (outcomes.count("W"), outcomes.count("L")) == (row["wins"], row["losses"])
    assert df.filter(pl.col("clinched_ist_knockout") == 1).height == 8


def test_cup_standings_without_game_numbers_keep_the_payload_order():
    raw = json.loads(_CUP.read_text(encoding="utf-8"))
    whole = parse_nba_stats_result_sets(raw)
    for team in raw["teams"]:
        for game in team["games"]:
            del game["gameNumber"]
    assert parse_nba_stats_result_sets(raw).equals(whole)


def test_cup_standings_before_the_games_are_set():
    raw = json.loads(_CUP.read_text(encoding="utf-8"))
    whole = parse_nba_stats_result_sets(raw)
    for team in raw["teams"]:
        team["games"] = None
    df = parse_nba_stats_result_sets(raw)
    assert df.height == 30
    assert df.columns == whole.columns[: len(df.columns)] and "game_id1" not in df.columns
    raw["teams"] = []
    assert parse_nba_stats_result_sets(raw).height == 0


def test_malformed_row_does_not_hide_its_valid_neighbors():
    import pytest

    from sportsdataverse.errors import SchemaDriftWarning

    raw = _load("cap_leaguedashplayerstats_nba.json")
    rs = raw["resultSets"][0]
    expected = parse_nba_stats_result_sets(raw, result_set=rs["name"])
    assert expected.height > 1
    for bad in (None, "x" * len(rs["headers"]), dict.fromkeys(rs["headers"])):
        rs["rowSet"].insert(1, bad)
        with pytest.warns(SchemaDriftWarning, match=r"rowSet\[1\]"):
            result = parse_nba_stats_result_sets(raw, result_set=rs["name"])
        assert result.equals(expected)
        rs["rowSet"].pop(1)


def test_non_tabular_row_set_warns_and_preserves_empty_schema():
    import pytest

    from sportsdataverse.errors import SchemaDriftWarning

    raw = _load("cap_leaguedashplayerstats_nba.json")
    rs = raw["resultSets"][0]
    expected = parse_nba_stats_result_sets(raw, result_set=rs["name"])
    rs["rowSet"] = dict.fromkeys(rs["headers"])
    with pytest.warns(SchemaDriftWarning, match="expected a list of rows"):
        result = parse_nba_stats_result_sets(raw, result_set=rs["name"])
    assert result.is_empty()
    assert result.schema == dict.fromkeys(expected.columns, pl.Utf8)


def test_blank_header_slots_keep_their_recorded_values():
    raw = _load("cap_leaguedashplayerstats_nba.json")
    rs = raw["resultSets"][0]
    original = parse_nba_stats_result_sets(raw, result_set=rs["name"])
    rs["headers"][:2] = ["", " "]
    parsed = parse_nba_stats_result_sets(raw, result_set=rs["name"])
    assert parsed.columns[:2] == ["column_1", "column_2"]
    assert parsed.rows() == original.rows()
