"""nba.com "Inside the Game" wrappers (shot quality, gravity, leverage, zone defense, handle score, dunk score).

None of the six answers with ``resultSets``: each body holds one row list, ``<key>: [{row}, ...]``, beside request
echoes (a ``params`` object, or top-level ``leagueId``/``seasonYear`` keys for handle score and zone defense). Offline tests run the
generated wrappers on the real captures in ``fixtures/`` (see its README) through the injectable transport.
"""

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import SchemaDriftWarning
from sportsdataverse.nba import nba_stats
from sportsdataverse.nba.nba_stats_parsers import _ROW_LIST_ID_KEYS, parse_nba_stats_result_sets
from sportsdataverse.scrape.stats.endpoints import discover, season_variants
from sportsdataverse.wnba import wnba_stats
from tests.conftest import skip_if_no_nba_stats_live

FIX = Path(__file__).resolve().parent / "fixtures"

# (wrapper, fixture, rows key, request params the wrapper must send beyond LeagueID/Season/SeasonType)
CASES = [
    (nba_stats.nba_stats_shotqualityleaders, "cap_shotqualityleaders_nba.json", "shots", {"TeamID": "0"}),
    (nba_stats.nba_stats_gravityleaders, "cap_gravityleaders_nba.json", "leaders", {"TeamID": "0"}),
    (nba_stats.nba_stats_leverageleaders, "cap_leverageleaders_nba.json", "leaders", {"TeamID": "0"}),
    (
        nba_stats.nba_stats_zonedefenseteamleaders,
        "cap_zonedefenseteamleaders_nba.json",
        "teamZoneDefense",
        {"type": "defense"},
    ),
    (nba_stats.nba_stats_handlescore, "cap_handlescore_nba.json", "handleScores", {}),
    (nba_stats.nba_stats_dunkscoreleaders, "cap_dunkscoreleaders_nba.json", "dunks", {"TeamID": "0"}),
    (wnba_stats.wnba_stats_shotqualityleaders, "cap_shotqualityleaders_wnba.json", "shots", {"TeamID": "0"}),
    (wnba_stats.wnba_stats_gravityleaders, "cap_gravityleaders_wnba.json", "leaders", {"TeamID": "0"}),
]


def _run(fn, fixture: str, **kwargs):
    text = (FIX / fixture).read_text(encoding="utf-8")
    sent: dict = {}

    def transport(url, params, headers, proxy_url):
        sent.update(url=url, params=params)
        return 200, text

    return fn(transport=transport, **kwargs), sent, json.loads(text)


@pytest.mark.parametrize(("fn", "fixture", "key", "extra"), CASES, ids=[c[1] for c in CASES])
def test_wrapper_parses_the_row_list(fn, fixture, key, extra):
    df, sent, raw = _run(fn, fixture)
    host = "stats.wnba.com" if fixture.endswith("_wnba.json") else "stats.nba.com"
    assert sent["url"] == f"https://{host}/stats/{fn.__name__.split('_stats_')[1]}"
    for k, v in extra.items():
        assert sent["params"][k] == v
    assert {"LeagueID", "Season", "SeasonType"} <= set(sent["params"])
    assert isinstance(df, pl.DataFrame)
    assert df.height == len(raw[key]) > 0
    # headers are the union of the rows' keys in first-seen order, run-together ids split, snake_cased
    first = next(iter(raw[key][0]))
    assert df.columns[0] == underscore(_ROW_LIST_ID_KEYS.get(first, first))


@pytest.mark.parametrize(("fn", "fixture", "key", "extra"), CASES, ids=[c[1] for c in CASES])
def test_ids_keep_the_sibling_dtypes(fn, fixture, key, extra):
    df, _, _ = _run(fn, fixture)
    for col in df.columns:
        assert col not in ("playerid", "teamid"), col  # one join-key spelling across nba_stats
        if col in ("player_id", "team_id", "home_team_id", "away_team_id"):
            assert df.schema[col] == pl.Int64, col
        if col == "game_id":  # zero-padded string, as in leaguegamelog
            assert df.schema[col] == pl.Utf8 and df[col].str.len_chars().eq(10).all()


def test_dunk_filters_left_unset_are_not_sent():
    # PlayerID="" is HTTP 400 and GameID would be zero-padded to "0000000000": both must stay out of the request
    _, sent, _ = _run(nba_stats.nba_stats_dunkscoreleaders, "cap_dunkscoreleaders_nba.json")
    assert "PlayerID" not in sent["params"] and "GameID" not in sent["params"]


def test_zone_type_reaches_the_api_as_type():
    _, sent, _ = _run(
        nba_stats.nba_stats_zonedefenseteamleaders, "cap_zonedefenseteamleaders_nba.json", type_grouping="offense"
    )
    assert sent["params"]["type"] == "offense"


def test_zone_frame_keeps_the_type_grouping_echo():
    # NM-0239: the defense and offense bodies have the same columns, so the echo is the only way to tell them apart
    df, _, raw = _run(nba_stats.nba_stats_zonedefenseteamleaders, "cap_zonedefenseteamleaders_nba.json")
    assert raw["typeGrouping"] == "defense" and df["type_grouping"].to_list() == ["defense"] * df.height
    offense = parse_nba_stats_result_sets({**raw, "typeGrouping": "offense"})
    assert offense["type_grouping"].unique().to_list() == ["offense"]
    assert offense.drop("type_grouping").equals(df.drop("type_grouping"))


@pytest.mark.parametrize(("fn", "fixture", "key", "extra"), CASES, ids=[c[1] for c in CASES])
@pytest.mark.parametrize("as_pandas", [False, True])
def test_an_empty_row_list_is_the_documented_frame(fn, fixture, key, extra, as_pandas):
    # NM-0240: the wrapper passes its returns table, so no rows still carry the documented columns
    from tests.conftest import documented_schema

    raw = json.loads((FIX / fixture).read_text(encoding="utf-8"))
    body = json.dumps({**raw, key: []})
    df = fn(transport=lambda url, params, headers, proxy_url: (200, body), return_as_pandas=as_pandas)
    want = documented_schema(f"native/nba_stats/{fn.__name__.split('_stats_')[1]}")
    assert len(df) == 0 and list(df.columns) == list(want)
    if not as_pandas:
        assert dict(df.schema) == want


def test_a_header_only_set_takes_the_documented_dtypes():
    # an off-season body keeps its headers but no rows: every column was String, now the documented dtype
    from tests.conftest import documented_schema

    table = "native/nba_stats/gravityleaders"
    want = documented_schema(table)
    raw = {"resultSets": [{"name": "Leaders", "headers": list(want), "rowSet": []}]}
    assert dict(parse_nba_stats_result_sets(raw, documented_table=table).schema) == want
    assert parse_nba_stats_result_sets(raw).schema == pl.Schema(dict.fromkeys(want, pl.String))
    # a named set may be a different set than the table describes, so it is never substituted
    assert parse_nba_stats_result_sets({"resultSets": []}, result_set="Other", documented_table=table).width == 0


def test_pandas_ids_are_nullable_integers_on_both_paths():
    raw = json.loads((FIX / "cap_gravityleaders_nba.json").read_text(encoding="utf-8"))
    full = parse_nba_stats_result_sets(raw, return_as_pandas=True)
    empty = parse_nba_stats_result_sets(
        {**raw, "leaders": []}, return_as_pandas=True, documented_table="native/nba_stats/gravityleaders"
    )
    ids = [c for c in full.columns if c.endswith("_id") and str(full[c].dtype).lower().startswith("int")]
    assert ids and all(str(full[c].dtype) == str(empty[c].dtype) == "Int64" for c in ids)


def test_a_row_that_carries_type_grouping_keeps_it():
    out = parse_nba_stats_result_sets(
        {"typeGrouping": "offense", "teamZoneDefense": [{"TEAM_ID": 1, "typeGrouping": "x"}]}
    )
    assert out["type_grouping"].to_list() == ["x"]
    mixed = parse_nba_stats_result_sets(
        {"typeGrouping": "offense", "teamZoneDefense": [{"TEAM_ID": 1}, {"TEAM_ID": 2, "typeGrouping": "x"}]}
    )
    assert mixed.height == 2 and mixed["type_grouping"].to_list() == [None, "x"]  # never a collision that empties it


def test_handlescore_video_data_is_a_json_string():
    df, _, raw = _run(nba_stats.nba_stats_handlescore, "cap_handlescore_nba.json")
    assert df.schema["video_data"] == pl.Utf8
    assert json.loads(df["video_data"][0]) == raw["handleScores"][0]["VIDEO_DATA"]


def test_result_set_is_named_after_the_key():
    raw = json.loads((FIX / "cap_gravityleaders_nba.json").read_text(encoding="utf-8"))
    out = parse_nba_stats_result_sets(raw, result_set="Leaders")
    assert out.height == len(raw["leaders"])


def test_union_of_row_keys_fills_missing_with_null():
    with pytest.warns(SchemaDriftWarning, match="1 non-object rows skipped"):
        out = parse_nba_stats_result_sets({"params": {}, "dunks": [{"A": 1}, {"A": 2, "B": "x"}, "not a row"]})
    assert out.columns == ["a", "b"]
    assert out["b"].to_list() == [None, "x"]


def test_empty_row_list_is_an_empty_frame():
    out = parse_nba_stats_result_sets({"params": {}, "shots": []})
    assert out.height == 0 and out.width == 0  # no table named: the parser cannot know the endpoint


def test_a_list_key_this_family_does_not_use_is_not_swallowed():
    assert parse_nba_stats_result_sets({"params": {}, "items": [{"a": 1}]}).height == 0


def test_a_row_key_beside_other_lists_reads_nothing_and_warns():
    # an ESPN summary has ``leaders`` next to other lists: not this family, and a reshaped body says so
    with pytest.warns(SchemaDriftWarning, match="leaders"):
        assert parse_nba_stats_result_sets({"leaders": [{"a": 1}], "plays": [{"b": 2}]}).height == 0


def test_pandas_output():
    df, _, raw = _run(nba_stats.nba_stats_gravityleaders, "cap_gravityleaders_nba.json", return_as_pandas=True)
    assert len(df) == len(raw["leaders"]) and df.columns[0] == "player_id"


def test_the_raw_sweep_discovers_them_as_season_endpoints():
    _, season = discover(nba_stats, "nba_stats")
    for short in (
        "shotqualityleaders",
        "gravityleaders",
        "leverageleaders",
        "zonedefenseteamleaders",
        "handlescore",
        "dunkscoreleaders",
    ):
        assert short in season
    _, wseason = discover(wnba_stats, "wnba_stats")
    assert {"shotqualityleaders", "gravityleaders"} <= set(wseason)


def test_zone_sweep_uses_the_api_values():
    variants = dict(season_variants(nba_stats.nba_stats_zonedefenseteamleaders, 2025, "00"))
    groupings = {kw["type_grouping"] for kw in variants.values()}
    assert groupings == {"defense", "offense"}
    assert all(kw["season"] == "2025-26" for kw in variants.values())


_LIVE = [
    (nba_stats.nba_stats_shotqualityleaders, {"season": "2025-26"}),
    (nba_stats.nba_stats_gravityleaders, {"season": "2025-26"}),
    (nba_stats.nba_stats_leverageleaders, {"season": "2025-26"}),
    (nba_stats.nba_stats_zonedefenseteamleaders, {"season": "2025-26"}),
    (nba_stats.nba_stats_handlescore, {"season": "2025-26"}),
    (nba_stats.nba_stats_dunkscoreleaders, {"season": "2025-26", "team_id_nullable": "1610612747"}),
    (wnba_stats.wnba_stats_shotqualityleaders, {"season": "2025"}),
    (wnba_stats.wnba_stats_gravityleaders, {"season": "2025"}),
]


@skip_if_no_nba_stats_live
@pytest.mark.parametrize(("fn", "kwargs"), _LIVE, ids=[f.__name__ for f, _ in _LIVE])
def test_live_inside_the_game(fn, kwargs):
    df = fn(**kwargs)
    assert isinstance(df, pl.DataFrame) and df.height > 0


def test_run_together_ids_are_split():
    df, _, _ = _run(nba_stats.nba_stats_shotqualityleaders, "cap_shotqualityleaders_nba.json")
    assert df.columns[:4] == ["player_id", "first_name", "last_name", "player_name"]
    assert {"team_id", "team_abbreviation", "team_name", "team_city", "jersey_num"} <= set(df.columns)


def test_id_split_never_collides_with_an_existing_key():
    df = parse_nba_stats_result_sets({"leaders": [{"PLAYERID": 1, "PLAYER_ID": 2, "TEAMID": 3}]})
    assert df.height == 1 and df.columns == ["playerid", "player_id", "team_id"]


@pytest.mark.parametrize(
    ("league", "slug", "day", "season_type", "want"),
    [
        ("10", "gravityleaders", "2026-09-15", "Playoffs", "2025"),  # documented: WNBA playoffs from October
        ("10", "shotqualityleaders", "2026-10-01", "Playoffs", "2026"),
        ("10", "gravityleaders", "2026-06-01", "Regular Season", "2026"),
        ("00", "handlescore", "2026-04-20", "Playoffs", "2024-25"),  # NBA playoffs from May of the second year
        ("00", "handlescore", "2026-05-01", "Playoffs", "2025-26"),
        ("00", "gravityleaders", "2026-10-30", "Regular Season", "2025-26"),  # new season from November
    ],
)
def test_documented_season_default_cutoffs(league, slug, day, season_type, want):
    from datetime import date

    from sportsdataverse.nba.nba_stats_runtime import _latest_season

    assert _latest_season(league, slug, today=date.fromisoformat(day), season_type=season_type) == want
