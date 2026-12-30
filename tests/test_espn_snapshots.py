"""Offline + live tests for :mod:`sportsdataverse.espn_snapshots`.

Every offline assertion runs against a REAL captured payload from
``tests/fixtures/espn/`` (injuries: 32 NFL teams / 800 athlete records, 23 CFB
teams / 27 records; depth charts: one team each for NFL 68 slots / MLB 76 /
NBA 39 / NHL 45, plus a preseason NHL capture that carries no depth chart at all) — not a
hand-written fixture. The bugs this module can plausibly
ship (a lost athlete id, a float-stringified id, an empty payload counted as a
row) are all invisible to a synthetic capture.
"""

from __future__ import annotations

import hashlib
import pickle
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import polars as pl
import pytest

import sportsdataverse.espn_daily_snapshots as daily
import sportsdataverse.espn_snapshots as mod
import sportsdataverse.yahoo_snapshots as ysnap
from sportsdataverse.errors import AssetFetchError, SchemaDriftWarning
from sportsdataverse.espn_daily_snapshots import (
    COACH_SNAPSHOT_SCHEMA,
    EVENT_ODDS_SNAPSHOT_SCHEMA,
    FUTURES_SNAPSHOT_SCHEMA,
    TRANSACTION_SNAPSHOT_SCHEMA,
    _american,
    _line,
    _ref_id,
    espn_coaches_snapshot,
    espn_event_odds_snapshot,
    espn_futures_snapshot,
    espn_transactions_snapshot,
    parse_coaches_snapshot,
    parse_event_odds_snapshot,
    parse_futures_snapshot,
    parse_transactions_snapshot,
)
from sportsdataverse.espn_snapshots import (
    DEPTHCHART_SNAPSHOT_SCHEMA,
    ESPN_DEPTHCHART_LEAGUES,
    ESPN_INJURY_LEAGUES,
    INJURY_SNAPSHOT_SCHEMA,
    PROBABLES_SNAPSHOT_SCHEMA,
    _as_id,
    espn_depthcharts_snapshot,
    espn_injuries_snapshot,
    parse_depthchart_snapshot,
    parse_injuries_snapshot,
    parse_probables_snapshot,
    pregame_state_as_of,
)
from sportsdataverse.yahoo_snapshots import (
    YAHOO_INJURY_SNAPSHOT_SCHEMA,
    YAHOO_ODDS_SNAPSHOT_SCHEMA,
    YAHOO_TRANSACTION_SNAPSHOT_SCHEMA,
    _yahoo_espn_team_id,
    parse_yahoo_injuries_snapshot,
    parse_yahoo_odds_snapshot,
    parse_yahoo_transactions_snapshot,
    yahoo_injuries_snapshot,
    yahoo_odds_snapshot,
    yahoo_transactions_snapshot,
)
from tests.conftest import load_fixture, skip_if_no_live

STAMP = date(2026, 9, 2)
_ID_COLUMNS = ("team_id", "injury_id", "athlete_id", "type_id", "source_id")


def _snapshot(league: str) -> pl.DataFrame:
    return parse_injuries_snapshot(load_fixture("espn", f"injuries_{league}"), league=league, as_of_date=STAMP)


# ---------------------------------------------------------------------------
# Shape + contract
# ---------------------------------------------------------------------------


def test_nfl_fixture_explodes_to_the_athlete_grain():
    """The raw payload is one row per TEAM; the snapshot is one row per injury."""
    raw = load_fixture("espn", "injuries_nfl")
    expected = sum(len(t.get("injuries") or []) for t in raw["injuries"])
    df = _snapshot("nfl")
    assert expected == 800, "fixture drifted; re-derive the expected count"
    assert df.height == expected


def test_schema_matches_the_declared_contract():
    df = _snapshot("nfl")
    assert list(df.columns) == list(INJURY_SNAPSHOT_SCHEMA)
    assert dict(df.schema) == INJURY_SNAPSHOT_SCHEMA


def test_every_row_carries_the_observation_stamp_and_league():
    df = _snapshot("cfb")
    assert df.height == 27
    assert df["as_of_date"].unique().to_list() == [STAMP]
    assert df["league"].unique().to_list() == ["cfb"]


# ---------------------------------------------------------------------------
# Id discipline — these are join keys
# ---------------------------------------------------------------------------


def test_athlete_id_is_recovered_from_the_player_card_link():
    """ESPN omits ``athlete.id`` from this payload on every record.

    Verified against the capture: 0 of 800 NFL records carry ``athlete.id``.
    Reading it directly would null the column and make the snapshot unjoinable
    to any roster, so it is parsed out of the player-card href instead.
    """
    raw = load_fixture("espn", "injuries_nfl")
    direct = sum(
        1 for team in raw["injuries"] for rec in team.get("injuries") or [] if (rec.get("athlete") or {}).get("id")
    )
    assert direct == 0
    df = _snapshot("nfl")
    assert df["athlete_id"].null_count() == 0
    assert df.schema["athlete_id"] == pl.Int64 and (df["athlete_id"] > 0).all()


def test_athlete_id_falls_back_to_the_headshot_when_the_link_is_gone():
    """The link recovery is the only route ESPN leaves open — until it isn't.

    The id is recovered, not read, so a link reshape would null every id at once
    and the rows would still look joinable. The headshot carries the same id
    (98.7% of the 1,291 live injury records on 2026-09-02) and is the backstop.
    """
    raw = load_fixture("espn", "injuries_cfb")
    stripped = {
        "injuries": [
            {
                **team,
                "injuries": [{**rec, "athlete": {**rec["athlete"], "links": []}} for rec in team["injuries"]],
            }
            for team in raw["injuries"]
        ]
    }
    with_headshot = parse_injuries_snapshot(stripped, league="cfb", as_of_date=STAMP)
    linked = _snapshot("cfb")

    # every record in this fixture carries a headshot, so nothing is lost
    assert with_headshot.height == linked.height
    assert with_headshot["athlete_id"].null_count() == 0
    assert with_headshot["athlete_id"].to_list() == linked["athlete_id"].to_list()

    # ...and with neither route the id is null, never guessed
    blind = {
        "injuries": [
            {
                **team,
                "injuries": [
                    {**rec, "athlete": {**rec["athlete"], "links": [], "headshot": {}}} for rec in team["injuries"]
                ],
            }
            for team in raw["injuries"]
        ]
    }
    assert parse_injuries_snapshot(blind, league="cfb", as_of_date=STAMP)["athlete_id"].null_count() == 27


def test_ids_are_int64_and_never_float_stringified():
    """B-M15 (task 5.2, inverted from the Utf8 pin): ids are Int64 like every ESPN id, read from the integer."""
    raw = load_fixture("espn", "injuries_nfl")
    df = _snapshot("nfl")
    for column in _ID_COLUMNS:
        assert df.schema[column] == pl.Int64, column
        assert not df[column].cast(pl.Utf8).drop_nulls().str.contains(r"\.").any(), column
    want = [int(t["id"]) for t in raw["injuries"] for _ in t.get("injuries") or []]
    assert df["team_id"].to_list() == want
    assert df["injury_id"].to_list() == [int(i["id"]) for t in raw["injuries"] for i in t.get("injuries") or []]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (123, 123),
        ("123", 123),
        (" 123 ", 123),
        ("-1975351", -1975351),  # ESPN's injury ids are negative
        ("0", 0),
        (123.0, 123),  # never "123.0"
        (None, None),
        ("", None),
        ("  ", None),
    ],
)
def test_as_id_coerces_without_going_through_float(raw, expected):
    assert _as_id(raw, "team.id") == expected


@pytest.mark.parametrize("raw", [12.5, "abc", "007", True])
def test_as_id_warns_on_a_value_that_is_not_an_integer_id(raw):
    """R981-4: the column is Int64, so a non-integer id cannot be kept; it is null WITH a warning naming the field
    (never silently), and a zero-padded "007" is not read as 7."""
    from sportsdataverse.errors import SchemaDriftWarning

    with pytest.warns(SchemaDriftWarning, match=r"ESPN snapshot id injury\.id: .* is not an integer id"):
        assert _as_id(raw, "injury.id") is None


def test_a_padded_injury_id_on_the_real_capture_is_null_with_a_warning_and_spares_the_rest():
    """R981-4 on the real nfl capture: one record's id zero-padded is null (not unpadded) and warns; every other row
    keeps its id."""
    from sportsdataverse.errors import SchemaDriftWarning

    raw = load_fixture("espn", "injuries_nfl")
    rec = raw["injuries"][0]["injuries"][0]
    rec["id"] = "00" + str(rec["id"]).lstrip("-")
    with pytest.warns(SchemaDriftWarning, match=r"injury\.id: '00\d+' is not an integer id"):
        df = parse_injuries_snapshot(raw, league="nfl", as_of_date=STAMP)
    assert df["injury_id"][0] is None and df["injury_id"].null_count() == 1


# ---------------------------------------------------------------------------
# Empty is an observation, not a row
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("payload", [None, {}, {"injuries": []}, {"injuries": None}])
def test_empty_payload_yields_zero_rows_with_the_full_schema(payload):
    df = parse_injuries_snapshot(payload, league="mbb", as_of_date=STAMP)
    assert df.height == 0
    assert dict(df.schema) == INJURY_SNAPSHOT_SCHEMA


def test_out_of_season_league_contributes_no_placeholder_row():
    """``mbb`` answers 200 with an empty list in September — 0 rows, not 1 null row."""
    df = _snapshot("mbb")
    assert df.height == 0


def test_malformed_entries_are_skipped_not_raised():
    payload = {"injuries": ["junk", {"id": "1", "injuries": ["junk", {"id": "9"}]}]}
    df = parse_injuries_snapshot(payload, league="nfl", as_of_date=STAMP)
    assert df.height == 1
    assert df["injury_id"].to_list() == [9]
    assert df["athlete_id"].to_list() == [None]


#: Every nested container ESPN could collapse to the wrong shape. Each of these
#: raised before the ``_list`` / ``_mapping`` guards: a truthy scalar raises
#: ``TypeError`` when iterated and ``AttributeError`` on ``.get``, and neither
#: ``value or []`` nor ``value or {}`` catches a truthy one. The parser's contract
#: is to degrade to zero rows on malformed input, so all of these must parse.
_MALFORMED = {
    "payload_is_not_a_mapping": ["nope"],
    "outer_injuries_is_a_scalar": {"injuries": 5},
    "team_injuries_is_a_scalar": {"injuries": [{"id": "1", "injuries": 5}]},
    "team_injuries_is_a_string": {"injuries": [{"id": "1", "injuries": "oops"}]},
    "team_injuries_is_a_dict": {"injuries": [{"id": "1", "injuries": {"a": 1}}]},
}


@pytest.mark.parametrize("payload", _MALFORMED.values(), ids=list(_MALFORMED))
def test_malformed_containers_degrade_to_zero_rows(payload):
    df = parse_injuries_snapshot(payload, league="nfl", as_of_date=STAMP)
    assert df.height == 0
    assert dict(df.schema) == INJURY_SNAPSHOT_SCHEMA


#: The only columns a record carrying nothing but ``id`` can populate. Every other
#: column in the schema is derived from a nested object, so when that object is
#: collapsed to the wrong shape its columns MUST come back null. Asserting the
#: WHOLE row against this set, rather than a per-case list of the fields the case
#: names, is what makes the test able to fail: it also catches a leak into a field
#: the case did not name.
_IDENTITY_COLUMNS = {"as_of_date", "league", "team_id", "injury_id"}


@pytest.mark.parametrize(
    "record",
    [
        {"id": "9", "type": 5},
        {"id": "9", "source": "x"},
        {"id": "9", "details": 1},
        {"id": "9", "athlete": 2},
        {"id": "9", "athlete": {"links": 7}},
        {"id": "9", "athlete": {"links": [3]}},
        {"id": "9", "athlete": {"position": 4}},
    ],
    ids="type source details athlete links link_elem position".split(),
)
def test_collapsed_nested_objects_null_their_fields_instead_of_raising(record):
    df = parse_injuries_snapshot(
        {"injuries": [{"id": "1", "injuries": [record]}]},
        league="nfl",
        as_of_date=STAMP,
    )
    assert df.height == 1
    row = df.row(0, named=True)
    # Identity survives...
    assert row["injury_id"] == 9
    assert row["team_id"] == 1
    # ...and NOTHING derived from the collapsed object leaks a value.
    assert {c for c, v in row.items() if v is not None} == _IDENTITY_COLUMNS


def test_a_malformed_team_does_not_cost_the_valid_teams():
    """The whole run must not abort on one bad team -- and the good one still parses."""
    payload = {
        "injuries": [
            {"id": "1", "injuries": 5},
            {
                "id": "2",
                "injuries": [
                    {
                        "id": "9",
                        "athlete": {"links": [{"href": "https://e.com/id/4870808/x"}]},
                    }
                ],
            },
        ]
    }
    df = parse_injuries_snapshot(payload, league="nfl", as_of_date=STAMP)
    assert df.height == 1
    assert df["team_id"].to_list() == [2]
    assert df["athlete_id"].to_list() == [4870808]


# ---------------------------------------------------------------------------
# Multi-league concat + fetch plumbing
# ---------------------------------------------------------------------------


def test_leagues_concat_on_one_stable_schema():
    df = pl.concat([_snapshot("nfl"), _snapshot("cfb")], how="vertical")
    assert df.height == 827
    assert sorted(df["league"].unique().to_list()) == ["cfb", "nfl"]


def test_unknown_league_raises_rather_than_returning_empty():
    with pytest.raises(ValueError, match="no espn_notaleague_injuries"):
        espn_injuries_snapshot("notaleague", request_delay=0)


def test_injury_wrappers_receive_raw_mode_and_one_observation_date(monkeypatch):
    import importlib
    import inspect

    leagues = ("nba", "wnba", "nhl", "mlb", "cfb", "mbb", "wbb")
    calls = []

    def loader(league):
        def fetch(*, return_parsed):
            calls.append((league, return_parsed))
            return load_fixture("espn", f"injuries_{league}")

        return fetch

    for league in leagues:
        module = importlib.import_module(f"sportsdataverse.{league}")
        name = f"espn_{league}_injuries"
        inspect.signature(getattr(module, name)).bind(return_parsed=False)
        monkeypatch.setattr(module, name, loader(league))

    got = espn_injuries_snapshot(leagues, as_of_date=STAMP, request_delay=0)
    assert calls == [(league, False) for league in leagues]
    assert got.equals(pl.concat([_snapshot(league) for league in leagues]))


def test_incompatible_injury_wrapper_fails_before_any_request(monkeypatch):
    calls = []
    monkeypatch.setattr("sportsdataverse.nba.espn_nba_injuries", lambda **kwargs: calls.append(kwargs))
    monkeypatch.setattr("sportsdataverse.mlb.espn_mlb_injuries", lambda: None)
    with pytest.raises(ValueError, match="espn_mlb_injuries must accept return_parsed=False"):
        espn_injuries_snapshot(["nba", "mlb"], request_delay=0)
    assert not calls


def test_fetch_stamps_one_date_across_leagues(monkeypatch):
    """A run that straddles UTC midnight must not stamp two different dates."""
    import sportsdataverse.espn_snapshots as mod

    calls: list[str] = []

    def fake(league: str):
        calls.append(league)
        return load_fixture("espn", f"injuries_{league}")

    monkeypatch.setattr(
        mod.importlib,
        "import_module",
        lambda name: type(
            "M",
            (),
            {
                f"espn_{name.split('.')[-1]}_injuries": staticmethod(
                    lambda return_parsed=True, _lg=name.split(".")[-1]: fake(_lg)
                )
            },
        ),
    )
    df = espn_injuries_snapshot(["nfl", "cfb"], as_of_date=STAMP, request_delay=0)
    assert calls == ["nfl", "cfb"]
    assert df["as_of_date"].unique().to_list() == [STAMP]
    assert df.height == 827


def test_league_roster_is_documented():
    assert set(ESPN_INJURY_LEAGUES) >= {"nfl", "nba", "wnba", "nhl", "mlb", "cfb"}


# ---------------------------------------------------------------------------
# Live
# ---------------------------------------------------------------------------


@skip_if_no_live
def test_live_nfl_snapshot_returns_joinable_rows():
    df = espn_injuries_snapshot("nfl", request_delay=0)
    assert df.height > 0
    assert dict(df.schema) == INJURY_SNAPSHOT_SCHEMA
    assert df["athlete_id"].null_count() == 0
    assert df["team_id"].null_count() == 0
    assert df["as_of_date"].n_unique() == 1


@skip_if_no_live
def test_live_multi_league_snapshot_is_long_over_league():
    df = espn_injuries_snapshot(["nfl", "nhl"], request_delay=1.5)
    assert sorted(df["league"].unique().to_list()) == ["nfl", "nhl"]
    assert df.schema["team_id"] == pl.Int64  # an Int64 id cannot carry a float-born ".0"


# ---------------------------------------------------------------------------
# Depth charts
# ---------------------------------------------------------------------------


def _depthchart(league: str) -> pl.DataFrame:
    return parse_depthchart_snapshot(load_fixture("espn", f"depthcharts_{league}"), league=league, as_of_date=STAMP)


@pytest.mark.parametrize(("league", "groups", "slots"), [("nfl", 3, 68), ("nba", 1, 39), ("mlb", 1, 76)])
def test_depthchart_explodes_to_the_athlete_slot_grain(league, groups, slots):
    """The payload nests group -> position -> athletes; a row is one athlete slot."""
    raw = load_fixture("espn", f"depthcharts_{league}")
    expected = sum(len(slot["athletes"]) for group in raw["depthchart"] for slot in group["positions"].values())
    assert (len(raw["depthchart"]), expected) == (groups, slots), "fixture drifted; re-derive"
    assert _depthchart(league).height == expected


def test_depthchart_schema_matches_the_declared_contract():
    df = _depthchart("nfl")
    assert list(df.columns) == list(DEPTHCHART_SNAPSHOT_SCHEMA)
    assert dict(df.schema) == DEPTHCHART_SNAPSHOT_SCHEMA


def test_depth_rank_is_the_order_espn_published():
    """The athlete array order IS the depth; the rank makes it survive a parquet
    round-trip, a sort, and a concat with another day."""
    raw = load_fixture("espn", "depthcharts_nfl")
    df = _depthchart("nfl")

    for group in raw["depthchart"]:
        for slot_key, slot in group["positions"].items():
            if not slot["athletes"]:
                continue
            rows = df.filter((pl.col("group_id") == int(group["id"])) & (pl.col("position_slot") == slot_key)).sort(
                "depth_rank"
            )
            assert rows["depth_rank"].to_list() == list(range(1, len(slot["athletes"]) + 1))
            assert rows["athlete_id"].to_list() == [int(a["id"]) for a in slot["athletes"]]


def test_the_slot_key_is_what_makes_the_grain_unique():
    """NFL's 3WR package ships wr1/wr2/wr3 -- three distinct depth-chart slots
    that all carry position id 1 and abbreviation WR. Keyed on the position
    alone they are indistinguishable, and "who is the WR1" is unanswerable."""
    df = _depthchart("nfl")
    wrs = df.filter((pl.col("group_name") == "3WR 1TE") & (pl.col("position_abbreviation") == "WR"))

    assert wrs["position_id"].unique().to_list() == [1]
    assert sorted(wrs["position_slot"].unique().to_list()) == ["wr1", "wr2", "wr3"]

    grain = ("team_id", "group_id", "position_slot", "depth_rank")
    assert df.select(grain).is_duplicated().sum() == 0


def test_a_league_espn_publishes_no_depthchart_for_yields_no_rows():
    """NHL answered 200 with the ``depthchart`` key absent entirely (preseason, 2026-09-02). That is an
    observation of nothing -- zero rows carrying the schema, never a placeholder
    row that a caller would count, persist, or publish as data."""
    df = _depthchart("nhl")
    assert df.is_empty()
    assert list(df.columns) == list(DEPTHCHART_SNAPSHOT_SCHEMA)
    assert "depthchart" not in load_fixture("espn", "depthcharts_nhl")


@pytest.mark.parametrize(
    "payload",
    [None, {}, {"depthchart": []}, {"depthchart": 7}, {"depthchart": [{"positions": 3}]}, "junk"],
)
def test_malformed_depthchart_payloads_degrade_to_zero_rows(payload):
    df = parse_depthchart_snapshot(payload, league="nfl", as_of_date=STAMP)
    assert df.is_empty()
    assert list(df.columns) == list(DEPTHCHART_SNAPSHOT_SCHEMA)


def test_depthchart_ids_are_int64_and_never_float_stringified():
    df = _depthchart("mlb")
    for column in ("team_id", "group_id", "position_id", "athlete_id"):
        assert df.schema[column] == pl.Int64
        assert not [v for v in df[column].cast(pl.Utf8).drop_nulls().to_list() if "." in v]
    assert df["athlete_id"].null_count() == 0


def test_depthchart_fetch_stamps_one_date_and_paces_the_teams(monkeypatch):
    """One request per team, sequential, and every row carries the same stamp --
    a team fetched at 23:59:59 must not land on a different date than the first."""
    import sportsdataverse.espn_snapshots as mod

    raw = load_fixture("espn", "depthcharts_nba")
    seen: list[str] = []
    slept: list[float] = []

    def fake_fetch(team_id, return_parsed=False):
        seen.append(team_id)
        return raw

    monkeypatch.setattr(mod.time, "sleep", lambda s: slept.append(s))
    # no raising=False: if the wrapper is renamed or gone, the patch must fail
    # rather than pass silently against a function this test never exercised
    monkeypatch.setattr("sportsdataverse.nba.espn_nba_team_depthcharts", fake_fetch)

    df = espn_depthcharts_snapshot("nba", team_ids=[1, 2, 17], as_of_date=STAMP)

    assert seen == ["1", "2", "17"]
    assert slept == [1.5, 1.5], "the first request must not sleep, the rest must"
    assert df["as_of_date"].unique().to_list() == [STAMP]
    assert df.height == 39 * 3


def test_depthchart_unknown_league_raises_rather_than_returning_empty():
    with pytest.raises(ValueError, match="depth charts"):
        espn_depthcharts_snapshot("kabaddi")


def test_depthchart_league_roster_is_documented():
    """wnba/cfb are absent on purpose: ESPN publishes no depth chart for them (probed live 2026-09-02,
    3 teams each, and 2026-12-15, key absent on every response). NHL joined on 2026-12-15: 3 groups on
    teams 1, 4, 10 and 25 (``team_depthcharts_nhl.json``)."""
    assert ESPN_DEPTHCHART_LEAGUES == ("nfl", "nba", "mlb", "nhl")
    nhl = parse_depthchart_snapshot(load_fixture("espn", "team_depthcharts_nhl"), league="nhl")
    assert nhl.height == 45 and nhl["group_name"].unique().sort().to_list() == [
        "Default", "Penalty Kill", "Power Play"
    ]  # fmt: skip


@skip_if_no_live
def test_live_depthchart_snapshot_returns_ranked_joinable_rows():
    df = espn_depthcharts_snapshot("nfl", team_ids=[22])
    assert df.height > 30
    assert df["athlete_id"].null_count() == 0
    assert df["depth_rank"].min() == 1


def test_a_league_without_a_teams_wrapper_raises_the_same_clear_error(monkeypatch):
    """The teams lookup is resolved in the same guard as the depthcharts wrapper,
    so a half-wired league fails with the documented ValueError rather than an
    AttributeError from three lines later."""
    import sportsdataverse.nba as nba

    monkeypatch.delattr(nba, "espn_nba_teams", raising=True)
    with pytest.raises(ValueError, match="depth charts"):
        espn_depthcharts_snapshot("nba")


def test_an_empty_teams_directory_raises_instead_of_reporting_no_depth_charts(monkeypatch):
    """Zero teams is an ESPN outage; zero depth charts is a fact about the league.

    Left unguarded both render as a zero-row frame, and the second is exactly what
    nhl/wnba/cfb legitimately return -- so an outage would silently read as
    "this league publishes no depth chart" and be skipped without a cause.
    """
    monkeypatch.setattr(
        "sportsdataverse.nba.espn_nba_teams",
        lambda *a, **k: pl.DataFrame({"team_id": []}, schema={"team_id": pl.Utf8}),
    )
    with pytest.raises(ValueError, match="returned no teams"):
        espn_depthcharts_snapshot("nba")

    # an explicitly empty team list is the caller's choice, and stays a no-op
    df = espn_depthcharts_snapshot("nba", team_ids=[], as_of_date=STAMP)
    assert df.is_empty()
    assert list(df.columns) == list(DEPTHCHART_SNAPSHOT_SCHEMA)


def _chart(athletes: list) -> dict:
    return {
        "season": {"year": 2026},
        "team": {"id": "22"},
        "depthchart": [
            {
                "id": "1",
                "name": "D",
                "positions": {
                    "qb": {
                        "position": {"id": "8", "abbreviation": "QB"},
                        "athletes": athletes,
                    }
                },
            }
        ],
    }


def test_a_malformed_athlete_entry_is_not_a_depth_slot():
    """`_mapping` would turn a non-mapping entry into an all-null row that still
    counts as a slot -- the injuries parser already skips its equivalent."""
    assert parse_depthchart_snapshot(_chart([None]), league="nfl").is_empty()
    assert parse_depthchart_snapshot(_chart([None, 7, "x"]), league="nfl").is_empty()


def test_skipping_a_malformed_entry_does_not_promote_the_players_behind_it():
    """Depth IS the array position, so a dropped entry must leave a gap. Renumbering
    would silently make the third-string QB the backup."""
    df = parse_depthchart_snapshot(
        _chart([{"id": "1", "displayName": "Starter"}, None, {"id": "3", "displayName": "Third"}]),
        league="nfl",
    )

    assert df["depth_rank"].to_list() == [1, 3]
    assert df["athlete_display_name"].to_list() == ["Starter", "Third"]


# ---------------------------------------------------------------------------
# One failed team / league does not cost the day (B-L7, task 4.5)
# ---------------------------------------------------------------------------


def test_one_failed_team_warns_and_keeps_the_other_teams(monkeypatch):
    from sportsdataverse.errors import AssetFetchError

    raw = load_fixture("espn", "depthcharts_nba")

    def fake_fetch(team_id, return_parsed=False):
        if team_id == "2":
            raise AssetFetchError("espn answered 403")
        return raw

    monkeypatch.setattr("sportsdataverse.nba.espn_nba_team_depthcharts", fake_fetch)
    with pytest.warns(UserWarning, match=r"1 of 3 fetches failed \(2\).*espn answered 403"):
        df = espn_depthcharts_snapshot("nba", team_ids=[1, 2, 17], as_of_date=STAMP, request_delay=0)
    assert df.height == 39 * 2


def test_a_parser_bug_is_not_swallowed_as_a_failed_team(monkeypatch):
    """R4.5-5: only the two fetch errors are skipped; a bug in the parse step propagates."""
    import sportsdataverse.espn_snapshots as mod

    raw = load_fixture("espn", "depthcharts_nba")
    odd = {"odd": "team 2's payload"}
    monkeypatch.setattr(
        "sportsdataverse.nba.espn_nba_team_depthcharts",
        lambda team_id, return_parsed=False: odd if team_id == "2" else raw,
    )
    real = mod.parse_depthchart_snapshot

    def buggy(payload, **kwargs):
        if payload is odd:
            raise KeyError("athletes")
        return real(payload, **kwargs)

    monkeypatch.setattr(mod, "parse_depthchart_snapshot", buggy)
    # team 1 parses fine, so a catch-all would warn and return team 1 instead of raising
    with pytest.raises(KeyError, match="athletes"):
        espn_depthcharts_snapshot("nba", team_ids=[1, 2], as_of_date=STAMP, request_delay=0)


def test_every_team_failing_raises_instead_of_an_empty_day(monkeypatch):
    from sportsdataverse.errors import AssetFetchError

    def fake_fetch(team_id, return_parsed=False):
        raise AssetFetchError("espn answered 403")

    monkeypatch.setattr("sportsdataverse.nba.espn_nba_team_depthcharts", fake_fetch)
    with pytest.raises(AssetFetchError, match="403"):
        espn_depthcharts_snapshot("nba", team_ids=[1, 2], as_of_date=STAMP, request_delay=0)


def test_one_failed_league_warns_and_keeps_the_other_leagues(monkeypatch):
    import sportsdataverse.espn_snapshots as mod
    from sportsdataverse.errors import NoDataError

    def fake(league: str):
        if league == "cfb":
            raise NoDataError("espn answered 404")
        return load_fixture("espn", f"injuries_{league}")

    monkeypatch.setattr(
        mod.importlib,
        "import_module",
        lambda name: type(
            "M",
            (),
            {
                f"espn_{name.split('.')[-1]}_injuries": staticmethod(
                    lambda return_parsed=True, _lg=name.split(".")[-1]: fake(_lg)
                )
            },
        ),
    )
    with pytest.warns(UserWarning, match=r"1 of 2 fetches failed \(cfb\)"):
        df = espn_injuries_snapshot(["nfl", "cfb"], as_of_date=STAMP, request_delay=0)
    assert df["league"].unique().to_list() == ["nfl"] and df.height > 0


def _pandas_ids_are_int64(pdf, df):
    ids = [c for c, t in df.schema.items() if t == pl.Int64 and (c == "id" or c.endswith("_id"))]
    assert ids and {c: str(pdf[c].dtype) for c in ids} == dict.fromkeys(ids, "Int64")


def test_injuries_snapshot_pandas_ids_are_nullable_int64(monkeypatch):
    """R981-8: on the real nfl capture with one record's ``source.id`` missing, a plain ``to_pandas()`` floated
    ``source_id`` (``1.0``); the parser and the fetcher both hand pandas' nullable ``Int64``."""
    import sportsdataverse.espn_snapshots as mod

    raw = load_fixture("espn", "injuries_nfl")
    raw["injuries"][0]["injuries"][0]["source"].pop("id")
    df = parse_injuries_snapshot(raw, league="nfl", as_of_date=STAMP)
    assert df["source_id"].null_count() == 1
    _pandas_ids_are_int64(parse_injuries_snapshot(raw, league="nfl", as_of_date=STAMP, return_as_pandas=True), df)
    monkeypatch.setattr(
        mod.importlib,
        "import_module",
        lambda name: type("M", (), {"espn_nfl_injuries": staticmethod(lambda return_parsed=True: raw)}),
    )
    pdf = espn_injuries_snapshot("nfl", as_of_date=STAMP, request_delay=0, return_as_pandas=True)
    _pandas_ids_are_int64(pdf, df)
    assert int(pdf["source_id"].isna().sum()) == 1


def test_depthchart_snapshot_pandas_ids_are_nullable_int64(monkeypatch):
    """R981-8: the depth-chart parser and fetcher hand their ids as pandas' nullable ``Int64`` (real nba capture, one
    group id missing)."""
    import sportsdataverse.espn_snapshots as mod

    raw = load_fixture("espn", "depthcharts_nba")
    group = raw["depthchart"][0]
    group["id"] = None
    df = parse_depthchart_snapshot(raw, league="nba", as_of_date=STAMP)
    assert 0 < df["group_id"].null_count()
    _pandas_ids_are_int64(parse_depthchart_snapshot(raw, league="nba", as_of_date=STAMP, return_as_pandas=True), df)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    monkeypatch.setattr("sportsdataverse.nba.espn_nba_team_depthcharts", lambda team_id, return_parsed=False: raw)
    _pandas_ids_are_int64(espn_depthcharts_snapshot("nba", team_ids=[1], as_of_date=STAMP, return_as_pandas=True), df)


def test_a_bad_athlete_id_the_link_recovers_says_so():
    """R981-10: a text ``athlete.id`` whose player-card link still carries the id keeps the recovered id, and the
    warning says the link gave it rather than claiming the id was read as null."""
    from sportsdataverse.errors import SchemaDriftWarning

    raw = load_fixture("espn", "injuries_nfl")
    clean = parse_injuries_snapshot(raw, league="nfl", as_of_date=STAMP)["athlete_id"][0]
    raw["injuries"][0]["injuries"][0]["athlete"]["id"] = "abc"
    with pytest.warns(
        SchemaDriftWarning, match=rf"athlete\.id: 'abc' is not an integer id; the player link gives {clean}$"
    ):
        df = parse_injuries_snapshot(raw, league="nfl", as_of_date=STAMP)
    assert clean is not None and df["athlete_id"][0] == clean


def test_an_athlete_id_wins_over_a_link_that_disagrees():
    """R981-12: ``athlete.id`` is read first; the player link is only the fallback. On the real nfl capture with an
    integer ``athlete.id`` that differs from the link's, the direct id is the one kept (no warning: it is an id)."""
    raw = load_fixture("espn", "injuries_nfl")
    athlete = raw["injuries"][0]["injuries"][0]["athlete"]
    linked = parse_injuries_snapshot(raw, league="nfl", as_of_date=STAMP)["athlete_id"][0]
    athlete["id"] = str(linked + 1)
    assert parse_injuries_snapshot(raw, league="nfl", as_of_date=STAMP)["athlete_id"][0] == linked + 1


def test_a_bad_athlete_id_the_headshot_recovers_names_the_headshot():
    """R981-12: when only the headshot carries the id, the warning names the headshot, not the player link."""
    from sportsdataverse.errors import SchemaDriftWarning

    raw = load_fixture("espn", "injuries_nfl")
    athlete = raw["injuries"][0]["injuries"][0]["athlete"]
    clean = parse_injuries_snapshot(raw, league="nfl", as_of_date=STAMP)["athlete_id"][0]
    athlete["id"], athlete["links"] = "abc", []
    with pytest.warns(
        SchemaDriftWarning, match=rf"athlete\.id: 'abc' is not an integer id; the headshot gives {clean}$"
    ):
        df = parse_injuries_snapshot(raw, league="nfl", as_of_date=STAMP)
    assert df["athlete_id"][0] == clean


# ---------------------------------------------------------------------------
# Scoreboard probables + the as-of reader
# ---------------------------------------------------------------------------


def _probables(name: str = "scoreboard_nhl_pregame") -> pl.DataFrame:
    return parse_probables_snapshot(load_fixture("espn", name), league="nhl")


def test_probables_read_both_goalies_of_every_pregame_event():
    """2026-11-25 slate fetched at 00:10Z: 14 events, each lists one goalie per side."""
    df = _probables()
    assert dict(df.schema) == PROBABLES_SNAPSHOT_SCHEMA
    assert df.height == 28
    assert df.group_by("event_id").len()["len"].to_list() == [2] * 14
    assert set(df["role"]) == {"probableStartingGoalie"}
    assert df["athlete_id"].null_count() == 0 and df["team_id"].null_count() == 0
    assert df["status"].value_counts().sort("status").rows() == [("Confirmed", 24), ("Expected", 4)]
    assert df.unique("event_id")["event_state"].value_counts().sort("event_state").rows() == [("in", 6), ("pre", 8)]
    row = df.filter((pl.col("event_id") == 401892790) & (pl.col("home_away") == "away")).row(0, named=True)
    assert (row["team_id"], row["team_abbreviation"], row["athlete_id"], row["status"]) == (
        27,
        "NSH",
        3042109,
        "Expected",
    )


def test_probables_survive_on_a_final_game():
    """ESPN keeps the field after the final (2024-12-01 capture): DET Talbot, VAN Lankinen."""
    df = _probables("scoreboard_nhl").filter(pl.col("event_id") == 401687987)
    assert sorted(zip(df["team_abbreviation"], df["athlete_id"])) == [("DET", 5734), ("VAN", 4341584)]


@pytest.mark.parametrize(
    "payload", [None, {}, {"events": "x"}, {"events": [1, {"competitions": [{"competitors": [{}]}]}]}]
)
def test_probables_degrade_to_the_documented_empty_frame(payload):
    df = parse_probables_snapshot(payload, league="nhl")
    assert df.height == 0 and dict(df.schema) == PROBABLES_SNAPSHOT_SCHEMA


def test_probables_pandas_keeps_ids_nullable_int():
    pdf = parse_probables_snapshot(load_fixture("espn", "scoreboard_nhl_pregame"), league="nhl", return_as_pandas=True)
    assert str(pdf["athlete_id"].dtype) == "Int64" and len(pdf) == 28


_UTC = timezone.utc
_T = datetime(2026, 11, 25, 21, 0, tzinfo=_UTC)  # puck drop 00:00Z minus three hours


def _intervals() -> pl.DataFrame:
    """Four intervals placed on the boundaries around ``_T``; the real-table read is in the loader test."""
    sec = timedelta(seconds=1)
    return pl.DataFrame(
        {
            "player_id": ["expected", "confirmed", "late", "ended_at_t"],
            "valid_from": [_T - timedelta(hours=6), _T, _T + sec, _T - timedelta(hours=1)],
            "valid_to": [_T, None, None, _T],
        },
        schema={"player_id": pl.Utf8, "valid_from": pl.Datetime("us", "UTC"), "valid_to": pl.Datetime("us", "UTC")},
    )


def test_as_of_excludes_a_state_published_one_second_after_t():
    """The leakage test: valid_from = t + 1 s is not known at t; the half-open end excludes valid_to == t."""
    assert pregame_state_as_of(_intervals(), _T)["player_id"].to_list() == ["confirmed"]
    earlier = pregame_state_as_of(_intervals(), _T - timedelta(seconds=1))["player_id"].to_list()
    assert sorted(earlier) == ["ended_at_t", "expected"]


def test_as_of_takes_a_per_row_time_and_a_lazy_frame():
    snap = _intervals().with_columns(decision=pl.lit(_T + timedelta(seconds=1)).dt.replace_time_zone("UTC"))
    out = pregame_state_as_of(snap.lazy(), pl.col("decision")).collect()
    assert sorted(out["player_id"]) == ["confirmed", "late"]


def test_as_of_reads_any_aware_timezone_as_the_same_instant():
    """A named zone (not a fixed offset, which polars folds to UTC by itself) on t and on the columns."""
    from zoneinfo import ZoneInfo

    eastern = ZoneInfo("America/New_York")
    assert pregame_state_as_of(_intervals(), _T.astimezone(eastern))["player_id"].to_list() == ["confirmed"]
    local = _intervals().with_columns(pl.col("valid_from", "valid_to").dt.convert_time_zone("America/New_York"))
    assert pregame_state_as_of(local, _T)["player_id"].to_list() == ["confirmed"]
    per_row = local.with_columns(decision=pl.lit(_T).dt.convert_time_zone("America/New_York"))
    assert pregame_state_as_of(per_row, pl.col("decision"))["player_id"].to_list() == ["confirmed"]


def test_as_of_refuses_a_naive_time_and_a_frame_without_intervals():
    with pytest.raises(ValueError, match="timezone-aware"):
        pregame_state_as_of(_intervals(), _T.replace(tzinfo=None))
    with pytest.raises(ValueError, match="valid_to"):
        pregame_state_as_of(_intervals().drop("valid_to"), _T)


# ---------------------------------------------------------------------------
# Daily surfaces: transactions, coaches, futures, event odds (ESPN); injuries, odds, transactions
# (Yahoo). Every payload below was captured live on 2026-12-15 and trimmed to a few rows; the
# expected values are read off those captures.
# ---------------------------------------------------------------------------

DAILY_STAMP = date(2026, 12, 15)
UTC = timezone.utc

_PARSERS = [
    (parse_transactions_snapshot, TRANSACTION_SNAPSHOT_SCHEMA),
    (parse_futures_snapshot, FUTURES_SNAPSHOT_SCHEMA),
    (parse_event_odds_snapshot, EVENT_ODDS_SNAPSHOT_SCHEMA),
    (parse_yahoo_injuries_snapshot, YAHOO_INJURY_SNAPSHOT_SCHEMA),
    (parse_yahoo_odds_snapshot, YAHOO_ODDS_SNAPSHOT_SCHEMA),
    (parse_yahoo_transactions_snapshot, YAHOO_TRANSACTION_SNAPSHOT_SCHEMA),
]


# ---------------------------------------------------------------------------
# Shared contract: empty / malformed input is zero rows on the declared schema
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("parse", "schema"), _PARSERS)
@pytest.mark.parametrize(
    "payload",
    [None, {}, [], "x", {"transactions": "x", "items": 3, "events": {}, "data": {"leagues": "x", "teams": 5}}],
)
def test_malformed_payloads_degrade_to_zero_rows(parse, schema, payload):
    df = parse(payload, league="nfl", as_of_date=DAILY_STAMP)
    assert df.height == 0
    assert dict(df.schema) == schema


@pytest.mark.parametrize(
    ("parser", "capture", "schema", "kwargs"),
    [
        (parse_transactions_snapshot, "transactions_nba_2026", TRANSACTION_SNAPSHOT_SCHEMA, {}),
        (parse_coaches_snapshot, "coach_season_nba", COACH_SNAPSHOT_SCHEMA, {"season": 2027}),
        (parse_futures_snapshot, "season_futures_nba", FUTURES_SNAPSHOT_SCHEMA, {"season": 2024}),
        (parse_event_odds_snapshot, "scoreboard_odds_nba", EVENT_ODDS_SNAPSHOT_SCHEMA, {}),
    ],
)
def test_daily_snapshot_backends_match_on_captured_pages(parser, capture, schema, kwargs):
    from typing import get_args, get_type_hints

    import pandas as pd
    from polars.testing import assert_frame_equal

    reader = getattr(daily, parser.__name__.replace("parse_", "espn_"))
    for fn in (parser, reader, daily._frame):
        assert set(get_args(get_type_hints(fn)["return"])) == {pl.DataFrame, pd.DataFrame}

    raw = load_fixture("espn", capture)
    payload = [raw] if parser is parse_coaches_snapshot else raw
    args = {"league": "nba", "as_of_date": DAILY_STAMP, **kwargs}
    frame = parser(payload, **args)
    assert frame.height and list(frame.schema.items()) == list(schema.items())

    # Include the row keys, null masks and column order. IDs always use nullable integers,
    # even on a page where every ID happens to be present.
    expected = frame.to_pandas()
    for col, dtype in schema.items():
        if dtype == pl.Int64 and (col.endswith("_id") or frame[col].null_count()):
            expected[col] = pd.array(frame[col].to_list(), dtype="Int64")
    pd.testing.assert_frame_equal(parser(payload, **args, return_as_pandas=True), expected, check_exact=True)

    pages = [frame.head(1), frame.slice(1)]
    assert_frame_equal(daily._frame(pages, schema, False), frame)
    pd.testing.assert_frame_equal(daily._frame(pages, schema, True), expected, check_exact=True)


def test_coaches_parser_degrades_to_zero_rows():
    for coaches in (None, [], ["x", 3, None]):
        df = parse_coaches_snapshot(coaches, league="nfl", season=2026, as_of_date=DAILY_STAMP)
        assert (df.height, dict(df.schema)) == (0, COACH_SNAPSHOT_SCHEMA)


# ---------------------------------------------------------------------------
# ESPN transactions
# ---------------------------------------------------------------------------


def test_transactions_flatten_one_row_per_transaction():
    raw = load_fixture("espn", "transactions_nfl")
    df = parse_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    assert df.height == len(raw["transactions"]) == 6
    assert dict(df.schema) == TRANSACTION_SNAPSHOT_SCHEMA
    assert df["season"].unique().to_list() == [2026]
    assert df["team_id"].to_list() == [int(t["team"]["id"]) for t in raw["transactions"]]
    assert df["team_abbreviation"].head(3).to_list() == ["CHI", "DET", "GB"]
    assert df["transaction_date"][0] == datetime(2026, 12, 14, 8, 0, tzinfo=UTC)
    assert df["description"].to_list() == [t["description"] for t in raw["transactions"]]


def test_transaction_key_is_stable_across_days_and_unique_within_one():
    raw = load_fixture("espn", "transactions_nfl")
    today = parse_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    tomorrow = parse_transactions_snapshot(raw, league="nfl", as_of_date=date(2026, 12, 16))
    assert today["transaction_key"].to_list() == tomorrow["transaction_key"].to_list()
    assert today["transaction_key"].n_unique() == today.height
    first = raw["transactions"][0]
    expected = hashlib.sha1(f"{first['date']}|{first['team']['id']}".encode()).hexdigest()
    assert today["transaction_key"][0] == expected


def test_transaction_key_survives_espn_extending_a_days_entry():
    """ESPN bundles a team's day into one entry; a move added later must not mint a new key."""
    raw = load_fixture("espn", "transactions_nfl")
    first = raw["transactions"][0]
    assert first["description"].count(". ") >= 1  # the capture's CHI entry already bundles two moves
    later = {**raw, "transactions": [{**first, "description": first["description"] + " Released LB X."}]}
    before = parse_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    after = parse_transactions_snapshot(later, league="nfl", as_of_date=date(2026, 12, 16))
    assert after["transaction_key"][0] == before["transaction_key"][0]
    assert after["description"][0] != before["description"][0]


def test_transactions_without_a_team_id_keep_distinct_keys():
    """No real row lacked ``team.id`` on 2026-12-15; if one does, two teams' rows must not merge."""
    raw = load_fixture("espn", "transactions_nfl")
    with_ids = parse_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    for t in raw["transactions"]:
        t["team"].pop("id")
    df = parse_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    assert df["team_id"].null_count() == df.height == 6
    assert df["transaction_key"].n_unique() == 6  # all six share 2026-12-14; the abbreviation splits them
    first = raw["transactions"][0]
    assert df["transaction_key"][0] == hashlib.sha1(f"{first['date']}|abbr:CHI".encode()).hexdigest()
    assert df["transaction_key"][0] != with_ids["transaction_key"][0]
    raw["transactions"][0]["team"] = {"displayName": "Chicago Bears"}
    named = parse_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    expected = hashlib.sha1(f"{first['date']}|name:Chicago Bears".encode()).hexdigest()
    assert named["transaction_key"][0] == expected
    raw["transactions"][0]["team"] = {}
    bare = parse_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    expected = hashlib.sha1(f"{first['date']}|desc:{first['description']}".encode()).hexdigest()
    assert bare["transaction_key"][0] == expected


def test_a_league_espn_keeps_no_transactions_for_yields_no_rows():
    raw = load_fixture("espn", "transactions_cfb")
    assert raw["count"] == 0
    assert parse_transactions_snapshot(raw, league="cfb", as_of_date=DAILY_STAMP).height == 0


def test_transactions_fetch_calls_each_league_once_with_limit_500(monkeypatch):
    calls = []

    def fake_get(url, params=None):
        calls.append((url, params))
        return load_fixture("espn", "transactions_nfl" if "/nfl/" in url else "transactions_cfb")

    monkeypatch.setattr(daily, "_get", fake_get)
    # the trimmed capture holds only 2026-12-14 rows; stamped 12-16 its page already reaches past
    # yesterday, as the untrimmed 40-day page 1 does every day (paging has its own test below)
    stamp = date(2026, 12, 16)
    df = espn_transactions_snapshot(["nfl", "cfb"], as_of_date=stamp, request_delay=0)
    assert calls == [
        ("https://site.api.espn.com/apis/site/v2/sports/football/nfl/transactions", {"limit": 500}),
        ("https://site.api.espn.com/apis/site/v2/sports/football/college-football/transactions", {"limit": 500}),
    ]
    assert df.height == 6
    assert df["as_of_date"].unique().to_list() == [stamp]


def test_transactions_fetch_reads_further_pages_while_a_full_page_is_still_recent(monkeypatch):
    """A full page whose oldest row is not yet before yesterday means more rows sit on page 2.

    The page size is shrunk to the 6-row capture so the real rows exercise the loop: page 1 and
    page 2 (the same capture, as overlapping pages are) are full and all from 2026-12-14, the
    day before the snapshot, so page 3 is read; it is empty though ``pageCount`` says 6, which
    ends the loop with a warning. The overlap dedupes on ``transaction_key``.
    """
    calls = []

    def page(index, count, stem="transactions_nfl"):
        return {**load_fixture("espn", stem), "pageIndex": index, "pageCount": count}

    pages = {1: page(1, 6), 2: page(2, 6), 3: page(3, 6, "transactions_cfb")}

    def fake_get(url, params=None):
        calls.append(params)
        return pages[params.get("page", 1)]

    monkeypatch.setattr(daily, "_get", fake_get)
    monkeypatch.setattr(daily, "_TRANSACTION_PAGE", 6)
    with pytest.warns(UserWarning, match="ran out at page 3 of 6 before since_date=2026-12-14"):
        df = espn_transactions_snapshot("nfl", as_of_date=DAILY_STAMP, request_delay=0)
    assert calls == [{"limit": 6}, {"limit": 6, "page": 2}, {"limit": 6, "page": 3}]
    assert df.height == 6
    assert df["transaction_key"].n_unique() == 6
    # a day later the same page already reaches past yesterday: one request
    calls.clear()
    espn_transactions_snapshot("nfl", as_of_date=date(2026, 12, 16), request_delay=0)
    assert calls == [{"limit": 6}]
    # the feed's last page ends the loop even when it is still recent: silent on a daily run (the
    # suite turns a warning into an error), a warning when the caller asked for an older day
    calls.clear()
    pages[1] = page(1, 2)
    pages[2] = page(2, 2)
    espn_transactions_snapshot("nfl", as_of_date=DAILY_STAMP, request_delay=0)
    espn_transactions_snapshot("nfl", as_of_date=DAILY_STAMP, since_date=date(2026, 12, 14), request_delay=0)
    assert calls == [{"limit": 6}, {"limit": 6, "page": 2}] * 2
    with pytest.warns(UserWarning, match="ran out at page 2 of 2 before since_date=2026-12-13"):
        espn_transactions_snapshot("nfl", as_of_date=DAILY_STAMP, since_date=date(2026, 12, 13), request_delay=0)


def test_transactions_fetch_warns_when_page_one_is_empty_but_the_feed_counts_rows(monkeypatch):
    empty = load_fixture("espn", "transactions_cfb")
    monkeypatch.setattr(daily, "_get", lambda url, params=None: empty)
    assert espn_transactions_snapshot("cfb", as_of_date=DAILY_STAMP, request_delay=0).is_empty()  # count 0: quiet
    monkeypatch.setattr(daily, "_get", lambda url, params=None: {**empty, "count": 2565})
    with pytest.warns(UserWarning, match="no dated row though the feed counts 2565"):
        espn_transactions_snapshot("cfb", as_of_date=DAILY_STAMP, request_delay=0)


def test_injuries_fetch_rejects_a_bad_slug_in_a_list_before_any_request(monkeypatch):
    import sportsdataverse.nfl as nfl

    monkeypatch.setattr(nfl, "espn_nfl_injuries", lambda **_: pytest.fail("no request may go out"))
    with pytest.raises(ValueError, match="no espn_nope_injuries wrapper"):
        espn_injuries_snapshot(["nfl", "nope"], request_delay=0)


@pytest.mark.parametrize("listing", [{}, {"count": 1, "items": [{"id": "1"}]}])
def test_coaches_fetch_warns_when_the_answer_holds_no_refs(monkeypatch, listing):
    monkeypatch.setattr(daily, "_get", lambda url, params=None: listing)
    with pytest.warns(UserWarning, match="held no coach refs"):
        assert espn_coaches_snapshot("nfl", season=2026, as_of_date=DAILY_STAMP, request_delay=0).is_empty()
    monkeypatch.setattr(daily, "_get", lambda url, params=None: {"count": 0, "items": []})
    assert espn_coaches_snapshot("nfl", season=2026, as_of_date=DAILY_STAMP, request_delay=0).is_empty()


def test_transactions_fetch_reads_back_to_since_date_after_an_outage(monkeypatch):
    """Real NFL pages 1 (2026-12-14 .. 11-04) and 2 (11-04 .. 09-22) of 6, captured 2026-12-15."""
    pages = {1: load_fixture("espn", "transactions_nfl_p1"), 2: load_fixture("espn", "transactions_nfl_p2")}
    calls = []

    def fake_get(url, params=None):
        calls.append(params)
        return pages[params.get("page", 1)]

    monkeypatch.setattr(daily, "_get", fake_get)
    # the default reaches back to yesterday: page 1 already goes past it
    espn_transactions_snapshot("nfl", as_of_date=DAILY_STAMP, request_delay=0)
    assert calls == [{"limit": 500}]
    # after a six-week outage the pager walks on until a page reaches past since_date
    calls.clear()
    df = espn_transactions_snapshot("nfl", as_of_date=DAILY_STAMP, since_date=date(2026, 10, 1), request_delay=0)
    assert calls == [{"limit": 500}, {"limit": 500, "page": 2}]
    assert df["transaction_date"].min().date() == date(2026, 9, 22)
    assert df.height == 8  # the 11-04 rows at the page boundary are distinct teams, all kept
    # and the hard page cap stops it short, with a warning
    calls.clear()
    with pytest.warns(UserWarning, match="max_pages=1"):
        capped = espn_transactions_snapshot(
            "nfl", as_of_date=DAILY_STAMP, since_date=date(2026, 10, 1), max_pages=1, request_delay=0
        )
    assert calls == [{"limit": 500}]
    assert capped.height == 4
    with pytest.raises(ValueError, match="max_pages must be >= 1"):
        espn_transactions_snapshot("nfl", max_pages=0, request_delay=0)


def _nba_feed_by_year(monkeypatch, current, years):
    """Serve ``current`` to the bare request and ``years[season]`` to ``season=<year>``; returns the calls."""
    calls = []

    def fake_get(url, params=None):
        calls.append(params)
        answer = years[params["season"]] if "season" in params else current
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(daily, "_get", fake_get)
    return calls


def _nba_january_2026():
    """The real 2026 NBA feed as it stood on 2026-01-05: its January rows only."""
    feed = load_fixture("espn", "transactions_nba_2026")
    return {**feed, "transactions": [row for row in feed["transactions"] if row["date"] < "2026-01-06"]}


def test_transactions_new_years_day_snapshot_reads_the_year_that_just_ended(monkeypatch):
    """ESPN's 2027 feed is empty (real answer, 2026-12-25); December's moves are under ``season=2026``."""
    empty_2027, feed_2026 = (load_fixture("espn", f"transactions_nba_{year}") for year in (2027, 2026))
    calls = _nba_feed_by_year(monkeypatch, empty_2027, {2026: feed_2026})
    df = espn_transactions_snapshot("nba", as_of_date=date(2027, 1, 1), request_delay=0)
    assert calls == [{"limit": 500}, {"limit": 500, "season": 2026}]
    assert df["transaction_date"].max().date() == date(2026, 12, 20)
    # ESPN may turn the year over before the snapshot's own date does
    calls.clear()
    assert espn_transactions_snapshot("nba", as_of_date=date(2026, 12, 31), request_delay=0).height == df.height
    assert calls == [{"limit": 500}, {"limit": 500, "season": 2026}]


def test_transactions_january_snapshot_keeps_late_december(monkeypatch):
    january, feed_2025 = _nba_january_2026(), load_fixture("espn", "transactions_nba_2025")
    calls = _nba_feed_by_year(monkeypatch, january, {2025: feed_2025})
    df = espn_transactions_snapshot("nba", as_of_date=date(2026, 1, 6), request_delay=0)
    assert calls == [{"limit": 500}, {"limit": 500, "season": 2025}]
    days = df["transaction_date"].dt.date().to_list()
    assert days[:4] == [date(2026, 1, 5), date(2026, 1, 3), date(2026, 1, 2), date(2025, 12, 31)]
    assert df.height == 3 + len(feed_2025["transactions"])
    # from February the default stays in the current year; an older since_date still crosses over
    calls.clear()
    espn_transactions_snapshot("nba", as_of_date=date(2026, 2, 10), request_delay=0)
    assert calls == [{"limit": 500}]
    calls.clear()
    outage = espn_transactions_snapshot(
        "nba", as_of_date=date(2026, 2, 10), since_date=date(2025, 12, 28), request_delay=0
    )
    assert calls == [{"limit": 500}, {"limit": 500, "season": 2025}]
    assert outage["transaction_key"].to_list() == df["transaction_key"].to_list()


def test_transactions_january_snapshot_warns_when_december_was_not_read(monkeypatch):
    calls = _nba_feed_by_year(monkeypatch, _nba_january_2026(), {2025: AssetFetchError("HTTP 503")})
    with pytest.warns(UserWarning, match="the 2025 feed was not read, so moves before 2026-01-01 may be missing"):
        df = espn_transactions_snapshot("nba", as_of_date=date(2026, 1, 6), request_delay=0)
    assert df.height == 3  # the January rows are kept
    # max_pages covers both years together
    calls.clear()
    with pytest.warns(UserWarning, match="2025 feed was not read.*max_pages=1"):
        espn_transactions_snapshot("nba", as_of_date=date(2026, 1, 6), max_pages=1, request_delay=0)
    assert calls == [{"limit": 500}]


def test_transactions_january_snapshot_reads_december_after_a_bad_january_page(monkeypatch):
    """A January page that cannot be paged past warns, and December is still read."""
    january = {k: v for k, v in _nba_january_2026().items() if k != "pageCount"}
    # every row on or after since_date (January 1): the pager has to ask whether page 2 exists
    december = load_fixture("espn", "transactions_nba_2025")
    calls = _nba_feed_by_year(monkeypatch, january, {2025: december})
    with pytest.warns(UserWarning, match="cannot say whether page 2 exists"):
        df = espn_transactions_snapshot("nba", as_of_date=date(2026, 1, 2), request_delay=0)
    assert calls == [{"limit": 500}, {"limit": 500, "season": 2025}]
    assert df.height == 3 + len(december["transactions"])


@pytest.mark.parametrize("error", [AssetFetchError("403"), ValueError("HTTP 400: bad request")])
def test_transactions_fetch_keeps_page_one_when_a_later_page_fails(monkeypatch, error):
    def fake_get(url, params=None):
        if params.get("page"):
            raise error
        return {**load_fixture("espn", "transactions_nfl"), "pageIndex": 1, "pageCount": 6}

    monkeypatch.setattr(daily, "_get", fake_get)
    with pytest.warns(UserWarning, match="page 2 of 6 failed"):
        df = espn_transactions_snapshot("nfl", as_of_date=DAILY_STAMP, request_delay=0)
    assert df.height == 6


def test_transactions_fetch_warns_when_a_recent_page_has_no_page_count(monkeypatch):
    raw = {k: v for k, v in load_fixture("espn", "transactions_nfl").items() if k != "pageCount"}
    monkeypatch.setattr(daily, "_get", lambda url, params=None: raw)
    with pytest.warns(UserWarning, match="cannot say whether page 2 exists"):
        df = espn_transactions_snapshot("nfl", as_of_date=DAILY_STAMP, request_delay=0)
    assert df.height == 6


def test_transactions_fetch_stops_when_the_page_index_does_not_advance(monkeypatch):
    """ESPN ignoring ``page`` (answering page 1 again) must not loop forever."""
    calls = []
    raw = {**load_fixture("espn", "transactions_nfl"), "pageIndex": 1, "pageCount": 6}
    monkeypatch.setattr(daily, "_get", lambda url, params=None: calls.append(params) or raw)
    with pytest.warns(UserWarning, match=r"\(1/6\) cannot say whether page 3 exists"):
        df = espn_transactions_snapshot("nfl", as_of_date=DAILY_STAMP, request_delay=0)
    assert calls == [{"limit": 500}, {"limit": 500, "page": 2}]
    assert df.height == 6


# ---------------------------------------------------------------------------
# ESPN coaches
# ---------------------------------------------------------------------------


def test_coach_row_reads_the_team_id_from_the_team_ref():
    nfl = parse_coaches_snapshot([load_fixture("espn", "season_coach_nfl")], league="nfl", season=2026)
    assert nfl.drop("as_of_date").to_dicts() == [
        {
            "league": "nfl",
            "season": 2026,
            "coach_id": 4872749,
            "first_name": "Mike",
            "last_name": "LaFleur",
            "team_id": 22,
            "experience": 0,
        }
    ]
    as_tuple = parse_coaches_snapshot((load_fixture("espn", "season_coach_nfl"),), league="nfl", season=2026)
    assert as_tuple.drop("as_of_date").to_dicts() == nfl.drop("as_of_date").to_dicts()
    mbb = parse_coaches_snapshot([load_fixture("espn", "season_coach_mbb")], league="mbb", season=2027)
    # a college coach object carries no experience key: null, not 0
    assert (mbb["coach_id"][0], mbb["team_id"][0], mbb["experience"][0]) == (32116, 2, None)


def test_coaches_fetch_derefs_each_ref_sequentially_over_https_and_keeps_the_rest(monkeypatch):
    listing = load_fixture("espn", "season_coaches_nfl")
    assert listing["count"] == 32
    listing = {**listing, "count": 3, "items": listing["items"][:3]}
    coach = load_fixture("espn", "season_coach_nfl")
    calls, sleeps, list_params = [], [], []

    def fake_get(url, params=None):
        calls.append(url)
        if url.endswith("/coaches"):
            list_params.append(params)
            return listing
        if "/coaches/4408695" in url:
            raise AssetFetchError("403")
        return coach

    monkeypatch.setattr(daily, "_get", fake_get)
    monkeypatch.setattr(daily.time, "sleep", sleeps.append)
    with pytest.warns(daily.CoachesSkippedWarning, match="coaches_skipped=1 of 3") as caught:
        df = espn_coaches_snapshot("nfl", season=2026, as_of_date=DAILY_STAMP, request_delay=0.25)
    skip = next(w.message for w in caught if isinstance(w.message, daily.CoachesSkippedWarning))
    assert (skip.coaches_skipped, skip.coaches_total) == (1, 3)
    assert skip.skipped_refs == [r for r in calls[1:] if "/coaches/4408695" in r]
    assert calls[0] == "https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2026/coaches"
    assert calls[1:] == [item["$ref"].replace("http://", "https://") for item in listing["items"]]
    assert list_params == [{"limit": 500}]
    assert sleeps == [0.25, 0.25, 0.25]  # after the list, then between the three derefs
    assert df.height == 2
    assert df["season"].unique().to_list() == [2026]


@pytest.mark.parametrize("answer", [ValueError("HTTP 400: bad request"), {}])
def test_coaches_fetch_skips_a_bad_coach_ref_and_keeps_the_league(monkeypatch, answer):
    """One HTTP 400 (``_get`` raises ValueError) or empty body must not cost the other coaches."""
    listing = load_fixture("espn", "season_coaches_nfl")
    coach = load_fixture("espn", "season_coach_nfl")
    bad = listing["items"][5]["$ref"].replace("http://", "https://")

    def fake_get(url, params=None):
        if url.endswith("/coaches"):
            return listing
        if url == bad:
            if isinstance(answer, Exception):
                raise answer
            return answer
        return coach

    monkeypatch.setattr(daily, "_get", fake_get)
    with pytest.warns(daily.CoachesSkippedWarning, match="coaches_skipped=1 of 32") as caught:
        df = espn_coaches_snapshot("nfl", season=2026, as_of_date=DAILY_STAMP, request_delay=0)
    assert df.height == 31
    skip = next(w.message for w in caught if isinstance(w.message, daily.CoachesSkippedWarning))
    assert skip.skipped_refs == [bad]
    assert str(pickle.loads(pickle.dumps(skip))) == str(skip)


def test_coaches_fetch_raises_when_every_ref_fails(monkeypatch):
    listing = load_fixture("espn", "season_coaches_nfl")

    def fake_get(url, params=None):
        if url.endswith("/coaches"):
            return listing
        raise ValueError("HTTP 400: bad request")

    monkeypatch.setattr(daily, "_get", fake_get)
    with pytest.raises(ValueError, match="HTTP 400"):
        espn_coaches_snapshot("nfl", season=2026, as_of_date=DAILY_STAMP, request_delay=0)


def test_coaches_fetch_warns_when_the_list_is_short_of_its_count(monkeypatch):
    listing = load_fixture("espn", "season_coaches_nfl")
    short = {**listing, "items": listing["items"][:1]}  # count still says 32
    coach = load_fixture("espn", "season_coach_nfl")
    monkeypatch.setattr(daily, "_get", lambda url, params=None: short if url.endswith("/coaches") else coach)
    with pytest.warns(UserWarning, match="lists 32 items but returned 1"):
        df = espn_coaches_snapshot("nfl", season=2026, as_of_date=DAILY_STAMP, request_delay=0)
    assert df.height == 1


def test_an_id_past_int64_is_null_with_a_warning_not_a_crash():
    raw = load_fixture("espn", "transactions_nfl")
    raw["transactions"][0]["team"]["id"] = "99999999999999999999"
    with pytest.warns(SchemaDriftWarning, match="transaction.team.id"):
        df = parse_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    assert df["team_id"].to_list()[:2] == [None, 8]
    assert mod._as_int("99999999999999999999") is None


def test_core_delay_reads_the_environment(monkeypatch):
    monkeypatch.setenv("SDV_PY_ESPN_CORE_DELAY", "2.5")
    assert daily._core_delay(None) == 2.5
    assert daily._core_delay(0) == 0
    monkeypatch.setenv("SDV_PY_ESPN_CORE_DELAY", "fast")
    assert daily._core_delay(None) == 0.5


# ---------------------------------------------------------------------------
# ESPN futures
# ---------------------------------------------------------------------------


def test_futures_split_athlete_and_team_markets():
    raw = load_fixture("espn", "season_futures_nfl")
    df = parse_futures_snapshot(raw, league="nfl", season=2026, as_of_date=DAILY_STAMP)
    assert dict(df.schema) == FUTURES_SNAPSHOT_SCHEMA
    assert df.height == 8
    mvp = df.filter(pl.col("future_id") == 1208)
    bowl = df.filter(pl.col("future_id") == 1561)
    assert mvp["future_name"][0] == "Regular Season MVP"
    assert mvp["athlete_id"].to_list() == [4361741, 3915511, 3918298, 4430878]
    assert mvp["team_id"].null_count() == 4
    assert bowl["athlete_id"].null_count() == 4 and bowl["team_id"].null_count() == 0
    assert df["provider_id"].unique().to_list() == [100]
    assert df["provider_name"].unique().to_list() == ["DraftKings"]
    assert mvp["value"].head(2).to_list() == ["-400", "+450"]
    assert mvp["odds_american"].head(2).to_list() == [-400, 450]
    assert df["odds_american"].to_list() == [int(v) for v in df["value"]]


def test_an_empty_futures_list_is_zero_rows():
    raw = load_fixture("espn", "season_futures_wbb")
    assert parse_futures_snapshot(raw, league="wbb", season=2027).height == 0


def test_futures_fetch_reads_the_current_season_when_none_is_given(monkeypatch):
    calls = []

    def fake_get(url, params=None):
        calls.append((url, params))
        return (
            {"season": {"year": 2026}} if url.endswith("/leagues/nfl") else load_fixture("espn", "season_futures_nfl")
        )

    monkeypatch.setattr(daily, "_get", fake_get)
    # the committed capture keeps ESPN's count (21) over its 2 trimmed markets: the shortfall warns
    with pytest.warns(UserWarning, match="lists 21 items but returned 2"):
        df = espn_futures_snapshot("nfl", as_of_date=DAILY_STAMP, request_delay=0)
    assert calls == [
        ("https://sports.core.api.espn.com/v2/sports/football/leagues/nfl", None),
        ("https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2026/futures", {"limit": 500}),
    ]
    assert df["season"].unique().to_list() == [2026]


@pytest.mark.parametrize(
    ("ref", "kind", "expected"),
    [
        (
            {"$ref": "http://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2026/teams/22?lang=en"},
            "teams",
            22,
        ),
        ("http://x/v2/sports/football/leagues/nfl/seasons/2026/athletes/4361741", "athletes", 4361741),
        ({"$ref": "http://x/seasons/2026/teams/22?lang=en"}, "athletes", None),
        ({"$ref": "http://x/seasons/2026/teams/22x"}, "teams", None),
        (None, "teams", None),
        ({}, "teams", None),
        ({"$ref": "http://x/seasons/2026/teams/99999999999999999999"}, "teams", None),  # past Int64
    ],
)
def test_ref_id_reads_the_integer_after_the_kind(ref, kind, expected):
    assert _ref_id(ref, kind) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("+450", 450),
        ("-400", -400),
        ("+100", 100),
        (-115, -115),
        (190, 190),
        ("EVEN", 100),
        ("even", 100),
        ("+45", None),
        ("0", None),
        ("4.5", None),
        ("+4.5", None),
        ("OFF", None),
        ("", None),
        (True, None),
        (None, None),
        (-110.0, None),
        (10**7, None),
        ("+99999999999999999999999", None),
    ],
)
def test_american_odds_parse_never_raises(raw, expected):
    assert _american(raw) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("+4.5", 4.5),
        ("-4.5", -4.5),
        ("o224.5", 224.5),
        ("u227.5", 227.5),
        (4.5, 4.5),
        (224, 224.0),
        ("PK", 0.0),
        ("4.5x", None),
        ("", None),
        (None, None),
        (False, None),
        (10**400, None),
        (float("nan"), None),
    ],
)
def test_line_parse_never_raises(raw, expected):
    assert _line(raw) == expected


# ---------------------------------------------------------------------------
# ESPN event odds
# ---------------------------------------------------------------------------


def test_event_odds_read_open_and_close_for_every_market():
    raw = load_fixture("espn", "scoreboard_odds_nba")
    df = parse_event_odds_snapshot(raw, league="nba", as_of_date=DAILY_STAMP)
    assert dict(df.schema) == EVENT_ODDS_SNAPSHOT_SCHEMA
    assert df.height == 2
    row = df.row(0, named=True)
    assert row == {
        "as_of_date": DAILY_STAMP,
        "league": "nba",
        "event_id": 401910115,
        "event_date": datetime(2026, 12, 16, 1, 0, tzinfo=UTC),
        "status_state": "pre",
        "provider_id": 100,
        "provider_name": "DraftKings",
        "details": "SA -4.5",
        "spread": 4.5,
        "over_under": 224.5,
        "home_team_id": 5,
        "away_team_id": 24,
        "home_favorite": False,
        "away_favorite": True,
        "home_moneyline_open": 162,
        "home_moneyline_close": 162,
        "away_moneyline_open": -194,
        "away_moneyline_close": -194,
        "home_spread_open": 4.5,
        "home_spread_close": 4.5,
        "home_spread_odds_open": -111,
        "home_spread_odds_close": -105,
        "away_spread_odds_open": -109,
        "away_spread_odds_close": -115,
        "total_open": 227.5,
        "total_close": 224.5,
        "over_odds_open": -110,
        "over_odds_close": -108,
        "under_odds_open": -110,
        "under_odds_close": -112,
    }


def test_nfl_event_odds_parse_the_upcoming_game():
    df = parse_event_odds_snapshot(load_fixture("espn", "scoreboard_odds_nfl"), league="nfl", as_of_date=DAILY_STAMP)
    assert df.height == 1
    assert (df["event_id"][0], df["status_state"][0], df["provider_name"][0]) == (401873124, "pre", "DraftKings")
    assert df.select(pl.all().is_null().sum()).sum_horizontal()[0] == 0


def test_events_without_odds_contribute_no_rows():
    raw = load_fixture("espn", "scoreboard_odds_nfl_final")
    assert len(raw["events"]) == 2
    assert all(not e["competitions"][0].get("odds") for e in raw["events"])
    assert parse_event_odds_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP).height == 0


def test_event_odds_fetch_asks_one_date_at_a_time_and_dedupes(monkeypatch):
    calls = []

    def fake_get(url, params=None):
        calls.append((url, params))
        return load_fixture("espn", "scoreboard_odds_nba")

    monkeypatch.setattr(daily, "_get", fake_get)
    df = espn_event_odds_snapshot("nba", start_date=date(2026, 12, 30), days=3, as_of_date=DAILY_STAMP, request_delay=0)
    assert [p["dates"] for _, p in calls] == ["20261230", "20261231", "20270101", "20270102"]
    assert {u for u, _ in calls} == {"https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard"}
    assert df.height == 2  # the same two events on every date are kept once


def test_event_odds_fetch_asks_college_scoreboards_for_every_division_i_game(monkeypatch):
    calls = []
    monkeypatch.setattr(daily, "_get", lambda url, params=None: calls.append(params) or {})
    espn_event_odds_snapshot(["mbb", "cfb", "nfl"], start_date=date(2026, 12, 15), days=0, request_delay=0)
    assert calls == [
        {"dates": "20261215", "groups": 50, "limit": 1000},
        {"dates": "20261215", "groups": 80, "limit": 1000},
        {"dates": "20261215"},
    ]


def test_event_odds_fetch_starts_on_todays_eastern_date_by_default(monkeypatch):
    calls = []
    monkeypatch.setattr(daily, "_get", lambda url, params=None: calls.append(params["dates"]) or {})
    before = datetime.now(ZoneInfo("America/New_York")).date()
    espn_event_odds_snapshot("nba", days=0, request_delay=0)
    after = datetime.now(ZoneInfo("America/New_York")).date()
    assert calls[0] in {before.strftime("%Y%m%d"), after.strftime("%Y%m%d")}


def test_event_odds_fetch_refuses_a_negative_window():
    with pytest.raises(ValueError, match="days must be >= 0"):
        espn_event_odds_snapshot("nba", days=-1, request_delay=0)


@pytest.mark.parametrize(
    "fetch",
    [
        lambda: espn_transactions_snapshot("notaleague", request_delay=0),
        lambda: espn_coaches_snapshot("notaleague", request_delay=0),
        lambda: espn_futures_snapshot("notaleague", request_delay=0),
        lambda: espn_event_odds_snapshot("notaleague", request_delay=0),
        lambda: yahoo_injuries_snapshot("notaleague", request_delay=0),
        lambda: yahoo_odds_snapshot("notaleague", request_delay=0),
        lambda: yahoo_transactions_snapshot("notaleague", ["x"], request_delay=0),
    ],
)
def test_unknown_league_raises_before_any_request(fetch, monkeypatch):
    monkeypatch.setattr(daily, "_get", lambda *a, **k: pytest.fail("no request expected"))
    monkeypatch.setattr(ysnap, "_yahoo_get", lambda *a, **k: pytest.fail("no request expected"))
    with pytest.raises(ValueError, match="unknown league 'notaleague'"):
        fetch()


# ---------------------------------------------------------------------------
# Yahoo
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("yahoo_id", "league", "expected"),
    [
        ("nfl.t.22", "nfl", 22),
        ("nba.t.5", "nba", 5),
        ("nba.t.5", "nfl", None),  # another league's id is never read as this league's
        ("ncaaf.t.69", "cfb", None),  # no documented identity in college
        ("nfl.t.0", "nfl", None),
        ("nfl.t.31", "nfl", None),  # no ESPN NFL team 31
        ("nfl.t.34", "nfl", 34),
        ("nba.t.31", "nba", None),
        ("nfl.t.\u00b2", "nfl", None),
        ("nfl.t.x", "nfl", None),
        (None, "nfl", None),
    ],
)
def test_yahoo_team_ids_reach_espn_only_through_the_documented_identity(yahoo_id, league, expected):
    assert _yahoo_espn_team_id(yahoo_id, league) == expected


def test_yahoo_injuries_flatten_to_the_player_grain():
    raw = load_fixture("yahoo", "shangrila_league_injuries_nfl")
    df = parse_yahoo_injuries_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    assert dict(df.schema) == YAHOO_INJURY_SNAPSHOT_SCHEMA
    assert df.height == 6
    assert df["yahoo_team_id"].unique(maintain_order=True).to_list() == ["nfl.t.1", "nfl.t.2"]
    assert df["espn_team_id"].unique(maintain_order=True).to_list() == [1, 2]
    first = df.row(0, named=True)
    assert (first["yahoo_player_id"], first["player_position"], first["injury_type_id"]) == ("nfl.p.33175", "DT", "Q")
    assert first["injury_start_date"] == date(2026, 12, 11)
    college = parse_yahoo_injuries_snapshot(raw, league="cfb", as_of_date=DAILY_STAMP)
    assert college["espn_team_id"].null_count() == college.height


def test_yahoo_odds_flatten_to_one_row_per_option():
    raw = load_fixture("yahoo", "shangrila_playbook_league_odds_nba")
    games = raw["data"]["leagues"][0]["nbaGames"]
    df = parse_yahoo_odds_snapshot(raw, league="nba", as_of_date=DAILY_STAMP)
    assert dict(df.schema) == YAHOO_ODDS_SNAPSHOT_SCHEMA
    assert df.height == sum(len(b["options"]) for g in games for b in g["bets"]) == 12
    spread = df.filter(pl.col("option_id") == 817509529).row(0, named=True)
    assert spread["bet_type"] == "SPREAD" and spread["option_key"] == "points"
    assert (spread["option_value"], spread["odds_american"], spread["odds_decimal"]) == (5.5, -111, 1.9)
    assert (spread["yahoo_option_team_id"], spread["espn_option_team_id"]) == ("nba.t.5", 5)
    assert (spread["espn_home_team_id"], spread["espn_away_team_id"]) == (5, 24)
    assert spread["start_time"] == datetime(2026, 12, 16, 1, 0, tzinfo=UTC)
    moneyline = df.filter(pl.col("bet_type") == "MONEY_LINE")
    assert moneyline["option_value"].null_count() == moneyline.height
    assert sorted(moneyline.head(2)["odds_american"].to_list()) == [-217, 177]


def test_yahoo_final_nfl_odds_keep_the_pregame_and_live_bet_apart():
    raw = load_fixture("yahoo", "shangrila_playbook_league_odds_nfl")
    df = parse_yahoo_odds_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    # 2 games x 3 bet types x {PREGAME, LIVE} x 2 options
    assert df.height == 24
    assert df["game_status"].unique().to_list() == ["FINAL"]
    per_game = df.group_by("yahoo_game_id", "bet_type", "bet_event_state").len()
    assert per_game["len"].unique().to_list() == [2]
    assert sorted(df["bet_event_state"].unique().to_list()) == ["LIVE", "PREGAME"]
    pregame_ml = df.filter(
        (pl.col("yahoo_game_id") == "nfl.g.20261210017")
        & (pl.col("bet_type") == "MONEY_LINE")
        & (pl.col("bet_event_state") == "PREGAME")
    )
    assert sorted(pregame_ml["odds_american"].to_list()) == [-233, 190]
    assert df["odds_american"].null_count() == 0


def test_yahoo_transactions_flatten_one_team_page():
    raw = load_fixture("yahoo", "shangrila_team_transactions_nfl_22")
    df = parse_yahoo_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    assert dict(df.schema) == YAHOO_TRANSACTION_SNAPSHOT_SCHEMA
    assert df.height == 5
    assert df["transaction_date"].unique().to_list() == [date(2026, 12, 7)]
    assert df["espn_team_id"].unique().to_list() == [22]
    first = df.row(0, named=True)
    assert (first["type_short_name"], first["yahoo_player_id"], first["yahoo_team_to_id"]) == (
        "REL",
        "nfl.p.33644",
        None,
    )
    assert df["transaction_key"].n_unique() == 5
    tx = raw["data"]["teams"][0]["transactions"][0]
    parts = [tx["transactionDate"][:10], "nfl.t.22", tx["player"]["playerId"], tx["type"]["id"]]
    assert first["transaction_key"] == hashlib.sha1("|".join(parts).encode()).hexdigest()


def test_yahoo_transaction_key_survives_an_edited_comment_and_a_new_utc_offset():
    raw = load_fixture("yahoo", "shangrila_team_transactions_nfl_22")
    before = parse_yahoo_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    raw["data"]["teams"][0]["transactions"][0]["comment"] += " (corrected)"
    for tx in raw["data"]["teams"][0]["transactions"]:
        assert tx["transactionDate"].endswith("-08:00")
        tx["transactionDate"] = tx["transactionDate"].replace("-08:00", "-07:00")
    after = parse_yahoo_transactions_snapshot(raw, league="nfl", as_of_date=date(2026, 12, 16))
    assert after["transaction_key"].to_list() == before["transaction_key"].to_list()
    assert after["comment"][0] != before["comment"][0]


def test_yahoo_dates_that_are_not_real_dates_read_as_null():
    raw = load_fixture("yahoo", "shangrila_team_transactions_nfl_22")
    raw["data"]["teams"][0]["transactions"][0]["transactionDate"] = "2026-02-30-08:00"
    df = parse_yahoo_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    assert df.height == 5
    assert df["transaction_date"].to_list()[:2] == [None, date(2026, 12, 7)]
    assert daily._utc("0001-01-01T00:00+01:00") is None


@pytest.mark.parametrize("blank", [None, {"playerId": "", "id": ""}])
@pytest.mark.parametrize("missing", ["player", "type"])
def test_yahoo_transactions_without_a_player_or_type_keep_separate_rows(missing, blank):
    raw = load_fixture("yahoo", "shangrila_team_transactions_nfl_22")
    first, second = raw["data"]["teams"][0]["transactions"][:2]
    second.update({k: first[k] for k in ("transactionDate", "player", "type")})
    first[missing] = second[missing] = blank
    assert first["comment"] != second["comment"]
    df = parse_yahoo_transactions_snapshot(raw, league="nfl", as_of_date=DAILY_STAMP)
    assert df["transaction_key"].n_unique() == df.height == 5


def test_yahoo_transactions_keep_the_other_teams_when_one_answers_400(monkeypatch):
    def fake_get(query, params):
        if params["teamId"] == "nfl.t.99":
            raise ValueError("HTTP 400: bad request")
        return load_fixture("yahoo", "shangrila_team_transactions_nfl_22")

    monkeypatch.setattr(ysnap, "_yahoo_get", fake_get)
    with pytest.warns(UserWarning, match=r"1 of 2 fetches failed \(nfl.t.99\)"):
        df = yahoo_transactions_snapshot("nfl", ["nfl.t.22", "nfl.t.99"], as_of_date=DAILY_STAMP, request_delay=0)
    assert df.height == 5
    with pytest.raises(ValueError, match="HTTP 400"):
        yahoo_transactions_snapshot("nfl", "nfl.t.99", as_of_date=DAILY_STAMP, request_delay=0)


def test_yahoo_transactions_take_one_team_id_as_one_request(monkeypatch):
    calls = []
    monkeypatch.setattr(
        ysnap,
        "_yahoo_get",
        lambda query, params: calls.append(params) or load_fixture("yahoo", "shangrila_team_transactions_nfl_22"),
    )
    df = yahoo_transactions_snapshot("nfl", "nfl.t.22", as_of_date=DAILY_STAMP, request_delay=0)
    assert calls == [{"teamId": "nfl.t.22"}]
    assert df.height == 5


def test_yahoo_fetchers_send_yahoo_league_keys(monkeypatch):
    calls = []

    def fake(query, params):
        calls.append((query, params))
        return {
            "leagueInjuries": load_fixture("yahoo", "shangrila_league_injuries_nfl"),
            "playbookLeagueOdds": load_fixture("yahoo", "shangrila_playbook_league_odds_nba"),
            "teamTransactions": load_fixture("yahoo", "shangrila_team_transactions_nfl_22"),
        }[query]

    monkeypatch.setattr(ysnap, "_yahoo_get", fake)
    assert yahoo_injuries_snapshot("nfl", as_of_date=DAILY_STAMP, request_delay=0).height == 6
    assert yahoo_odds_snapshot("mbb", as_of_date=DAILY_STAMP, request_delay=0).height == 12
    assert yahoo_transactions_snapshot("nfl", ["nfl.t.22"], as_of_date=DAILY_STAMP, request_delay=0).height == 5
    assert calls == [
        ("leagueInjuries", {"leagueId": "nfl"}),
        ("playbookLeagueOdds", {"league": "ncaab"}),
        ("teamTransactions", {"teamId": "nfl.t.22"}),
    ]


def test_pandas_output_keeps_ids_as_nullable_integers():
    df = parse_futures_snapshot(
        load_fixture("espn", "season_futures_nfl"),
        league="nfl",
        season=2026,
        as_of_date=DAILY_STAMP,
        return_as_pandas=True,
    )
    assert str(df["team_id"].dtype) == "Int64"
    assert str(df["athlete_id"].dtype) == "Int64"


# ---------------------------------------------------------------------------
# Live
# ---------------------------------------------------------------------------


@skip_if_no_live
def test_live_nfl_transactions_snapshot():
    df = espn_transactions_snapshot("nfl", request_delay=0)
    assert df.height > 0
    assert df["team_id"].null_count() == 0
    assert df["transaction_key"].n_unique() == df.height


@skip_if_no_live
def test_live_nfl_futures_snapshot():
    df = espn_futures_snapshot("nfl", request_delay=0.5)
    assert df.height > 0
    assert (df["athlete_id"].is_null() != df["team_id"].is_null()).all()


@skip_if_no_live
def test_live_yahoo_nfl_injuries_snapshot():
    df = yahoo_injuries_snapshot("nfl", request_delay=0)
    assert df.height > 0
    assert df["espn_team_id"].null_count() == 0


def test_moved_public_names_still_import_from_espn_snapshots_and_the_top_level():
    import sportsdataverse

    for home, names in ((daily, daily.__all__), (ysnap, ysnap.__all__)):
        for name in names:
            assert getattr(mod, name) is getattr(home, name), name
    for name in (
        "espn_transactions_snapshot",
        "espn_coaches_snapshot",
        "espn_futures_snapshot",
        "espn_event_odds_snapshot",
        "yahoo_injuries_snapshot",
        "yahoo_odds_snapshot",
        "yahoo_transactions_snapshot",
    ):
        assert getattr(sportsdataverse, name) is getattr(mod, name), name
    with pytest.raises(AttributeError, match="no attribute 'not_a_name'"):
        mod.not_a_name  # noqa: B018


@pytest.mark.parametrize(("league", "name"), [("mlb", "depthcharts_mlb"), ("nhl", "team_depthcharts_nhl")])
def test_depthchart_keeps_athletes_in_every_published_position(league, name):
    raw = load_fixture("espn", name)
    expected = [
        (int(group["id"]), slot, int(position["position"]["id"]), rank, int(athlete["id"]))
        for group in raw["depthchart"]
        for slot, position in group["positions"].items()
        for rank, athlete in enumerate(position["athletes"], 1)
    ]
    assert len({row[-1] for row in expected}) < len(expected)
    result = parse_depthchart_snapshot(raw, league=league, as_of_date=STAMP)
    assert result.select("group_id", "position_slot", "position_id", "depth_rank", "athlete_id").rows() == expected


def test_core_odds_ids_only_come_from_the_requested_path_segment():
    markets = load_fixture("espn", "event_odds_nba")["items"]
    assert len(markets) == 13
    for quote in markets:
        assert daily._ref_id(quote, "events") == 401584793
        assert daily._ref_id(quote, "odds") == int(quote["provider"]["id"])
        home = quote["homeTeamOdds"]["team"]
        away = quote["awayTeamOdds"]["team"]
        assert daily._ref_id(home, "teams") == 15
        assert daily._ref_id(away, "teams") == 8
        # Another resource embedded in a query or fragment cannot identify this object.
        path = quote["$ref"].split("?")[0]
        for separator in ("?team=", "#"):
            assert daily._ref_id(path + separator + home["$ref"], "teams") is None
        assert daily._ref_id(path + "#results", "odds") == int(quote["provider"]["id"])


def test_yahoo_nba_option_prices_keep_their_market_and_side():
    raw = load_fixture("yahoo", "shangrila_playbook_league_odds_nba")
    result = parse_yahoo_odds_snapshot(raw, league="nba", as_of_date=DAILY_STAMP)
    expected = [
        (
            game["gameId"],
            game["homeTeamId"],
            game["awayTeamId"],
            bet["provider"],
            bet["id"],
            option["id"],
            next(iter(option["teamIds"]), None),
            option["americanOdds"],
            float(option["decimalOdds"]),
        )
        for game in raw["data"]["leagues"][0]["nbaGames"]
        for bet in game["bets"]
        for option in bet["options"]
    ]
    assert (
        result.select(
            "yahoo_game_id",
            "yahoo_home_team_id",
            "yahoo_away_team_id",
            "provider",
            "bet_id",
            "option_id",
            "yahoo_option_team_id",
            "odds_american",
            "odds_decimal",
        ).rows()
        == expected
    )
