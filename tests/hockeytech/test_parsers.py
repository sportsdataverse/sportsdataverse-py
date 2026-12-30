# tests/hockeytech/test_parsers.py
from __future__ import annotations


import polars as pl
import pytest

from tests.conftest import load_fixture


def _load(stem):
    return load_fixture("hockeytech", stem)


def test_derive_season_year_century_rollover():
    from sportsdataverse.hockeytech._parsers import _derive_season_year

    assert _derive_season_year("1999-00 Regular Season") == 2000
    assert _derive_season_year("2024-25 Regular Season") == 2025
    assert _derive_season_year("2024 Regular Season") == 2024


def test_parse_seasons_columns_and_year_derivation():
    from sportsdataverse.hockeytech._parsers import parse_seasons

    df = parse_seasons(_load("pwhl_seasons"))
    assert isinstance(df, pl.DataFrame)
    for col in ("season_id", "season_name", "season_short", "season_yr", "game_type_label"):
        assert col in df.columns
    # "2024-25 Regular Season" -> end-year 2025, label "regular"
    row = df.filter(pl.col("season_name").str.contains("2024-25 Regular"))
    if row.height:
        assert row["season_yr"][0] == 2025
        assert row["game_type_label"][0] == "regular"


def test_resolve_season_id_end_year_to_integer(monkeypatch):
    from sportsdataverse.hockeytech import _leagues

    monkeypatch.setattr(_leagues, "_fetch_seasons_raw", lambda league: _load("pwhl_seasons"))
    sid = _leagues.resolve_season_id("pwhl", season=2025, game_type="regular")
    assert isinstance(sid, int) and sid > 0


def test_resolve_season_id_passthrough_explicit_id():
    from sportsdataverse.hockeytech import _leagues

    assert _leagues.resolve_season_id("pwhl", season_id=5) == 5


_SCHEDULE_COLS = [
    "game_id",
    "game_date",
    "game_status",
    "home_team",
    "home_team_id",
    "home_score",
    "away_team",
    "away_team_id",
    "away_score",
    "venue",
    "season_id",
    "game_type",
]


def test_parse_schedule_season_scoped_view_one_row_per_game():
    from sportsdataverse.hockeytech._parsers import parse_schedule

    df = parse_schedule(_load("pwhl_schedule_8"))
    assert df.columns == _SCHEDULE_COLS
    assert df.height == 120 and df["game_id"].n_unique() == 120
    assert set(df["season_id"]) == {8}
    assert set(df["game_status"]) == {"Final", "Final OT", "Final SO"}
    first = df.row(0, named=True)
    assert first["home_team"] and first["home_team_id"] > 0 and first["away_score"].isdigit()


def test_parse_schedule_scorebar_maps_to_the_same_columns():
    from sportsdataverse.hockeytech._parsers import parse_schedule

    df = parse_schedule(_load("pwhl_schedule_2025"))
    assert df.columns == _SCHEDULE_COLS
    assert df.height == 200


def test_parse_schedule_empty_keeps_the_documented_columns():
    """A None/empty payload, or a filter that keeps nothing, is zero rows with the 12 columns."""
    from sportsdataverse.hockeytech._parsers import parse_schedule

    for payload, kw in [
        (None, {}),
        ({}, {}),
        ({"SiteKit": {"Schedule": []}}, {}),
        (_load("pwhl_schedule_8"), {"season_id": 9}),
    ]:
        df = parse_schedule(payload, **kw)
        assert df.height == 0 and df.columns == _SCHEDULE_COLS
        ids = {c for c in df.columns if c.endswith("_id")}
        assert {df.schema[c] for c in ids} == {pl.Int64}  # task 5.2: ids are Int64 empty or not
        assert {df.schema[c] for c in df.columns if c not in ids} == {pl.String}
        pdf = parse_schedule(payload, return_as_pandas=True, **kw)
        assert pdf.shape == (0, len(_SCHEDULE_COLS)) and list(pdf.columns) == _SCHEDULE_COLS


def test_parse_schedule_unplayed_games_carry_their_start_time():
    """Real AHL 2026-27 rows: unplayed games (status 1) have their start time in ``game_status``."""
    from sportsdataverse.hockeytech._parsers import parse_schedule

    df = parse_schedule(_load("ahl_schedule_94"), season_id=94)
    assert df.height == 5 and df.columns == _SCHEDULE_COLS
    unplayed = df.filter(pl.col("game_status").str.contains(r"^\d{1,2}:\d{2} [ap]m [A-Z]{3}$"))
    assert unplayed["game_id"].to_list() == [1029104, 1029105, 1029107]
    assert unplayed["game_status"].to_list() == ["7:00 pm EDT", "7:00 pm EDT", "7:05 pm EDT"]
    played = df.filter(~pl.col("game_id").is_in(unplayed["game_id"].implode()))
    assert played["game_status"].to_list() == ["Final", "Final"]


def test_parse_schedule_season_id_drops_other_seasons():
    """Scorebar ignores ``season_id``: the reply asked for season 5 holds 6 seasons."""
    from sportsdataverse.hockeytech._parsers import parse_schedule

    raw = _load("pwhl_schedule_2025")
    assert len({g["SeasonID"] for g in raw["SiteKit"]["Scorebar"]}) == 6
    df = parse_schedule(raw, season_id=5)
    assert df.height == 90
    assert set(df["season_id"]) == {5}
    assert parse_schedule(raw, return_as_pandas=True, season_id=5).shape == (90, len(_SCHEDULE_COLS))


def test_parse_standings_has_team_rank_and_points():
    from sportsdataverse.hockeytech._parsers import parse_standings

    df = parse_standings(_load("pwhl_standings_5"))
    for col in (
        "team",
        "team_rank",
        "games_played",
        "points",
        "wins",
        "losses",
        "regulation_wins",
        "non_reg_wins",
        "non_reg_losses",
    ):
        assert col in df.columns

    import polars as pl

    df2 = df.with_columns(
        [
            pl.col("wins").cast(pl.Int64, strict=False),
            pl.col("regulation_wins").cast(pl.Int64, strict=False),
            pl.col("non_reg_wins").cast(pl.Int64, strict=False),
        ]
    )
    # total wins must be >= regulation wins for every team
    assert (df2["wins"] >= df2["regulation_wins"]).all()
    # total wins == regulation + non-regulation
    assert (df2["wins"] == df2["regulation_wins"] + df2["non_reg_wins"]).all()


def test_parse_teams_and_roster():
    from sportsdataverse.hockeytech._parsers import parse_roster, parse_teams

    teams = parse_teams(_load("pwhl_teams_5"))
    assert "team_name" in teams.columns and "team_id" in teams.columns
    raw = _load("pwhl_roster_1_5")
    roster = parse_roster(raw)
    players = [r for r in raw["SiteKit"]["Roster"] if isinstance(r, dict)]  # the payload ends with a list stub
    assert roster.height == len(players) == 28
    assert roster["player_id"].to_list() == [int(r["player_id"]) for r in players]
    assert roster["last_name"].to_list() == [r["last_name"] for r in players]


def test_parse_pbp_a_one_row_per_event_with_fastrhockey_cols():
    from sportsdataverse.hockeytech._parsers import parse_pbp

    df = parse_pbp(_load("pwhl_pbp_42"), pbp_style="hockeytech_a", game_id=42)
    import polars as pl

    assert isinstance(df, pl.DataFrame) and df.height > 0
    for col in (
        "game_id",
        "event",
        "team_id",
        "period_of_game",
        "time_of_period",
        "player_id",
        "player_name_first",
        "player_name_last",
        "x_coord",
        "y_coord",
        "goal",
        "goalie_id",
    ):
        assert col in df.columns, f"missing {col}"
    events = set(df["event"].unique().to_list())
    assert {"shot", "blocked_shot", "goal", "faceoff", "penalty"} <= events
    # game_id echoed on every row
    assert (df["game_id"] == 42).all()
    # shot rows carry coords
    shots = df.filter(pl.col("event") == "shot")
    assert shots.height > 0
    assert shots["x_coord"].null_count() < shots.height  # at least some coords present
    # parity columns from fastRhockey pwhl_pbp
    for col in (
        "plus_player_one_id",
        "plus_player_one_position",
        "minus_player_one_id",
        "player_two_position",
        "penalty_shot",
        "insurance",
        "short_handed",
    ):
        assert col in df.columns, f"missing parity column {col}"


def test_parse_shifts_one_row_per_stint():
    from sportsdataverse.hockeytech._parsers import parse_shifts

    df = parse_shifts(_load("pwhl_gameshifts_42"), game_id=42)
    import polars as pl

    assert isinstance(df, pl.DataFrame) and df.height > 0
    for col in (
        "game_id",
        "player_id",
        "first_name",
        "last_name",
        "home",
        "period",
        "start_time",
        "end_time",
        "length",
        "start_s",
        "end_s",
    ):
        assert col in df.columns
    # countdown clock: start_s >= end_s within a shift
    assert (df["start_s"] >= df["end_s"]).all()
    # game_id echoed
    assert (df["game_id"] == 42).all()


def test_parse_shifts_leaves_a_shift_the_league_never_closed_open():
    """The league rewrote six unclosed shifts of game 339 to end at 00:00, so each player stayed on the ice to the
    period's end. They read as they did before the rewrite: no end, no length."""
    from sportsdataverse.hockeytech._parsers import parse_shifts

    raw = _load("pwhl_gameshifts_339_dec2026")
    df = parse_shifts(raw, game_id=339)
    unclosed = df.filter((pl.col("start_s") > 0) & pl.col("end_s").is_null())
    assert unclosed.select("player_id", "period", "start_time", "end_time", "length").rows() == [
        (16, 1, "17:28", "", "00:00"),
        (97, 1, "18:31", "", "00:00"),
        (243, 1, "18:31", "", "00:00"),
        (243, 3, "16:35", "", "00:00"),
        (256, 3, "16:35", "", "00:00"),
        (217, 2, "12:19", "", "00:00"),
    ]
    # every other shift is as the league sent it, a player's last one of the period included
    sides = raw["SiteKit"]["Gameshifts"]
    sent = [s["end_time"] for side in ("home", "visitor") for p in sides[side] for s in p["shifts"]]
    assert sum(a != b for a, b in zip(sent, df["end_time"], strict=True)) == 6


def test_parse_shifts_keeps_a_goalie_who_played_the_whole_period():
    """Game 4, third period: goalie 6 is charted 20:00 to 00:00 with a stray second entry, and skater 23 is charted
    19:30 to 00:00 with eleven more shifts after it. Only the skater's is a shift that was never closed."""
    from sportsdataverse.hockeytech._parsers import parse_shifts

    df = parse_shifts(_load("pwhl_gameshifts_4_trimmed"), game_id=4).filter(pl.col("period") == 3)
    first = df.filter(pl.col("start_time").is_in(["20:00", "19:30"]))
    assert first.select("player_id", "start_s", "end_s").rows() == [(6, 1200, 0), (23, 1170, None)]


def test_mmss_to_seconds_roundtrip():
    from sportsdataverse.hockeytech._parsers import mmss_to_seconds

    assert mmss_to_seconds("03:16") == 196
    assert mmss_to_seconds("00:00") == 0
    assert mmss_to_seconds(None) is None
    assert mmss_to_seconds("") is None


# ---------------------------------------------------------------------------
# Task A1.8: remaining PWHL parsers
# ---------------------------------------------------------------------------


def test_parse_player_stats_has_season_and_points():
    from sportsdataverse.hockeytech._parsers import parse_player_stats

    df = parse_player_stats(_load("pwhl_player_stats_27"))
    for col in ("season_id", "season_name", "games_played", "points", "team_id"):
        assert col in df.columns, f"missing column {col}"


def test_parse_leaders_has_player_and_team():
    from sportsdataverse.hockeytech._parsers import parse_leaders

    raw = _load("pwhl_leaders_5")
    df = parse_leaders(raw)
    # The re-captured fixture uses season_id=5: one row per leader, Points board then Goals board.
    boards = [row for board in ("Points", "Goals") for row in raw["skaters"][board]["results"]]
    assert df.height == len(boards) == 10
    for col in ("player_id", "team_id", "name", "type_formatted"):
        want = [int(row[col]) if col.endswith("_id") else row[col] for row in boards]
        assert df[col].to_list() == want, col


def test_parse_game_summary_returns_named_subframes():
    from sportsdataverse.hockeytech._parsers import parse_game_summary

    out = parse_game_summary(_load("pwhl_game_summary_42"), game_id=42)
    assert isinstance(out, dict)
    for key in ("game", "goals", "penalties", "shots_by_period", "three_stars"):
        assert key in out, f"missing key {key}"
    # game frame must have at least one row (echoes game_id even when GC is empty)
    assert out["game"].height >= 1
    # game 42 is a completed regular-season game -- goals and shots must be populated
    assert out["goals"].height > 0, "goals frame should have rows for a completed game"
    assert out["shots_by_period"].height > 0, "shots_by_period should have rows for a completed game"
    # shots_by_period frame must have the canonical columns from _shots_by_period_to_records
    for col in ("side", "period", "shots"):
        assert col in out["shots_by_period"].columns, f"shots_by_period missing column {col}"
    # three_stars falls back to mvps for this game
    assert out["three_stars"].height > 0, "three_stars (via mvps fallback) should be populated"


def test_flat_parsers_on_synthetic_payloads():
    from sportsdataverse.hockeytech import _parsers as P

    # parse_player_search uses SiteKit.Searchplayers
    fake = {"SiteKit": {"Searchplayers": [{"player_id": 1, "name": "A B"}]}}
    df = P.parse_player_search(fake)
    assert df.height == 1 and "player_id" in df.columns

    # parse_streaks uses SiteKit.Streaks
    fake2 = {"SiteKit": {"Streaks": [{"player_id": 2, "streak": "3"}]}}
    assert P.parse_streaks(fake2).height == 1

    # empty / None payloads -> zero-row frame, no raise
    assert P.parse_transactions(None).height == 0
    # parse_game_info / parse_player_box / parse_player_info read the statviewfeed replies, which
    # have no SiteKit envelope: tests/pwhl/test_pwhl_api.py drives them from real captures (B-M9).


# ---------------------------------------------------------------------------
# Task A3.1: dialect b (OHL/WHL/QMJHL) play-by-play parser
# ---------------------------------------------------------------------------


def test_parse_pbp_b_dialect_one_row_per_event():
    """Dialect b (OHL/WHL/QMJHL) emits the same nested {event, details}
    wire format as dialect a; _parse_pbp_b normalizes to the same row schema.

    Live-capture confirmed (2026-06-09) that OHL, WHL, and QMJHL all use the
    nested ``{"event": ..., "details": {...}}`` structure, not a flat schema.
    ``_parse_pbp_b`` therefore delegates to ``_parse_pbp_a``; this test verifies
    the public ``parse_pbp(..., pbp_style="hockeytech_b")`` dispatch produces
    the expected shape against the captured OHL game 27225 fixture.
    """
    import glob
    import os

    import polars as pl

    from sportsdataverse.hockeytech._parsers import parse_pbp

    stems = [os.path.basename(p)[:-5] for p in glob.glob("tests/fixtures/hockeytech/*_pbp_*.json")]
    juniors = [s for s in stems if s.split("_")[0] in ("ohl", "whl", "qmjhl", "ahl")]
    assert juniors, "need a junior pbp fixture (ohl_pbp_27225.json must be present)"

    df = parse_pbp(_load(juniors[0]), pbp_style="hockeytech_b", game_id=1)
    assert isinstance(df, pl.DataFrame) and df.height > 0

    for col in ("game_id", "event", "period_of_game", "player_id"):
        assert col in df.columns, f"missing required column: {col}"

    # game_id echoed on every row
    assert (df["game_id"] == 1).all()

    # at least shot or goal or faceoff events present
    actual_events = set(df["event"].unique().to_list())
    assert actual_events & {"shot", "goal", "faceoff"}, (
        f"expected at least one of shot/goal/faceoff; got {actual_events}"
    )

    # dialect b shares the full schema with dialect a
    for col in (
        "team_id",
        "time_of_period",
        "x_coord",
        "y_coord",
        "player_name_first",
        "player_name_last",
        "goal",
        "goalie_id",
    ):
        assert col in df.columns, f"missing shared-schema column: {col}"


def test_parse_pbp_flags_goal_shot_twins_real_fixture():
    """Issue #368: the feed double-rows every goal (goal row + twin shot row).

    On the committed PWHL game-42 fixture: 66 shot rows (matching the boxscore
    total of 31+35 SOG), 4 goal rows, and exactly 4 shot rows carrying the
    feed's ``isGoal`` flag. Those 4 twins must be flagged ``is_goal_twin`` so
    downstream users can dedupe deliberately; no rows are dropped, so shot
    totals stay boxscore-consistent.
    """
    from sportsdataverse.hockeytech._parsers import parse_pbp

    df = parse_pbp(_load("pwhl_pbp_42"), pbp_style="hockeytech_a", game_id=42)
    assert "is_goal_twin" in df.columns

    shots = df.filter(pl.col("event") == "shot")
    goals = df.filter(pl.col("event") == "goal")
    twins = shots.filter(pl.col("is_goal_twin") == True)  # noqa: E712

    # boxscore consistency: shotsByPeriod in pwhl_game_summary_42 sums to 66
    assert shots.height == 66
    assert goals.height == 4
    # one twin per goal on this game
    assert twins.height == goals.height == 4

    # every twin matches a goal row on (period, time, shooter)
    goal_keys = set(
        zip(
            goals["period_of_game"].to_list(),
            goals["time_of_period"].to_list(),
            goals["player_id"].to_list(),
        )
    )
    twin_keys = set(
        zip(
            twins["period_of_game"].to_list(),
            twins["time_of_period"].to_list(),
            twins["player_id"].to_list(),
        )
    )
    assert twin_keys == goal_keys

    # non-shot rows are never flagged
    assert df.filter((pl.col("event") != "shot") & (pl.col("is_goal_twin") == True)).height == 0  # noqa: E712


_ID_CASES = [
    ("parse_schedule", "pwhl_schedule_8", {}),
    ("parse_schedule", "pwhl_schedule_2025", {}),
    ("parse_schedule", "ahl_schedule_94", {}),
    ("parse_standings", "pwhl_standings_5", {}),
    ("parse_teams", "pwhl_teams_5", {}),
    ("parse_roster", "pwhl_roster_1_5", {}),
    ("parse_pbp", "pwhl_pbp_42", {"game_id": "42"}),
    ("parse_pbp", "ohl_pbp_27225", {"game_id": 27225}),
    ("parse_shifts", "pwhl_gameshifts_42", {"game_id": "42"}),
    ("parse_player_stats", "pwhl_player_stats_27", {}),
    ("parse_leaders", "pwhl_leaders_5", {}),
    ("parse_game_summary", "pwhl_game_summary_42", {"game_id": "42"}),
    ("parse_playoff_bracket", "pwhl_brackets_9", {}),
    ("parse_game_info", "pwhl_svf_gamesummary_164", {}),
    ("parse_player_box", "pwhl_svf_gamesummary_164", {}),
    ("parse_player_info", "pwhl_svf_player_12", {}),
    ("parse_seasons", "pwhl_seasons", {}),
    ("parse_scorebar", "pwhl_schedule_2025", {}),
]


@pytest.mark.parametrize(("parser", "stem", "kw"), _ID_CASES, ids=[f"{p}-{s}" for p, s, _ in _ID_CASES])
def test_hockeytech_ids_int64(parser, stem, kw):
    """B-H5 / B-L72 (task 5.2): player_id was Float64 in pbp, String in roster / leaders / summary; game_id copied the
    caller's dtype (String from the schedule, Int64 from an int). Every id is Int64 from the raw integer now."""
    from sportsdataverse.hockeytech import _parsers as P

    out = getattr(P, parser)(_load(stem), **kw)
    frames = out if isinstance(out, dict) else {"": out}
    assert any(df.height for df in frames.values()), stem
    for sec, df in frames.items():
        ids = {c: df.schema[c] for c in df.columns if c == "id" or c.endswith("_id")}
        assert {c: t for c, t in ids.items() if t != pl.Int64} == {}, sec


@pytest.mark.parametrize(("parser", "stem", "kw"), _ID_CASES, ids=[f"{p}-{s}" for p, s, _ in _ID_CASES])
def test_hockeytech_pandas_ids_are_nullable_int64(parser, stem, kw):
    """R988-2: ``return_as_pandas=True`` carries the same ids as pandas' nullable ``Int64``. Before, the pandas frame
    skipped the cast (pbp ``player_id`` float64, roster / leaders ids str)."""
    from sportsdataverse.hockeytech import _parsers as P

    import inspect

    fn = getattr(P, parser)
    if "return_as_pandas" not in inspect.signature(fn).parameters:
        pytest.skip(f"{parser} has no pandas output")
    out, pdf_out = fn(_load(stem), **kw), fn(_load(stem), return_as_pandas=True, **kw)
    frames = out if isinstance(out, dict) else {"": out}
    pdfs = pdf_out if isinstance(pdf_out, dict) else {"": pdf_out}
    for sec, df in frames.items():
        ids = [c for c, t in df.schema.items() if t == pl.Int64 and (c == "id" or c.endswith("_id"))]
        if df.height:
            assert {c: str(pdfs[sec][c].dtype) for c in ids} == dict.fromkeys(ids, "Int64"), sec


@pytest.mark.parametrize(
    ("parser", "stem", "kwargs", "table"),
    [
        ("parse_teams", "pwhl_teams_5", {}, "pwhl_teams"),
        ("parse_shifts", "pwhl_gameshifts_42", {"game_id": 42}, "pwhl_game_shifts"),
        ("parse_seasons", "pwhl_seasons", {}, "pwhl_season_id"),
    ],
)
def test_empty_schema_documented_table_is_the_real_output(parser, stem, kwargs, table):
    """R978-4 (mutant M8): the table an empty result carries is the one a real reply parses to."""
    import pandas as pd

    from sportsdataverse.hockeytech import _parsers as P
    from tests.conftest import documented_schema

    fn = getattr(P, parser)
    want = documented_schema(f"autodoc/pwhl/{table}")
    assert fn.__documented_empty__ == f"autodoc/pwhl/{table}"
    assert dict(fn(_load(stem), **kwargs).schema) == want
    assert dict(fn({}, **kwargs).schema) == want and fn({}, **kwargs).height == 0
    pdf = fn({}, return_as_pandas=True, **kwargs)
    assert isinstance(pdf, pd.DataFrame) and list(pdf.columns) == list(want)


def test_shift_still_on_the_ice_keeps_end_s_int64():
    """R978-4: the real shift feed with one shift's end time not yet set: end_s stays Int64 (null), never Float64."""
    from sportsdataverse.hockeytech._parsers import parse_shifts

    raw = _load("pwhl_gameshifts_42")
    shift = next(sh for player in raw["SiteKit"]["Gameshifts"]["home"] for sh in player.get("shifts") or [])
    shift["end_time"] = None
    df = parse_shifts(raw, game_id=42)
    assert df.schema["end_s"] == pl.Int64 and df["end_s"].null_count() == 1
    # Before any shift has ended the whole column is null, and has no integer to take its type from.
    for side in ("home", "visitor"):
        for sh in (sh for player in raw["SiteKit"]["Gameshifts"][side] for sh in player.get("shifts") or []):
            sh["end_time"] = None
    df = parse_shifts(raw, game_id=42)
    assert df.schema["end_s"] == pl.Int64 and df["end_s"].null_count() == df.height > 0


def test_a_hockeytech_id_that_is_not_an_integer_stays_as_it_came_and_warns():
    """R988-3: one parser serves 20 leagues, so a league whose feed ships one text id would get that column String while
    the other 19 get Int64, silently. On the real PWHL roster with one ``person_id`` text the column stays as it came
    and the parser warns naming it; every other id is still Int64."""
    from sportsdataverse.errors import SchemaDriftWarning
    from sportsdataverse.hockeytech import _parsers as P

    raw = _load("pwhl_roster_1_5")
    raw["SiteKit"]["Roster"][0]["person_id"] = "TBD"
    with pytest.warns(SchemaDriftWarning, match=r"HockeyTech parse_roster: id columns \['person_id'\]") as rec:
        df = P.parse_roster(raw)
    # R988-7: the warning names the parser and points at its caller, not inside _parsers.py
    assert [w.filename for w in rec] == [__file__]
    assert df.schema["person_id"] == pl.String and "TBD" in df["person_id"].to_list()
    assert {c: t for c, t in df.schema.items() if c.endswith("_id") and c != "person_id" and t != pl.Int64} == {}


#: Release loaders read a parquet the producer wrote, not a parser frame; their ids keep the release's dtype.
_RELEASE_TABLES = {"load_pwhl_games", "as_of_ratings_split"}


def test_every_hockeytech_returns_table_documents_its_ids_as_integer():
    """R988-4: ``pwhl_player_search`` / ``pwhl_stats`` still said ``character`` for ids their parser (``_to_frame``)
    emits Int64; no capture exists for either, so no parser test noticed. Every HockeyTech parser-backed returns table
    documents its ids as ``integer``."""
    import yaml

    from sportsdataverse.hockeytech._leagues import LEAGUES
    from tests.conftest import _REPO_ROOT as ROOT

    # These three aliases read published parquet. Pin all ID types from the 2025 assets
    # separately so a missing table or a new non-integer parser ID still fails.
    boxes = {f"pwhl/load_pwhl_{role}_box" for role in ("goalie", "player", "skater")}
    release_ids = {}
    wrong = {}
    for lg in {*LEAGUES, "pwhl"}:
        for path in sorted((ROOT / "tools" / "codegen" / "schemas" / "autodoc" / lg).glob("*.yaml")):
            if path.stem in _RELEASE_TABLES:
                continue
            cols = yaml.safe_load(path.read_text(encoding="utf-8")).get("columns") or []
            table = f"{lg}/{path.stem}"
            ids = [c for c in cols if c["name"] == "id" or c["name"].endswith("_id")]
            if table in boxes:
                release_ids[table] = sorted((c["name"], c["type"]) for c in ids)
            elif bad := [c["name"] for c in ids if c["type"] != "integer"]:
                wrong[table] = bad
    assert wrong == {}
    assert release_ids == {
        table: [("game_id", "integer"), ("player_id", "character"), ("team_id", "integer")] for table in boxes
    }


@pytest.mark.parametrize(
    ("parser", "stem", "kw"),
    [
        ("parse_roster", "pwhl_roster_1_5", {}),  # undecorated
        ("parse_teams", "pwhl_teams_5", {}),  # @_documented_empty
        ("parse_shifts", "pwhl_gameshifts_42", {"game_id": 42}),  # @_documented_empty
        ("parse_seasons", "pwhl_seasons", {}),  # @_documented_empty
        ("parse_pbp", "pwhl_pbp_42", {"game_id": 42}),  # @_data_only
        ("parse_game_summary", "pwhl_game_summary_42", {"game_id": 42}),  # @_dict_only
        ("parse_player_game_log", "pwhl_player_gamebygame_27_5", {}),  # SiteKit factory
    ],
)
def test_id_warning_names_the_parser_and_points_at_its_caller(monkeypatch, parser, stem, kw):
    """R989 (CodeRabbit): a decorated parser pointed the refused-id warning at its decorator's wrapper, and the SiteKit
    factory named ``parse_player_game_log`` ``parse_player``. A text ``bogus_id`` column added to every frame: each
    warning names the exported parser and its ``filename`` is this test file."""
    from sportsdataverse.errors import SchemaDriftWarning
    from sportsdataverse.hockeytech import _parsers as P

    snake = P._snake_columns
    monkeypatch.setattr(P, "_snake_columns", lambda df: snake(df).assign(bogus_id="x") if len(df) else snake(df))
    with pytest.warns(SchemaDriftWarning, match=rf"HockeyTech {parser}: id columns \['bogus_id'\]") as rec:
        getattr(P, parser)(_load(stem), **kw)
    assert {w.filename for w in rec} == {__file__}


def test_teams_distinguish_directory_aliases_from_season_membership():
    from sportsdataverse.hockeytech._parsers import parse_teams

    directory = _load("pwhl_teams_5")
    for selector in ("current", "0"):
        unscoped = {**directory["SiteKit"], "Parameters": {"season": selector}}
        assert parse_teams({"SiteKit": unscoped}).equals(parse_teams(directory))
    games = _load("pwhl_schedule_2025")["SiteKit"]["Scorebar"]
    aliases = {r["SeasonID"]: r["HomeLongName"] for r in games if r["HomeID"] == "1"}
    assert aliases["1"] == "PWHL Boston" and aliases["5"] == "Boston Fleet"
    teams = directory["SiteKit"]["Teamsbyseason"]
    # Reuse the older alias, with and without an explicit season. One lacks an ID.
    teams.extend(
        [{**teams[0], "name": aliases["1"], "season_id": "1"}, {**teams[0], "name": aliases["1"], "id": None}, []]
    )
    result = parse_teams(directory)
    assert result.filter(team_id=1)["team_name"].to_list() == [aliases["5"]]
    assert result.filter(result["team_id"].is_null())["team_name"].to_list() == [aliases["1"]]
    active = {int(r["home_team"]) for r in _load("pwhl_schedule_8")["SiteKit"]["Schedule"]}
    assert active < set(result["team_id"].drop_nulls())
