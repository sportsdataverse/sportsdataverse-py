"""A missing value must not turn a column of whole numbers into decimals (ACC-2026-0415).

pandas stores an integer column with one missing cell as ``float64``. The parsers build their frames through
pandas, so one absent JSON key used to decide whether a count was Int64 or Float64, and a plain
``DataFrame.to_pandas()`` did the same to the pandas output of every parser. ``_parser_common._json_normalize`` /
``_rows_frame`` / ``_whole_numbers`` and ``_codegen_runtime._as_pandas`` are the two places that keep the type.

Every payload here is a committed real response; the expected values are read from it, not typed in.
"""

from __future__ import annotations

import ast
import importlib
import inspect
import json
import warnings
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "sportsdataverse"
FIXTURES = ROOT / "tests" / "fixtures"

# Where pandas may build a frame directly, and why.
DIRECT_PANDAS = {
    "_parser_common.py": "the helpers themselves",
    "football/espn_drives.py": "calls _whole_numbers after its concat",
    "_espn_basketball_pbp.py": "pickcenter: read for the spread and total, never returned",
    "nhl/nhl_pbp.py": "pickcenter: read for the spread and total, never returned",
    "nfl/nfl_pbp.py": "pickcenter: read for the spread and total, never returned",
    "cfb/cfb_pbp.py": "pickcenter: read for the spread and total, never returned",
}

# Hand-written readers of a source, which convert at the end like the parsers. The release loaders and the
# models and analytics are not here: they read published files, or compute their columns.
SOURCE_READERS = (
    "_common_espn_player_stats.py",
    "baseball/college_baseball/college_baseball_ncaa_box.py",
    "baseball/college_baseball/college_baseball_ncaa_pbp.py",
    "cfb/cfb_ncaa_box.py",
    "cfb/cfb_ncaa_cfbfastr.py",
    "cfb/cfb_ncaa_pbp.py",
    "cfb/cfb_yahoo_ext.py",
    "football/play_participants.py",
    "mbb/mbb_ncaa_box_stats.py",
    "mbb/mbb_ncaa_game_pbp.py",
    "mbb/mbb_ncaa_schedule.py",
    "mbb/mbb_ncaa_scoreboard.py",
    "mbb/mbb_ncaa_team_ids.py",
    "mbb/mbb_schedule.py",
    "mbb/torvik_timemachine.py",
    "mlb/mlb_statcast_extra.py",
    "nba/bref.py",
    "nba/nba_enhanced_pbp.py",
    "nba/nba_lineups.py",
    "nba/nba_live.py",
    "nba/nba_official_injury.py",
    "nba/nba_officiating.py",
    "nba/nba_possessions.py",
    "nba/nba_salary_draft.py",
    "nba/nba_schedule.py",
    "nba/nba_v3_v2_adapter.py",
    "nba/realgm.py",
    "nbagl/nbagl_engine.py",
    "nfl/nfl_build.py",
    "nfl/nfl_games.py",
    "nfl/nfl_ngs.py",
    "nhl/nhl_schedule.py",
    "scrape/ncaa/_box_html.py",
    "scrape/ncaa/reference.py",
    "scrape/ncaa/scoreboard.py",
    "scrape/ncaa/seasons.py",
    "soccer/_open_csv.py",
    "soccer/soccer_events.py",
    "soccer/soccer_football_charts.py",
    "source_pbp.py",
    "wbb/herhoopstats.py",
    "wbb/wbb_game_officials.py",
    "wbb/wbb_ncaa_schedule.py",
    "wbb/wbb_ncaa_scoreboard.py",
    "wbb/wbb_ncaa_team_ids.py",
    "wbb/wbb_schedule.py",
    "wbb/wbb_standings.py",
    "wbb/wbb_team_roster.py",
    "wbb/wbb_team_stats.py",
    "wnba/wnba_draft.py",
    "wnba/wnba_engine.py",
    "wnba/wnba_schedule.py",
)


def _load(path: str) -> Any:
    return json.loads((FIXTURES / path).read_text(encoding="utf-8"))


def _calls(path: Path) -> Iterator[ast.Call]:
    return (n for n in ast.walk(ast.parse(path.read_text(encoding="utf-8"))) if isinstance(n, ast.Call))


def test_only_the_shared_helpers_flatten_json_with_pandas():
    """``pd.json_normalize`` anywhere else brings the bug back for that caller. polars' own keeps the type."""
    direct = {
        path.relative_to(PACKAGE).as_posix()
        for path in PACKAGE.rglob("*.py")
        if any(ast.unparse(c.func) in {"pd.json_normalize", "pandas.json_normalize"} for c in _calls(path))
    }
    assert direct == set(DIRECT_PANDAS)


def test_parsers_hand_out_pandas_frames_through_the_shared_helper():
    """A bare ``.to_pandas()`` there is only for a frame with no rows (``empty`` / ``pl.DataFrame()``) or one column."""
    bare = [
        f"{path.relative_to(PACKAGE).as_posix()}:{call.lineno}"
        for path in [*PACKAGE.rglob("*_parsers.py"), *(PACKAGE / name for name in SOURCE_READERS)]
        for call in _calls(path)
        if isinstance(call.func, ast.Attribute)
        and call.func.attr == "to_pandas"
        and not call.keywords  # Arrow-backed dtypes hold a null in an integer column
        and ast.unparse(call.func.value) not in {"empty", "pl.DataFrame()", "df.get_column(col)"}
    ]
    assert bare == []


@pytest.fixture(scope="module")
def cases() -> list[dict[str, str]]:
    """Every parser with a committed capture, as the PR data diff replays them."""
    from tools import pr_data_diff

    return pr_data_diff.build_plan(ROOT)["replay_cases"]


def _parse(case: dict[str, str]) -> tuple[Any, Any, Any] | None:
    """``(payload, polars output, pandas output)`` of ``case``; None for a case that needs its request's context."""
    from tools import pr_data_diff

    if "mode" in case or "invoke" in case:
        return None
    parser = pr_data_diff._resolve(case, ROOT)
    if "return_as_pandas" not in inspect.signature(parser).parameters:
        return None

    def payload() -> Any:
        return pr_data_diff._prepare_capture(pr_data_diff._read_capture(ROOT / case["fixture"]), case)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # schema-drift notes: the parsers' own tests assert those
        return payload(), parser(payload()), parser(payload(), return_as_pandas=True)


# label, the source rows of its capture, the source key, the column it becomes
GAPPED = [
    ("nhl_records.home_team_record", lambda p: p["data"], ("ties",), "ties"),
    ("nhl_records.home_team_record", lambda p: p["data"], ("overtimeLosses",), "overtime_losses"),
    ("mlb_api.free_agents", lambda p: p["freeAgents"], ("sortOrder",), "sort_order"),
    ("on3.transfers_latest", lambda p: p["list"], ("rating", "stars"), "rating_stars"),
    ("nhl_api_web.pbp", lambda p: p["plays"], ("details", "awayScore"), "details_away_score"),
    ("espn.team_roster", lambda p: [a for g in p["athletes"] for a in g["items"]], ("debutYear",), "debut_year"),
]


@pytest.mark.parametrize(("label", "rows", "key", "column"), GAPPED, ids=[f"{g[0]}-{g[3]}" for g in GAPPED])
def test_a_whole_number_column_with_gaps_is_an_integer_in_both_engines(cases, label, rows, key, column):
    case = next(c for c in cases if c["parser"] == label and "_nba" not in c["fixture"])
    if label == "espn.team_roster":
        case = {**case, "fixture": "tests/fixtures/espn/team_roster_nfl.json"}
    payload, frame, pandas = _parse(case)
    want = []
    for row in rows(payload):
        for part in key:
            row = (row or {}).get(part)
        want.append(row)
    assert None in want and all(type(v) is int for v in want if v is not None), "the capture no longer has the gap"

    assert frame.schema[column] == pl.Int64
    assert frame[column].to_list() == want
    assert str(pandas[column].dtype) == "Int64"
    assert [None if v is pd.NA else v for v in pandas[column]] == want


def test_football_drive_plays_keep_whole_numbers_when_a_drive_lacks_the_key():
    """The gap here is between drives: each group is whole on its own, the concat is what widened it."""
    from sportsdataverse.football.espn_drives import flatten_drives

    drives = _load("espn/summary_cfb.json")["drives"]
    plays = [
        p for group in drives.values() for d in (group if isinstance(group, list) else [group]) for p in d["plays"]
    ]
    want = [(p.get("pointAfterAttempt") or {}).get("value") for p in plays]
    assert None in want and any(type(v) is int for v in want)
    frame = flatten_drives(drives, current_last=False)
    assert frame.schema["pointAfterAttempt.value"] == pl.Int64
    assert frame["pointAfterAttempt.value"].to_list() == want


def test_a_real_decimal_column_stays_float():
    """One JSON float among the values, even a whole one, is a decimal column: nothing is guessed from the values."""
    from sportsdataverse._parser_common import _json_normalize

    rows = _load("mlb_api/game_pace.json")["sports"]
    flat = _json_normalize(rows)
    floats = [k for k in rows[0] if any(type(r.get(k)) is float for r in rows)]
    assert floats and all(flat[k].dtype == "float64" for k in floats)
    assert _json_normalize([{"x": 3.0}, {}])["x"].dtype == "float64"


def test_no_parser_turns_an_integer_column_into_decimals_for_pandas(cases):
    """Every parser on every capture: an integer polars column is an integer pandas column. 786 were not."""
    seen, broken = 0, []
    for case in cases:
        parsed = _parse(case)
        if parsed is None:
            continue
        _, frame, pandas = parsed
        for section, part in (frame if isinstance(frame, dict) else {"": frame}).items():
            if not isinstance(part, pl.DataFrame):
                continue
            seen += 1
            other = pandas[section] if isinstance(frame, dict) else pandas
            broken += [
                (case["id"], section, col)
                for col, dtype in part.schema.items()
                if dtype.is_integer() and part[col].count() and "int" not in str(other[col].dtype).lower()
            ]
    assert seen > 1500
    assert broken == []


def test_an_html_table_keeps_whole_numbers_beside_an_empty_cell():
    """A KenPom team page: its total rows have no weight or games. The cell text decides, so a decimal column stays."""
    from sportsdataverse._html_tables import html_tables

    page = _load("kenpom/team.json")
    players = html_tables(page, min_rows=2)["player_table"]
    for col in ("wt", "g"):
        assert players[col].null_count() and players[col].dtype == pl.Int64
    gapped_decimals = [c for c, t in players.schema.items() if t == pl.Float64 and players[c].null_count()]
    assert gapped_decimals
    pandas = html_tables(page, min_rows=2, return_as_pandas=True)["player_table"]
    assert str(pandas["wt"].dtype) == "Int64" and pandas["wt"].dropna().tolist() == players["wt"].drop_nulls().to_list()


def test_an_html_whole_number_is_read_from_its_cell_text():
    """The text says what the site wrote: ``183.0`` is a decimal, a long id is exact, one past int64 is left alone."""
    from sportsdataverse._html_tables import html_tables

    long_id, largest, too_long = "401856682123456789", "9223372036854775807", "99999999999999999999"
    rows = (("183.0", long_id, largest, too_long, "1,234"), ("",) * 5, ("7", "2", "3", "4", "-5"))
    body = "".join("<tr><td>x</td>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>" for row in rows)
    head = "".join(f"<th>{name}</th>" for name in ("team", "a", "b", "c", "d", "e"))
    frame = html_tables(f"<table id='t'><tr>{head}</tr>{body}</table>")["t"]
    assert frame.schema["a"] == pl.Float64
    assert frame.schema["d"] != pl.Int64
    assert frame["b"].to_list() == [int(long_id), None, 2]
    assert frame["c"].to_list() == [int(largest), None, 3]
    assert frame["e"].to_list() == [1234, None, -5]


def test_a_page_with_a_table_inside_a_cell_still_parses():
    """stats.ncaa.org's scoreboard nests a table in a cell: re-reading the outer one must not touch the inner."""
    from sportsdataverse._html_tables import html_tables

    page = (FIXTURES / "ncaa/bigballr/html/scoreboard_18423_12-05-2024.html").read_text(encoding="utf-8")
    assert len(html_tables(page)) > 10


def _integers_survive(frame: pl.DataFrame, pandas: Any) -> set[str]:
    """The integer columns of ``frame`` with a gap, each checked to be an integer in ``pandas`` too."""
    gapped = {c for c, t in frame.schema.items() if t.is_integer() and 0 < frame[c].null_count() < frame.height}
    assert {c: str(pandas[c].dtype).lower() for c in gapped} == {c: str(frame.schema[c]).lower() for c in gapped}
    return gapped


@pytest.mark.parametrize(
    ("module", "function"),
    [
        ("nba.nba_enhanced_pbp", "nba_enhanced_pbp"),
        ("wnba.wnba_engine", "wnba_enhanced_pbp"),
        ("nbagl.nbagl_engine", "nbagl_enhanced_pbp"),
    ],
)
def test_play_by_play_keeps_whole_numbers_for_pandas(monkeypatch, module, function):
    """A foul count is empty on every row that is not a foul. One NBA capture: the three share its layout."""
    source = importlib.import_module(f"sportsdataverse.{module}")
    payload = _load("nba_v3_padded/0020000376.json")
    for name in ("nba.nba_enhanced_pbp", module):
        target = importlib.import_module(f"sportsdataverse.{name}")
        monkeypatch.setattr(target, "_fetch_pbp", lambda *args, **kwargs: payload, raising=False)
    read = getattr(source, function)
    gapped = _integers_survive(read("0020000376"), read("0020000376", return_as_pandas=True))
    assert {"player_fouls", "ft_attempts"} <= gapped


@pytest.mark.parametrize(
    ("module", "function", "fixture", "column"),
    [
        ("cfb.cfb_ncaa_pbp", "parse_cfb_ncaa_pbp", "cfb_ncaa/mfb_play_by_play_6386335.html", "yards_gained"),
        ("cfb.cfb_ncaa_box", "parse_cfb_ncaa_drives", "cfb_ncaa/mfb_drives_6386512.html", "quarter"),
    ],
)
def test_ncaa_football_pages_keep_whole_numbers_for_pandas(module, function, fixture, column):
    read = getattr(importlib.import_module(f"sportsdataverse.{module}"), function)
    page = (FIXTURES / fixture).read_text(encoding="utf-8")
    assert column in _integers_survive(read(page), read(page, return_as_pandas=True))


def test_nfl_optional_play_numbers_are_integers():
    """ESPN sends them as JSON integers in every committed capture; the processor pins the type."""
    from sportsdataverse.nfl.nfl_pbp import _OPTIONAL_PLAY_COLS

    for column in ("pointAfterAttempt.id", "pointAfterAttempt.value", "penalty.yards", "yardsAfterCatch"):
        assert _OPTIONAL_PLAY_COLS[column] == pl.Int64, column
