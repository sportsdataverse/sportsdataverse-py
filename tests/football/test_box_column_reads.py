"""The box tables read narrow frames, and give the numbers the whole frame gives.

The processed plays frame has 300 to 600 columns. Game on Paper builds a box for each quarter and half of a game,
and filtering and filling every column for every table was most of that cost.

Real games: ``tests/cfb/fixtures/summary_401754598.json`` and ``tests/nfl/fixtures/summary_401872922.json``
(provenance in each folder's README.md).
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.cfb import _box as cfb_box, cfb_pbp
from sportsdataverse.football import drive_points, usage_box
from sportsdataverse.football.box import _team_rush_tables, fill_missing, fill_numbers, group_totals
from sportsdataverse.nfl import _box_tables as nfl_box, nfl_pbp

# Processing a default-odds capture warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it.
pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")

_TESTS = Path(__file__).resolve().parents[1]
#: Observed 2026-12-22: the widest fill is 14 columns, the special-teams frame 64 (one typed copy of each column it
#: reads), and the whole frame 583 (NFL) and 643 (college).
_FILL_WIDTH, _ST_WIDTH = 30, 80


class _Resp:
    def __init__(self, path: Path) -> None:
        self._path = path

    def json(self) -> dict:
        return json.loads(self._path.read_text(encoding="utf-8"))


def _process(league: str, monkeypatch: pytest.MonkeyPatch):
    if league == "cfb":
        path = _TESTS / "cfb" / "fixtures" / "summary_401754598.json"
        monkeypatch.setattr(cfb_pbp, "download", lambda *a, **k: _Resp(path))
        proc = cfb_pbp.CFBPlayProcess(gameId=401754598)
        proc.join_participants = False
        proc.espn_cfb_pbp()
    else:
        path = _TESTS / "nfl" / "fixtures" / "summary_401872922.json"
        monkeypatch.setattr(nfl_pbp, "download", lambda *a, **k: _Resp(path))
        proc = nfl_pbp.NFLPlayProcess(gameId=401872922)
        proc.join_participants = False
        proc.espn_nfl_pbp()
    proc.run_processing_pipeline()
    return proc


@pytest.fixture(scope="module")
def games():
    with pytest.MonkeyPatch.context() as mp:
        yield {league: _process(league, mp) for league in ("cfb", "nfl")}


@pytest.mark.parametrize("league", ["cfb", "nfl"])
@pytest.mark.parametrize("fill", [None, fill_missing, fill_numbers])
def test_group_totals_is_the_plain_chain(games, league, fill):
    plays = games[league].plays_frame
    assert plays.width > 250, "the whole frame, not a trimmed one"
    where = pl.col("rush") == True  # noqa: E712
    aggs = {
        "yards": pl.col("yds_rushed").sum(),
        "epa": pl.col("EPA").mean(),
        "success": pl.col("EPA_success").mean(),
        "first_downs": (pl.col("first_down_created") == True).sum(),  # noqa: E712
    }
    plain = plays.filter(where)
    if fill is not None:
        plain = fill(plain)
    want = plain.group_by(["pos_team", "period"]).agg(**aggs)
    got = group_totals(plays, ["pos_team", "period"], where=where, fill=fill, **aggs)
    assert got.height > 4
    assert_frame_equal(got, want, check_row_order=False, check_exact=True)


def test_group_totals_names_a_missing_column(games):
    with pytest.raises(pl.exceptions.ColumnNotFoundError, match="no_such_column"):
        group_totals(games["cfb"].plays_frame, ["pos_team"], n=pl.col("no_such_column").sum())


@pytest.mark.parametrize("league", ["cfb", "nfl"])
def test_no_table_fills_the_whole_frame(games, league, monkeypatch):
    """Every fill a box asks for gets the columns its table reads, never the whole frame."""
    modules = {"cfb": (cfb_pbp, cfb_box), "nfl": (nfl_pbp, nfl_box)}[league]
    name = {"cfb": "_fill_missing", "nfl": "_fill_numbers"}[league]
    widths = []

    def track(module):
        real = getattr(module, name)
        calls = []

        def spy(df):
            calls.append(len(df.lazy().collect_schema()))
            return real(df)

        monkeypatch.setattr(module, name, spy)
        return calls

    # Patch each import site, including the extracted tables in both leagues.
    by_module = {module: track(module) for module in modules}
    proc = games[league]
    proc.create_box_score(proc.plays_frame)
    for module, calls in by_module.items():
        assert calls, f"no fills observed in {module.__name__}"
        widths.extend(calls)
    assert len(widths) >= 10, "one fill for each table that asks for it"
    assert max(widths) <= _FILL_WIDTH


@pytest.mark.parametrize("league", ["cfb", "nfl"])
def test_drive_points_keep_every_column(games, league):
    plays = games[league].plays_frame
    out = drive_points.with_drive_points(plays, out="x_points")
    assert out.columns == [*plays.columns, "x_points"]
    assert_frame_equal(out.drop("x_points"), plays)
    narrow = drive_points.with_drive_points(
        plays.select([c for c in drive_points._READS if c in plays.columns]), out="x_points"
    )
    assert_frame_equal(out.select("x_points"), narrow.select("x_points"))
    assert out["x_points"].sum() > 0


@pytest.mark.parametrize("league", ["cfb", "nfl"])
def test_special_teams_frame_is_narrow(games, league):
    assert usage_box._st_frame(games[league].plays_frame, league).width <= _ST_WIDTH


@pytest.mark.parametrize(
    "league, expected",
    [
        # 42 for 134 is ESPN's box: its last carry, a declined holding, was typed "Penalty" and read as no carry.
        # That row is no scrimmage play, so it is a rushing attempt but not one of the team's 37 `rushes`
        ("cfb", [(152, 42, 134, 37, 9, 7 / 9, 3.03, 2.71), (52, 34, 180, 34, 2, 1.0, 4.0, 2.07)]),
        ("nfl", [(30, 32, 126, 29, 3, 1.0, 3.29, 2.17), (5, 22, 87, 22, None, None, 3.3, 1.12)]),
    ],
)
def test_team_rushing_tables_keep_attempts_rates_and_order(games, league, expected):
    """Captured boxes before sharing the aggregations, home first. NFL team 5 had no power attempts."""
    proc = games[league]
    teams = proc.create_box_score(proc.plays_frame)["team"]
    fields = (
        "pos_team",
        "rushing_attempts",
        "rushing_yards",
        "rushes",
        "rushing_power",
        "rushing_power_success_rate",
        "line_yards_per_carry",
        "rushing_highlight_yards_per_opp",
    )
    assert [tuple(team[field] for field in fields) for team in teams] == expected


@pytest.mark.parametrize("league, fill", [("cfb", fill_missing), ("nfl", fill_numbers)])
def test_team_rushing_tables_on_pass_only_window(games, league, fill):
    """A pass-only window has scrimmage rates but no credited attempts or designed rushes."""
    plays = games[league].plays_frame
    passes = plays.filter(pl.col("scrimmage_play") & pl.col("completion") & ~pl.col("rush"))
    tables = _team_rush_tables(passes, passes.clear(), yards=pl.col("yds_rushed"), fill=fill)
    assert tables.scrimmage["rushes_rate"].to_list() == [0.0, 0.0]
    for table in (tables.counts, tables.power, tables.rushing, tables.opportunity):
        assert table.is_empty()
        assert table.schema["pos_team"] == pl.Int32


def test_penalty_rule_on_no_rows(games):
    plays = games["cfb"].plays_frame
    assert plays.clear().select(cfb_pbp._penalty_accepted()).height == 0
    flags = plays.select(cfb_pbp._penalty_accepted()).to_series()
    assert flags.dtype == pl.Boolean and flags.null_count() == 0 and flags.sum() > 0
