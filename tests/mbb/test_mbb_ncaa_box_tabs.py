"""Offline tests for the stats.ncaa.org basketball officials / team-stats /
linescore parsers (the tabs the bigballR-port parsers didn't cover).

Real capture: WBB contest 5722355 (Coppin St. @ South Carolina 2024-11-14).
"""

from __future__ import annotations

from pathlib import Path

import polars as pl

from sportsdataverse.mbb.mbb_ncaa_box_tabs import (
    LINESCORE_SCHEMA,
    OFFICIALS_SCHEMA,
    TEAM_STATS_SCHEMA,
    parse_ncaa_bb_linescore,
    parse_ncaa_bb_officials,
    parse_ncaa_bb_team_stats,
)

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mbb_ncaa"


def _rd(name: str) -> str:
    return (FIX / f"bkb_{name}_5722355.html").read_text(encoding="utf-8")


def test_officials_full_crew_not_nav() -> None:
    df = parse_ncaa_bb_officials(_rd("officials"), contest_id="5722355")
    assert df.columns == list(OFFICIALS_SCHEMA.keys())
    assert df.height == 3  # a basketball crew of three
    assert "Charles Watson" in df.get_column("official").to_list()
    assert not set(df.get_column("official").to_list()) & {"Box Score", "Play By Play"}


def test_officials_comma_joined_crew_splits_into_rows() -> None:
    # Pre-2017 pages list the crew in ONE cell: "Doug Shows, John Hampton, James Barker".
    html = (FIX / "bkb_officials_820695.html").read_text(encoding="utf-8")
    df = parse_ncaa_bb_officials(html, contest_id="820695")
    assert df.get_column("official").to_list() == ["Doug Shows", "John Hampton", "James Barker"]


def test_officials_name_suffix_stays_with_its_name() -> None:
    from sportsdataverse.mbb.mbb_ncaa_box_tabs import _split_crew

    assert _split_crew("Ted Valentine, John Smith, Jr., Bo Boroski") == [
        "Ted Valentine",
        "John Smith, Jr.",
        "Bo Boroski",
    ]


def test_officials_empty() -> None:
    assert parse_ncaa_bb_officials("").height == 0


def test_team_stats_by_period() -> None:
    df = parse_ncaa_bb_team_stats(_rd("team_stats"), contest_id="5722355")
    assert df.columns == list(TEAM_STATS_SCHEMA.keys())
    assert df.height > 0
    periods = set(df.get_column("period").unique().to_list())
    assert "total" in periods
    assert {"1st Period", "2nd Period", "3rd Period", "4th Period"} <= periods
    assert df.get_column("away_team").drop_nulls().unique().to_list() == ["Coppin St."]


def test_team_stats_overtime_rows_are_periods() -> None:
    # The page labels overtime "1stOT", with no space: each was read as a stat of that name.
    html = (FIX / "bkb_team_stats_6613757.html").read_text(encoding="utf-8")
    df = parse_ncaa_bb_team_stats(html, contest_id="6613757")
    order = ["total", "1st Half", "2nd Half", "1stOT", "2ndOT", "3rdOT"]
    assert df.get_column("period").unique(maintain_order=True).to_list() == order
    assert not df.get_column("stat").str.contains("OT$").any()
    assert df.select("stat", "period").is_unique().all()
    points = df.filter(pl.col("stat") == "PTS").select(
        "period", pl.col("away_value").cast(pl.Int64), pl.col("home_value").cast(pl.Int64)
    )
    assert points.filter(pl.col("period") == "total").row(0)[1:] == (89, 87)
    assert points.filter(pl.col("period") != "total").select("away_value", "home_value").sum().row(0) == (89, 87)


def test_team_stats_empty() -> None:
    df = parse_ncaa_bb_team_stats("")
    assert df.height == 0 and df.columns == list(TEAM_STATS_SCHEMA.keys())


def test_linescore_periods_final_meta() -> None:
    df = parse_ncaa_bb_linescore(_rd("box_score"), contest_id="5722355")
    assert df.columns == list(LINESCORE_SCHEMA.keys())
    assert set(df.get_column("home_away").unique().to_list()) == {"away", "home"}
    sc = df.filter(pl.col("team") == "South Carolina")
    assert sc.get_column("period").to_list() == ["1", "2", "3", "4"]
    assert sc.get_column("final").unique().to_list() == [92]
    assert sc.get_column("points").cast(pl.Int64).sum() == 92  # periods sum to final
    assert df.get_column("attendance").unique().to_list() == [15550]


def test_linescore_empty() -> None:
    df = parse_ncaa_bb_linescore("")
    assert df.height == 0 and df.columns == list(LINESCORE_SCHEMA.keys())


def test_team_stats_preserves_case_of_overtime_label() -> None:
    html = (FIX / "bkb_team_stats_6613757.html").read_text(encoding="utf-8")
    expected = parse_ncaa_bb_team_stats(html, contest_id="6613757").filter(pl.col("period") == "1stOT")
    actual = parse_ncaa_bb_team_stats(html.replace("1stOT", "1stot"), contest_id="6613757")
    assert not expected.is_empty()
    assert actual.filter(pl.col("period") == "1stot").drop("period").equals(expected.drop("period"))
