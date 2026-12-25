"""NHL EDGE season tables, checked on real 2023-24 pages.

``season_pages_20232024.json.gz`` holds the pages verbatim (captured 2026-12-25) beside two independent answers for
the same players: the microstat capture (``edge_skater_detail_sample.parquet``, extracted by a different script) and
the league's club statistics. ``team_playoff_pages_20242025.json.gz`` is one team that missed the playoffs and one that
played them.
"""

from __future__ import annotations

import gzip
import importlib
import json
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.nhl import nhl_edge_season, nhl_edge_season_ids, nhl_edge_season_rows, nhl_edge_skating_value

# The package exports a function of the module's own name, so the module is reached by path.
mod = importlib.import_module("sportsdataverse.nhl.nhl_edge_season")

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
MCDAVID, BLIDH, JOHNSON = 8478402, 8477320, 8473446  # Blidh played one game with no shot; Johnson was traded
THOMPSON, SUBBAN = 8480313, 8476876  # the second goalie played one game
OILERS, CAPITALS = 22, 15
UTAH, DEVILS = 59, 1


@pytest.fixture(scope="module")
def capture() -> dict[str, Any]:
    with gzip.open(FIXTURES / "nhl_edge" / "season_pages_20232024.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _pages(capture: dict[str, Any], kind: str) -> dict[int, dict[str, Any]]:
    return {int(i): dict(p) for i, p in capture["pages"][kind].items()}


def _row(frame: pl.DataFrame, entity_id: int) -> dict[str, Any]:
    return frame.row(by_predicate=pl.col(frame.columns[2]) == entity_id, named=True)


def test_skater_matches_the_microstat_capture(capture: dict[str, Any]) -> None:
    got = _row(nhl_edge_season_rows(_pages(capture, "skater"), 2024), JOHNSON)
    oracle = pl.read_parquet(FIXTURES / "nhl_microstat" / "edge_skater_detail_sample.parquet")
    want = oracle.row(by_predicate=pl.col("player_id") == str(JOHNSON), named=True)
    for col in ("top_speed", "distance_km", "speed_bursts_20", "oz_time_pct", "dz_time_pct", "nz_time_pct"):
        assert got[col] == want[col], col


def test_totals_match_the_club_statistics_for_every_club_played_for(capture: dict[str, Any]) -> None:
    skaters = nhl_edge_season_rows(_pages(capture, "skater"), 2024)
    for pid in (MCDAVID, BLIDH, JOHNSON):
        clubs = [r for c in capture["club_stats"].values() for r in c["skaters"] if r["playerId"] == pid]
        got = _row(skaters, pid)
        for col, key in (("games_played", "gamesPlayed"), ("goals", "goals"), ("assists", "assists"), ("sog", "shots")):
            assert got[col] == sum(r[key] for r in clubs), (pid, col)
        assert got["points"] == got["goals"] + got["assists"]
    assert (
        sum(bool(c["skaters"]) and c["skaters"][0]["playerId"] == JOHNSON for c in capture["club_stats"].values()) == 2
    )

    goalies = nhl_edge_season_rows(_pages(capture, "goalie"), 2024, "goalie")
    for pid in (THOMPSON, SUBBAN):
        (club,) = [r for c in capture["club_stats"].values() for r in c["goalies"] if r["playerId"] == pid]
        got = _row(goalies, pid)
        assert (got["games_played"], got["wins"]) == (club["gamesPlayed"], club["wins"])
        assert (got["shots_against"], got["saves"]) == (club["shotsAgainst"], club["saves"])


def test_a_page_edge_does_not_have_is_null_and_zero_stays_zero(capture: dict[str, Any]) -> None:
    pages = _pages(capture, "skater")
    assert pages[BLIDH]["skater-shot-speed-detail"] is None  # a real 404
    skaters = nhl_edge_season_rows(pages, 2024)
    blidh, mcdavid = _row(skaters, BLIDH), _row(skaters, MCDAVID)
    assert blidh["top_shot_speed"] is None and blidh["shots_over_100_mph"] is None
    assert blidh["distance_km_pp"] is None and blidh["oz_time_pct_pk"] is None  # never played either
    assert blidh["distance_km_es"] == blidh["distance_km"] == 1.4959
    assert mcdavid["shots_over_100_mph"] == 0 and blidh["goals"] == 0
    assert _row(nhl_edge_season_rows(_pages(capture, "goalie"), 2024, "goalie"), SUBBAN)["save_pct_5v5_close"] is None


def test_values_come_from_the_right_strength_and_position(capture: dict[str, Any]) -> None:
    mcdavid = _row(nhl_edge_season_rows(_pages(capture, "skater"), 2024), MCDAVID)
    assert mcdavid["distance_km"] == 446.8632
    parts = sum(mcdavid[f"distance_km_{s}"] for s in ("es", "pp", "pk"))
    assert parts == pytest.approx(mcdavid["distance_km"], abs=0.001)
    for s in ("", "_es", "_pp", "_pk"):
        assert sum(mcdavid[f"{z}_time_pct{s}"] for z in ("oz", "nz", "dz")) == pytest.approx(1, abs=1e-6)

    teams = nhl_edge_season_rows(_pages(capture, "team"), 2024, "team")
    oilers = _row(teams, OILERS)
    # the club rows (every position), not the forwards' or defensemen's
    assert (oilers["goals"], oilers["sog"], oilers["sog_rank"]) == (292, 2768, 1)
    assert oilers["distance_km"] == 5926.3787 and oilers["shots_70_to_80_mph"] == 1009
    assert _row(teams, CAPITALS)["distance_km_pp"] is None  # EDGE leaves the club's power play out
    assert _row(teams, CAPITALS)["distance_km_pk"] == 318.1484


@pytest.mark.parametrize("kind", ["skater", "goalie", "team"])
def test_schema_is_fixed_and_every_column_is_read_from_a_real_page(capture: dict[str, Any], kind: str) -> None:
    frame = nhl_edge_season_rows(_pages(capture, kind), "20232024", kind)  # type: ignore[arg-type]
    empty = nhl_edge_season_rows({}, 2024, kind)  # type: ignore[arg-type]
    assert empty.height == 0 and empty.schema == frame.schema
    assert frame["season"].unique().to_list() == [2024]
    never_filled = [c for c in frame.columns if frame[c].null_count() == frame.height]
    assert never_filled == []  # a mistyped key would read null for everyone
    for name in ("nhl_edge_season", "nhl_edge_season_rows"):  # both return this frame
        committed = importlib.import_module("yaml").safe_load(
            Path(f"tools/codegen/schemas/autodoc/nhl/{name}.yaml").read_text(encoding="utf-8")
        )
        assert set(frame.columns) <= {c["name"] for c in committed["columns"]}


def test_a_playoffs_the_team_missed_gives_no_row() -> None:
    """Utah missed the 2024-25 playoffs and EDGE answered with its regular season (82 games); New Jersey played 5."""
    with gzip.open(FIXTURES / "nhl_edge" / "team_playoff_pages_20242025.json.gz", "rt", encoding="utf-8") as fh:
        pages = {int(i): p for i, p in json.load(fh).items()}
    assert pages[UTAH]["team-detail"]["team"]["gamesPlayed"] == 82

    playoffs = nhl_edge_season_rows(pages, 2025, "team", game_type=3)
    assert playoffs.select("team_id", "games_played").rows() == [(DEVILS, 5)]
    # the same page, asked for as the regular season it is, stays
    regular = nhl_edge_season_rows({UTAH: pages[UTAH]}, 2025, "team")
    assert regular.select("team_id", "games_played").rows() == [(UTAH, 82)]


def test_incomplete_or_mismatched_pages_raise(capture: dict[str, Any]) -> None:
    pages = _pages(capture, "skater")
    del pages[MCDAVID]["skater-zone-time"]
    with pytest.raises(ValueError, match="skater-zone-time"):
        nhl_edge_season_rows(pages, 2024)
    pages = _pages(capture, "skater")
    with pytest.raises(ValueError, match="page is for id"):
        nhl_edge_season_rows({BLIDH: pages[MCDAVID]}, 2024)
    nothing = {MCDAVID: dict.fromkeys(mod.EDGE_SEASON_PAGES["skater"])}
    assert nhl_edge_season_rows(nothing, 2024).height == 0


@pytest.mark.parametrize(
    ("args", "kwargs", "message"),
    [
        ((2021,), {}, "2021-22"),
        ((2024, "bench"), {}, "kind"),
        ((2024,), {"game_type": 1}, "game_type"),
        ((None,), {}, "season is required"),
    ],
)
def test_arguments_edge_has_nothing_for_raise(args: tuple[Any, ...], kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        nhl_edge_season_rows({}, *args, **kwargs)
    with pytest.raises(ValueError, match=message):
        nhl_edge_season_ids(*args, **kwargs)


@pytest.fixture
def league(monkeypatch: pytest.MonkeyPatch, capture: dict[str, Any]) -> list[str]:
    """Answer the league's own pages, and EDGE, from the capture; the list collects the EDGE urls asked for."""
    asked: list[str] = []

    def edge(url: str) -> Any:
        asked.append(url)
        page, entity_id, season, game_type = url.rsplit("/", 4)[1:]
        assert (season, game_type) == ("20232024", "2")
        payload = capture["pages"][page.split("-")[0]][entity_id][page]
        if payload is None:
            raise NoDataError("404")
        return payload

    def club_stats(*, team: str, season: str, game_type: int, return_parsed: bool) -> Any:
        return capture["club_stats"][team]

    monkeypatch.setattr(mod, "_get", edge)
    monkeypatch.setattr(mod, "nhl_club_stats", club_stats)
    monkeypatch.setattr(mod, "nhl_club_schedule_season", lambda **_: capture["schedule"])
    return asked


def test_ids_list_every_player_once(league: list[str]) -> None:
    assert nhl_edge_season_ids(2024) == sorted([MCDAVID, BLIDH, JOHNSON])  # the traded one is not doubled
    assert nhl_edge_season_ids(2024, "goalie") == sorted([THOMPSON, SUBBAN])
    teams = nhl_edge_season_ids(2024, "team")
    assert len(teams) == 32 and OILERS in teams and 53 in teams  # Arizona, the club's id before Utah


def test_a_fetched_season_equals_the_offline_build(league: list[str], capture: dict[str, Any]) -> None:
    got = nhl_edge_season(2024, sleep_seconds=0)
    assert len(league) == 3 * 6
    assert got.equals(nhl_edge_season_rows(_pages(capture, "skater"), 2024).sort("player_id"))
    assert len(nhl_edge_season(2024, "team", player_ids=[OILERS], sleep_seconds=0)) == 1
    as_pandas = nhl_edge_season(2024, "goalie", sleep_seconds=0, return_as_pandas=True)
    assert isinstance(as_pandas, pd.DataFrame) and len(as_pandas) == 2


def test_a_failed_request_raises_instead_of_leaving_nulls(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(url: str) -> Any:
        raise AssetFetchError("429")

    monkeypatch.setattr(mod, "_get", refuse)
    with pytest.raises(AssetFetchError):
        nhl_edge_season(2024, player_ids=[MCDAVID], sleep_seconds=0)


def test_the_skater_frame_feeds_the_skating_value(capture: dict[str, Any]) -> None:
    skaters = nhl_edge_season_rows(_pages(capture, "skater"), 2024)
    out = nhl_edge_skating_value(season=2024, detail_frames=skaters, include_zone_balance=True)
    assert out.height == 3 and out["skating_value"].null_count() == 0
    assert out.sort("skating_value_rank")["player_id"][0] == MCDAVID
