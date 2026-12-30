"""Replay NCAA archive captures and the 2023 WNBA season game index offline."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
from bs4 import BeautifulSoup

from sportsdataverse.scrape.ncaa import _box_html, _storage, bundle, capture, datasets, games, pages, reference
from sportsdataverse.scrape.ncaa.espn_player_xwalk import match_players
from sportsdataverse.scrape.stats import season_capture

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"
CONTEST = FIXTURES / "ncaa/mbb_raw/mbb/raw/2027/6607592.json.gz"
ROSTERS = FIXTURES / "ncaa_espn_player_crosswalk"


def test_repeated_heading_keeps_both_stats_and_player_identity():
    html = (FIXTURES / "cfb_ncaa/mfb_individual_stats_5362283.html").read_text(encoding="utf8")
    soup = BeautifulSoup(html, "html.parser")
    # Project the captured headings to their first word, causing collisions
    # between the two yardage columns. The data cells are unchanged.
    frames = _box_html._player_stats_frames(soup, "5362283", lambda h: h[3], lambda s: s.split()[0], False)
    row = next(iter(frames.values())).row(0, named=True)
    assert row["name"] == "Kadarius Calloway"
    assert row["number"] == "2"
    assert row["team_id"] and row["player_id"]
    assert (row["Rush"], row["Rush_2"], row["Rush_3"]) == ("8", "15", "4")


def test_writer_returning_without_output_preserves_bundle(tmp_path):
    target = tmp_path / CONTEST.name
    target.write_bytes(CONTEST.read_bytes())
    with pytest.raises(ValueError, match="empty capture"), _storage.atomic_output(target):
        pass
    assert target.read_bytes() == CONTEST.read_bytes()
    assert not list(tmp_path.glob("*.tmp"))


@pytest.mark.parametrize(("season", "cid"), [("2015", "6607592"), ("2027", "385627")])
def test_wrong_archive_slot_rejects_both_bundle_and_backfill(tmp_path, season, cid):
    for tree in ("raw", bundle.tab_tree("officials")):
        target = bundle.bundle_path(tmp_path, "mbb", season, cid, tree=tree)
        target.parent.mkdir(parents=True)
        target.write_bytes(CONTEST.read_bytes())
        with pytest.raises(ValueError, match="conflicts"):
            bundle.read_bundle(target)
        assert bundle.stored_tab(target, "officials") is None


def test_duplicate_tab_request_publishes_once(tmp_path):
    source = bundle.read_bundle(CONTEST)
    html = source["pages"]["team_stats"]
    requests = []

    def fetch(path, *, force):
        requests.append(path)
        assert force
        return html

    counts = capture.capture_tabs(
        ["6607592", "6607592"],
        2027,
        "team_stats",
        league="mbb",
        root=tmp_path,
        fetcher_factory=lambda: SimpleNamespace(fetch_html=fetch),
    )
    assert counts == {"captured": 1, "skipped": 1, "unavailable": 0, "failed": 0}
    assert requests == ["contests/6607592/team_stats"]
    file = bundle.bundle_path(tmp_path, "mbb", "2027", "6607592", tree=bundle.tab_tree("team_stats"))
    assert bundle.stored_tab(file, "team_stats") == html


def test_overlapping_roster_exports_preserve_player_keys(tmp_path):
    roster = pl.read_parquet(ROSTERS / "mbb_2024_ncaa_team_rosters.parquet")
    folder = tmp_path / "mbb/rosters/json/2024"
    folder.mkdir(parents=True)
    roster.write_json(folder / "all.json")
    roster.head(10).write_json(folder / "overlap.json")
    combined = datasets.build_season_aggregate("rosters", 2024, league="mbb", root=tmp_path)
    keys = ["team_id", "player_id"]
    assert combined.select(roster.columns).equals(roster.sort(keys))


def test_missing_team_keys_cannot_form_a_fuzzy_block():
    roster = pl.read_parquet(ROSTERS / "mbb_2024_ncaa_team_rosters.parquet")
    players = pl.read_parquet(ROSTERS / "mbb_2024_espn_athletes.parquet")
    shared = roster.filter(pl.col("clean_name").is_in(players["name"].implode())).head(1)
    assert shared.height == 1
    player = players.filter(pl.col("name") == shared["clean_name"][0]).head(1)
    ncaa = shared.select(ncaa_team_id="team_id", id="player_id", name="clean_name", jersey="jersey")
    missing_team = pl.lit(None, dtype=pl.Utf8).alias("espn_team_id")
    result = match_players(ncaa.with_columns(missing_team), player.with_columns(missing_team))
    assert result.select("espn_athlete_id", "match_method", "unmatched_reason").rows() == [(None, None, "no_espn_team")]


def test_contest_id_cannot_select_another_destination(tmp_path):
    source = bundle.read_bundle(CONTEST)
    cid = source["contest_id"]
    with pytest.raises(ValueError, match="contest ID"):
        games.capture_games(
            [cid, f"../{source['season']}/{cid}"],
            int(source["season"]),
            out=tmp_path,
            fetcher_factory=lambda: pytest.fail("opened fetcher before validating IDs"),
        )
    assert not list(tmp_path.iterdir())


def test_late_recovery_cannot_overwrite_a_successful_capture(tmp_path):
    roster = FIXTURES / "ncaa"
    original = (roster / "bigballr/html/roster_609554.html").read_text(encoding="utf8")
    later = (roster / "capture/roster_609554_20260801.html").read_text(encoding="utf8")
    file = pages.page_file(tmp_path, "teams/609554/roster")
    assert original != later
    assert pages._store(file, "")
    assert pages._store(file, later, retry_empty=True)
    assert not pages._store(file, original, retry_empty=True)
    assert pages.stored_page(tmp_path, "teams/609554/roster") == later


@pytest.mark.parametrize(
    ("parser", "page"),
    [
        (reference.parse_ncaa_team_roster, "mba_roster_614839"),
        (reference.parse_ncaa_team_schedule, "mba_team_page_614839"),
    ],
)
def test_year_selector_controls_reference_key(parser, page):
    html = (FIXTURES / f"ncaa_reference/{page}.html").read_text(encoding="utf8")
    assert parser(html)["team_id"].unique().to_list() == ["614839"]
    with pytest.raises(ValueError, match="614839"):
        parser(html, team_id="630967")


def test_partial_gamelog_reports_missing_game_and_keeps_previous_snapshot(tmp_path):
    payload = json.loads((FIXTURES / "wnba_stats/endpoints/leaguegamelog.json").read_text(encoding="utf8"))
    path = season_capture.payload_path(tmp_path, "leaguegamelog", 2023, "regular-season")
    assert season_capture.write_payload(path, payload)
    before = path.read_bytes()
    table = payload["resultSets"][0]
    idx = table["headers"].index("GAME_ID")
    missing = table["rowSet"][0][idx]
    table["rowSet"] = [row for row in table["rowSet"] if row[idx] != missing]
    assert table["rowSet"]
    logs = []
    run = season_capture._SeasonCapture(2023, lambda *_: payload, logs.append, refresh=True)
    assert run.save(path, "leaguegamelog", {"season": "2023"}, "regular-season") is None
    assert (run.written, run.skipped, run.failed) == (0, 1, 0)
    assert str(missing) in logs[-1]
    assert path.read_bytes() == before
