"""The linescore / team_stats / officials families of parse_bundle (added 2026-11-03)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from sportsdataverse.scrape.ncaa import parse
from sportsdataverse.scrape.ncaa.bundle import read_bundle, read_bundle_with_tabs, tab_tree, write_bundle
from sportsdataverse.scrape.ncaa.parse import PER_GAME_FAMILIES, parse_bundle

FIX = Path(__file__).resolve().parents[2] / "fixtures"
BUNDLE = read_bundle(FIX / "ncaa" / "wbb_raw" / "wbb" / "raw" / "2015" / "385627.json.gz")
TEAM_STATS = (FIX / "mbb_ncaa" / "bkb_team_stats_5722355.html").read_text(encoding="utf-8")
OFFICIALS = (FIX / "mbb_ncaa" / "bkb_officials_5722355.html").read_text(encoding="utf-8")
OFFICIALS_BLANK = (FIX / "mbb_ncaa" / "bkb_officials_blank_6635843.html").read_text(encoding="utf-8")


def test_a_bundle_from_before_the_tabs_still_gets_its_linescore(tmp_path):
    rec = parse_bundle(BUNDLE, league="wbb", root=tmp_path)
    assert [(r["team"], r["period"], r["points"]) for r in rec["linescore"]][:2] == [
        ("Alabama A&M", "1", 22),
        ("Alabama A&M", "2", 16),
    ]
    assert rec["team_stats"] == [] and rec["officials"] == []
    assert not any(e["family"] in ("linescore", "team_stats", "officials") for e in rec.get("parse_errors", []))


def test_tab_pages_become_team_stats_and_officials(tmp_path):
    bundle = dict(BUNDLE, pages={**BUNDLE["pages"], "team_stats": TEAM_STATS, "officials": OFFICIALS})
    rec = parse_bundle(bundle, league="wbb", root=tmp_path)
    assert len(rec["officials"]) == 3 and all(r["official"] for r in rec["officials"])
    assert {r["period"] for r in rec["team_stats"]} >= {"total"}
    # every family row carries the bundle's contest_id and the game-level espn id key
    for family in ("linescore", "team_stats", "officials"):
        assert family in PER_GAME_FAMILIES
        assert {r["contest_id"] for r in rec[family]} == {"385627"}
        assert all("espn_game_id" in r for r in rec[family])


def test_a_crew_not_posted_yet_is_no_rows_not_an_error(tmp_path):
    bundle = dict(BUNDLE, pages={**BUNDLE["pages"], "officials": OFFICIALS_BLANK})
    rec = parse_bundle(bundle, league="wbb", root=tmp_path)
    assert rec["officials"] == []
    assert not any(e["family"] == "officials" for e in rec.get("parse_errors", []))


def test_a_tab_parser_crash_is_recorded_and_loses_only_its_family():
    from sportsdataverse.scrape.ncaa.parse import _tab_family

    def _boom(html, contest_id):
        raise ValueError("layout drift")

    errors: "list[dict[str, str]]" = []
    assert _tab_family(errors, "officials", "1", _boom, "<html></html>") == []
    assert errors == [{"family": "officials", "error": "ValueError: layout drift"}]
    assert _tab_family(errors, "officials", "1", _boom, "") == []  # an absent page is never parsed
    assert len(errors) == 1


def test_tab_families_are_stamped_with_team_ids_from_the_teams_index(tmp_path):
    """TEAM_COLUMNS must list the new families' team columns, or their rows get no ids."""
    import json

    bundle = dict(BUNDLE, pages={**BUNDLE["pages"], "team_stats": TEAM_STATS})
    bare = parse_bundle(bundle, league="wbb", root=tmp_path / "bare")
    names = {r["team"] for r in bare["linescore"]}
    names |= {r[c] for r in bare["team_stats"] for c in ("away_team", "home_team")}
    root = tmp_path / "indexed"
    teams = root / "wbb" / "teams" / "json" / f"{BUNDLE['season']}.json"
    teams.parent.mkdir(parents=True)
    teams.write_text(json.dumps([{"team": n, "ncaa_team_id": 100 + i} for i, n in enumerate(sorted(names))]))

    rec = parse_bundle(bundle, league="wbb", root=root)
    assert rec["linescore"] and all(r["team_ncaa_team_id"] for r in rec["linescore"])
    assert rec["team_stats"] and all(
        r["away_team_ncaa_team_id"] and r["home_team_ncaa_team_id"] for r in rec["team_stats"]
    )


def _with_sidecars(root: Path, pages: dict, tabs: dict) -> Path:
    path = write_bundle(root, "wbb", "2015", "385627", pages, urls={}, captured_at="2026-07-13T00:00:00Z")
    for tab, html in tabs.items():
        write_bundle(root, "wbb", "2015", "385627", {tab: html}, {}, "2026-12-22T00:00:00Z", tree=tab_tree(tab))
    return path


def test_the_parse_stage_reads_backfilled_tabs(tmp_path, monkeypatch):
    _with_sidecars(tmp_path, BUNDLE["pages"], {"team_stats": TEAM_STATS, "officials": OFFICIALS})
    monkeypatch.setattr(sys, "argv", ["parse", "--season", "2015"])
    parse._main("wbb", str(tmp_path))
    rec = json.loads((tmp_path / "wbb" / "json" / "385627.json").read_text(encoding="utf-8"))
    assert len(rec["officials"]) == 3 and rec["team_stats"] and rec["linescore"]


def test_the_bundles_own_tab_wins_and_an_absent_or_empty_backfill_is_no_rows(tmp_path):
    path = _with_sidecars(tmp_path, {**BUNDLE["pages"], "officials": OFFICIALS}, {"officials": OFFICIALS_BLANK})
    merged = read_bundle_with_tabs(path, ("team_stats", "officials"))
    assert merged["pages"]["officials"] == OFFICIALS and "team_stats" not in merged["pages"]
    # a bundle written before the crew posted: the backfilled crew replaces the blank page, an empty answer does not
    blank = {**BUNDLE["pages"], "officials": OFFICIALS_BLANK}
    for backfilled, expected in ((OFFICIALS, OFFICIALS), ("", OFFICIALS_BLANK)):
        path = _with_sidecars(tmp_path, blank, {"officials": backfilled})
        assert read_bundle_with_tabs(path, ("officials",))["pages"]["officials"] == expected
    path = _with_sidecars(tmp_path, BUNDLE["pages"], {"officials": ""})  # the site has no such page
    rec = parse_bundle(read_bundle_with_tabs(path, ("officials",)), league="wbb", root=tmp_path)
    assert rec["officials"] == []
    assert not any(e["family"] == "officials" for e in rec.get("parse_errors", []))


def test_family_failure_preserves_cause_without_copying_nested_payload(tmp_path, monkeypatch):
    def malformed(html, contest_id):
        assert html == OFFICIALS
        try:
            json.loads(html)
        except json.JSONDecodeError as exc:
            raise ValueError("expected JSON") from exc

    monkeypatch.setattr(parse, "parse_ncaa_bb_officials", malformed)
    bundle = dict(BUNDLE, pages={**BUNDLE["pages"], "officials": OFFICIALS})
    parsed = parse_bundle(bundle, league="wbb", root=tmp_path)
    assert parsed["officials"] == [] and parsed["linescore"] and parsed["pbp"]
    assert parsed["parse_errors"] == [
        {"family": "officials", "error": "ValueError (caused by JSONDecodeError): expected JSON"}
    ]


def test_box_only_capture_retains_linescore_and_all_family_keys(tmp_path):
    bundle = dict(BUNDLE, pages={"box_score": BUNDLE["pages"]["box_score"]})
    record = parse_bundle(bundle, league="wbb", root=tmp_path)
    assert len(record["linescore"]) == 4
    assert all(row["contest_id"] == "385627" for row in record["linescore"])
    assert all(record[family] == [] for family in PER_GAME_FAMILIES if family != "linescore")


def test_malformed_period_score_preserves_the_other_linescore_rows(tmp_path):
    box = BUNDLE["pages"]["box_score"]
    assert box.count(">22<") == 1
    good = parse_bundle(dict(BUNDLE, pages={"box_score": box}), league="wbb", root=tmp_path)
    damaged = dict(BUNDLE, pages={"box_score": box.replace(">22<", ">?<")})
    rows = parse_bundle(damaged, league="wbb", root=tmp_path)["linescore"]
    assert len(rows) == 4 and good["linescore"][0]["points"] == 22
    assert rows[0] == {**good["linescore"][0], "points": None}
    assert rows[1:] == good["linescore"][1:]
