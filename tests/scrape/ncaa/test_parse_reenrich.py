"""A contest parsed before its season's rosters landed is re-enriched once they do.

Real data: NCAA MBB contest 6607592, TCU vs Lindenwood on 2 Nov 2026 (season 2027). The raw
bundle is the one captured on 3 Nov 2026; the two rosters are the 2027 rosters stage 04 wrote
later that evening, and the teams file is ``mbb/teams/json/2027.json`` cut to these two rows
(``ncaa-mbb-hoops-raw`` at 0f62d888eb). Stage 03 parsed the game before stage 04 had the
rosters, so all 124 of its shots kept a null ``shooter_player_id``, and the parse skip never
revisited it until a forced re-parse.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import time
from pathlib import Path

import pytest

from sportsdataverse.scrape.ncaa import identity
from sportsdataverse.scrape.ncaa.bundle import read_bundle
from sportsdataverse.scrape.ncaa.parse import _main, parse_bundle, parsed_path, read_parsed_text, write_parsed

FIX = Path(__file__).resolve().parents[2] / "fixtures" / "ncaa" / "mbb_raw" / "mbb"
CID = "6607592"


def _stage03(root: Path, monkeypatch, capsys) -> str:
    """One nightly ``run_03_parse.sh --season 2027``: a fresh process, so no cached index."""
    identity.load_roster_index.cache_clear()
    identity.load_team_index.cache_clear()
    monkeypatch.setattr(sys, "argv", ["ncaa_mbb_03_games_parse.py", "--season", "2027"])
    _main("mbb", str(root))
    return capsys.readouterr().out


def _parsed(root: Path) -> Path:
    return root / "mbb" / "json" / f"{CID}.json"


def _shooter_ids(root: Path) -> list:
    return [s["shooter_player_id"] for s in json.loads(_parsed(root).read_text(encoding="utf-8"))["shots"]]


def test_shots_parsed_before_rosters_get_shooter_ids_once_rosters_land(tmp_path, monkeypatch, capsys):
    shutil.copytree(FIX / "raw", tmp_path / "mbb" / "raw")
    shutil.copytree(FIX / "teams", tmp_path / "mbb" / "teams")

    # Night 1: stage 03 parses the game; stage 04 has not captured the rosters yet.
    _stage03(tmp_path, monkeypatch, capsys)
    before = _shooter_ids(tmp_path)
    assert len(before) == 124 and all(s is None for s in before)
    an_hour_ago = time.time() - 3600
    os.utime(_parsed(tmp_path), (an_hour_ago, an_hour_ago))

    # Stage 04 lands the rosters; night 2's stage 03 has nothing new to parse.
    shutil.copytree(FIX / "rosters", tmp_path / "mbb" / "rosters")
    for roster in (tmp_path / "mbb" / "rosters").rglob("*.json"):
        os.utime(roster)  # copytree keeps the checkout mtime; stage 04 writes them now
    out = _stage03(tmp_path, monkeypatch, capsys)
    after = _shooter_ids(tmp_path)
    assert len(after) == 124 and all(after)
    assert "pending=0" in out and "reenriched=1" in out

    # The healed file is exactly what a parse with the rosters on disk writes.
    fresh = parse_bundle(read_bundle(FIX / "raw" / "2027" / f"{CID}.json.gz"), league="mbb", root=tmp_path)
    assert _parsed(tmp_path).read_text(encoding="utf-8") == json.dumps(fresh)

    # Night 3: already enriched against these rosters, so nothing is re-read or rewritten.
    healed_at = _parsed(tmp_path).stat().st_mtime_ns
    out = _stage03(tmp_path, monkeypatch, capsys)
    assert "reenriched=0" in out
    assert _parsed(tmp_path).stat().st_mtime_ns == healed_at


def test_shards_started_one_after_another_still_cover_every_bundle(tmp_path, monkeypatch, capsys):
    """Each shard owns a fixed share of the bundles, whatever the others have written by then.

    run_03_parse.sh starts its shards together, but they read the json tree at different
    moments. Splitting a pending list each shard built from its own snapshot let a contest that
    one shard had just written drop out of another shard's list and shift the split, so a
    contest went to no shard at all. The second bundle is the real one under the next contest id.
    """
    import gzip

    shutil.copytree(FIX, tmp_path / "mbb")
    raw = tmp_path / "mbb" / "raw" / "2027"
    twin = dict(read_bundle(raw / f"{CID}.json.gz"), contest_id="6607593")
    with gzip.open(raw / "6607593.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(twin, fh)

    for shard_arg in ("0/2", "1/2"):
        identity.load_roster_index.cache_clear()
        identity.load_team_index.cache_clear()
        monkeypatch.setattr(sys, "argv", ["ncaa_mbb_03_games_parse.py", "--season", "2027", "--shard", shard_arg])
        _main("mbb", str(tmp_path))
    assert sorted(p.name for p in (tmp_path / "mbb" / "json").glob("*.json")) == ["6607592.json", "6607593.json"]


def _packed(root: Path) -> Path:
    return root / "mbb" / "json" / f"{CID}.json.gz"


def _stage03_with(root: Path, monkeypatch, capsys, *flags: str) -> str:
    identity.load_roster_index.cache_clear()
    identity.load_team_index.cache_clear()
    monkeypatch.setattr(sys, "argv", ["ncaa_mbb_03_games_parse.py", "--season", "2027", *flags])
    _main("mbb", str(root))
    return capsys.readouterr().out


def test_compress_replaces_the_plain_file_with_the_same_record(tmp_path, monkeypatch, capsys):
    shutil.copytree(FIX, tmp_path / "mbb")
    _stage03(tmp_path, monkeypatch, capsys)
    plain = _parsed(tmp_path).read_text(encoding="utf-8")
    assert not _packed(tmp_path).exists()

    # Without --force the contest counts as parsed and is left as it is.
    assert "pending=0" in _stage03_with(tmp_path, monkeypatch, capsys, "--compress")
    assert _parsed(tmp_path).exists() and not _packed(tmp_path).exists()

    _stage03_with(tmp_path, monkeypatch, capsys, "--compress", "--force")
    assert [p.name for p in _packed(tmp_path).parent.iterdir()] == [f"{CID}.json.gz"]
    assert parsed_path(tmp_path, "mbb", CID) == _packed(tmp_path)
    assert read_parsed_text(_packed(tmp_path)) == plain
    assert _packed(tmp_path).stat().st_size < len(plain) / 10

    # Same record, same bytes; and a later plain run neither re-parses it nor writes a plain copy.
    first = _packed(tmp_path).read_bytes()
    assert first[4:8] == b"\0\0\0\0"  # no timestamp in the gzip header
    assert "pending=0" in _stage03(tmp_path, monkeypatch, capsys)
    _stage03_with(tmp_path, monkeypatch, capsys, "--force")
    assert _packed(tmp_path).read_bytes() == first and not _parsed(tmp_path).exists()


def test_a_compressed_contest_is_re_enriched_and_stays_compressed(tmp_path, monkeypatch, capsys):
    shutil.copytree(FIX / "raw", tmp_path / "mbb" / "raw")
    shutil.copytree(FIX / "teams", tmp_path / "mbb" / "teams")
    _stage03_with(tmp_path, monkeypatch, capsys, "--compress")
    an_hour_ago = time.time() - 3600
    os.utime(_packed(tmp_path), (an_hour_ago, an_hour_ago))
    shutil.copytree(FIX / "rosters", tmp_path / "mbb" / "rosters")
    for roster in (tmp_path / "mbb" / "rosters").rglob("*.json"):
        os.utime(roster)

    assert "reenriched=1" in _stage03(tmp_path, monkeypatch, capsys)
    assert not _parsed(tmp_path).exists()
    fresh = parse_bundle(read_bundle(FIX / "raw" / "2027" / f"{CID}.json.gz"), league="mbb", root=tmp_path)
    assert read_parsed_text(_packed(tmp_path)) == json.dumps(fresh)


@pytest.mark.parametrize("kept", [slice(None, -12), slice(0)], ids=["cut short", "zero bytes"])
def test_a_cut_off_compressed_file_is_an_error_not_an_empty_game(tmp_path, kept):
    path = write_parsed(tmp_path, "mbb", CID, {"contest_id": CID, "pbp": [{"a": 1}] * 50}, compress=True)
    path.write_bytes(path.read_bytes()[kept])
    with pytest.raises(OSError, match="not a complete gzip"):
        read_parsed_text(path)


def test_a_game_compressed_between_the_lookup_and_the_read_is_still_read(tmp_path):
    record = {"contest_id": CID, "pbp": [{"a": 1}]}
    plain = write_parsed(tmp_path, "mbb", CID, record)
    write_parsed(tmp_path, "mbb", CID, record, compress=True)
    assert not plain.exists()
    assert json.loads(read_parsed_text(plain)) == record


def test_repeated_enrichment_preserves_every_captured_family() -> None:
    """Check the full TCU–Lindenwood game including lineups, shots and unmatched slots."""
    bundle = read_bundle(FIX / "raw" / "2027" / f"{CID}.json.gz")
    parsed = parse_bundle(bundle, league="mbb", root=FIX.parent)
    assert len(parsed["shots"]) == 124
    assert all(shot["shooter_player_id"] for shot in parsed["shots"])
    first = json.dumps(parsed)
    enriched = identity.enrich_parsed(parsed, root=FIX.parent, league="mbb", season=2027)
    assert enriched is parsed
    assert json.dumps(enriched) == first


def test_identical_names_from_two_captured_rosters_stay_unresolved(tmp_path):
    import polars as pl

    snapshot = FIX.parents[2] / "ncaa_espn_player_crosswalk/mbb_2024_ncaa_team_rosters.parquet"
    rosters = pl.read_parquet(snapshot)
    teams = ["560775", "561136"]
    folder = tmp_path / "mbb/rosters/json/2024"
    folder.mkdir(parents=True)
    for team in teams:
        rosters.filter(pl.col("team_id").cast(pl.String) == team).write_json(folder / f"{team}.json")
    index = identity.load_roster_index(str(tmp_path), "mbb", 2024)
    key = identity._key_name("Jordan Johnson")
    assert {index[t]["names"][key][0] for t in teams} == {"8392114", "8372129"}
    names, codes = identity._game_player_index(index, teams)
    assert names and key not in names
    shared = index[teams[0]]["codes"].keys() & index[teams[1]]["codes"].keys()
    assert shared and shared.isdisjoint(codes)
