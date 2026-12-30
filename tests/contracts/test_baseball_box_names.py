"""Join two names for the same school within a verified NCAA baseball contest.

Fixtures are the unchanged rows for 6483582 from the public 2026 NCAA
baseball releases ncaa_baseball_pbp (c9b4b05cdb9a) and
ncaa_baseball_player_stats (8ef5257a2a41). school.csv is the 2026
school 474 row from ncaa_baseball_espn_team_crosswalk (5014f4811177).
The hoopR mbb_team_names export at cbdd52f05 has both spellings on
basketball ID 2443. ESPN baseball uses 184, not the basketball ID.
"""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation import box_report as b

FIX = Path(__file__).parent / "fixtures/ncaa_baseball_names"


@pytest.fixture
def feeds():
    return pl.read_parquet(FIX / "pbp.parquet"), pl.read_parquet(FIX / "player_stats.parquet")


def test_match_verified_by_both_sports(feeds):
    crosswalk = pl.read_csv(FIX / "school.csv").row(0, named=True)
    assert crosswalk["espn_team_id"] == 184 and crosswalk["ncaa_team_id"] == 474
    assert b._baseball_school_names() == {crosswalk["ncaa_team"], crosswalk["espn_location"]}
    pairs = b._college_baseball(*feeds)
    team, ref, _ = pairs["team"]
    assert team.sort("team_id").equals(ref.select(team.columns).sort("team_id"))
    assert team.filter(team_id="New Orleans").select("ab", "h", "bb").row(0) == (41, 12, 9)
    us, them, _ = pairs["player"]
    for rows in (us, them):
        assert rows.filter(team_id="New Orleans", player_id="dominguez").select("ab", "h").rows() == [(6, 3)]
    assert "LSU New Orleans" in feeds[0]["batting"]


def test_a_team_without_an_ncaa_id_is_still_compared(feeds):
    # Since December 30, 2026 the release names each row's team, and one outside the NCAA has no team_id.
    plays, stats = feeds
    ids = stats["team_id"].unique(maintain_order=True)
    team = pl.col("team_id")
    released = stats.with_columns(
        team=team.replace_strict(ids, ["first", "second"]), team_id=pl.when(team != ids[0]).then(team)
    )
    want, got = b._college_baseball(plays, stats)["player"], b._college_baseball(plays, released)["player"]
    assert got[1].height == want[1].height > 0
    for old, new in zip(want[:2], got[:2]):
        assert new.sort("team_id", "player_id").equals(old.sort("team_id", "player_id"))


def test_ambiguous_or_missing_sides_keep_original_keys(feeds):
    ours, players = b.src.ncaa_baseball_box(feeds[0])
    box, official = b.src.ncaa_baseball_official_box(feeds[1])
    for partial in [
        box.clear(),
        box.head(1),
        pl.concat([box, box.head(1)]),
        box.with_columns(team_id=pl.lit(None)),
        box.filter(team_id="New Orleans").gather([0, 0]),
    ]:
        same, unchanged = b._align_baseball(ours, players, partial)
        assert same.equals(ours) and unchanged.equals(players)
    reverse, batters = b._align_baseball(box, official, ours)
    assert reverse.drop("team_id").equals(box.drop("team_id"))
    assert batters.drop("team_id").equals(official.drop("team_id"))
    assert set(reverse["team_id"]) == set(batters["team_id"]) == {"LSU New Orleans", "Troy"}


@pytest.mark.parametrize("case", ["duplicate", "collision", "malformed"])
def test_ambiguous_hoopr_row_preserves_every_mismatch(feeds, monkeypatch, case):
    import io

    path = Path(b.__file__).resolve().parents[2] / "sportsdataverse/mbb/data/mbb_team_names.csv"
    lines = path.read_text(encoding="utf8").splitlines()
    if case == "duplicate":
        lines.append(next(line for line in lines if "LSU New Orleans" in line))
    elif case == "collision":
        row = next(b.csv.DictReader(lines))
        row["espn_pbp_name"] = "LSU New Orleans"
        buffer = io.StringIO()
        b.csv.writer(buffer).writerow(row.values())
        lines[1] = buffer.getvalue().rstrip()
    else:
        lines[1] += ",extra"
    monkeypatch.setattr(Path, "open", lambda *a, **kw: io.StringIO("\n".join(lines)))
    team, ref, _ = b._college_baseball(*feeds)["team"]
    assert "LSU New Orleans" in team["team_id"]
    assert "New Orleans" in ref["team_id"]


def test_bad_opponent_or_game_keeps_alias_unmatched(feeds):
    ours, players = b.src.ncaa_baseball_box(feeds[0])
    box, _ = b.src.ncaa_baseball_official_box(feeds[1])
    for left, right in [
        (ours, box.with_columns(team_id=pl.col("team_id").replace("Troy", ""))),
        (ours.with_columns(game_id=pl.lit(" ")), box.with_columns(game_id=pl.lit(" "))),
        (
            ours.with_columns(team_id=pl.col("team_id").replace("Troy", " ")),
            box.with_columns(team_id=pl.col("team_id").replace("Troy", " ")),
        ),
    ]:
        unchanged, batters = b._align_baseball(left, players, right)
        assert unchanged.equals(left) and batters.equals(players)


def test_older_labels_start_a_new_series(feeds, tmp_path, monkeypatch):
    # Only at-bats are needed here. Rare events have no nonzero denominator in one game.
    monkeypatch.setattr(b.src, "NCAA_BATTING", {"ab": "ab"})
    name = "NCAA baseball"
    monkeypatch.setattr(b, "SOURCES", {name: b.SOURCES[name]})
    monkeypatch.setattr(b, "_load", lambda *_: b.SourceBatch(season=2026, frames=feeds, newest=2026, inputs=[]))
    current = tmp_path / "report.json"
    b.main(["--out", str(current)])
    report = json.loads(current.read_text())
    assert report["sources"][name]["inputs"] == []
    assert report["sources"][name]["school_labels"] == sorted(b._baseball_school_names())
    previous = tmp_path / "prior.json"
    report["date"] = "2026-12-02"
    previous.write_text(json.dumps(report))
    report["date"] = "2026-12-09"
    current.write_text(json.dumps(report))
    assert b.trend([previous, current])[name]["comparable_weeks"] == 2
    report["date"] = "2026-12-02"
    del report["sources"][name]["school_labels"]
    previous.write_text(json.dumps(report))
    assert b.trend([previous, current])[name]["comparable_weeks"] == 1
