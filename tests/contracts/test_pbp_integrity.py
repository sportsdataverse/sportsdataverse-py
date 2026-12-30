"""Per-game integrity screen: unparsed games, duplicated rows, frozen clocks, truncation, down skips, garbled names."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.validation.findings import CheckContext, Severity
from tools.validation.checks import pbp_integrity as pi


def _ctx(**kw):
    return CheckContext(domain="cfb", dataset="toy", schema={}, **kw)


def _game(n=30, game_id=1, season=2024, **over):
    """A clean game: n scrimmage rushes spread over four quarters, ending at 0:00 of Q4."""
    rows = []
    for i in range(n):
        period = 1 + (4 * i) // n
        secs = 900 - ((i * 4 * 900 // n) % 900) if i < n - 1 else 0
        rows.append(
            {
                "game_id": game_id,
                "season": season,
                "id": f"{game_id}-{i}",
                "game_play_number": i + 1,
                "period": period,
                "clock.displayValue": f"{secs // 60}:{secs % 60:02d}",
                "drive.id": f"{game_id}-d{i // 3}",
                "pos_team_id": 10,
                "start.down": 1 + i % 3,
                "rush": True,
                **{flag: False for flag in pi._FLAGS if flag != "rush"},
                **{name: None for name in pi._NAME_COLUMNS},
            }
        )
    frame = pl.DataFrame(rows)
    return frame.with_columns(**{k: pl.lit(v) for k, v in over.items()}) if over else frame


def _ind(frame):
    return pi.game_indicators(frame).row(0, named=True)


def test_clean_game_raises_nothing():
    r = _ind(_game())
    assert not r["unparsed"] and r["duplicate_rows"] == 0 and not r["frozen_clock"] and not r["truncated"]
    assert r["down_skips"] == 0 and r["garbled_names"] == 0


def test_mostly_flagless_game_is_unparsed():
    assert _ind(_game().with_columns(rush=pl.lit(False)))["unparsed"]


def test_duplicated_play_ids_are_counted():
    g = _game()
    assert _ind(pl.concat([g, g.head(5)]))["duplicate_rows"] == 5


def test_clock_stuck_at_zero_is_frozen():
    g = _game()
    stuck = g.with_columns(
        pl.when(pl.col("game_play_number") <= 10)
        .then(pl.lit("0:00"))
        .otherwise(pl.col("clock.displayValue"))
        .alias("clock.displayValue")
    )
    assert _ind(stuck)["frozen_clock"]  # 10 of 30 plays at 0:00
    assert not _ind(g)["frozen_clock"]  # only the final whistle


def test_game_ending_mid_fourth_quarter_is_truncated():
    g = _game()
    # drop the plays after 8:23 of the fourth quarter
    cut = g.filter(~((pl.col("period") == 4) & (pl.col("game_play_number") > 26)))
    cut = cut.with_columns(
        pl.when(pl.col("game_play_number") == 26)
        .then(pl.lit("8:23"))
        .otherwise(pl.col("clock.displayValue"))
        .alias("clock.displayValue")
    )
    assert _ind(cut)["truncated"]
    assert not _ind(g)["truncated"]


def test_down_jump_inside_a_drive_is_a_skip():
    g = _game().with_columns(
        pl.when(pl.col("game_play_number") == 2).then(3).otherwise(pl.col("start.down")).alias("start.down")
    )
    # play 1 is 1st down, play 2 now 3rd down in the same drive -> one skip (1 -> 3)
    assert _ind(g)["down_skips"] == 1


@pytest.mark.parametrize(
    "name, garbled",
    [
        ("Jeff Blanchardtackled b", True),
        ("Smith to the Colo", True),
        ("Jones, clock:13", True),
        ("#49 Adams", True),
        ("Jeff Blanchard", False),
        ("Jaxon Smith-Njigba", False),
        ("D'Andre Swift", False),
        ("Chris Van de Water", False),
        ("Smith Jr.", False),
    ],
)
def test_garbled_name_rule(name, garbled):
    g = _game(n=8).with_columns(pl.lit(name).alias("kickoff_return_player_name"))
    assert (_ind(g)["garbled_names"] > 0) is garbled


def test_count_above_ceiling_warns_with_example_games(tmp_path, monkeypatch):
    monkeypatch.setattr(pi, "_FLOOR_DIR", tmp_path)
    (tmp_path / "toy_integrity.json").write_text(json.dumps({"ceilings": {"unparsed": {"2024": 0}}}), encoding="utf-8")
    frame = pl.concat([_game(game_id=g).with_columns(rush=pl.lit(False)) for g in (1, 2, 3)])
    warns = [f for f in pi.run("toy", frame, _ctx()) if f.severity is Severity.WARN]
    assert len(warns) == 1
    assert warns[0].locator == {"indicator": "unparsed", "season": 2024}
    assert warns[0].actual == 3 and "1, 2, 3" in warns[0].message


def test_count_at_ceiling_is_info_only(tmp_path, monkeypatch):
    monkeypatch.setattr(pi, "_FLOOR_DIR", tmp_path)
    (tmp_path / "toy_integrity.json").write_text(json.dumps({"ceilings": {"unparsed": {"2024": 3}}}), encoding="utf-8")
    frame = pl.concat([_game(game_id=g).with_columns(rush=pl.lit(False)) for g in (1, 2, 3)])
    findings = pi.run("toy", frame, _ctx())
    assert findings and all(f.severity is Severity.INFO for f in findings)


def test_missing_columns_or_ceilings_skip(tmp_path, monkeypatch):
    monkeypatch.setattr(pi, "_FLOOR_DIR", tmp_path)
    assert pi.run("toy", _game(), _ctx()) == []
    (tmp_path / "toy_integrity.json").write_text(json.dumps({"ceilings": {}}), encoding="utf-8")
    assert pi.run("toy", pl.DataFrame({"game_id": [1]}), _ctx()) == []


def test_committed_cfb_pbp_integrity_ceilings_are_real():
    payload = json.loads(pi.floor_path("cfb_pbp").read_text(encoding="utf-8"))
    assert set(payload["ceilings"]) == set(pi.INDICATORS)


def test_possession_change_inside_one_drive_id_is_not_a_skip():
    """ESPN drive ids can span both teams: a turnover hands the next down to the other offense."""
    g = _game().with_columns(
        pl.when(pl.col("game_play_number") == 2).then(3).otherwise(pl.col("start.down")).alias("start.down"),
        pl.when(pl.col("game_play_number") >= 2).then(20).otherwise(pl.col("pos_team_id")).alias("pos_team_id"),
    )
    assert _ind(g)["down_skips"] == 0


def test_ceiling_scales_with_a_growing_season(tmp_path, monkeypatch):
    """A season still in progress gains games every week: a count that grows with the
    games is not a regression, a count that outgrows them is."""
    monkeypatch.setattr(pi, "_FLOOR_DIR", tmp_path)
    (tmp_path / "toy_integrity.json").write_text(
        json.dumps({"ceilings": {"unparsed": {"2024": 10}}, "games": {"2024": 20}}), encoding="utf-8"
    )
    clean = [_game(n=8, game_id=g) for g in range(100, 120)]
    bad = [_game(n=8, game_id=g).with_columns(rush=pl.lit(False)) for g in range(1, 21)]
    # 40 games now (twice the 20 measured), 20 unparsed (twice the 10): proportional, no WARN
    grown = pl.concat(clean + bad)
    assert not [f for f in pi.run("toy", grown, _ctx()) if f.severity is Severity.WARN]
    # 40 games, 40 unparsed: twice the measured rate
    worse = pl.concat([g.with_columns(rush=pl.lit(False)) for g in clean] + bad)
    assert [f for f in pi.run("toy", worse, _ctx()) if f.severity is Severity.WARN]


@pytest.fixture(scope="module")
def cfb_release():
    path = Path(__file__).parents[1] / "fixtures/game_story/espn_cfb_pbp_games.parquet"
    return pl.read_parquet(path)


def _feed_rows(frame, name):
    return pi.feed_issues(frame).filter(name)["game_id"].to_list()


def test_actual_release_final_dispute_is_visible_without_enrichment(cfb_release):
    game = cfb_release.filter(game_id=401628337)
    # The play ledger ends 20-21, while ESPN reports 14-21. Compare in ordinal order.
    assert _feed_rows(game.reverse(), "final_score") == [401628337]
    found = pi.run("cfb_pbp", game, _ctx())
    assert any(f.locator["indicator"] == "final_score" and f.sample == [{"game_id": 401628337}] for f in found)


@pytest.mark.parametrize("field", ["id", "season"])
def test_missing_play_id_or_conflicting_season_is_not_merged(cfb_release, field):
    game = cfb_release.filter(game_id=401628319)
    replacement = None if field == "id" else 2023
    broken = game.with_columns(pl.when(pl.int_range(pl.len()) == 0).then(replacement).otherwise(field).alias(field))
    assert _feed_rows(broken, "invalid_identity") == [401628319]


def test_missing_ordinal_and_tied_ending_have_distinct_evidence(cfb_release):
    game = cfb_release.filter(game_id=401628337)
    removed = game.sort("game_play_number").slice(1)
    assert _feed_rows(removed, "invalid_sequence") == [401628337]
    tied = pl.concat([game, game.sort("game_play_number").tail(1)])
    assert _feed_rows(tied, "invalid_sequence") == [401628337]
    assert _feed_rows(tied, "final_score") == []


def test_overtime_does_not_prove_q4_was_captured(cfb_release):
    game = cfb_release.filter(game_id=401628333)
    assert game["period.number"].max() > 4
    assert _feed_rows(game, "missing_period") == []
    assert _feed_rows(game.filter(pl.col("period.number") != 4), "missing_period") == [401628333]


@pytest.mark.parametrize("clock", [None, "15:01", "0:65", "bad"])
def test_invalid_regulation_clocks_are_not_valid_times(cfb_release, clock):
    game = cfb_release.filter(game_id=401628333)
    damaged = game.with_columns(
        pl.when(pl.col("period.number") == 4)
        .then(pl.lit(clock))
        .otherwise("clock.displayValue")
        .alias("clock.displayValue")
    )
    assert _feed_rows(damaged, "invalid_clock") == [401628333]
