"""Player-level pbp-to-boxscore parity (athlete-id join against ESPN's player box).

Synthetic frames and a tiny player-box parquet in tmp_path keep these fast and
independent of the published data.
"""

from __future__ import annotations

import json

import polars as pl
import pytest

from sportsdataverse.validation.findings import CheckContext, Severity
from tools.validation.checks import boxscore_parity_player as bpp


def _ctx(**kw):
    return CheckContext(domain="cfb", dataset="toy", schema={}, **kw)


def _plays(rows):
    base = {c: None for c in bpp._REQUIRED}
    base |= {"game_id": 1, "season": 2018}
    for flag in bpp._FLAGS:
        base[flag] = False
    return pl.DataFrame([{**base, **r} for r in rows], schema_overrides={c: pl.Int64 for c in bpp._ID_COLUMNS})


def _box(rows):
    """ESPN player-box rows: every stat a string, as ESPN ships it."""
    base = {"game_id": 1, "season": 2018, "team_id": 10, "athlete_name": "X"}
    return pl.DataFrame([{**base, **r} for r in rows])


@pytest.fixture
def wired(tmp_path, monkeypatch):
    """Point the check at a player box under a tmp data root and floors in tmp_path."""
    box_dir = tmp_path / "cfb" / "player_box" / "parquet"
    box_dir.mkdir(parents=True)
    monkeypatch.setenv("SDV_VALIDATION_DATA_ROOT", str(tmp_path))
    monkeypatch.setattr(bpp, "_FLOOR_DIR", tmp_path)

    def _install(box: pl.DataFrame, floors: dict | None = None):
        box.write_parquet(box_dir / "player_box_2018.parquet")
        if floors is not None:
            (tmp_path / "toy_player.json").write_text(json.dumps(floors), encoding="utf-8")

    return _install


def test_sacks_count_as_the_passers_rushing(wired):
    """NCAA convention: a sack is a carry for the sacked passer, its yards are rushing yards."""
    frame = _plays(
        [
            {"rush": True, "rusher_player_id": 7, "yds_rushed": 12},
            {"sack": True, "passer_player_id": 7, "yds_sacked": -8},
        ]
    )
    lines = bpp.pbp_player_lines(frame).filter(pl.col("category") == "rushing").to_dicts()
    assert len(lines) == 1
    assert (lines[0]["athlete_id"], lines[0]["rushingAttempts"], lines[0]["rushingYards"]) == (7, 2, 4)


def test_measure_reports_exact_and_coverage_by_era(wired):
    wired(
        _box(
            [
                {"category": "rushing", "athlete_id": 7, "rushingAttempts": "1", "rushingYards": "12"},
                {"category": "rushing", "athlete_id": 8, "rushingAttempts": "1", "rushingYards": "3"},
            ]
        )
    )
    # athlete 8's carry has no id in the pbp: an ESPN-only line lowers coverage, not exactness
    frame = _plays([{"rush": True, "rusher_player_id": 7, "yds_rushed": 12}, {"rush": True, "yds_rushed": 3}])
    m = {
        r["stat"]: r
        for r in bpp.measure(frame, bpp.espn_player_lines(bpp.espn_box_glob())).to_dicts()
        if r["category"] == "rushing"
    }
    assert m["rushingYards"]["era"] == "2014-19"
    assert m["rushingYards"]["exact_pct"] == 100.0 and m["rushingYards"]["coverage_pct"] == 50.0


def test_kicking_lines_without_field_goal_attempts_are_ignored(wired):
    """A kicker who only kicked extra points has a kicking row but no FG line to judge."""
    wired(_box([{"category": "kicking", "athlete_id": 3, "fieldGoalsMade/fieldGoalAttempts": "0/0"}]))
    m = bpp.measure(_plays([{"rush": True}]), bpp.espn_player_lines(bpp.espn_box_glob()))
    assert m.filter(pl.col("category") == "kicking").is_empty()


def test_regression_below_floor_is_reported(wired):
    wired(
        _box([{"category": "rushing", "athlete_id": 7, "rushingAttempts": "1", "rushingYards": "12"}]),
        {"floors": {"rushing.rushingYards": {"2014-19": 100.0}}},
    )
    frame = _plays([{"rush": True, "rusher_player_id": 7, "yds_rushed": 11}])
    (f,) = bpp.run("toy", frame, _ctx())
    assert f.severity is Severity.WARN and f.needs_judgment
    assert f.locator == {"category": "rushing", "stat": "rushingYards", "era": "2014-19", "metric": "exact"}


def test_coverage_regression_is_reported(wired):
    """Ids vanishing from the pbp (garbled names, a lost roster join) show up as coverage."""
    wired(
        _box([{"category": "rushing", "athlete_id": 7, "rushingAttempts": "1", "rushingYards": "12"}]),
        {"floors_coverage": {"rushing.rushingYards": {"2014-19": 100.0}}},
    )
    frame = _plays([{"rush": True, "yds_rushed": 12}])
    (f,) = bpp.run("toy", frame, _ctx())
    assert f.locator["metric"] == "coverage"


def test_matching_lines_produce_no_findings(wired):
    wired(
        _box([{"category": "rushing", "athlete_id": 7, "rushingAttempts": "1", "rushingYards": "12"}]),
        {
            "floors": {"rushing.rushingYards": {"2014-19": 100.0}},
            "floors_coverage": {"rushing.rushingYards": {"2014-19": 100.0}},
        },
    )
    assert bpp.run("toy", _plays([{"rush": True, "rusher_player_id": 7, "yds_rushed": 12}]), _ctx()) == []


def test_missing_player_box_or_floors_skips(tmp_path, monkeypatch):
    monkeypatch.setenv("SDV_VALIDATION_DATA_ROOT", str(tmp_path))
    monkeypatch.setattr(bpp, "_FLOOR_DIR", tmp_path)
    assert bpp.run("toy", _plays([{"rush": True, "rusher_player_id": 7}]), _ctx()) == []


def test_athlete_id_dtype_mismatch_raises(wired):
    """ID-dtype discipline: a String athlete id on one side would join nothing."""
    wired(_box([{"category": "rushing", "athlete_id": 7, "rushingAttempts": "1", "rushingYards": "12"}]))
    frame = _plays([{"rush": True, "rusher_player_id": 7}]).with_columns(pl.col("rusher_player_id").cast(pl.String))
    with pytest.raises(bpp.JoinKeyError):
        bpp.measure(frame, bpp.espn_player_lines(bpp.espn_box_glob()))


def test_committed_cfb_pbp_player_floors_are_real():
    payload = json.loads(bpp.floor_path("cfb_pbp").read_text(encoding="utf-8"))
    assert len(payload["floors"]) >= 15, "expected a floor per (category, stat)"
    assert set(payload["floors"]["passing.completions"]) == {"2004-06", "2007-13", "2014-19", "2020+"}


def test_committed_cfb_pbp_player_games_floors_cover_every_season():
    """A per-season games floor for 2004 on, so a dropped season or game fires on its own."""
    games = json.loads(bpp.floor_path("cfb_pbp").read_text(encoding="utf-8"))[bpp.GAMES_KEY]
    assert {int(s) for s in games} >= set(range(2004, 2027))
    assert 60.0 < min(games.values()) <= max(games.values()) <= 100.0  # 2004 is 66%: ESPN boxed games its feed lacks


_CARRY = {"category": "rushing", "athlete_id": 7, "rushingAttempts": "1", "rushingYards": "12"}
_ERA_FLOORS = {
    "floors": {"rushing.rushingYards": {"2014-19": 100.0}},
    "floors_coverage": {"rushing.rushingYards": {"2014-19": 100.0}},
}


def _carries(*game_ids):
    return _plays([{"game_id": g, "rush": True, "rusher_player_id": 7, "yds_rushed": 12} for g in game_ids])


def test_dropped_games_fire_the_games_floor(wired):
    """Era rates are graded only over games the pbp carries, so a lost game is invisible to them."""
    wired(_box([{**_CARRY, "game_id": g} for g in (1, 2)]), {**_ERA_FLOORS, "floors_games": {"2018": 100.0}})
    assert bpp.run("toy", _carries(1, 2), _ctx()) == []
    (f,) = bpp.run("toy", _carries(1), _ctx())
    assert f.locator == {"season": 2018, "metric": "games"} and (f.expected, f.actual) == (100.0, 50.0)
    assert bpp.run("toy", _carries(1), _ctx(thresholds={"boxscore_parity_games_tolerance_pp": 60.0})) == []


@pytest.mark.parametrize("season", [None, 2021])
def test_one_game_under_a_null_or_wrong_season_fires(wired, season):
    """A game filed under a null or wrong season leaves its era's rates untouched; the games floor catches it."""
    wired(_box([{**_CARRY, "game_id": g} for g in (1, 2)]), {**_ERA_FLOORS, "floors_games": {"2018": 100.0}})
    frame = _plays(
        [{"game_id": 1, "rush": True, "rusher_player_id": 7, "yds_rushed": 12}]
        + [{"game_id": 2, "rush": True, "rusher_player_id": 7, "yds_rushed": 5}]  # game 2 regressed
    )
    (exact,) = bpp.run("toy", frame, _ctx())
    assert exact.locator["metric"] == "exact"
    moved = frame.with_columns(season=pl.when(pl.col("game_id") == 2).then(season).otherwise(pl.col("season")))
    (f,) = bpp.run("toy", moved, _ctx())
    assert f.locator == {"season": 2018, "metric": "games"} and f.actual == 50.0


def test_a_season_with_no_games_floor_is_held_to_the_lowest(wired):
    """ESPN's box gains a season the floors predate and the pbp lacks it: graded against the lowest floor."""
    wired(_box([_CARRY]), {**_ERA_FLOORS, "floors_games": {"2018": 90.0}})
    _box([{**_CARRY, "game_id": 9, "season": 2019}]).write_parquet(
        bpp.espn_box_glob().replace("player_box_*", "player_box_2019")
    )
    (f,) = bpp.run("toy", _carries(1), _ctx())
    assert f.locator == {"season": 2019, "metric": "games"} and f.expected == 90.0
    assert "no floor of its own yet" in f.message


def test_a_season_missing_from_the_box_fires(wired):
    """A partial player-box download (one season's file absent) must not read as clean."""
    wired(_box([_CARRY]), {**_ERA_FLOORS, "floors_games": {"2017": 100.0, "2018": 100.0}})
    (f,) = bpp.run("toy", _carries(1), _ctx())
    assert f.locator == {"season": 2017, "metric": "games"} and "has no game" in f.message


def test_a_floored_era_with_no_measured_row_fires(wired):
    wired(_box([_CARRY]), {"floors": {"rushing.rushingYards": {"2007-13": 100.0, "2014-19": 100.0}}})
    (f,) = bpp.run("toy", _carries(1), _ctx())
    assert f.locator == {"era": "2007-13", "metric": "missing"}


@pytest.mark.parametrize("key", ["game_id", "season"])
def test_null_keys_fire_instead_of_reading_clean(wired, key):
    wired(_box([_CARRY]), _ERA_FLOORS)
    frame = _carries(1)
    (f,) = bpp.run("toy", frame.with_columns(pl.lit(None, frame.schema[key]).alias(key)), _ctx())
    assert f.locator == {"era": "2014-19", "metric": "missing"}


def test_a_floored_category_espn_stopped_shipping_fires(wired):
    """A category gone from the box (a renamed ESPN field) leaves its floor unmeasured: report it."""
    wired(_box([_CARRY]), {**_ERA_FLOORS, "floors": {**_ERA_FLOORS["floors"], "defensive.sacks": {"2014-19": 90.0}}})
    (f,) = bpp.run("toy", _carries(1), _ctx())
    assert f.locator == {"category": "defensive", "stat": "sacks", "era": "2014-19", "metric": "exact"}
    assert "not measured" in f.message


def test_an_empty_player_box_or_missing_column_fires_when_floors_exist(wired):
    wired(_box([{"category": "rushing", "athlete_id": None, "rushingAttempts": "1"}]), _ERA_FLOORS)
    (f,) = bpp.run("toy", _carries(1), _ctx())
    assert f.locator == {"metric": "missing"} and "no ESPN player line" in f.message
    (g,) = bpp.run("toy", _carries(1).drop("rusher_player_id"), _ctx())
    assert g.locator == {"metric": "missing", "columns": ["rusher_player_id"]}


def test_newest_seasons_stay_in_the_check(wired):
    """The last era is open-ended: a 2027 game must not silently fall out of the measurement."""
    box = _box([{"category": "rushing", "athlete_id": 7, "rushingAttempts": "1", "rushingYards": "12"}])
    wired(box.with_columns(season=pl.lit(2027)))
    frame = _plays([{"season": 2027, "rush": True, "rusher_player_id": 7, "yds_rushed": 12}])
    m = bpp.measure(frame, bpp.espn_player_lines(bpp.espn_box_glob()))
    assert m.filter(pl.col("stat") == "rushingYards")["era"].to_list() == ["2020+"]
