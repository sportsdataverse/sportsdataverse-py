"""Why the NBA's 2-for-1 rule does not transfer to college: the calibration's possessions on a real game, and its committed curves.

``tools/models/ncaa_two_for_one_window.py`` builds possessions from the play-by-play release and runs the NBA
floor and window rules on them. The real rows are ``tests/fixtures/bb_ncaa_pbp_canonical`` (stats.ncaa.org).
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from types import ModuleType

import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[2]
MODELS = ROOT / "tools" / "models"

#: Observed 2026-12-15 on the releases: seconds left at the first shot where the extra possession steps up.
FLOORS = {
    ("mens", "35s"): 41.0,
    ("mens", "30s"): 36.0,
    ("mens", "30s_reset20"): 36.0,
    ("womens", "30s_halves"): 34.0,
    ("womens", "30s_quarters"): 34.0,
    ("womens", "30s_quarters_reset20"): 35.0,
}


@pytest.fixture(scope="module")
def calib() -> ModuleType:
    sys.path.insert(0, str(MODELS))
    try:
        import ncaa_two_for_one_window as module
    finally:
        sys.path.remove(str(MODELS))
    return module


@pytest.fixture(scope="module")
def curves() -> pl.DataFrame:
    return pl.read_csv(MODELS / "ncaa_two_for_one_window.csv", infer_schema_length=None)


@pytest.mark.parametrize("name", ["ncaa_mbb_pbp_2026", "ncaa_wbb_pbp_2027"])
def test_possessions_match_a_walk(calib: ModuleType, name: str) -> None:
    """Change clock, first shot and the ball coming back, walked row by row over real games."""
    pbp = pl.read_parquet(ROOT / "tests" / "fixtures" / "bb_ncaa_pbp_canonical" / f"{name}.parquet")
    got = calib.possessions(pbp).sort("game_id", "possession_number").to_dicts()
    rows: dict[tuple[str, int], list[dict]] = {}
    for r in pbp.filter(pl.col("poss_num").is_not_null() & pl.col("poss_team").is_not_null()).to_dicts():
        r["sec"] = int(r["clock"].split(":")[0]) * 60 + int(r["clock"].split(":")[1])
        rows.setdefault((r["contest_id"], r["poss_num"]), []).append(r)
    walk = []
    for key in sorted(rows):
        ev = rows[key]
        shots = [
            e["sec"]
            for e in ev
            if e["event_result"] in ("made", "missed")
            and e["event_type"] != "Free Throw"
            and e["event_team"] == e["poss_team"]
        ]
        prev = walk[-1] if walk and (walk[-1]["game"], walk[-1]["period"]) == (key[0], ev[0]["period"]) else None
        walk.append(
            {
                "game": key[0],
                "period": ev[0]["period"],
                "team": ev[0]["poss_team"],
                "change": prev["end"] if prev else ev[0]["sec"],
                "shot": shots[0] if shots else None,
                "end": ev[-1]["sec"],
            }
        )
    assert len(got) == len(walk) > 100
    for i, (g, w) in enumerate(zip(got, walk, strict=True)):
        rest = [x for x in walk[i + 1 :] if (x["game"], x["period"]) == (w["game"], w["period"])]
        opp = next((k for k, x in enumerate(rest) if x["team"] != w["team"]), None)
        back = opp is not None and any(x["team"] == w["team"] and x["change"] > 0 for x in rest[opp:])
        assert (g["change_clock"], g["first_shot_clock"], g["extra_possession"]) == (w["change"], w["shot"], back)


def test_only_division_one_games_before_the_last_period_count(calib: ModuleType) -> None:
    """Real games, one against a non-Division I team: a game without two ESPN ids, or a late period, is out."""
    pbp = pl.read_parquet(ROOT / "tests" / "fixtures" / "bb_ncaa_pbp_canonical" / "ncaa_mbb_pbp_2027.parquet")
    ids = {r["contest_id"]: (r["home_espn_team_id"], r["away_espn_team_id"]) for r in pbp.to_dicts()}
    d1 = {g for g, pair in ids.items() if all(x not in (None, "") for x in pair)}
    assert 0 < len(d1) < len(ids)
    poss = calib.possessions(pbp)
    for last in (2, 4):
        got = {(r["game_id"], r["possession_number"]) for r in calib.early(poss, last).to_dicts()}
        want = {
            (r["game_id"], r["possession_number"])
            for r in poss.to_dicts()
            if r["game_id"] in d1 and r["period"] < last and not r["is_garbage_time"]
        }
        assert got == want and 0 < len(got) < poss.height


def test_a_shot_by_the_team_without_the_ball_raises(calib: ModuleType) -> None:
    """The release files every shot under the shooter's possession; a feed that did not would misdate the first shot."""
    pbp = pl.read_parquet(ROOT / "tests" / "fixtures" / "bb_ncaa_pbp_canonical" / "ncaa_mbb_pbp_2026.parquet")
    row = pl.int_range(pl.len())
    made = (pl.col("event_result") == "made") & (pl.col("event_type") != "Free Throw")
    first = pbp.select(row.filter(made).first()).item()
    other = pl.when(pl.col("event_team") == pl.col("home")).then(pl.col("away")).otherwise(pl.col("home"))
    swapped = pbp.with_columns(pl.when(row == first).then(other).otherwise(pl.col("event_team")).alias("event_team"))
    with pytest.raises(ValueError, match="1 shots are by a team"):
        calib.possessions(swapped)


def test_college_floor_is_there_but_the_rule_gives_no_window(calib: ModuleType, curves: pl.DataFrame) -> None:
    """The committed curves restate the result: a floor in every regime, and no bin with the NBA's 5-point hurry."""
    assert set(calib.REGIMES) == set(FLOORS)
    for (league, regime), (_, shot_clock, _) in calib.REGIMES.items():
        c = curves.filter((pl.col("league") == league) & (pl.col("regime") == regime))
        extra = c.filter(pl.col("curve") == "extra_by_first_shot").with_columns(pl.lit(None).alias("season"))
        cands = tuple(float(f) for f in range(shot_clock - 2, shot_clock + 12))
        floor = calib.pick_floor(extra, floors=cands, step_range=(shot_clock - 8.0, shot_clock + 16.0))
        assert floor == FLOORS[league, regime]
        go = c.filter(pl.col("curve") == "go_by_change")
        assert calib.window_of(go, floor) is None


def test_the_rule_is_uneven_across_leagues(curves: pl.DataFrame, calib: ModuleType) -> None:
    """Limits of the result: the WNBA's own data gives one second, and recent men's seconds pass the near baseline."""
    go = curves.filter(pl.col("curve") == "go_by_change")
    by = {lg: go.filter((pl.col("league") == lg) & (pl.col("regime") == "24s")) for lg in ("nba", "wnba")}
    assert calib.window_of(by["nba"], 27.0) == (34.0, 47.0)
    assert calib.window_of(by["wnba"], 27.0) == (41.0, 42.0)
    men = go.filter(
        (pl.col("league") == "mens") & (pl.col("regime") == "30s_reset20") & pl.col("bin").is_between(37, 66)
    )
    assert men.filter(pl.col("excess_near") >= calib.EXCESS_MIN)["bin"].to_list() == [47.0, 49.0, 51.0]


def test_the_window_rule_finds_the_nba_window(calib: ModuleType) -> None:
    """The positive control: the same rule on the NBA's committed curve gives the library's window."""
    from sportsdataverse.nba.nba_possession_flags import TWO_FOR_ONE_GO_FLOOR, TWO_FOR_ONE_WINDOW

    go = pl.read_csv(MODELS / "nba_two_for_one_window.csv", infer_schema_length=None).filter(
        pl.col("season").is_null() & (pl.col("curve") == "go_by_change")
    )
    assert calib.window_of(go, TWO_FOR_ONE_GO_FLOOR) == TWO_FOR_ONE_WINDOW


def test_the_retired_second_folder_is_refused(tmp_path: Path) -> None:
    """It used to name the pro releases' folder; ignoring it would rewrite the tables without the NBA and WNBA rows."""
    script = str(MODELS / "ncaa_two_for_one_window.py")
    run = subprocess.run([sys.executable, script, str(tmp_path), str(tmp_path)], capture_output=True, text=True)
    assert run.returncode == 2
    assert "unrecognized arguments" in run.stderr
