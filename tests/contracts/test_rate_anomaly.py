from pathlib import Path

import polars as pl
import pytest

from tools.validation.checks import rate_anomaly
from sportsdataverse.validation.findings import CheckContext, Severity


def _ctx(**kw):
    base = dict(domain="cfb", dataset="cfb_pbp", schema={})
    base.update(kw)
    return CheckContext(**base)


def _season(season: int, games: int, sacks_per_game: int) -> list[dict]:
    """One synthetic season: `games` games each carrying `sacks_per_game` sacks."""
    rows = []
    for g in range(games):
        for s in range(max(sacks_per_game, 1)):
            rows.append({"season": season, "game_id": season * 1000 + g, "sack": s < sacks_per_game})
    return rows


def test_collapsed_season_is_flagged_with_ratio():
    # four healthy seasons at 4 sacks/game, one collapsed season at 0
    rows = []
    for yr in (2010, 2011, 2012, 2014):
        rows += _season(yr, 10, 4)
    rows += _season(2013, 10, 0)
    findings = rate_anomaly.run("cfb_pbp", pl.DataFrame(rows), _ctx())
    assert len(findings) == 1
    f = findings[0]
    assert f.severity is Severity.WARN and f.needs_judgment
    assert f.locator == {"column": "sack", "season": 2013}
    assert f.metric == 0.0
    assert "collapsed in 2013" in f.message


def test_healthy_variation_is_not_flagged():
    """Normal era swing (measured worst non-outage cell was 0.56x) must stay silent."""
    rows = []
    for yr, spg in ((2010, 4), (2011, 4), (2012, 3), (2013, 5), (2014, 4)):
        rows += _season(yr, 10, spg)
    assert rate_anomaly.run("cfb_pbp", pl.DataFrame(rows), _ctx()) == []


def test_too_few_seasons_skips():
    """A median over one or two seasons is not a baseline."""
    rows = _season(2013, 10, 0) + _season(2014, 10, 4)
    assert rate_anomaly.run("cfb_pbp", pl.DataFrame(rows), _ctx()) == []


def test_zero_median_flag_is_skipped_not_divided_by_zero():
    rows = []
    for yr in (2011, 2012, 2013):
        rows += [{"season": yr, "game_id": yr * 100 + g, "sack": False} for g in range(5)]
    assert rate_anomaly.run("cfb_pbp", pl.DataFrame(rows), _ctx()) == []


def test_unregistered_dataset_and_missing_columns_skip():
    frame = pl.DataFrame([{"season": 2013, "game_id": 1, "sack": True}])
    assert rate_anomaly.run("not_registered", frame, _ctx(dataset="not_registered")) == []
    assert rate_anomaly.run("cfb_pbp", pl.DataFrame([{"sack": True}]), _ctx()) == []


@pytest.mark.parametrize("floor,expected", [(0.5, 1), (0.1, 0)])
def test_floor_is_threshold_driven(floor, expected):
    """A partial collapse (0.25x median) fires at the shipped floor but not at a
    lower one -- proving the floor discriminates rather than always firing. A
    rate of exactly 0 is below every positive floor, so it cannot show this."""
    rows = []
    for yr in (2010, 2011, 2012, 2014):
        rows += _season(yr, 10, 4)
    rows += _season(2013, 10, 1)  # 1/game vs median 4/game -> 0.25x
    ctx = _ctx(thresholds={"season_rate_floor": floor})
    assert len(rate_anomaly.run("cfb_pbp", pl.DataFrame(rows), ctx)) == expected


@pytest.fixture(scope="module")
def released_plays():
    root = Path(__file__).parents[1] / "cfb/fixtures/cfb_player_war"
    years = ("2004_w01_02", "2008_w01_04", "2024_w01_04", "2026_w01_04")
    cols = ["season", "game_id", "rush", "sack"]
    clips = [pl.read_parquet(root / f"pbp_{year}.parquet", columns=cols) for year in years]
    # Isolate fully observed rows before damaging one field at a time.
    return pl.concat(clips, how="vertical_relaxed").drop_nulls()


@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("season", None),
        ("season", "2026 "),
        ("season", 2026.5),
        ("game_id", None),
        ("game_id", ""),
        ("game_id", -1),
        ("game_id", float("nan")),
    ],
)
def test_unkeyed_plays_cannot_change_the_observed_rate(released_plays, field, bad):
    sample = released_plays.head(1).with_columns(pl.lit(bad).alias(field))
    damaged = pl.concat([released_plays, sample], how="vertical_relaxed")
    findings = rate_anomaly.run("cfb_pbp", damaged, _ctx())
    issue = next(f for f in findings if f.locator.get("reason") == "invalid_identity")
    assert issue.locator["column"] == field and issue.actual == 1
    assert issue.needs_judgment


def test_reused_game_id_is_quarantined_in_both_seasons(released_plays):
    original = released_plays.filter(season=2026).head(1)
    reused = original.with_columns(season=pl.lit(2024, dtype=original.schema["season"]))
    findings = rate_anomaly.run("cfb_pbp", released_plays.vstack(reused), _ctx())
    issue = next(f for f in findings if f.locator.get("reason") == "multiple_seasons")
    assert issue.locator["column"] == "game_id" and issue.actual == 1
    clean = released_plays.filter(pl.col("game_id") != original["game_id"][0])
    assert [f for f in findings if f != issue] == rate_anomaly.run("cfb_pbp", clean, _ctx())


def test_malformed_flags_do_not_hide_an_independent_outage(released_plays):
    recent = pl.col("season") == 2026
    damaged = released_plays.with_columns(
        sack=pl.when(recent).then(2).otherwise(pl.col("sack").cast(pl.Int64)),
        rush=pl.when(recent).then(False).otherwise("rush"),
    )
    issues = rate_anomaly.run("cfb_pbp", damaged, _ctx())
    bad = next(f for f in issues if f.locator.get("reason") == "invalid_flag")
    assert bad.locator == {"column": "sack", "reason": "invalid_flag", "season": 2026}
    assert bad.actual == released_plays.filter(season=2026).height
    assert any(f.locator == {"column": "rush", "season": 2026} and f.metric == 0 for f in issues)
    text = released_plays.with_columns(pl.col("sack").cast(pl.String))
    invalid = [f for f in rate_anomaly.run("cfb_pbp", text, _ctx()) if f.locator.get("reason") == "invalid_flag"]
    assert sum(f.actual for f in invalid) == text.height


def test_missing_release_cells_are_not_measured_zeros(released_plays):
    recent = pl.col("season") == 2026
    for erased in (recent, recent & pl.col("rush")):
        damaged = released_plays.with_columns(rush=pl.when(~erased).then("rush"))
        issues = rate_anomaly.run("cfb_pbp", damaged, _ctx())
        missing = next(f for f in issues if f.locator.get("reason") == "missing_flag")
        assert missing.actual == released_plays.filter(erased).height
        assert missing.sample[0]["min_per_game"] == 0
        assert missing.sample[0]["max_per_game"] == missing.actual / missing.sample[0]["games"]
        assert all(f.locator != {"column": "rush", "season": 2026} for f in issues)
