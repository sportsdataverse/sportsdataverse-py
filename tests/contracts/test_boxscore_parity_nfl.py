"""NFL team box parity graded on Game on Paper's displayed definitions.

Exercise small isolated inputs and stamped NFL releases under a temporary data root.
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.validation.findings import CheckContext, Severity
from tools.validation.checks import boxscore_parity_nfl as bpn

GAME = {"season": 2024, "game_id": 1}


def _ctx(**kw):
    return CheckContext(domain="nfl", dataset=bpn.DATASET, schema={}, **kw)


def _adv(**kw):
    row = {
        **GAME,
        "season_type": 2,
        "pos_team_id": 10,
        "first_downs": 18,
        "off_yards": 270,
        "pass_yards": 162.0,
        "rushes": 25,
        "rush_yards": 124.0,
        "penalties": 5,
        "penalty_yards": 31,
    }
    return pl.DataFrame([row | kw])


def _team_box(**kw):
    row = {
        **GAME,
        "team_id": 10,
        "team_abbreviation": "WSH",
        "nflverse_game_id": "2024_01_WAS_BUF",
        "firstDowns": "18",
        "totalYards": "270",
        "completionAttempts": "21/31",
        "netPassingYards": "146",
        "rushingAttempts": "25",
        "rushingYards": "124",
        "totalPenaltiesYards": "5-31",
        "thirdDownEff": "7-13",
    }
    return pl.DataFrame([row | kw])


@pytest.fixture
def wired(tmp_path, monkeypatch):
    """Point the check at adv tables and a team box under a tmp data root."""
    espn = tmp_path / "nfl" / "espn"
    monkeypatch.setenv("SDV_VALIDATION_NFL_DATA_ROOT", str(tmp_path))
    monkeypatch.setattr(bpn, "_FLOOR_DIR", tmp_path / "floors")
    monkeypatch.setattr(bpn, "_ORACLE_DIR", tmp_path / "oracles")

    def _install(
        team_box: pl.DataFrame, floors: dict | None = None, nflverse: pl.DataFrame | None = None, skip: tuple = ()
    ):
        tables = {
            "team_box": team_box,
            "adv_passing": pl.DataFrame(
                [{**GAME, "pos_team_id": 10, "Comp": c, "Att": a} for c, a in ((20, 30), (1, 1))]
            ),
            "adv_team_usage": pl.DataFrame(
                [{**GAME, "pos_team_id": 10, "third_down_conversions": 7, "third_down_opportunities": 13}]
            ),
        }
        for name, frame in tables.items():
            if name in skip:
                continue
            (espn / name).mkdir(parents=True)
            frame.write_parquet(espn / name / f"{name}_2024.parquet")
        if floors is not None:
            bpn._FLOOR_DIR.mkdir()
            bpn.floor_path().write_text(json.dumps(floors), encoding="utf-8")
        if nflverse is not None:
            bpn._ORACLE_DIR.mkdir()
            nflverse.write_parquet(bpn.oracle_path())

    return _install


def _nflverse(**kw):
    row = {
        "season": 2024,
        "game_id": "2024_01_WAS_BUF",
        "team": "WAS",
        "completions": 21,
        "attempts": 31,
        "passing_yards": 162,
        "sack_yards_lost": -16,
        "carries": 25,
        "rushing_yards": 124,
        "penalties": 5,
        "penalty_yards": 31,
    }
    return pl.DataFrame([row | kw])


def _warns(findings):
    """The WARNs; the INFO findings are the per-(reference, stat) gates the platform ingest reads."""
    return [f for f in findings if f.severity != Severity.INFO]


def _rates(adv, nflverse=None):
    m = bpn.measure(bpn.gop_box(adv), bpn.espn_box([2024]), nflverse)
    return {(r["reference"], r["stat"]): (r["exact_pct"], r["joined_pct"]) for r in m.to_dicts()}


def test_displayed_definitions_against_espn(wired):
    """GoP's gross pass yards miss ESPN's net figure; the rest match, ESPN strings parsed."""
    wired(_team_box())
    rates = _rates(_adv())
    assert rates[("espn", "first_downs")] == (100.0, 100.0)
    assert rates[("espn", "completions")] == (100.0, 100.0)  # passer rows summed
    assert rates[("espn", "pass_attempts")] == (100.0, 100.0)  # 30 + 1 attempts
    assert rates[("espn", "pass_yards")] == (0.0, 100.0)  # gross 162 vs net 146
    assert rates[("espn", "third_down_opportunities")] == (100.0, 100.0)
    assert rates[("espn", "penalty_yards")] == (100.0, 100.0)


def test_nflverse_joins_on_its_own_abbreviation(wired):
    """ESPN's WSH is nflverse's WAS; nflverse total yards are net of sacks."""
    wired(_team_box(), nflverse=_nflverse())
    rates = _rates(_adv(), pl.read_parquet(bpn.oracle_path()))
    assert rates[("nflverse", "pass_yards")] == (100.0, 100.0)  # both gross
    assert rates[("nflverse", "total_yards")] == (100.0, 100.0)  # 162 + 124 - 16
    assert ("nflverse", "first_downs") not in rates


def test_unjoined_team_games_lower_the_joined_rate(wired):
    wired(_team_box(team_id=11))
    rates = _rates(_adv())
    assert rates[("espn", "rushes")][1] == 0.0


def test_regression_below_floor_is_reported(wired):
    floors = {"exact": {"espn": {"rush_yards": {"2024": 100.0}}}, "joined": {}}
    wired(_team_box(rushingYards="130"), floors=floors)
    findings = bpn.run(bpn.DATASET, _adv(), _ctx())
    assert [(f.locator["stat"], f.locator["metric"]) for f in _warns(findings)] == [("rush_yards", "exact")]
    (gate,) = [f for f in findings if f.severity == Severity.INFO]
    assert (gate.locator["gate"], gate.actual, gate.expected, gate.locator["tolerance_pp"]) == (
        "espn:rush_yards",
        0.0,
        100.0,
        bpn.DEFAULT_TOLERANCE_PP,
    )


def test_holding_floors_and_other_datasets_produce_nothing(wired):
    floors = {"exact": {"espn": {"rush_yards": {"2024": 100.0}}}, "joined": {"espn": {"rush_yards": {"2024": 100.0}}}}
    wired(_team_box(), floors=floors)
    findings = bpn.run(bpn.DATASET, _adv(), _ctx())
    assert _warns(findings) == []
    assert sorted(f.locator["gate"] for f in findings) == ["espn:rush_yards", "espn:rush_yards:joined"]
    assert bpn.run("nfl_model_pbp", _adv(rush_yards=0.0), _ctx()) == []


def test_committed_floors_cover_espn_and_nflverse():
    floors = json.loads(bpn.floor_path().read_text(encoding="utf-8"))
    assert set(floors["exact"]) == {"espn", "nflverse"}
    assert floors["exact"]["espn"]["rush_yards"]["2025"] > 0


def test_a_floor_that_was_not_measured_warns(wired):
    """adv_passing missing: the completions floor must not pass silently."""
    floors = {"exact": {"espn": {"completions": {"2024": 90.0}, "rushes": {"2023": 90.0}}}, "joined": {}}
    wired(_team_box(), floors=floors, skip=("adv_passing",))
    findings = bpn.run(bpn.DATASET, _adv(), _ctx())
    # 2023 is not in the frame (the cron reads recent seasons only): not graded.
    assert [(f.severity, f.locator["stat"], f.locator["season"]) for f in _warns(findings)] == [
        (Severity.WARN, "completions", 2024)
    ]
    assert "not measured" in _warns(findings)[0].message
    # its gate carries no observed rate, so the ingest marks it failed
    assert [f.actual for f in findings if f.locator.get("gate") == "espn:completions"] == [None]


def test_a_skipped_check_says_so(wired):
    wired(_team_box())  # no floors
    findings = bpn.run(bpn.DATASET, _adv(), _ctx())
    assert [f.severity for f in findings] == [Severity.WARN]
    assert "skipped" in findings[0].message


def test_a_null_gop_value_never_matches(wired):
    """The page shows a null as missing, so it is not a match for ESPN's 0."""
    wired(_team_box(totalPenaltiesYards="0-0"))
    rates = _rates(_adv(penalties=None, penalty_yards=0))
    assert rates[("espn", "penalties")][0] == 0.0
    assert rates[("espn", "penalty_yards")][0] == 100.0


def test_join_key_dtype_mismatch_raises(wired):
    wired(_team_box())
    gop = bpn.gop_box(_adv()).with_columns(pl.col("team_id").cast(pl.String))
    with pytest.raises(TypeError, match="team_id"):
        bpn.measure(gop, bpn.espn_box([2024]), None)


def test_a_floor_season_missing_from_the_frame_warns(wired):
    """2025 has floors but its adv_team file is gone: say so (2023 predates the frame)."""
    floors = {"exact": {"espn": {"rushes": {"2023": 90.0, "2024": 0.0, "2025": 90.0}}}, "joined": {}}
    wired(_team_box(), floors=floors)
    findings = bpn.run(bpn.DATASET, _adv(), _ctx())
    assert [(f.severity, f.locator.get("season")) for f in _warns(findings)] == [(Severity.WARN, 2025)]


def test_a_season_without_floors_warns(wired):
    """A new season in the frame is not graded until --refresh measures it: say so."""
    wired(_team_box(), floors={"exact": {"espn": {"rushes": {"2023": 90.0}}}, "joined": {}})
    findings = bpn.run(bpn.DATASET, _adv(), _ctx())
    assert [(f.locator.get("season"), "no floors" in f.message) for f in _warns(findings)] == [(2024, True)]


def test_the_cron_opens_an_issue_on_this_checks_warns():
    """The drift issue opens on ERRORs; this check only WARNs, so it must be gated by name."""
    import re

    cron = Path(".github/workflows/validation-cron.yml").read_text(encoding="utf-8")
    gated = re.search(r"GATED_WARN = new Set\(\[([^\]]*)\]\)", cron)
    assert gated, "GATED_WARN not found"
    assert "'boxscore_parity_nfl'" in gated.group(1) and "'run_skipped'" in gated.group(1)
    assert "findings.some(gating)" in cron


@pytest.fixture
def captured(tmp_path, monkeypatch):
    """Install the stamped 2026 releases, including Seattle's two passers."""
    monkeypatch.setenv("SDV_VALIDATION_NFL_DATA_ROOT", str(tmp_path))
    root = Path("tests/fixtures/tag_release_loaders")
    for table in ("adv_passing", "adv_team_usage", "team_box"):
        folder = tmp_path / "nfl" / "espn" / table
        folder.mkdir(parents=True)
        filename = f"{table}_2026.parquet"
        (folder / filename).write_bytes((root / f"espn_nfl_{table}" / filename).read_bytes())
    return pl.read_parquet(root / "espn_nfl_adv_team/adv_team_2026.parquet").filter(pl.col("game_id") == 401872656)


@pytest.mark.parametrize("bad", [None, 0, -1, 26.5, True])
def test_invalid_team_does_not_alias_a_valid_one(captured, bad):
    broken = captured.with_columns(pos_team_id=pl.lit(bad))
    (warning,) = _warns(bpn.run(bpn.DATASET, broken, _ctx()))
    assert "pos_team_id" in warning.message


def test_one_unknown_passer_does_not_turn_into_a_zero(captured, tmp_path):
    path = tmp_path / "nfl/espn/adv_passing/adv_passing_2026.parquet"
    lines = pl.read_parquet(path)
    lines.with_columns(Comp=pl.when(pl.col("Comp") != 1).then("Comp")).write_parquet(path)
    team = bpn.gop_box(captured).sort("team_id")
    assert team["completions"].to_list() == [23, None]
    assert team["pass_attempts"].to_list() == [33, 24]
    rates = bpn.measure(team, bpn.espn_box([2026]), None)
    passes = rates.filter(pl.col("stat") == "completions").row(0, named=True)
    assert (passes["n"], passes["exact_pct"]) == (2, 50.0)


@pytest.mark.parametrize("value", ["17/24/3", "17/", "25/24", "-1/24"])
def test_bad_espn_pair_has_no_usable_half(captured, tmp_path, value, monkeypatch):
    from tools.validation import registry

    path = tmp_path / "nfl/espn/team_box/team_box_2026.parquet"
    rows = pl.read_parquet(path)
    rows.with_columns(completionAttempts=pl.col("completionAttempts").replace("17/24", value)).write_parquet(path)
    box = bpn.espn_box([2026]).filter(pl.col("game_id") == 401872656).sort("team_id")
    assert box.select("espn_completions", "espn_pass_attempts").rows() == [(23, 33), (None, None)]
    findings = bpn.run(bpn.DATASET, captured, _ctx())
    assert any("espn_completions: 1 missing or invalid pairs" in f.message for f in _warns(findings))
    monkeypatch.setattr(registry, "resolve", lambda _: (captured, None))
    monkeypatch.setattr(bpn, "refresh", lambda *args, **kwargs: pytest.fail("wrote invalid floors"))
    assert bpn._refresh(accept_worse=True) == 3


def test_conflicting_repeats_cannot_choose_the_passing_grade(captured):
    team, box = bpn.gop_box(captured), bpn.espn_box([2026])
    repeated = pl.concat([box, box])
    baseline = bpn.measure(team, repeated, None)
    assert baseline["joined_n"].unique().to_list() == [2]
    mismatch = box.filter(pl.col("team_id") == 26).with_columns(espn_completions=pl.col("espn_completions") - 1)
    both = pl.concat([mismatch, repeated])
    with pytest.raises(ValueError, match="ESPN.*conflicting"):
        bpn.measure(team, both, None)
    issues = []
    rates = bpn.measure(team, both, None, issues=issues)
    assert "401872656" in issues[0]
    assert rates["joined_pct"].unique().to_list() == [50.0]


def test_nflverse_game_mapping_cannot_borrow_another_season(captured):
    oracle = pl.read_parquet(bpn.oracle_path())
    previous = oracle.filter((pl.col("season") == 2025) & (pl.col("team") == "NE")).head(1)
    # Point New England's ESPN mapping to a real previous-season key. Keep both seasons in scope.
    box = bpn.espn_box([2026]).with_columns(nflverse_game_id=pl.lit(previous["game_id"].item()))
    other = oracle.filter(pl.col("team") == "SEA").head(1).with_columns(season=pl.lit(2026, dtype=pl.Int64))
    rates = bpn.measure(bpn.gop_box(captured), box, pl.concat([previous, other]))
    assert rates.filter(pl.col("reference") == "nflverse")["joined_pct"].unique().to_list() == [0.0]


@pytest.mark.parametrize("bad", [-1, 1.5, 3, True])
def test_bad_passer_cannot_offset_another_passer(captured, tmp_path, bad):
    path = tmp_path / "nfl/espn/adv_passing/adv_passing_2026.parquet"
    rows = pl.read_parquet(path).filter(pl.col("pos_team_id") == 26)
    value = pl.lit(bad) if bad is True else pl.when(pl.col("Att") == 2).then(bad).otherwise("Comp")
    team = bpn._passing_totals(bpn._passing_counts(rows.with_columns(Comp=value)))
    assert team["completions"].item() is None
    if bad == 3:
        assert team["pass_attempts"].item() is None


def test_mixed_season_read_cannot_promote_boolean_ids(captured, tmp_path):
    folder = tmp_path / "nfl/espn/team_box"
    box = pl.read_parquet(folder / "team_box_2026.parquet")
    box.with_columns(team_id=pl.lit(True)).write_parquet(folder / "team_box_2025.parquet")
    with pytest.raises(ValueError, match="team_id"):
        bpn.espn_box([2025, 2026])
