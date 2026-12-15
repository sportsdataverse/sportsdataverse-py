"""Basketball box parity: Game on Paper's splits graded against ESPN's team and player box.

Real fixtures: a few games per league cut from the published releases (see
``fixtures/bball_box_parity/README.md``), installed under a tmp data root.
"""

from __future__ import annotations

import json
from datetime import timedelta
import shutil
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.nba.nba_game_page import game_page_tables
from sportsdataverse.validation.findings import CheckContext, Severity
from tools.validation.checks import boxscore_parity_bball as bb

FIX = Path(__file__).parent / "fixtures" / "bball_box_parity"
DATASETS = {lg: ds for ds, lg in bb.LEAGUES.items()}


def _fixture(league: str) -> dict[str, pl.DataFrame]:
    return {t: pl.read_parquet(FIX / f"{league}_{t}.parquet") for t in ("pbp", "team_box", "player_box")}


def _projected(pbp: pl.DataFrame, league: str) -> pl.DataFrame:
    """The frame the registry hands the check: the league's projected columns."""
    return pbp.select(bb.pbp_columns(league))


def _ctx(league: str) -> CheckContext:
    return CheckContext(domain=league, dataset=DATASETS[league], schema={})


def _warns(findings):
    return [f for f in findings if f.severity != Severity.INFO]


@pytest.fixture
def wired(tmp_path, monkeypatch):
    """Install one league's fixture boxes under a tmp data root and floors under a tmp floor dir."""
    monkeypatch.setenv("SDV_VALIDATION_BBALL_DATA_ROOT", str(tmp_path / "data"))
    monkeypatch.setattr(bb, "_FLOOR_DIR", tmp_path / "floors")

    def _install(league: str, floors: dict | None = None) -> pl.DataFrame:
        data = _fixture(league)
        season = int(data["pbp"]["season"][0])
        for t in ("team_box", "player_box"):
            (tmp_path / "data" / league / t).mkdir(parents=True)
            shutil.copy(FIX / f"{league}_{t}.parquet", tmp_path / "data" / league / t / f"{t}_{season}.parquet")
        bb._FLOOR_DIR.mkdir(exist_ok=True)
        if floors is not None:
            bb.floor_path(DATASETS[league]).write_text(json.dumps(floors), encoding="utf-8")
        return _projected(data["pbp"], league)

    return _install


@pytest.mark.parametrize("league", sorted(DATASETS))
def test_the_splits_are_the_game_pages_own(league):
    """From the projected columns, the check builds the frames game_page_tables builds from the full rows."""
    data = _fixture(league)
    team, player = bb.gop_splits(_projected(data["pbp"], league), data["player_box"], league)
    assert team.height
    for (gid,), plays in data["pbp"].partition_by("game_id", as_dict=True).items():
        one = pl.col("game_id") == gid
        page = game_page_tables(plays, data["team_box"].filter(one), data["player_box"].filter(one), league=league)
        assert_frame_equal(team.filter(one).drop("season"), page["team_game_splits"])
        assert_frame_equal(player.filter(one).drop("season"), page["player_game_splits"])


@pytest.mark.parametrize("league", sorted(DATASETS))
def test_fixture_games_are_in_the_graded_sample(league):
    pbp = _fixture(league)["pbp"]
    assert bb.sample(pbp, league).height == pbp.height


def _rates(league: str) -> dict[tuple[str, str], tuple[float, float]]:
    data = _fixture(league)
    team, player = bb.gop_splits(_projected(data["pbp"], league), data["player_box"], league)
    m = bb.measure(team, player, data["team_box"], data["player_box"])
    return {(r["reference"], r["stat"]): (r["exact_pct"], r["joined_pct"]) for r in m.to_dicts()}


def test_rates_on_the_real_fixture_games():
    """The known mismatches, as measured (the README names each game)."""
    rates = {lg: _rates(lg) for lg in DATASETS}
    assert all(rates[lg][("espn_team", "points")] == (100.0, 100.0) for lg in DATASETS)
    # NBA 401810985 has two missed heaves: DEN's FGA matches only because the splits drop
    # them (25.0 if they counted); SAS there and team 1 in 401810649 are ESPN's +/-1 residuals.
    assert rates["nba"][("espn_team", "fga")] == (50.0, 100.0)
    # college made baskets with no assist in the play text (MBB 401823340, 401804860)
    assert rates["mbb"][("espn_team", "assisted_fgm")] == (25.0, 100.0)
    # WBB 401806600: the published pbp repeats plays (22 duplicated rows), so FGM 33 / 25 vs 25 / 20
    assert rates["wbb"][("espn_team", "fgm")] == (50.0, 100.0)


def test_holding_floors_produce_only_gates(wired):
    frame = wired("wnba")
    floors = {"sample_every": bb.SAMPLE_EVERY["wnba"], "exact": {}, "joined": {}}
    season = str(frame["season"][0])
    for (ref, stat), (exact, joined) in _rates("wnba").items():
        floors["exact"].setdefault(ref, {})[stat] = {season: exact}
        floors["joined"].setdefault(ref, {})[stat] = {season: joined}
    bb.floor_path("wnba_espn_pbp").write_text(json.dumps(floors), encoding="utf-8")
    findings = bb.run("wnba_espn_pbp", frame, _ctx("wnba"))
    assert _warns(findings) == []
    gates = {f.locator["gate"] for f in findings}
    assert {"espn_team:fga", "espn_team:fga:joined", "espn_player:points"} <= gates
    assert len(gates) == 2 * sum(len(s) for s in bb.STATS.values())


def test_a_regression_warns_and_its_gate_fails(wired):
    frame = wired("nba")
    season = str(frame["season"][0])
    floors = {"sample_every": bb.SAMPLE_EVERY["nba"], "exact": {"espn_team": {"fga": {season: 100.0}}}, "joined": {}}
    bb.floor_path("nba_espn_pbp").write_text(json.dumps(floors), encoding="utf-8")
    # one extra (heave-like) missed attempt the official box does not charge
    extra = frame.filter(pl.col("shooting_play") & ~pl.col("scoring_play")).head(1)
    findings = bb.run("nba_espn_pbp", pl.concat([frame, extra]), _ctx("nba"))
    (warn,) = _warns(findings)
    assert (warn.locator["stat"], warn.locator["metric"], warn.actual < 100.0) == ("fga", "exact", True)
    (gate,) = [f for f in findings if f.severity == Severity.INFO]
    assert (gate.locator["gate"], gate.expected, gate.actual) == ("espn_team:fga", 100.0, warn.actual)


def test_skips_say_so(wired):
    frame = wired("mbb")
    (no_floors,) = bb.run("mbb_espn_pbp", frame, _ctx("mbb"))
    assert no_floors.severity == Severity.WARN and "no floors" in no_floors.message
    bb.floor_path("mbb_espn_pbp").write_text(json.dumps({"sample_every": 7, "exact": {}}), encoding="utf-8")
    (other_rule,) = bb.run("mbb_espn_pbp", frame, _ctx("mbb"))
    assert "every 7th" in other_rule.message
    (cols,) = bb.run("mbb_espn_pbp", frame.drop("points_attempted"), _ctx("mbb"))
    assert "points_attempted" in cols.message


def test_other_datasets_produce_nothing():
    assert bb.run("nfl_espn_adv_team", pl.DataFrame({"season": [2024]}), _ctx("nba")) == []


def test_join_key_dtype_mismatch_raises():
    data = _fixture("wbb")
    team, player = bb.gop_splits(_projected(data["pbp"], "wbb"), data["player_box"], "wbb")
    with pytest.raises(TypeError, match="team_id"):
        bb.measure(team.with_columns(pl.col("team_id").cast(pl.Int64)), player, data["team_box"], None)


def test_committed_floors_cover_every_league_under_the_current_sample():
    for dataset, league in bb.LEAGUES.items():
        floors = json.loads(bb.floor_path(dataset).read_text(encoding="utf-8"))
        assert floors["sample_every"] == bb.SAMPLE_EVERY[league], dataset
        assert set(floors["exact"]) == {"espn_team", "espn_player"}, dataset
        assert floors["exact"]["espn_team"]["points"], dataset


def test_registered_with_the_projected_columns():
    from tools.validation.registry import DATASETS as REGISTERED

    for dataset in bb.LEAGUES:
        spec = REGISTERED[dataset]
        assert spec.read_columns == bb.pbp_columns(bb.LEAGUES[dataset])
        assert set(spec.schema) == set(spec.read_columns)


def test_the_cron_runs_gates_and_ingests_these_datasets():
    cron = Path(".github/workflows/validation-cron.yml").read_text(encoding="utf-8")
    assert "GATED_WARN = new Set(['boxscore_parity_nfl', 'boxscore_parity_bball', 'run_skipped'])" in cron
    for dataset, league in bb.LEAGUES.items():
        assert f"'{dataset}'" in cron  # the drift issue reads its findings
        assert f'"{dataset} {league} ${{{league.upper()}_AVAILABLE}}"' in cron  # the platform ingest
    assert '"nfl_espn_adv_team nfl ${NFL_BOX_AVAILABLE}"' in cron
    assert "name: .locator.gate" in cron


def test_a_completed_season_keeps_the_plain_tolerance(wired, monkeypatch):
    """A completed season grades the same sampled games every run: no standard-error widening there.

    MBB 2026 is over (its newest box is 2026-04), so a rate 2.5 points under its floor fires even at
    n = 4, where 3 standard errors would be a 67-point band; the same season in progress does not.
    """
    frame = wired("mbb")
    (exact, _) = _rates("mbb")[("espn_team", "assisted_fgm")]
    floors = {"sample_every": bb.SAMPLE_EVERY["mbb"], "exact": {"espn_team": {"assisted_fgm": {"2026": exact + 2.5}}}}
    bb.floor_path("mbb_espn_pbp").write_text(json.dumps(floors), encoding="utf-8")
    findings = bb.run("mbb_espn_pbp", frame, _ctx("mbb"))
    assert [(f.locator["stat"], "regressed" in f.message) for f in _warns(findings)] == [("assisted_fgm", True)]
    assert [f.locator["tolerance_pp"] for f in findings if f.severity == Severity.INFO] == [bb.DEFAULT_TOLERANCE_PP]
    monkeypatch.setattr(bb, "in_progress", lambda team_box, today=None: frozenset({"2026"}))
    assert _warns(bb.run("mbb_espn_pbp", frame, _ctx("mbb"))) == []


def test_in_progress_reads_the_newest_game_date():
    team_box = _fixture("wbb")["team_box"]
    newest = team_box["game_date"].max()
    assert bb.in_progress(team_box, today=newest + timedelta(days=bb.IN_PROGRESS_DAYS)) == {"2026"}
    assert bb.in_progress(team_box, today=newest + timedelta(days=bb.IN_PROGRESS_DAYS + 1)) == frozenset()
