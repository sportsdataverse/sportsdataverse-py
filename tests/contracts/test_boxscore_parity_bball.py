"""Basketball box parity: Game on Paper's splits graded against ESPN's team and player box.

Real fixtures: a few games per league cut from the published releases (see
``fixtures/bball_box_parity/README.md``), installed under a tmp data root.
"""

from __future__ import annotations

import json
import os
import re
import shutil
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.nba.nba_game_page import game_page_tables
from sportsdataverse.validation.findings import CheckContext, Severity
from tools.validation.checks import boxscore_parity_bball as bb
from tools.validation.checks._parity_floors import METRICS, band, grade, refresh, widest_band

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
    gated = re.search(r"GATED_WARN = new Set\(\[([^\]]*)\]\)", cron)
    assert gated and "'boxscore_parity_bball'" in gated.group(1) and "'run_skipped'" in gated.group(1)
    for dataset, league in bb.LEAGUES.items():
        assert f"'{dataset}'" in cron  # the drift issue reads its findings
        assert f'"{dataset} {league} ${{{league.upper()}_AVAILABLE}}"' in cron  # the platform ingest
    assert '"nfl_espn_adv_team nfl ${NFL_BOX_AVAILABLE}"' in cron
    assert "-f tools/validation/platform_run.jq" in cron


def _floors_at(league: str, ref: str, stat: str, rate: float, n: int) -> dict:
    """One exact floor for the fixture's season, measured on ``n`` rows."""
    return {
        "sample_every": bb.SAMPLE_EVERY[league],
        "exact": {ref: {stat: {"2026": rate}}},
        "n": {"exact": {ref: {stat: {"2026": n}}}},
    }


def test_the_same_rows_keep_the_plain_tolerance(wired):
    """A season graded on its floor's own rows (a completed season) gets exactly 2pp, never a wider band.

    MBB assisted_fgm on the fixture: 4 team rows at 25%. A floor 2.5 points above it on the same
    4 rows fires; measured on other rows (a season that grew), 3 standard errors cover it.
    """
    frame = wired("mbb")
    (exact, _) = _rates("mbb")[("espn_team", "assisted_fgm")]
    path = bb.floor_path("mbb_espn_pbp")
    path.write_text(
        json.dumps(_floors_at("mbb", "espn_team", "assisted_fgm", exact + 2.5, 4)),
        encoding="utf-8",
    )
    findings = bb.run("mbb_espn_pbp", frame, _ctx("mbb"))
    assert [(f.locator["stat"], "regressed" in f.message) for f in _warns(findings)] == [("assisted_fgm", True)]
    assert [f.locator["tolerance_pp"] for f in findings if f.severity == Severity.INFO] == [bb.DEFAULT_TOLERANCE_PP]
    path.write_text(
        json.dumps(_floors_at("mbb", "espn_team", "assisted_fgm", exact + 2.5, 2)),
        encoding="utf-8",
    )
    assert _warns(bb.run("mbb_espn_pbp", frame, _ctx("mbb"))) == []


def _graded(rate: float, n: int, *, floor: float, n_floor: int, metric: str = "exact"):
    """``grade`` of one rate against one floor, as ``boxscore_parity_bball`` grades (z = SAMPLING_Z)."""
    col, rows = METRICS[metric]
    other = "joined" if metric == "exact" else "exact"
    measured = pl.DataFrame(
        {
            "reference": ["espn_team"],
            "stat": ["assisted_fgm"],
            "season": [2027],
            col: [rate],
            rows: [n],
            METRICS[other][0]: [100.0],
            METRICS[other][1]: [10_000],
        }
    )
    floors = {metric: {"espn_team": {"assisted_fgm": {"2027": floor}}}}
    floors["n"] = {metric: {"espn_team": {"assisted_fgm": {"2027": n_floor}}}}
    return grade("t", "d", "mbb", {"2027"}, floors, measured, 2.0, z=bb.SAMPLING_Z)


def test_a_floor_from_a_partial_season_is_graded_on_the_move_between_samples():
    """Floor at 240 rows, graded at 600: noise passes, a real drop fires.

    sd of the move at p = 0.99 is 100 * sqrt(.99 * .01 * (1/240 - 1/600)) = 0.50 points, so the band is
    2 points: a 1-point dip passes, a 5-point drop fires. At p = 0.78 the sd is 2.07 points (band
    6.2): a 3-point dip, inside the noise of 360 new team-games, passes.
    """
    assert _warns(_graded(98.0, 600, floor=99.0, n_floor=240)) == []
    (warn,) = _warns(_graded(94.0, 600, floor=99.0, n_floor=240))
    assert warn.locator["metric"] == "exact" and "tolerance 2.0pp" in warn.message
    assert _warns(_graded(75.0, 600, floor=78.0, n_floor=240)) == []
    assert band(78.0, 240, 600, 2.0, 3.0) == pytest.approx(6.2, abs=0.01)
    assert band(78.0, 600, 600, 2.0, 3.0) == 2.0  # the same rows: exactly the plain tolerance


def test_joined_is_banded_on_its_own_rows():
    """joined reads joined_n (ESPN's rows), not exact's n: here the same rows, so 2pp and a WARN."""
    (warn,) = _warns(_graded(97.0, 600, floor=99.5, n_floor=600, metric="joined"))
    assert warn.locator["metric"] == "joined" and "tolerance 2.0pp" in warn.message


def test_a_sampled_game_missing_from_the_pbp_is_a_join_miss(wired):
    """ESPN's sampled team box drives joined: a game the pbp lacks costs its two team rows."""
    frame = wired("nba")
    data = _fixture("nba")
    gone = int(frame["game_id"].max())
    pbp = frame.filter(pl.col("game_id") != gone)
    team, player = bb.gop_splits(pbp, data["player_box"], "nba")
    m = bb.measure(team, player, data["team_box"], data["player_box"])
    rates = {(r["reference"], r["stat"]): (r["joined_pct"], r["joined_n"]) for r in m.to_dicts()}
    assert rates[("espn_team", "points")] == (50.0, 4)
    assert rates[("espn_player", "points")][0] < 100.0


def test_a_non_integer_box_value_raises():
    data = _fixture("wnba")
    team, player = bb.gop_splits(_projected(data["pbp"], "wnba"), data["player_box"], "wnba")
    # one assists value ESPN wrote as text: the Int64 cast would make it a silent null
    text = pl.when(pl.int_range(pl.len()) == 0).then(pl.lit("n/a")).otherwise(pl.col("assists").cast(pl.String))
    box = data["team_box"].with_columns(text.alias("assists"))
    with pytest.raises(ValueError, match="assists"):
        bb.measure(team, player, box, None)


def test_the_player_box_must_share_the_pbps_game_id_dtype():
    data = _fixture("wbb")
    with pytest.raises(TypeError, match="game_id"):
        bb.gop_splits(
            _projected(data["pbp"], "wbb"),
            data["player_box"].with_columns(pl.col("game_id").cast(pl.Int64)),
            "wbb",
        )


def _one(n: int, rate: float, joined_n: int | None = None) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "reference": ["espn_team"],
            "stat": ["fga"],
            "season": [2027],
            "n": [n],
            "exact_pct": [rate],
            "joined_n": [joined_n or n],
            "joined_pct": [100.0],
        }
    )


def test_refresh_stores_the_rows_and_fewer_rows_are_worse(tmp_path):
    path = tmp_path / "floors.json"
    assert refresh("d", _one(240, 99.0, 242), path, 2.0, z=bb.SAMPLING_Z) == 0
    stored = json.loads(path.read_text(encoding="utf-8"))
    assert stored["n"] == {
        "exact": {"espn_team": {"fga": {"2027": 240}}},
        "joined": {"espn_team": {"fga": {"2027": 242}}},
    }
    assert refresh("d", _one(230, 99.0, 242), path, 2.0, z=bb.SAMPLING_Z) == 3  # rows lost: refused
    assert refresh("d", _one(240, 98.0, 242), path, 2.0, z=bb.SAMPLING_Z) == 3  # a lower floor: refused
    assert refresh("d", _one(600, 99.0, 600), path, 2.0, z=bb.SAMPLING_Z) == 0  # the season grew


def test_refresh_leaves_out_a_floor_that_could_never_fire(tmp_path):
    """At 30% on 50 rows the band tends to 3 * 100 * sqrt(.3 * .7 / 50) = 19.4 points: the threshold
    could fall to 10.6, so it is kept; at 8% on 50 rows it tends to 11.5 > 8: left out.
    """
    path = tmp_path / "floors.json"
    assert widest_band(30.0, 50, 2.0, 3.0) == pytest.approx(19.44, abs=0.01)
    assert widest_band(8.0, 50, 2.0, 3.0) > 8.0
    assert (
        refresh("d", pl.concat([_one(50, 30.0), _one(50, 8.0).with_columns(stat=pl.lit("ast"))]), path, 2.0, z=3.0) == 0
    )
    stored = json.loads(path.read_text(encoding="utf-8"))
    assert stored["exact"] == {"espn_team": {"fga": {"2027": 30.0}}}
    assert set(stored["n"]["exact"]["espn_team"]) == {"fga"}


def test_lost_rows_warn_and_keep_the_plain_tolerance():
    """MBB 2026 assisted_fgm, floor on 592 team-games, graded on 296: a WARN, and no 5-point band."""
    assert band(78.21, 592, 296, 2.0, bb.SAMPLING_Z) == 2.0
    findings = _graded(76.5, 296, floor=78.21, n_floor=592)
    assert [("lost rows" in f.message, f.expected, f.actual) for f in _warns(findings)] == [(True, 592, 296)]
    (regressed,) = _warns(_graded(76.0, 296, floor=78.21, n_floor=592))[1:]
    assert "regressed" in regressed.message and "tolerance 2.0pp" in regressed.message


def test_box_games_after_the_pbps_newest_date_are_lag_not_misses(wired):
    """A box game dated after every play is the box release running ahead: it is not graded."""
    frame = wired("wnba")
    box_dir = Path(os.environ["SDV_VALIDATION_BBALL_DATA_ROOT"]) / "wnba"
    late = int(frame["game_id"].max())
    later = pl.lit(frame["game_date"].max()) + pl.duration(days=1)
    for t in ("team_box", "player_box"):
        (path,) = (box_dir / t).glob("*.parquet")
        box = pl.read_parquet(path)
        box.with_columns(
            pl.when(pl.col("game_id") == late).then(later).otherwise(pl.col("game_date")).alias("game_date")
        ).write_parquet(path)
    m = bb.measure_frame(frame.filter(pl.col("game_id") != late), "wnba")
    rates = {(r["reference"], r["stat"]): (r["joined_pct"], r["joined_n"]) for r in m.to_dicts()}
    assert rates[("espn_team", "points")] == (100.0, 2)


def test_weekly_warns_when_a_sampled_team_box_disappears_without_losing_other_rates(wired):
    frame = wired("wnba", _floors_at("wnba", "espn_team", "points", 100.0, 3))
    folder = Path(os.environ["SDV_VALIDATION_BBALL_DATA_ROOT"]) / "wnba" / "team_box"
    (path,) = folder.glob("*.parquet")
    box = pl.read_parquet(path)
    box.slice(1).write_parquet(path)
    findings = bb.run("wnba_espn_pbp", frame, _ctx("wnba"))
    (warning,) = _warns(findings)
    assert "espn_team: 1 missing" in warning.message and str(box["game_id"][0]) in warning.message
    assert any(f.severity == Severity.INFO and f.actual == 100.0 for f in findings)


def test_dnp_only_side_and_conflicting_keys_survive_coverage_review():
    data = _fixture("mbb")
    team, player = data["team_box"], data["player_box"]
    plays = data["pbp"]
    assert not bb._coverage(plays, pl.concat([team, team.head(1)]), player)
    side = (pl.col("game_id") == 401823340) & (pl.col("team_id") == 3155)
    dnp = player.with_columns(did_not_play=side | pl.col("did_not_play"))
    (missing,) = bb._coverage(plays, team, dnp)
    assert "espn_player: 1 missing" in missing and "401823340" in missing and "3155" in missing
    both = pl.concat([player, dnp.filter(side)])
    (conflict,) = bb._coverage(plays, team, both)
    assert "conflicting box keys" in conflict and "401823340" in conflict


@pytest.mark.parametrize("value", [0.5, -1, True, float("nan"), [1]])
def test_invalid_counts_cannot_cast_to_valid_box_numbers(value):
    box = _fixture("nba")["team_box"].with_columns(assists=pl.lit(value))
    with pytest.raises(ValueError, match="assists"):
        bb.measure(pl.DataFrame(), pl.DataFrame(), box, None)
    issues = []
    rates = bb.measure(pl.DataFrame(), pl.DataFrame(), box, None, issues=issues)
    assert "assists" in issues[0]
    assert rates.filter(pl.col("stat") == "assisted_fgm")["n"].item() == 0
    assert rates.filter(pl.col("stat") == "points")["n"].item() == 4


def test_invalid_count_does_not_suppress_the_other_season():
    box = _fixture("nba")["team_box"]
    first = pl.col("game_id") == 401810985
    box = box.with_columns(
        season=pl.when(first).then(2025).otherwise(2026),
        assists=pl.when(pl.int_range(pl.len()) == 0).then(-1).otherwise("assists"),
    )
    invalid = box["season"][0]
    issues = []
    rates = bb.measure(pl.DataFrame(), pl.DataFrame(), box, None, issues=issues)
    assert str(invalid) in issues[0]
    assists = rates.filter(pl.col("stat") == "assisted_fgm")
    assert assists.filter(pl.col("season") == invalid)["n"].item() == 0
    assert assists.filter(pl.col("season") != invalid)["n"].item() == 2


def test_entirely_missing_splits_still_cost_every_official_row():
    data = _fixture("wbb")
    rates = bb.measure(pl.DataFrame(), pl.DataFrame(), data["team_box"], data["player_box"])
    assert rates.height == sum(len(stats) for stats in bb.STATS.values())
    assert rates["joined_n"].min() > 0
    assert rates["joined_pct"].max() == 0
    assert rates.filter(pl.col("n") > 0)["exact_pct"].max() == 0


def test_mixed_season_read_preserves_invalid_boolean_counts(wired):
    frame = wired("nba")
    season = int(frame["season"][0])
    folder = Path(os.environ["SDV_VALIDATION_BBALL_DATA_ROOT"]) / "nba" / "team_box"
    old = _fixture("nba")["team_box"].with_columns(
        season=pl.lit(season - 1),
        game_id=pl.col("game_id").cast(pl.Int64) - 100,
        assists=pl.lit(True),
    )
    old.write_parquet(folder / f"team_box_{season - 1}.parquet")
    combined = bb.read_box("nba", "team_box", [season - 1, season])
    issues = []
    rates = bb.measure(pl.DataFrame(), pl.DataFrame(), combined, None, issues=issues)
    assert "assists" in issues[0] and str(season - 1) in issues[0]
    counts = rates.filter(pl.col("stat") == "assisted_fgm").sort("season")
    assert counts["n"].to_list() == [0, 4]
