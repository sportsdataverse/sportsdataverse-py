"""Affected provider gates run even when a covered path is removed or renamed."""

from tools.hooks.run_provider_regressions import (
    ARCHIVE,
    CAPTURE_SUITES,
    PWHL,
    BASKETBALL,
    RUNTIME,
    BROADCAST,
    FOOTBALL,
    NCAA,
    NHL_SCORING,
    HOCKEYTECH,
    MAIN_HISTORY,
    FEED_REPLAY,
    SHARED_BODIES,
    WBB_EXPORTS,
    NFL,
    ROOT,
    TOOL_TESTS,
    selected_tests,
)


def test_provider_regressions_follow_inputs_and_callers():
    assert "tests/scrape/test_scrape_ncaa_league.py" in NCAA
    assert selected_tests(["tests/scrape/test_scrape_ncaa_league.py"]) == NCAA
    assert selected_tests(["sportsdataverse/mbb/mbb_ncaa_game_pbp.py"]) == NCAA
    assert selected_tests(["sportsdataverse/scrape/ncaa/storage.py", "tests/scrape/ncaa/test_pages.py"]) == NCAA
    assert selected_tests(["sportsdataverse/scrape/ncaa/games.py"]) == NCAA
    assert selected_tests(["tests/fixtures/ncaa_espn_game_xwalk/mbb_2027_parsed.json"]) == NCAA
    assert selected_tests(["sportsdataverse/nfl/nfl_pbp.py"]) == NFL + FOOTBALL
    assert selected_tests(["sportsdataverse/football/box.py"]) == NFL + FOOTBALL
    assert selected_tests(["sportsdataverse/tennis/tennis_espn_parsers.py"]) == BROADCAST
    assert selected_tests(["sportsdataverse/_common_espn_parsers.py"]) == BROADCAST + BASKETBALL + SHARED_BODIES
    assert selected_tests(["tests/fixtures/espn/tennis/atp/site-v2/scoreboard.json"]) == BROADCAST
    assert selected_tests(["tests/fixtures/bb_coach_seasons/ncaa_tree/mbb/rosters/html/2018/110938.html"]) == NCAA
    assert selected_tests(["tests/football/test_box_column_reads.py"]) == FOOTBALL
    assert selected_tests(["sportsdataverse/scrape/espn/persist.py"]) == NCAA + ARCHIVE
    assert selected_tests(["tests/fixtures/pwhl_player_impact/play_by_play_2025_slice.parquet"]) == PWHL
    assert selected_tests(["sportsdataverse/pwhl/_impact_contract.py"]) == PWHL
    for tool, test in TOOL_TESTS.items():
        assert selected_tests([tool, test]) == (test,)
    assert selected_tests(["docs/index.md"]) == ()


def test_new_shot_games_and_attempts_replay_their_consumers():
    for path in (
        "sportsdataverse/hockeytech/_canon_adapt.py",
        "tests/fixtures/hockeytech/shot_games/2027/december/qmjhl_33082.json.gz",
        "tests/hockeytech/shot_panels.py",
        *HOCKEYTECH,
    ):
        assert selected_tests([path, path]) == HOCKEYTECH
    for path in (
        "tools/main_checks.py",
        "tools/weekly_checks.py",
        "tests/tools/main_attempts.json",
        "tests/fixtures/ci/retry-30357513488.json",
        *MAIN_HISTORY,
    ):
        assert selected_tests([path, path]) == MAIN_HISTORY


def test_hockey_consumers_share_the_model_and_fit_checks():
    assert selected_tests(["tools/fit_nhl_replacement_level.py"]) == PWHL + NHL_SCORING
    assert selected_tests(["tests/fixtures/nhl_player_impact/pre_2070/shot_value.parquet"]) == PWHL + NHL_SCORING
    assert selected_tests(["tools/fit_pwhl_impact_rates.py"]) == PWHL
    assert "tests/test_dl_utils.py" in selected_tests(["sportsdataverse/dl_utils.py"])


def test_provider_regression_suite_is_complete_and_present():
    tests = (
        NCAA
        + NFL
        + FOOTBALL
        + BROADCAST
        + BASKETBALL
        + RUNTIME
        + ARCHIVE
        + PWHL
        + WBB_EXPORTS
        + NHL_SCORING
        + FEED_REPLAY
        + tuple(test for suite in CAPTURE_SUITES.values() for test in suite)
        + SHARED_BODIES
        + HOCKEYTECH
        + MAIN_HISTORY
        + tuple(TOOL_TESTS.values())
    )
    assert selected_tests([".github/workflows/quality.yml"]) == tests
    assert selected_tests(list(reversed(tests))) == tests
    for path in tests:
        assert (ROOT / path).is_file(), path


def test_wpbl_and_mls_sources_fixtures_and_metadata_select_the_replay():
    for path in (
        "sportsdataverse/baseball/wpbl/wpbl_parsers.py",
        "sportsdataverse/soccer/mls/mls_api_parsers.py",
        "tests/fixtures/wpbl/batting.json",
        "tests/fixtures/mls_api/match_events.json",
        "tools/codegen/endpoints/wpbl.yaml",
        "tools/codegen/schemas/native/mls_api/match_events.yaml",
    ):
        assert selected_tests([path, path]).count(FEED_REPLAY[0]) == 1


def test_windows_handoff_is_explicit_even_when_linux_fails(monkeypatch, tmp_path):
    from tools.hooks import run_provider_regressions as hook

    output = tmp_path / "outputs"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setattr(hook.sys, "argv", ["run_provider_regressions", "--base", "HEAD^1"])
    calls = []
    monkeypatch.setattr(hook.subprocess, "call", lambda cmd, **kwargs: calls.append(cmd) or 1)
    for path, result in [(b"docs/index.md", 0), (b"sportsdataverse/scrape/ncaa/pages.py", 1)]:
        monkeypatch.setattr(hook.subprocess, "check_output", lambda *args, data=path, **kwargs: data + b"\0")
        assert hook.main() == result
    assert output.read_text().splitlines() == ["ncaa=false", "ncaa=true"]
    assert len(calls) == 1
    monkeypatch.setattr(hook.sys, "argv", ["run_provider_regressions", "--ncaa"])
    assert hook.main() == 1
    assert calls[0] == calls[1] and calls[0][-len(NCAA) :] == list(NCAA)


def test_basketball_runtime_and_unknown_shared_paths():
    assert selected_tests(["sportsdataverse/nba/nba_rapm.py"]) == BASKETBALL
    assert selected_tests(["sportsdataverse/_codegen_runtime.py"]) == RUNTIME
    assert (
        selected_tests(["tools/codegen/loader_render.py", "tests/test_basketball_season_stats.py"])
        == BASKETBALL + RUNTIME
    )
    for path in ["sportsdataverse/_common/new.py", "sportsdataverse/new_shared.py"]:
        assert selected_tests([path]) == selected_tests(["pyproject.toml"])


def test_league_exports_and_goal_model_follow_their_callers():
    for path in ("sportsdataverse/wbb/__init__.py", "sportsdataverse/wbb/wbb_yahoo_ext.py", *WBB_EXPORTS):
        assert selected_tests([path]) == BASKETBALL + WBB_EXPORTS
    for path in (
        "sportsdataverse/nhl/nhl_unit_ratings.py",
        "tests/fixtures/nhl_player_impact/shifts_sample.parquet",
        *NHL_SCORING,
    ):
        assert selected_tests([path]) == NHL_SCORING
    assert (
        selected_tests(["sportsdataverse/wbb/__init__.py", *NHL_SCORING, *WBB_EXPORTS])
        == BASKETBALL + WBB_EXPORTS + NHL_SCORING
    )


def test_provider_captures_and_their_manifest_trigger_one_replay_audit():
    from tools.pr_data_diff import _PROVIDER_MODULES

    files = ["tests/fixtures/replay_sources.json"]
    for name in _PROVIDER_MODULES:
        files.append(f"tests/fixtures/{name}/nested/capture.json")
    expected = ("tests/tools/test_pr_data_diff.py",)
    for path in files:
        assert selected_tests([path]) == expected
    assert selected_tests([*files, "tools/pr_data_diff.py"]) == expected


def test_shared_body_pins_follow_owners_former_copies_and_guard_changes():
    from tests.test_shared_private_bodies import SHARED

    modules = {owner for owner, _, _, _ in SHARED}
    modules.update(module for _, _, copies, _ in SHARED for module, _ in copies)
    paths = [module.replace(".", "/") + ".py" for module in modules]
    for path in (*paths, "tests/_body_key.py", *SHARED_BODIES):
        assert "tests/test_shared_private_bodies.py" in selected_tests([path]), path


def test_recent_provider_changes_replay_their_real_capture_suites():
    shared = selected_tests(["sportsdataverse/_league_feeds.py"])
    for source, test in (
        ("soccer/fifa_parsers.py", "soccer/test_soccer_provider_identity.py"),
        ("soccer/spadl_wyscout.py", "soccer/test_soccer_spadl.py"),
        ("f1/f1_extra.py", "f1/test_f1.py"),
        ("racing/indycar_parsers.py", "test_motorsport_timing_keys.py"),
        ("sumo/sumo_runtime.py", "test_racing_and_combat_captures.py"),
        ("lacrosse/nll_runtime.py", "test_field_provider_keys.py"),
        ("rugby/world_rugby_parsers.py", "test_volleyball_and_rugby_captures.py"),
        ("volleyball/mlv_runtime.py", "test_volleyball_and_rugby_captures.py"),
    ):
        path, target = "sportsdataverse/" + source, "tests/" + test
        assert (ROOT / path).is_file()
        assert selected_tests([path, path]).count(target) == 1
        assert selected_tests([target]).count(target) == 1
        assert shared.count(target) == 1
