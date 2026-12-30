"""Run affected NCAA storage, NFL processor and ESPN scoreboard regressions offline."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NCAA = ("tests/scrape/test_scrape_ncaa_league.py",) + tuple(
    f"tests/scrape/ncaa/test_{name}.py"
    for name in ("storage", "pages", "games", "parse_reenrich", "espn_game_xwalk_in_season")
)
NFL = tuple(
    f"tests/nfl/test_nfl_{name}.py"
    for name in ("offline_inputs", "pbp_game_state", "box_row_order", "adv_box_fixes", "team_box_first_downs")
)
FOOTBALL = ("tests/football/test_box_column_reads.py",)
ARCHIVE = ("tests/scrape/test_scrape_persist_markers.py", "tests/scrape/test_espn_archive_writes.py")
PWHL = (
    "tests/pwhl/test_pwhl_player_impact_real.py",
    "tests/tools/test_fit_pwhl_impact_rates.py",
    "tests/pwhl/test_pwhl_api.py",
)
WBB_EXPORTS = ("tests/wbb/test_exports.py",)
FEED_REPLAY = ("tests/contracts/test_feed_parity.py",)
CAPTURE_SUITES = {
    ("soccer",): (
        "tests/soccer/test_soccer_provider_identity.py",
        "tests/soccer/test_soccer_events.py",
        "tests/soccer/test_soccer_spadl.py",
        "tests/soccer/test_soccer_xthreat.py",
        "tests/soccer/test_soccer_match_measures.py",
        "tests/soccer/test_mls_match_report.py",
    ),
    ("f1", "racing"): ("tests/f1/test_f1.py", "tests/test_motorsport_timing_keys.py"),
    ("racing", "boxing", "mma", "sumo"): ("tests/test_racing_and_combat_captures.py",),
    ("lacrosse", "ultimate", "australian_football"): ("tests/test_field_provider_keys.py",),
    ("volleyball", "rugby", "rugby_league"): ("tests/test_volleyball_and_rugby_captures.py",),
}
SHARED_BODIES = ("tests/test_shared_private_bodies.py",)
NHL_SCORING = ("tests/nhl/test_nhl_impact_xg_model.py", "tests/tools/test_fit_nhl_replacement_level.py")
HOCKEYTECH = ("tests/common/test_canon_hockeytech.py", "tests/hockeytech/test_shot_tables.py")
MAIN_HISTORY = (
    "tests/tools/test_main_checks.py",
    "tests/tools/test_weekly_checks.py",
    "tests/tools/test_weekly_resume.py",
)
TOOL_TESTS = {
    "tools/validation/nfl_rebuild.py": "tests/tools/test_nfl_rebuild.py",
    "tools/torvik_status.py": "tests/tools/test_torvik_status.py",
    "tools/compare_exports.py": "tests/tools/test_compare_exports.py",
    "tools/pr_preflight.py": "tests/tools/test_pr_preflight.py",
    "tools/hooks/run_guards.py": "tests/tools/test_run_guards.py",
    "tools/changed_quality.py": "tests/tools/test_changed_quality.py",
    "tools/worktree_audit.py": "tests/tools/test_worktree_audit.py",
    "tools/check_installed.py": "tests/tools/test_check_installed.py",
    "tools/run_mutants.py": "tests/tools/test_run_mutants.py",
    "tools/pr_data_diff.py": "tests/tools/test_pr_data_diff.py",
    "tools/_feed_replay.py": "tests/tools/test_feed_replay.py",
    "tools/_download_replay.py": "tests/test_download_replay.py",
    "tools/benchmark_import.py": "tests/tools/test_benchmark_import.py",
    "tools/pillow_status.py": "tests/tools/test_pillow_status.py",
    "tools/live_status.py": "tests/tools/test_live_status.py",
    "tools/nightly_status.py": "tests/tools/test_nightly_status.py",
    "tools/validation/box_history.py": "tests/contracts/test_box_history.py",
    "tools/validation/football_snapshot.py": "tests/tools/test_football_snapshot.py",
    "tools/maintainer_inventory.py": "tests/tools/test_maintainer_inventory.py",
}
BROADCAST = ("tests/test_espn_scoreboard_broadcast.py", "tests/test_espn_tennis_parsers.py")
BASKETBALL = (
    "tests/test_basketball_pbp_offline.py",
    "tests/test_basketball_season_stats.py",
    "tests/test_espn_basketball_pbp_release.py",
    "tests/test_espn_basketball_box_wrappers.py",
)
RUNTIME = (
    "tests/test_dl_utils.py",
    "tests/codegen/test_runtime.py",
    "tests/codegen/test_runtime_errors.py",
    "tests/codegen/test_runtime_release.py",
)
COMMON = {
    ".github/workflows/quality.yml",
    "tools/hooks/run_provider_regressions.py",
    "tests/contracts/test_provider_regressions.py",
    "tests/conftest.py",
    "pyproject.toml",
    "uv.lock",
}


def _capture_tests(paths: list[str], *, shared: bool) -> tuple[str, ...]:
    selected: tuple[str, ...] = ()
    for sports, suite in CAPTURE_SUITES.items():
        prefixes = tuple(f"{root}/{sport}/" for sport in sports for root in ("sportsdataverse", "tests"))
        if shared or any(path in suite or path.startswith(prefixes) for path in paths):
            selected += suite
    return selected


def selected_tests(paths: list[str]) -> tuple[str, ...]:
    """Include deleted paths. The fixed test files must survive or pytest will fail."""
    shared = any(
        path.startswith(("sportsdataverse/_common/", "sportsdataverse/providers/"))
        or (
            path.startswith("sportsdataverse/")
            and path.count("/") == 1
            and path.endswith(".py")
            and not path.startswith(("sportsdataverse/_codegen_runtime", "sportsdataverse/_common_espn"))
        )
        for path in paths
    )
    if COMMON.intersection(paths) or shared:
        return (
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
            + _capture_tests(paths, shared=True)
            + SHARED_BODIES
            + HOCKEYTECH
            + MAIN_HISTORY
            + tuple(TOOL_TESTS.values())
        )
    tests: tuple[str, ...] = ()
    if any(
        path.startswith(
            (
                "sportsdataverse/scrape/",
                "tests/scrape/ncaa/",
                "tests/fixtures/ncaa",
                "tests/fixtures/bb_coach_seasons/ncaa_tree/",
            )
        )
        or (path.startswith(("sportsdataverse/", "tests/")) and "_ncaa" in path)
        or path in NCAA
        or path == "sportsdataverse/mbb/mbb_shots_adapter.py"
        for path in paths
    ):
        tests += NCAA
    if any(
        path.startswith(
            ("sportsdataverse/nfl/", "sportsdataverse/football/", "sportsdataverse/validation/", "tests/nfl/")
        )
        for path in paths
    ):
        tests += NFL
    if any(
        path.startswith(("sportsdataverse/football/", "tests/football/"))
        or path in {"sportsdataverse/cfb/cfb_pbp.py", "sportsdataverse/nfl/nfl_pbp.py"}
        for path in paths
    ):
        tests += FOOTBALL
    if any(
        path.startswith(("sportsdataverse/tennis/", "sportsdataverse/_common_espn", "tests/fixtures/espn/"))
        or path in BROADCAST
        for path in paths
    ):
        tests += BROADCAST
    if any(
        path in BASKETBALL
        or path.startswith("sportsdataverse/_common_espn")
        or path.startswith(("tests/fixtures/espn/basketball", "tests/basketball/"))
        or (
            path.startswith(
                tuple(
                    f"{base}/{league}/"
                    for base in ("sportsdataverse", "tests")
                    for league in ("basketball", "mbb", "wbb", "nba", "wnba")
                )
            )
            and "_ncaa" not in path
        )
        for path in paths
    ):
        tests += BASKETBALL
    if any(
        path in RUNTIME or path.startswith(("sportsdataverse/_codegen_runtime", "tools/codegen/")) for path in paths
    ):
        tests += RUNTIME
    if any(path in ARCHIVE or path == "sportsdataverse/scrape/espn/persist.py" for path in paths):
        tests += ARCHIVE
    if any(
        path in PWHL
        or path in {"tools/fit_pwhl_impact_rates.py", "tools/fit_nhl_replacement_level.py"}
        or path.startswith(
            (
                "sportsdataverse/pwhl/",
                "tests/fixtures/pwhl_player_impact/",
                "tests/fixtures/nhl_player_impact/pre_2070/",
            )
        )
        for path in paths
    ):
        tests += PWHL
    if any(path in WBB_EXPORTS or path.startswith("sportsdataverse/wbb/") for path in paths):
        tests += WBB_EXPORTS
    if any(
        path in NHL_SCORING
        or path == "tools/fit_nhl_replacement_level.py"
        or path.startswith(("sportsdataverse/nhl/", "tests/fixtures/nhl_player_impact/"))
        for path in paths
    ):
        tests += NHL_SCORING
    if any(
        path in FEED_REPLAY
        or path in {"sportsdataverse/_league_feeds.py", "tests/test_league_feeds.py", "tests/soccer/test_mls_api.py"}
        or path.startswith(
            (
                "sportsdataverse/baseball/wpbl/",
                "sportsdataverse/soccer/mls/",
                "tests/fixtures/wpbl/",
                "tests/fixtures/mls_api/",
            )
        )
        or (path.startswith("tools/codegen/") and ("wpbl" in path or "mls_api" in path))
        for path in paths
    ):
        tests += FEED_REPLAY
    tests += _capture_tests(paths, shared="tests/test_league_feeds.py" in paths)
    shared_inputs = (
        "tests/_body_key.py",
        "sportsdataverse/scrape/ncaa/_box_html.py",
        "sportsdataverse/scrape/ncaa/capture.py",
        "sportsdataverse/scrape/ncaa/parse.py",
        "sportsdataverse/mbb/mbb_ncaa_roster_parser.py",
        "sportsdataverse/mbb/mbb_ncaa_boxscore_parser.py",
        "sportsdataverse/mbb/mbb_ncaa_box_tabs.py",
        "sportsdataverse/cfb/cfb_ncaa_box.py",
        "sportsdataverse/baseball/college_baseball/college_baseball_ncaa_box.py",
        "sportsdataverse/cfb/cfb_fox_ext.py",
        "sportsdataverse/_common_espn_parsers.py",
    )
    if any(path in SHARED_BODIES or path in shared_inputs for path in paths):
        tests += SHARED_BODIES
    if any(
        path in HOCKEYTECH
        or path == "tests/hockeytech/shot_panels.py"
        or path.startswith(("sportsdataverse/hockeytech/", "tests/fixtures/hockeytech/"))
        for path in paths
    ):
        tests += HOCKEYTECH
    if any(
        path in MAIN_HISTORY
        or path
        in {
            "tools/main_checks.py",
            "tools/weekly_checks.py",
            "tests/tools/main_attempts.json",
            "tests/fixtures/ci/retry-30357513488.json",
        }
        for path in paths
    ):
        tests += MAIN_HISTORY
    replay = any(
        path == "tests/fixtures/replay_sources.json"
        or (
            path.endswith(".json")
            and path.startswith(
                tuple(
                    f"tests/fixtures/{provider}/" for provider in ("kalshi", "polymarket", "openligadb", "thesportsdb")
                )
            )
        )
        for path in paths
    )
    return tests + tuple(
        test
        for tool, test in TOOL_TESTS.items()
        if tool in paths or test in paths or (tool == "tools/pr_data_diff.py" and replay)
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--base")
    group.add_argument("--ncaa", action="store_true", help="run the same storage tests on the second OS")
    args = parser.parse_args()
    if args.ncaa:
        tests = NCAA
    else:
        changed = subprocess.check_output(
            ["git", "diff", "--no-renames", "--name-only", "-z", args.base, "HEAD", "--"], cwd=ROOT
        )
        tests = selected_tests(changed.decode("utf-8", "surrogateescape").split("\0"))
        if output := os.getenv("GITHUB_OUTPUT"):
            with Path(output).open("a", encoding="utf-8") as stream:
                print(f"ncaa={str(NCAA[0] in tests).lower()}", file=stream)
    if not tests:
        print("No provider regression inputs changed.")
        return 0
    print("Selected offline suites:", *tests, sep="\n  ", flush=True)
    return subprocess.call([sys.executable, "-m", "pytest", "-q", *tests], cwd=ROOT)


if __name__ == "__main__":
    raise SystemExit(main())
