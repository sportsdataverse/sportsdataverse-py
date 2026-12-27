"""Run the CFB regression suite on the proposed merge, including whole-game cases."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SUITE = tuple(
    f"tests/cfb/test_cfb_{name}.py"
    for name in (
        "pbp_offline",
        "end_state_ex34",
        "conversion_timing",
        "final_score_gaps",
        "score_continuity",
        "score_events",
        "score_attribution",
        "enforced_spots",
        "ot_event_order",
        "ot_wp_continuity",
        "shootout_attempts",
        "ot_drive_ep",
        "ot_timeout_windows",
        "overtime_eras",
        "wp_overtime_forced_try",
        "two_point_flags",
        "wp_endgame",
        "drive_summary",
    )
) + ("tests/test_play_matrix_fields.py::test_processors_read_the_shared_patterns",)
SOURCES = (
    "sportsdataverse/cfb/",
    "sportsdataverse/football/",
    "sportsdataverse/validation/",
    "tests/cfb/",
)


def needs_replay(paths: list[str]) -> bool:
    return any(
        path.startswith(SOURCES)
        or path == "tests/test_play_matrix_fields.py"
        or path in {".github/workflows/quality.yml", "tools/hooks/run_cfb_regressions.py", "tests/conftest.py"}
        for path in paths
    )


def selected_tests(paths: list[str], root: Path = ROOT) -> tuple[str, ...]:
    """Run the fixed suite plus surviving changed CFB tests, including nested modules."""
    if not needs_replay(paths):
        return ()
    extra = {
        path
        for path in paths
        if path.startswith("tests/cfb/")
        and (Path(path).match("test_*.py") or Path(path).match("*_test.py"))
        and (root / path).is_file()
    }
    return (*SUITE, *sorted(extra.difference(SUITE)))


def main(base: str) -> int:
    # The checkout is the proposed merge. Disable rename detection so moves
    # out of a covered directory still register as deletions.
    changed = subprocess.check_output(
        ["git", "diff", "--no-renames", "--name-only", "-z", base, "HEAD", "--"], cwd=ROOT
    )
    tests = selected_tests(changed.decode("utf-8", "surrogateescape").split("\0"))
    if not tests:
        print("No CFB regression inputs changed.")
        return 0
    return subprocess.call(
        [sys.executable, "-m", "pytest", "-q", "-n", "auto", "--dist", "loadgroup", *tests], cwd=ROOT
    )


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1]))
