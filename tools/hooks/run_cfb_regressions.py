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
    )
)
SOURCES = (
    "sportsdataverse/cfb/",
    "sportsdataverse/football/",
    "sportsdataverse/validation/",
    "tests/cfb/",
)


def needs_replay(paths: list[str]) -> bool:
    return any(
        path.startswith(SOURCES)
        or path in {".github/workflows/quality.yml", "tools/hooks/run_cfb_regressions.py", "tests/conftest.py"}
        for path in paths
    )


def main(base: str) -> int:
    # The checkout is the proposed merge. Disable rename detection so moves
    # out of a covered directory still register as deletions.
    changed = subprocess.check_output(
        ["git", "diff", "--no-renames", "--name-only", "-z", base, "HEAD", "--"], cwd=ROOT
    )
    if not needs_replay(changed.decode("utf-8", "surrogateescape").split("\0")):
        print("No CFB regression inputs changed.")
        return 0
    return subprocess.call(
        [sys.executable, "-m", "pytest", "-q", "-n", "auto", "--dist", "loadgroup", *SUITE], cwd=ROOT
    )


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1]))
