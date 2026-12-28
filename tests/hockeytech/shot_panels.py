"""Frozen HockeyTech game IDs shared by the shot and canonical-record tests."""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

ROOT = Path(__file__).parents[1] / "fixtures/hockeytech/shot_games"
HISTORICAL = {
    "ahl": (1027260, 1027384, 1027461, 1027696, 1027826, 1028197, 1028742),
    "echl": (24320, 24823, 25334),
    "ohl": (28209, 28211, 28288, 28455),
    "qmjhl": (31937, 31944, 31961),
}
GAMES = [(league, str(game)) for league, games in HISTORICAL.items() for game in games]
# 2026–27. Freeze the selection independently of both model predictions and box-score agreement.
FORWARD = {
    "ahl": (94, (1029071, 1029072, 1029073, 1029075, 1029078)),
    "echl": (78, (25487, 25491, 25492, 25493, 25966)),
    "ohl": (88, (28992, 28993, 28994, 28996, 28997)),
    "qmjhl": (214, (32651, 32683, 32715, 32747, 32940)),
}
DECEMBER = {
    "ahl": (1029419, 1029420, 1029421, 1029422, 1029423),
    "echl": (25755, 25759, 25758, 25640, 25760),
    "ohl": (29262, 29263, 29264, 29265, 29266),
    "qmjhl": (32822, 32759, 32921, 33082, 32697),
}

LATE = {
    "ahl": (1029509, 1029510, 1029508, 1029506, 1029507),
    "echl": (26089, 25841, 25846, 25847, 25843),
    "ohl": (29314, 29315, 29316, 29317, 29318),
    "qmjhl": (32762, 32728, 32699, 32793, 32923),
}
WINDOWS = {"december": DECEMBER, "late": LATE}

# The original canonical totals include the historical and first forward windows.
PANELS = {
    "original": [ROOT / f"{lg}_{game}.json.gz" for lg, game in GAMES]
    + [ROOT / "2027" / f"{lg}_{game}.json.gz" for lg, (_, games) in FORWARD.items() for game in games],
    **{
        name: [ROOT / "2027" / name / f"{lg}_{game}.json.gz" for lg, games in leagues.items() for game in games]
        for name, leagues in WINDOWS.items()
    },
}


def game_key(path: Path) -> str:
    league, game = path.name.removesuffix(".json.gz").split("_")
    return f"hockeytech:{league}:{int(game)}"


def check_inventory(paths: Iterable[Path]) -> None:
    """Report duplicates across windows, missing IDs by panel and unassigned captures."""
    found: dict[str, Path] = {}
    for path in paths:
        key = game_key(path)
        if key in found:
            raise ValueError(f"Duplicate {key} in {found[key]} and {path}")
        found[key] = path
    remaining = set(found.values())
    for panel, expected in PANELS.items():
        for path in expected:
            if path not in remaining:
                raise ValueError(f"{panel} missing {path.name} or assigned twice")
            remaining.remove(path)
    if remaining:
        raise ValueError(f"Assign captures to a named panel: {sorted(remaining)}")
