"""The oldest xgboost the package allows must read the boosters it ships.

xgboost 3.1 began to store ``base_score`` as a list. Before it, 2.0.3, 2.1.4 and 3.0.5 load such a file without an
error and score with a default instead: 30 of the 33 boosters bundled here gave other numbers on 3.0.5, and the same
ones on 3.1.0, 3.1.1 and 3.3.0 (compared on one random matrix a booster, 2026-12-24).
"""

from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# UBJSON: the key, a string marker, the length in eight bytes, then the text
_UBJ_LIST = re.compile(rb"base_scoreSL.{8}\[", re.DOTALL)


def _stores_a_list(path: Path) -> bool:
    raw = path.read_bytes()
    if path.suffix == ".ubj":
        return _UBJ_LIST.search(raw) is not None
    model = json.loads(raw)
    learner = model.get("learner") if isinstance(model, dict) else None
    return bool(learner) and learner["learner_model_param"]["base_score"].startswith("[")


def test_the_lowest_allowed_xgboost_reads_the_bundled_boosters() -> None:
    files = [p for s in ("ubj", "json") for p in (ROOT / "sportsdataverse").glob(f"*/models/**/*.{s}")]
    new = [p for p in files if _stores_a_list(p)]
    assert len(new) >= 30
    for name in ("pyproject.toml", "recipe/meta.yaml"):
        floors = re.findall(r"xgboost\s*>=\s*(\d+)\.(\d+)", (ROOT / name).read_text(encoding="utf-8"))
        assert floors, name
        assert min((int(a), int(b)) for a, b in floors) >= (3, 1), name
