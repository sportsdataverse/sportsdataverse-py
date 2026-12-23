"""Audit shipped XGBoost UBJ files against their model cards. Does not train or write weights.

Run python -m tools.models.audit_boosters to display coverage, or --check to
fail if a card contradicts its artifact or an in-game WP contract disappears.
Missing metadata for other models is recorded separately so a partial historical
record stays visible. Checking declarations and trainer paths cannot establish
byte-for-byte retraining parity. Pair this inventory with tools.models.historical_wp
for prediction checks and tools.impact_minimums for player-impact ranking evidence.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from pathlib import Path

import xgboost as xgb

ROOT = Path(__file__).resolve().parents[2]
WP = {
    f"{pkg}/models/{league}_in_game_wp.ubj"
    for pkg, league in (("nba", "nba"), ("nba", "wnba"), ("mbb", "mbb"), ("mbb", "wbb"))
}


def season_sets(card: dict, *, ranges: bool) -> tuple[set[int], set[int]]:
    """CFB cards give inclusive endpoints. Basketball cards enumerate individual seasons."""

    def read(values: list[int]) -> set[int]:
        if ranges and len(values) == 2:
            if values[0] > values[1]:
                raise ValueError(f"Invalid season range {values}")
            return set(range(values[0], values[1] + 1))
        return set(values)

    train = read(card.get("training_seasons", []))
    held = read(card.get("holdout_seasons", []))
    for key in ("holdout_season", "confirmation_season"):
        if card.get(key) is not None:
            held.add(card[key])
    return train, held


def inspect_artifact(path: Path, root: Path = ROOT) -> dict[str, str]:
    """Distinguish missing evidence from declarations contradicted by the shipped file."""
    name = path.relative_to(root / "sportsdataverse").as_posix()
    model = xgb.Booster()
    model.load_model(path)
    sidecar = path.with_suffix(".card.json")
    card = json.loads(sidecar.read_bytes()) if sidecar.exists() else {}
    train, held = season_sets(card, ranges=name.startswith("cfb/"))
    trainer = card.get("fitting_script")
    trainer_file = (root / trainer).resolve() if trainer else None
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    fields = {
        "card": bool(card),
        "features": card.get("features"),
        "rounds": card.get("num_boost_round"),
        "train": train,
        "held": held,
        "digest": card.get("sha256"),
        "trainer": trainer,
    }
    missing = [key for key, value in fields.items() if not value]
    checks = {
        "feature order": fields["features"] and fields["features"] != model.feature_names,
        "round count": fields["rounds"] is not None and fields["rounds"] != model.num_boosted_rounds(),
        "season overlap": train & held,
        "digest": fields["digest"] and fields["digest"] != digest,
        "trainer path": trainer_file
        and (not trainer_file.is_relative_to(root.resolve()) or not trainer_file.is_file()),
    }
    conflicts = [key for key, invalid in checks.items() if invalid]
    if name in WP:
        if not card.get("holdout_seasons"):
            missing.append("holdout seasons")
        if not card.get("source"):
            missing.append("source")
        if card.get("model_type") != path.stem:
            conflicts.append("model name")
        if (card.get("early_stopping") or {}).get("validation_season") not in train:
            conflicts.append("validation season")
    return {
        "artifact": name,
        "sha256": digest,
        "training": " ".join(map(str, sorted(train))),
        "held_out": " ".join(map(str, sorted(held))),
        "trainer": trainer or "",
        "missing": ", ".join(missing),
        "conflicts": ", ".join(conflicts),
    }


def audit() -> list[dict[str, str]]:
    return [inspect_artifact(path) for path in sorted((ROOT / "sportsdataverse").rglob("*.ubj"))]


def problems(rows: list[dict[str, str]]) -> list[str]:
    issues = [f"{row['artifact']}: {row['conflicts']}" for row in rows if row["conflicts"]]
    issues += [
        f"{row['artifact']}: missing {row['missing']}" for row in rows if row["artifact"] in WP and row["missing"]
    ]
    return issues + [f"{name}: missing artifact" for name in sorted(WP - {row["artifact"] for row in rows})]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    rows = audit()
    if rows:
        writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    if args.check and (issues := problems(rows)):
        raise SystemExit("\n".join(issues))


if __name__ == "__main__":
    main()
