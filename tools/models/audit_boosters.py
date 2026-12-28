"""Audit shipped XGBoost UBJ files against their model cards. Does not train or write weights.

Run python -m tools.models.audit_boosters to display coverage, or --check to
fail if a card contradicts its artifact or a protected contract disappears.
Missing training or evaluation evidence is recorded separately so a partial historical
record stays visible. Checking declarations and trainer paths cannot establish
byte-for-byte retraining parity. Pair this inventory with tools.models.historical_wp
for prediction checks and tools.impact_minimums for player-impact ranking evidence.

The 2026-12-23 audit recovered all 17 missing sidecars. Every booster now
has ordered features, a round count and a digest. Ten have all tracked
evidence. The EPV and shot-making reports and embedded train/holdout fields
are checked independently of the cards. Recover the ten historical NFL fit
scripts and splits before interpreting their scores as out-of-sample. CFB
has ten missing in-repository trainers, eight with explicitly in-sample
scores. The two MLB models and NFL playcall have a trainer's declared window
but no retained independent holdout here.

For both NBA leagues, plain RAPM and defensive adjusted RAPM still lack
supported candidate minimums. WNBA offensive and overall adjusted RAPM
fell short on the independent halves. Retain published ranks until new
independent refits support a change. Booster metadata cannot fill these gaps.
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
# The NBA's is a formula in a json file: tools/models/table_lineage.json holds its digest and trainer.
WP = {
    f"{pkg}/models/{league}_in_game_wp.ubj"
    for pkg, league in (("nba", "wnba"), ("mbb", "mbb"), ("mbb", "wbb"))
}


EPV_LEAGUES = {
    "nba/models/nba_epv.ubj": "00",
    "nba/models/wnba_epv.ubj": "10",
    "mbb/models/mbb_epv.ubj": "mbb",
    "mbb/models/wbb_epv.ubj": "wbb",
}
REPORTED = set(EPV_LEAGUES) | {"nba/models/nba_shot_make.ubj"}
COMPLETE = WP | REPORTED | {"cfb/models/wp_ot_reach.ubj"}


# Both completion models predate round counts on the locked producer cards.
# These are observed counts on the UBJs identified by the release pin.
CFB_COMPLETION_ROUNDS = {"cfb_cp_model.ubj": 560, "cfb_cp_model_air_yards.ubj": 560}


def _cfb_evidence(path: Path, root: Path, card: dict) -> dict:
    """Supplement the audit without modifying the producer's pinned card bytes."""
    assets = json.loads((root / "tools/cfb_release_cards.pin.json").read_bytes())["assets"]
    return {
        "sha256": assets[path.name]["sha256"],
        "num_boost_round": CFB_COMPLETION_ROUNDS.get(path.name),
        **card,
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


def _report_matches(card: dict, root: Path, name: str) -> bool:
    """Compare the retained report to the card, independent of its UBJ attributes."""
    path = (root / card.get("fit_report", "")).resolve()
    if not path.is_relative_to(root.resolve()) or not path.is_file():
        return False
    report = json.loads(path.read_bytes())
    if name == "nba/models/nba_shot_make.ubj":
        shipped = report["shipped"]
        return (
            shipped["artifact"] == f"sportsdataverse/{name}"
            and shipped["sha256"] == card.get("sha256")
            and shipped["train_seasons"] == card.get("training_seasons")
            and shipped["holdout_season"] == card.get("holdout_season")
            and shipped["rounds"] == card.get("num_boost_round")
        )
    splits = report["splits"]
    return (
        report.get("league_id") == EPV_LEAGUES[name]
        and report["features"] == card.get("features")
        and report["rounds"] == card.get("num_boost_round")
        and sorted(int(s) for s, split in splits.items() if split == "train") == card.get("training_seasons")
        and splits.get(str(card.get("holdout_season"))) == "holdout"
        and splits.get(str(card.get("confirmation_season"))) == "confirmation"
    )


def inspect_artifact(path: Path, root: Path = ROOT) -> dict[str, str]:
    """Distinguish missing evidence from declarations contradicted by the shipped file."""
    name = path.relative_to(root / "sportsdataverse").as_posix()
    model = xgb.Booster()
    model.load_model(path)
    sidecar = path.with_suffix(".card.json")
    card = json.loads(sidecar.read_bytes()) if sidecar.exists() else {}
    if card and name.startswith("cfb/"):
        card = _cfb_evidence(path, root, card)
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
    attrs = model.attributes()
    if "train_seasons" in attrs and set(map(int, attrs["train_seasons"].split(","))) != train:
        conflicts.append("embedded training seasons")
    for key in ("holdout_season", "confirmation_season"):
        if key in attrs and int(attrs[key]) not in held:
            conflicts.append(f"embedded {key}")
    if "fitting_script" in attrs and attrs["fitting_script"] != trainer:
        conflicts.append("embedded trainer")
    if name in REPORTED and not _report_matches(card, root, name):
        conflicts.append("fit report")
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
        f"{row['artifact']}: missing {row['missing']}"
        for row in rows
        if row["missing"]
        and (row["artifact"] in COMPLETE or set(row["missing"].split(", ")) & {"card", "features", "rounds", "digest"})
    ]
    return issues + [f"{name}: missing artifact" for name in sorted(COMPLETE - {row["artifact"] for row in rows})]


def table_inventory(root: Path = ROOT) -> list[dict[str, str]]:
    """Verify non-UBJ model files against an explicit, digest-bound local trainer or legacy record."""
    registry = json.loads((root / "tools/models/table_lineage.json").read_bytes())
    package = root / "sportsdataverse"
    paths = {
        path.relative_to(package).as_posix(): path
        for path in package.glob("*/models/*")
        if path.is_file()
        and not path.name.endswith((".ubj", ".card.json", ".importance.json", ".gate.json", ".meta.json"))
    }
    if set(registry) != set(paths):
        raise ValueError(f"Table registry drift: {sorted(set(registry) ^ set(paths))}")
    rows = []
    for name, path in sorted(paths.items()):
        entry = registry[name]
        trainer = entry.get("trainer", "")
        legacy = entry.get("frozen_legacy", "")
        source = (root / trainer).resolve()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        if digest != entry["sha256"]:
            raise ValueError(f"Table digest mismatch: {name}")
        if bool(trainer) == bool(legacy) or (
            trainer and (not source.is_relative_to(root.resolve()) or not source.is_file())
        ):
            raise ValueError(f"Expected a trainer or frozen legacy entry: {name}")
        rows.append({"artifact": name, "sha256": digest, "trainer": trainer, "frozen_legacy": legacy})
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--tables", action="store_true", help="Verify and display non-UBJ models instead of boosters")
    args = parser.parse_args()
    rows = table_inventory() if args.tables else audit()
    if rows:
        writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    if args.check and not args.tables and (issues := problems(rows)):
        raise SystemExit("\n".join(issues))


if __name__ == "__main__":
    main()
