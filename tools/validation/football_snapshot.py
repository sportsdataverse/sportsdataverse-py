"""Pin football releases and compare their findings before and after a rebuild.

python -m tools.validation.football_snapshot ROOT > before.json
python -m tools.validation.football_snapshot ROOT --before before.json > comparison.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from tools.validation.football_drift import RELEASES, replay


def _digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _manifest(root: Path, *, college_only: bool = False) -> dict:
    return {
        f"{dataset}/{path.name}": _digest(path)
        for dataset, (tag, stem) in RELEASES.items()
        if not college_only or dataset == "cfb_model_pbp"
        for path in sorted((root / tag).glob(f"{stem}_[0-9][0-9][0-9][0-9].parquet"))
    }


def snapshot(root: Path, *, college_only: bool = False) -> dict:
    pins = _manifest(root, college_only=college_only)
    assets = {}
    for record in replay(root, college_only=college_only):
        key = f"{record['dataset']}/{record['asset']}"
        if "rows" in record:
            assets[key] = {"sha256": pins[key], "rows": record["rows"], "errors": {}}
        elif record["severity"] == "error":
            locator = record["locator"]
            name = locator.get("rule") or locator["column"]
            label = f"{record['check']}/{name}"
            errors = assets[key]["errors"]
            if label in errors:
                raise ValueError(f"ambiguous rule {key} {label}")
            errors[label] = {
                "violations": record["metric"],
                "sample": record["sample"],
                "message": record["message"],
            }
    if pins.keys() != assets.keys() or _manifest(root, college_only=college_only) != pins:
        raise ValueError("release files changed during replay")
    return assets


def compare(before: dict, after: dict) -> list[dict]:
    """Never call a missing season or a shorter file a successful repair."""
    if not before or not after:
        raise ValueError("empty release snapshot")
    changes = []
    for key in sorted(before.keys() | after.keys()):
        old, new = before.get(key), after.get(key)
        if old == new:
            continue
        record = {"asset": key, "before": old and old["sha256"], "after": new and new["sha256"]}
        if not old or not new:
            changes.append(dict(record, status="added" if new else "missing"))
            continue
        delta = new["rows"] - old["rows"]
        if old["sha256"] == new["sha256"]:
            status = "same bytes, different validation"
        elif delta < 0:
            status = "fewer rows, check coverage"
        else:
            status = "different bytes"
        checks = []
        for label in sorted(old["errors"].keys() | new["errors"].keys()):
            checks.append({"check": label, "before": old["errors"].get(label), "after": new["errors"].get(label)})
        changes.append(dict(record, status=status, row_delta=delta, checks=checks))
    return changes


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--before", type=Path, help="saved snapshot from the same validator")
    parser.add_argument("--college-only", action="store_true", help="Limit replay and comparison to college releases")
    args = parser.parse_args()
    current = snapshot(args.root, college_only=args.college_only)
    result = {"assets": current}
    if args.college_only:
        result["scope"] = "cfb_model_pbp"
    if args.before:
        prior = json.loads(args.before.read_bytes())
        if not args.college_only and prior.get("scope") == "cfb_model_pbp":
            parser.error("Cannot compare a college-only snapshot to all releases")
        assets = prior["assets"]
        if args.college_only:
            assets = {key: value for key, value in assets.items() if key.startswith("cfb_model_pbp/")}
        result["changes"] = compare(assets, current)
    print(json.dumps(result, default=str, allow_nan=False, indent=2))


if __name__ == "__main__":
    main()
