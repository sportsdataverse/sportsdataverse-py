"""Pin football releases and compare their findings before and after a rebuild.

python -m tools.validation.football_snapshot ROOT > before.json
python -m tools.validation.football_snapshot ROOT --before before.json > comparison.json

For CFB-only replacements, add --college-only --college-original ORIGINAL_ROOT.
The comparison lists added, removed and changed play keys by field and rule.
Scoring dates are counted separately because every row can be restamped.
Use --college-only --college-error-keys to trace every error on the current
release to the game and play, even for seasons whose bytes did not change.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import polars as pl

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


def _college_plays(before: pl.DataFrame, after: pl.DataFrame, season: int) -> dict:
    """Report every changed CFB play and rule key, including rows beyond the sample."""
    from tools.validation.checks.definitional import RULES

    keys = ["game_id", "id"]
    if before.schema != after.schema:
        raise ValueError("Inspect CFB schema changes before comparing plays")
    for frame in (before, after):
        if frame["season"].unique().to_list() != [season]:
            raise ValueError(f"Wrong or missing CFB season {season}")
        if frame.select(keys).is_duplicated().any() or frame.drop_nulls(keys).height != frame.height:
            raise ValueError("Missing or duplicate CFB play key")

    def differences(a: pl.DataFrame, b: pl.DataFrame) -> list[dict]:
        return a.select(keys).join(b.select(keys), on=keys, how="anti").sort(keys).to_dicts()

    def shared(a: pl.DataFrame, b: pl.DataFrame) -> pl.DataFrame:
        return a.join(b.select(keys), on=keys, how="semi").sort(keys)

    old, new = shared(before, after), shared(after, before)
    changes = {}
    dates = 0
    for column in old.columns:
        changed = old[column].ne_missing(new[column])
        if column == "scored_date":
            dates = int(changed.sum())
        elif changed.any():
            changes[column] = old.select(keys).filter(changed).to_dicts()

    rules = {}
    for rule in RULES["cfb_model_pbp"]:
        if not all(c in before.columns for c in rule.columns):
            continue
        left = before.filter(rule.violation)
        right = after.filter(rule.violation)
        if left.height or right.height:
            rules[rule.name] = {
                "severity": rule.severity.value,
                "added": differences(right, left),
                "removed": differences(left, right),
                "retained": shared(left, right).height,
            }
    return {
        "season": season,
        "added": differences(after, before),
        "removed": differences(before, after),
        "shared": old.height,
        "scored_date_changes": dates,
        "changed_fields": changes,
        "rules": rules,
    }


def _college_error_keys(root: Path, assets: dict) -> list[dict]:
    """Expand sampled errors into a deterministic worklist tied to verified release files."""
    from tools.validation.checks.definitional import RULES

    tag = RELEASES["cfb_model_pbp"][0]
    rules = {f"definitional/{r.name}": r for r in RULES["cfb_model_pbp"]}
    keys = ["game_id", "id"]
    rows = []
    for asset, record in sorted(assets.items()):
        if not record["errors"]:
            continue
        path = root / tag / Path(asset).name
        raw = path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != record["sha256"]:
            raise ValueError(f"CFB snapshot mismatch for {path}")
        frame = pl.read_parquet(raw)
        if frame.select(keys).is_duplicated().any() or frame.drop_nulls(keys).height != frame.height:
            raise ValueError(f"Missing or duplicate CFB play key in {asset}")
        for label, finding in sorted(record["errors"].items()):
            if label not in rules:
                raise ValueError(f"Cannot trace {label} to individual plays in {asset}")
            errors = frame.filter(rules[label].violation).select(keys).sort(keys)
            if errors.height != finding["violations"]:
                raise ValueError(f"Violation count changed for {label} in {asset}")
            rows.extend({"asset": asset, "check": label, **key} for key in errors.to_dicts())
    return rows


def _college_details(changes: list[dict], original: Path, replacement: Path) -> None:
    """Attach play comparisons only where both files match their snapshot digests."""
    tag = RELEASES["cfb_model_pbp"][0]
    for change in changes:
        if not change["before"] or not change["after"]:
            continue
        asset = Path(change["asset"])
        name = asset.name
        old, new = original / tag / name, replacement / tag / name
        # Hash the bytes we actually decode, so a concurrent replacement cannot
        # silently change the evidence after either manifest was checked.
        frames = []
        for path, digest in ((old, change["before"]), (new, change["after"])):
            raw = path.read_bytes()
            if hashlib.sha256(raw).hexdigest() != digest:
                raise ValueError(f"CFB snapshot mismatch for {path}")
            frames.append(pl.read_parquet(raw))
        change["plays"] = _college_plays(*frames, season=int(asset.stem[-4:]))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--before", type=Path, help="saved snapshot from the same validator")
    parser.add_argument("--college-only", action="store_true", help="Limit replay and comparison to college releases")
    parser.add_argument(
        "--college-original", type=Path, help="Original college release root for exact play differences"
    )
    parser.add_argument(
        "--college-error-keys",
        action="store_true",
        help="Include every current CFB error key, including unchanged seasons",
    )
    args = parser.parse_args()
    if args.college_error_keys and not args.college_only:
        parser.error("--college-error-keys requires --college-only")
    if args.college_original and not (args.college_only and args.before):
        parser.error("--college-original requires --before and --college-only")
    current = snapshot(args.root, college_only=args.college_only)
    result: dict = {"assets": current}
    if args.college_only:
        result["scope"] = "cfb_model_pbp"
    if args.college_error_keys:
        result["college_error_keys"] = _college_error_keys(args.root, current)
    if args.before:
        prior = json.loads(args.before.read_bytes())
        if not args.college_only and prior.get("scope") == "cfb_model_pbp":
            parser.error("Cannot compare a college-only snapshot to all releases")
        assets = prior["assets"]
        if args.college_only:
            assets = {key: value for key, value in assets.items() if key.startswith("cfb_model_pbp/")}
        result["changes"] = compare(assets, current)
        if args.college_original:
            _college_details(result["changes"], args.college_original, args.root)
    print(json.dumps(result, default=str, allow_nan=False, indent=2))


if __name__ == "__main__":
    main()
