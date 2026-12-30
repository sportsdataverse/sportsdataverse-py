"""Pin football releases and compare their findings before and after a rebuild.

python -m tools.validation.football_snapshot ROOT > before.json
python -m tools.validation.football_snapshot ROOT --before before.json > comparison.json

For CFB-only replacements, add --college-only --college-original ORIGINAL_ROOT.
The comparison lists added, removed and changed play keys by field and rule.
Scoring dates are counted separately because every row can be restamped.
Inspect removed_evidence for lost plays and null rule inputs, and skipped_rules
for missing columns. A removed finding alone cannot establish a correction.
Use --college-only --college-error-keys to trace every error on the current
release to the game and play, even for seasons whose bytes did not change.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter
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
            name = locator.get("rule") or locator.get("column") or "dataset"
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


def _unique(pairs: list[tuple[str, object]]) -> dict:
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("duplicate snapshot field")
    return data


def _valid_error(label: str, detail: dict, rows: int) -> bool:
    """Keep dataset-level schema findings separate from sampled row violations."""
    if not isinstance(label, str) or not isinstance(detail, dict) or not {"violations", "sample"} <= detail.keys():
        return False
    check, _, name = label.partition("/")
    message = detail.get("message")
    if not name.strip() or not isinstance(message, str) or not message.strip():
        return False
    count, sample = detail["violations"], detail["sample"]
    if count is not None and not (type(count) is int or (type(count) is float and count.is_integer())):
        return False
    if sample is not None and (not isinstance(sample, list) or not all(isinstance(r, dict) and r for r in sample)):
        return False
    if check == "schema_contract":
        # Missing columns have no row sample. The metric may count missing fields.
        return count is None or count >= 0
    return check == "definitional" and count is not None and sample is not None and 0 < len(sample) <= count <= rows


def _validate_assets(assets: dict) -> None:
    if not isinstance(assets, dict) or not assets:
        raise ValueError("empty or invalid release snapshot")
    for key, record in assets.items():
        dataset, _, asset = key.partition("/")
        if dataset not in RELEASES or not re.fullmatch(rf"{RELEASES[dataset][1]}_[0-9]{{4}}[.]parquet", asset):
            raise ValueError(f"unexpected release key {key}")
        if (
            not isinstance(record, dict)
            or not isinstance(record.get("sha256"), str)
            or not re.fullmatch("[a-f0-9]{64}", record["sha256"])
        ):
            raise ValueError(f"invalid release digest for {key}")
        if type(record.get("rows")) is not int or record["rows"] <= 0:
            raise ValueError(f"invalid row count for {key}")
        if not isinstance(record.get("errors"), dict) or any(
            not _valid_error(label, detail, record["rows"]) for label, detail in record["errors"].items()
        ):
            raise ValueError(f"invalid errors for {key}")


def _finding_change(label: str, old: dict, new: dict) -> dict:
    """Describe changes to the evidence. Losing a check or a sample never proves a repair."""
    left, right = old["errors"].get(label), new["errors"].get(label)
    detail = {"check": label, "before": left, "after": right}
    if left is None or right is None:
        return dict(detail, transition="new_finding" if left is None else "no_longer_reported")
    changes = {
        "sample_changed": left["sample"] != right["sample"],
        "message_changed": left["message"] != right["message"],
    }
    # Schema violations may count missing fields. Only row-based rules
    # admit a comparison per release row, not per eligible observation.
    if not label.startswith("definitional/"):
        return dict(detail, transition="schema_check", **changes)
    before, after = int(left["violations"]), int(right["violations"])
    contrast = after * old["rows"] - before * new["rows"]
    return dict(
        detail,
        transition="persisting",
        violation_delta=after - before,
        per_release_row="higher" if contrast > 0 else "lower" if contrast < 0 else "same",
        **changes,
    )


def compare(before: dict, after: dict) -> list[dict]:
    """Never call a missing season or a shorter file a successful repair."""
    _validate_assets(before)
    _validate_assets(after)
    changes = []
    for key in sorted(before.keys() | after.keys()):
        old, new = before.get(key), after.get(key)
        if old == new:
            continue
        record = {"asset": key, "before": old and old["sha256"], "after": new and new["sha256"]}
        if not old or not new:
            evidence = after[key] if new else before[key]
            changes.append(
                dict(record, status="added" if new else "missing", rows=evidence["rows"], errors=evidence["errors"])
            )
            continue
        delta = new["rows"] - old["rows"]
        if old["sha256"] == new["sha256"]:
            if delta:
                raise ValueError(f"conflicting row counts for identical release bytes: {key}")
            status = "same bytes, different validation"
        elif delta < 0:
            status = "fewer rows, check coverage"
        else:
            status = "different bytes"
        checks = []
        for label in sorted(old["errors"].keys() | new["errors"].keys()):
            checks.append(_finding_change(label, old, new))
        changes.append(dict(record, status=status, row_delta=delta, checks=checks))
    return changes


_PLAY_KEYS = ["game_id", "id"]


def _validate_college_keys(frame: pl.DataFrame, season: int) -> None:
    if not frame.schema["season"].is_integer() or frame["season"].unique().to_list() != [season]:
        raise ValueError(f"Wrong or missing CFB season {season}")
    # A double cannot identify ESPN's 18-digit plays, even where it happens to be unique.
    for key in _PLAY_KEYS:
        ids = frame[key]
        if not ids.dtype.is_integer() or ids.null_count() or (ids <= 0).any():
            raise ValueError(f"Missing or invalid CFB play key {key}")
    if frame.select(_PLAY_KEYS).is_duplicated().any():
        raise ValueError("Missing or duplicate CFB play key")


def _removed_evidence(frame: pl.DataFrame, removed: list[dict], columns: tuple[str, ...]) -> list[dict]:
    """Separate lost keys from plays still observable after a violation disappears."""
    keys = pl.DataFrame(removed, schema={k: frame.schema[k] for k in _PLAY_KEYS})
    fields = list(dict.fromkeys([*_PLAY_KEYS, *columns]))
    values = frame.select(fields).with_columns(pl.lit(True).alias("_present"))
    records = []
    for row in keys.join(values, on=_PLAY_KEYS, how="left").sort(_PLAY_KEYS).iter_rows(named=True):
        key = {k: row[k] for k in _PLAY_KEYS}
        if row["_present"] is None:
            records.append({**key, "state": "play_missing"})
        else:
            missing = [column for column in columns if row[column] is None]
            records.append({**key, "state": "play_present", "null_inputs": missing})
    return records


def _game_coverage(before: pl.DataFrame, after: pl.DataFrame, shared: pl.DataFrame) -> list[dict]:
    """Show only games with play turnover, including equal-size swaps."""
    prior, current, retained = (Counter(frame["game_id"].to_list()) for frame in (before, after, shared))
    changes = []
    for game in sorted(prior.keys() | current.keys()):
        removed, added = prior[game] - retained[game], current[game] - retained[game]
        if not (removed or added):
            continue
        if game not in current:
            status = "game_missing"
        elif game not in prior:
            status = "game_added"
        elif not retained[game]:
            status = "all_keys_replaced"
        elif removed == added:
            status = "equal_count_swap"
        else:
            status = "changed_count"
        changes.append(dict(game_id=game, status=status, added=added, removed=removed, shared=retained[game]))
    return changes


def _failure_evidence(
    before: pl.DataFrame, failed: pl.DataFrame, prior: pl.DataFrame, columns: tuple[str, ...]
) -> list[dict]:
    """Distinguish a new broken play from changed evidence on a retained key."""
    indexed = failed.select(_PLAY_KEYS).sort(_PLAY_KEYS)
    fields = list(dict.fromkeys(k for k in columns if k not in _PLAY_KEYS))
    old = before.select(*_PLAY_KEYS, *fields).with_columns(pl.lit(True).alias("_observed"))
    old = indexed.join(old, on=_PLAY_KEYS, how="left").sort(_PLAY_KEYS)
    current = failed.select(*_PLAY_KEYS, *fields).sort(_PLAY_KEYS)
    retained = set(prior.select(_PLAY_KEYS).iter_rows())
    changed = {k: old[k].ne_missing(current[k]).to_list() for k in fields}
    records = []
    for i, key in enumerate(indexed.iter_rows()):
        existing = old["_observed"][i] is True
        state = "play_added" if not existing else ("persistent" if key in retained else "new_failure")
        records.append(
            dict(
                zip(_PLAY_KEYS, key),
                state=state,
                changed_inputs=[k for k in fields if existing and changed[k][i]],
                lost_inputs=[k for k in fields if existing and changed[k][i] and current[k][i] is None],
                filled_inputs=[k for k in fields if existing and changed[k][i] and old[k][i] is None],
            )
        )
    return records


def _role_moves(before: pl.DataFrame, after: pl.DataFrame, index: int) -> list[dict]:
    """Link role changes on one retained play, without guessing through a missing ID."""

    def roles(frame: pl.DataFrame) -> dict[int, list[str]]:
        out: dict[int, list[str]] = {}
        for role in ("passer", "receiver", "rusher"):
            key = role + "_player_id"
            value = frame[key][index] if key in frame else None
            if type(value) is int and value > 0:
                out.setdefault(value, []).append(role)
        return out

    left, right = roles(before), roles(after)
    return [
        dict(player_id=k, before=left[k], after=right[k])
        for k in sorted(left.keys() & right.keys())
        if left[k] != right[k]
    ]


def _credit_changes(old: pl.DataFrame, new: pl.DataFrame) -> dict:
    """Compare aligned plays by exact IDs. Names and descriptions are context, never join keys."""
    skipped = []
    rows = []
    counts: Counter[str] = Counter()
    changed_plays: set[int] = set()
    for role in ("passer", "receiver", "rusher"):
        actor, name = f"{role}_player_id", f"{role}_player_name"
        if actor not in old:
            skipped.append(role)
            continue
        changed = old[actor].ne_missing(new[actor])
        if name in old:
            changed |= old[name].ne_missing(new[name])
        for i in changed.arg_true():

            def same(key: str) -> bool | None:
                if key not in old:
                    return None
                previous, current = old[key][i], new[key][i]
                if any(x is None or (isinstance(x, str) and not x.strip()) for x in (previous, current)):
                    return None
                return previous == current

            before, after = old[actor][i], new[actor][i]
            if any(x is not None and (type(x) is not int or x <= 0) for x in (before, after)):
                state = "unverified_id"
            elif before == after:
                state = "name_only" if before is not None else "unidentified_name_change"
            elif before is None:
                state = "id_supplied"
            elif after is None:
                state = "id_lost"
            else:
                state = "id_reassigned"
            counts[state] += 1
            changed_plays.add(i)
            rows.append(
                dict(
                    game_id=old["game_id"][i],
                    id=old["id"][i],
                    role=role,
                    state=state,
                    previous_id=before if type(before) is int and before > 0 else None,
                    current_id=after if type(after) is int and after > 0 else None,
                    same_name=same(name),
                    same_text=same("text"),
                    same_team=same("pos_team_id"),
                )
            )
    moves = []
    for i in sorted(changed_plays):
        links = _role_moves(old, new, i)
        if links:
            moves.append(dict(game_id=old["game_id"][i], id=old["id"][i], players=links))
    return dict(skipped_roles=skipped, counts=dict(counts), changes=rows, role_moves=moves)


def _possession_moves(old: pl.DataFrame, new: pl.DataFrame) -> dict:
    """Trace refiled snaps separately from turnover markers or roster changes."""
    fields = ["pos_team_id", "homeTeamId", "awayTeamId"]
    missing = [k for k in fields if k not in old]
    if "pos_team_id" in missing:
        return dict(status="unavailable", missing=missing)
    rows = []
    counts: Counter[str] = Counter()
    for i in old["pos_team_id"].ne_missing(new["pos_team_id"]).arg_true():

        def observed(panel: pl.DataFrame, key: str) -> int | None:
            value = panel[key][i] if key in panel else None
            return value if type(value) is int and value > 0 else None

        previous, current = observed(old, "pos_team_id"), observed(new, "pos_team_id")
        home, away = observed(old, "homeTeamId"), observed(old, "awayTeamId")
        if previous is None or current is None:
            state = "unverified_side"
        elif home is None or away is None or home == away:
            state = "unknown_matchup"
        elif (home, away) != (observed(new, "homeTeamId"), observed(new, "awayTeamId")):
            state = "changed_matchup"
        elif {previous, current} != {home, away}:
            state = "outside_matchup"
        else:
            state = "switched_sides"
        counts[state] += 1
        actors = []
        for role in ("passer", "receiver", "rusher"):
            key = role + "_player_id"
            actor = observed(old, key)
            if actor is not None and actor == observed(new, key):
                actors.append(dict(role=role, player_id=actor))
        rows.append(
            dict(
                game_id=old["game_id"][i],
                id=old["id"][i],
                state=state,
                previous=previous,
                current=current,
                retained_actors=actors,
                changed_context=[
                    k
                    for k in (
                        "start.down",
                        "start.distance",
                        "start.yardsToEndzone",
                        "end.yardsToEndzone",
                        "is_pos_team_turnover",
                        "EPA",
                        "wpa",
                    )
                    if k in old and old[k][i] != new[k][i]
                ],
            )
        )
    return dict(status="partial" if missing else "observed", missing=missing, counts=dict(counts), changes=rows)


def _college_plays(before: pl.DataFrame, after: pl.DataFrame, season: int) -> dict:
    """Report every changed CFB play and rule key, including rows beyond the sample."""
    from tools.validation.checks.definitional import RULES

    keys = _PLAY_KEYS
    if before.schema != after.schema:
        raise ValueError("Inspect CFB schema changes before comparing plays")
    for frame in (before, after):
        _validate_college_keys(frame, season)

    def differences(a: pl.DataFrame, b: pl.DataFrame) -> list[dict]:
        return a.select(keys).join(b.select(keys), on=keys, how="anti").sort(keys).to_dicts()

    def shared(a: pl.DataFrame, b: pl.DataFrame) -> pl.DataFrame:
        return a.join(b.select(keys), on=keys, how="semi").sort(keys)

    old, new = shared(before, after), shared(after, before)
    changes = {}
    transitions = {}
    dates = 0
    for column in old.columns:
        changed = old[column].ne_missing(new[column])
        if column == "scored_date":
            dates = int(changed.sum())
        elif changed.any():
            changes[column] = old.select(keys).filter(changed).to_dicts()
            lost = int((changed & new[column].is_null()).sum())
            filled = int((changed & old[column].is_null()).sum())
            transitions[column] = {"lost": lost, "filled": filled, "edited": len(changes[column]) - lost - filled}

    rules = {}
    removed_evidence = {}
    failure_evidence = {}
    skipped_rules = {}
    for rule in RULES["cfb_model_pbp"]:
        absent = [c for c in rule.columns if c not in before.columns]
        if absent:
            skipped_rules[rule.name] = absent
            continue
        left = before.filter(rule.violation)
        right = after.filter(rule.violation)
        if left.height or right.height:
            if right.height:
                failure_evidence[rule.name] = _failure_evidence(before, right, left, rule.columns)
            removed = differences(left, right)
            if removed:
                removed_evidence[rule.name] = _removed_evidence(after, removed, rule.columns)
            rules[rule.name] = {
                "severity": rule.severity.value,
                "added": differences(right, left),
                "removed": removed,
                "retained": shared(left, right).height,
            }
    return {
        "season": season,
        "added": differences(after, before),
        "removed": differences(before, after),
        "shared": old.height,
        "game_coverage": _game_coverage(before, after, old),
        "credit_changes": _credit_changes(old, new),
        "possession_moves": _possession_moves(old, new),
        "field_transitions": transitions,
        "scored_date_changes": dates,
        "changed_fields": changes,
        "rules": rules,
        "skipped_rules": skipped_rules,
        "removed_evidence": removed_evidence,
        "failure_evidence": failure_evidence,
    }


def _college_error_keys(root: Path, assets: dict) -> list[dict]:
    """Expand sampled errors into a deterministic worklist tied to verified release files."""
    from tools.validation.checks.definitional import RULES

    tag = RELEASES["cfb_model_pbp"][0]
    rules = {f"definitional/{r.name}": r for r in RULES["cfb_model_pbp"]}
    keys = _PLAY_KEYS
    rows: list[dict] = []
    for asset, record in sorted(assets.items()):
        if not record["errors"]:
            continue
        path = root / tag / Path(asset).name
        raw = path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != record["sha256"]:
            raise ValueError(f"CFB snapshot mismatch for {path}")
        frame = pl.read_parquet(raw)
        _validate_college_keys(frame, int(path.stem[-4:]))
        if "rows" in record and record["rows"] != frame.height:
            raise ValueError(f"CFB snapshot row count mismatch for {asset}")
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
        change["plays"] = _college_plays(frames[0], frames[1], season=int(asset.stem[-4:]))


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
        prior = json.loads(args.before.read_bytes(), object_pairs_hook=_unique)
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
