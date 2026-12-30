"""Play-type x flag combination drift.

The definitional rules assert relationships we already know. This check asks
the complementary question: **has the data produced a play shape we have never
seen before?** A genuinely new (play type x mechanics flags) combination is
either a real new football situation, an upstream vocabulary change, or a
parser regression -- all three are worth a human look, and none of them are
catchable by a rule written in advance.

The snapshot (``combos/<dataset>.json``) enumerates every combination observed
across the full published history, with its occurrence count and season span.
A frame producing a combination outside that set yields one WARN finding
carrying up to ``_SAMPLE_N`` example combinations.

Refresh the snapshot with ``python -m tools.validation.checks.combo_drift
--refresh <dataset>`` after confirming that new combinations are legitimate --
never to silence a finding you have not explained.
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl

from sportsdataverse.validation.findings import CheckContext, Finding, Severity

_SNAPSHOT_DIR = Path(__file__).parent / "combos"
_SAMPLE_N = 5
_SEP = "|"

#: dataset -> (type column, flag columns forming the signature)
SIGNATURES: dict[str, tuple[str, tuple[str, ...]]] = {
    "cfb_pbp": (
        "type.text",
        (
            "rush",
            "pass",
            "completion",
            "pass_attempt",
            "target",
            "sack",
            "int",
            "kickoff_play",
            "punt_play",
            "fg_attempt",
            "fg_made",
            "penalty_flag",
            "fumble_vec",
            "fumble_lost",
            "safety",
            "td_play",
            "scoring_play",
            "kneel_down",
            "scrimmage_play",
            "punt_blocked",
            "kickoff_onside",
            "kickoff_tb",
            "punt_tb",
            "turnover_vec",
            "change_of_pos_team",
        ),
    ),
}


def _signature_expr(type_col: str, flags: tuple[str, ...]) -> pl.Expr:
    """Build the combination key: play type + a 0/1 digit per flag.

    Nulls fold to 0 so an era that predates a flag does not mint a separate
    combination from the same real play shape.
    """
    parts: list[pl.Expr] = [pl.col(type_col).fill_null("<null>")]
    for flag in flags:
        parts.append(pl.col(flag).cast(pl.UInt8).fill_null(0).cast(pl.String))
    return pl.concat_str(parts, separator=_SEP).alias("_combo")


def snapshot_path(dataset: str) -> Path:
    return _SNAPSHOT_DIR / f"{dataset}.json"


def load_snapshot(dataset: str) -> dict | None:
    path = snapshot_path(dataset)
    if not path.exists():
        return None
    snapshot = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique)
    _check_snapshot(dataset, snapshot)
    return snapshot


def _unique(pairs: list[tuple[str, object]]) -> dict:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate snapshot key")
    return result


def _check_snapshot(dataset: str, snap: dict) -> None:
    type_col, flags = SIGNATURES[dataset]
    if not isinstance(snap, dict) or not isinstance(snap.get("combos"), dict) or not snap["combos"]:
        raise ValueError("snapshot contains no combinations")
    if snap.get("dataset") != dataset or snap.get("type_column") != type_col or snap.get("flags") != list(flags):
        raise ValueError("snapshot does not match the registered signature")
    total = 0
    for key, row in snap["combos"].items():
        label, *bits = key.split(_SEP)
        if not label.strip() or len(bits) != len(flags) or set(bits) - {"0", "1"}:
            raise ValueError("invalid combination signature")
        if not isinstance(row, dict) or type(row.get("n")) is not int or row["n"] <= 0:
            raise ValueError("invalid combination count")
        if dataset == "cfb_pbp" or "first" in row or "last" in row:
            if type(row.get("first")) is not int or type(row.get("last")) is not int or row["first"] > row["last"]:
                raise ValueError("invalid combination season span")
        total += row["n"]
    if type(snap.get("n_rows")) is not int or total != snap["n_rows"]:
        raise ValueError("combination counts do not reconcile with snapshot rows")


def _valid_rows(dataset: str, frame: pl.DataFrame) -> tuple[pl.DataFrame, dict]:
    """Preserve valid rows when an integer flag carries a nonbinary code."""
    type_col, flags = SIGNATURES[dataset]
    if frame.is_empty():
        raise ValueError("empty play frame")
    schema = frame.schema
    if schema.get(type_col) != pl.String:
        raise ValueError(f"missing or invalid play type column {type_col}")
    label = pl.col(type_col)
    invalid = {
        type_col: label.is_null()
        | (label.str.strip_chars() == "")
        | label.str.contains(_SEP, literal=True)
        | (label == "<null>")
    }
    for flag in flags:
        dtype = schema.get(flag)
        if dtype in (pl.Boolean, pl.Null):
            continue
        if dtype is None or not dtype.is_integer():
            raise ValueError(f"missing or invalid flag column {flag}")
        invalid[flag] = ~pl.col(flag).is_in([0, 1]).fill_null(True)
    if "season" in schema:
        if not schema["season"].is_integer():
            raise ValueError("invalid season column")
        invalid["season"] = pl.col("season").is_null()
    mask = frame.select(pl.any_horizontal(list(invalid.values()))).to_series()
    if not mask.any():
        return frame, {}
    return frame.filter(~mask), {
        "invalid_rows": int(mask.sum()),
        "invalid_columns": [column for column, expr in invalid.items() if frame.select(expr.any()).item()],
    }


def _counts(frame: pl.DataFrame) -> list[pl.Expr]:
    agg = [pl.len().alias("n")]
    if "season" in frame.columns:
        agg += [pl.col("season").min().alias("first"), pl.col("season").max().alias("last")]
    return agg


def build_snapshot(dataset: str, frame: pl.DataFrame) -> dict:
    """Compute the full combination inventory for a frame."""
    type_col, flags = SIGNATURES[dataset]
    frame, damage = _valid_rows(dataset, frame)
    if damage:
        raise ValueError(f"cannot refresh from malformed signatures: {damage}")
    agg = _counts(frame)
    counts = frame.with_columns(_signature_expr(type_col, flags)).group_by("_combo").agg(agg).sort("n", descending=True)
    return {
        "dataset": dataset,
        "type_column": type_col,
        "flags": list(flags),
        "n_rows": frame.height,
        "combos": {r.pop("_combo"): r for r in counts.to_dicts()},
    }


def run(dataset: str, frame: pl.DataFrame, ctx: CheckContext) -> list[Finding]:
    """Flag play-type/flag combinations absent from the committed snapshot.

    A dataset with no registered signature or no committed snapshot is skipped.
    An incomplete signature or a damaged snapshot produces a warning. Rows
    with malformed flags are reported separately from new combinations.

    Args:
        dataset: Registered dataset name.
        frame: The data frame under validation.
        ctx: Check context supplying the domain.

    Returns:
        A list of Finding records; empty when nothing new appears.
    """
    if dataset not in SIGNATURES:
        return []

    def warning(message: str, locator: dict) -> Finding:
        return Finding("combo_drift", Severity.WARN, ctx.domain, dataset, message, locator=locator, needs_judgment=True)

    type_col, snap_flags = SIGNATURES[dataset]
    try:
        snap = load_snapshot(dataset)
        if snap is None:
            return []
        missing = [column for column in (type_col, *snap_flags) if column not in frame.columns]
        if missing:
            return [warning("missing signature columns; comparison skipped", {"missing_columns": missing})]
        frame, damage = _valid_rows(dataset, frame)
    except (OSError, ValueError) as exc:
        return [warning(f"{exc}; combination comparison skipped", {"snapshot": str(snapshot_path(dataset))})]
    findings = []
    if damage:
        findings.append(warning("excluded malformed play signatures from comparison", damage))
    if frame.is_empty():
        return findings

    known = set(snap["combos"])
    labels = {combo.split(_SEP, 1)[0] for combo in known}
    agg = _counts(frame)
    if "game_id" in frame and frame.schema["game_id"].is_integer():
        agg.append(pl.col("game_id").min().alias("example_game_id"))
    observed = frame.with_columns(_signature_expr(type_col, snap_flags)).group_by("_combo").agg(agg)
    new = observed.filter(~pl.col("_combo").is_in(list(known))).sort(["n", "_combo"], descending=[True, False])
    if new.height == 0:
        return findings

    sample = []
    for row in new.head(_SAMPLE_N).to_dicts():
        combo = row.pop("_combo")
        sample.append(
            {
                "combo": combo,
                **row,
                "decoded": _decode(combo, snap_flags),
                "new_type": combo.split(_SEP, 1)[0] not in labels,
            }
        )
    return findings + [
        Finding(
            "combo_drift",
            Severity.WARN,
            ctx.domain,
            dataset,
            f"{new.height} play-type/flag combination(s) not in the committed snapshot "
            f"({int(new.get_column('n').sum())} row(s)) -- new football situation, upstream "
            "vocabulary change, or parser regression",
            locator={"snapshot": str(snapshot_path(dataset)), "known_combos": len(known)},
            metric=float(new.height),
            needs_judgment=True,
            sample=sample,
        )
    ]


def _decode(combo: str, flags: tuple[str, ...]) -> str:
    """Render a signature as 'Play Type: flag_a, flag_b' for human triage."""
    parts = combo.split(_SEP)
    active = [f for f, bit in zip(flags, parts[1:]) if bit == "1"]
    return f"{parts[0]}: " + (", ".join(active) if active else "<no flags>")


def _refresh(dataset: str) -> int:
    from tools.validation.checks._refresh_guard import write_guarded
    from tools.validation.registry import resolve

    frame, _ = resolve(dataset)
    try:
        load_snapshot(dataset)  # Do not overwrite a broken or incompatible inventory.
        snap = build_snapshot(dataset, frame)
        _check_snapshot(dataset, snap)
    except ValueError as exc:
        print(f"refusing to refresh {dataset}: {exc}")
        return 3

    def lost_history(path: tuple[str, ...], old: float, new: float) -> bool:
        return new > old if path[-1] == "first" else new < old

    path = snapshot_path(dataset)
    if rc := write_guarded(path, snap, lost_history, accept_worse=False):
        return rc
    print(f"wrote {path}: {len(snap['combos'])} combos from {snap['n_rows']:,} rows")
    return 0


if __name__ == "__main__":
    import sys

    args = sys.argv[1:]
    if len(args) == 2 and args[0] == "--refresh":
        sys.exit(_refresh(args[1]))
    print(__doc__)
    sys.exit(2)
