"""Verify an extracted weekly game capture against its trusted report, then replay the selected keys offline."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
from pathlib import Path

import polars as pl

from tools.validation import box_capture, box_history, box_report


def _read(path: Path, limit: int, digest: str) -> bytes:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise ValueError("missing or oversized capture file")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit or hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("capture digest mismatch")
    return data


def _same(a: object, b: object) -> bool:
    """Compare typed identities. Python equality alone conflates true, 1 and 1.0."""
    return json.dumps(a, sort_keys=True, allow_nan=False) == json.dumps(b, sort_keys=True, allow_nan=False)


def _load(root: Path, name: str, source: dict, examples: dict, games: list) -> list[pl.DataFrame]:
    tags = box_capture.validate_inputs(name, source["season"], source["inputs"])
    receipt = source.get("capture")
    if not isinstance(receipt, dict) or receipt.get("status") != "captured":
        raise ValueError("no game capture in this report")
    directory = root / tags[0]
    if directory.is_symlink() or receipt.get("manifest") != f"{tags[0]}/manifest.json":
        raise ValueError("unexpected capture directory")
    raw = _read(directory / "manifest.json", box_capture.MAX_MANIFEST_BYTES, receipt["sha256"])
    manifest = box_history._evidence_json(raw)
    expected = {
        "version": 1,
        "source": name,
        "season": source["season"],
        "inputs": source["inputs"],
        "examples": examples,
        "games": games,
    }
    expected.update(
        credit_rules=source["credit_rules"],
        kinds={level: source["levels"][level]["example_kind"] for level in examples},
    )
    files = manifest.pop("files")
    if not _same(expected, manifest) or not _same(receipt["games"], games):
        raise ValueError("capture does not belong to this report")
    if not isinstance(files, list) or len(files) != len(tags):
        raise ValueError("incomplete file list")
    key = "contest_id" if name == "NCAA baseball" else "game_id"
    frames = []
    for tag, entry, parent in zip(tags, files, source["inputs"], strict=True):
        if not isinstance(entry, dict) or entry.get("tag") != tag or entry.get("path") != f"{tag}.parquet":
            raise ValueError("unexpected capture file")
        size, rows = entry["bytes"], entry["rows"]
        if (
            type(size) is not int
            or not 0 < size <= box_capture.MAX_FILE_BYTES
            or type(rows) is not int
            or not 0 < rows <= min(parent["rows"], box_capture.MAX_ROWS)
        ):
            raise ValueError("invalid capture dimensions")
        data = _read(directory / f"{tag}.parquet", size, entry["sha256"])
        if len(data) != size:
            raise ValueError("capture size mismatch")
        frame = pl.read_parquet(io.BytesIO(data), n_rows=rows + 1)
        if frame.height != rows or key not in frame:
            raise ValueError("capture row count or key mismatch")
        ids = frame[key].unique().to_list()
        if len(games) != len(ids) or any(not any(_same(actual, want) for want in games) for actual in ids):
            raise ValueError("capture game mismatch")
        frames.append(frame)
    return frames


def _value(frame: pl.DataFrame, keys: dict, stat: str) -> tuple[bool, int | None]:
    rows = frame.filter(**keys)
    if rows.is_empty():
        return False, None
    if rows.height != 1 or not all(_same(rows[k].item(), v) for k, v in keys.items()):
        raise ValueError("ambiguous or mistyped replay key")
    value = rows[stat].item()
    if value is not None and type(value) is not int:
        raise ValueError("unexpected replay value")
    return True, value


def _coverage(ours: pl.DataFrame, official: pl.DataFrame, keys: list[str], stat: str) -> dict:
    """Separate missing rows from null cells for this game and statistic only."""
    if any(frame.select(keys).is_duplicated().any() for frame in (ours, official)):
        raise ValueError("ambiguous replay game keys")
    missing = official.join(ours.select(keys), on=keys, how="anti")
    extra = ours.join(official.select(keys), on=keys, how="anti")
    return {
        "official_rows": official.height,
        "rebuilt_rows": ours.height,
        "official_only_rows": missing.height,
        "rebuilt_only_rows": extra.height,
        "missing_official_values": official[stat].null_count(),
        "missing_rebuilt_values": ours[stat].null_count(),
        "teams_without_rebuilt_rows": sorted(set(official["team_id"]) - set(ours["team_id"])),
    }


def _compare(pair: tuple, level: str, example: dict, kind: str) -> dict:
    ours, official, stats = pair
    stat = example["stat"]
    keys = {
        k: example[k] for k in (("game_id", "team_id", "player_id") if level == "player" else ("game_id", "team_id"))
    }
    if stat not in stats or any(type(v) not in (str, int) or not str(v).strip() for v in keys.values()):
        raise ValueError("invalid example key or statistic")
    if box_report._key_problem(ours, official, list(keys)):
        raise ValueError("invalid replay keys")
    ours = ours.filter(game_id=keys["game_id"])
    official = official.filter(game_id=keys["game_id"])
    if ours.is_empty() or official.is_empty():
        raise ValueError("missing game or invalid replay keys")
    coverage = _coverage(ours, official, list(keys), stat)
    found, recorded = _value(official, keys, stat)
    if not found or recorded is None or recorded != example["official"]:
        raise ValueError("official value no longer matches report")
    present, value = _value(ours, keys, stat)
    if level == "player" and keys["team_id"] in coverage["teams_without_rebuilt_rows"]:
        status = "missing_team"
    elif not present:
        status = "reproduced" if kind == "missing rebuilt row" else "now_missing"
    elif value is None:
        status = "unknown"
    elif value == recorded:
        status = "matches_official"
    elif kind == "different value" and value == example["rebuilt"]:
        status = "reproduced"
    else:
        status = "changed"
    return {
        "status": status,
        "stat": stat,
        **keys,
        "game_coverage": coverage,
        "official": recorded,
        "original_rebuilt": example["rebuilt"],
        "original_kind": kind,
        "current_rebuilt": value,
        "present": present,
    }


def replay(report: Path, root: Path, name: str) -> dict:
    """Recompute the original examples even when another row is now the most frequent discrepancy."""
    source = box_history._evidence_json(report.read_bytes())["sources"][name]
    return replay_source(source, root, name)


def replay_source(source: dict, root: Path, name: str) -> dict:
    """Replay one selected source from a parsed weekly report."""
    box_history._check_sources({name: source})
    if problem := box_history._input_problem(name, source):
        raise ValueError(problem)
    examples, games = box_capture.examples_for(source)
    if not examples:
        raise ValueError("no selected examples")
    frames = _load(root, name, source, examples, games)
    pairs = box_report.SOURCES[name][1](*frames)
    results = {
        level: _compare(pairs[level], level, example, source["levels"][level]["example_kind"])
        for level, example in examples.items()
    }
    return {
        "source": name,
        "season": source["season"],
        "original_rules": source.get("credit_rules"),
        "current_rules": box_report.credit_rules(name),
        "levels": results,
        "incomplete_levels": sorted(level for level, grade in source["levels"].items() if "error" in grade),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--source", choices=sorted(box_report.SOURCES), required=True)
    args = parser.parse_args(argv)
    try:
        result = replay(args.report, args.directory, args.source)
    except (
        OSError,
        KeyError,
        ValueError,
        TypeError,
        AttributeError,
        OverflowError,
        pl.exceptions.PolarsError,
        pl.exceptions.PanicException,
    ) as exc:
        print(json.dumps({"status": "unverified", "reason": type(exc).__name__}))
        return 2
    if result["incomplete_levels"]:
        status = "incomplete"
    elif any(r["status"] != "reproduced" for r in result["levels"].values()):
        status = "changed"
    elif result["original_rules"] != result["current_rules"]:
        status = "rules_changed"
    else:
        status = "reproduced"
    print(json.dumps({"status": status, **result}, allow_nan=False, sort_keys=True))
    return 0 if status == "reproduced" else 1


if __name__ == "__main__":
    raise SystemExit(main())
