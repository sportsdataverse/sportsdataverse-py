"""Capture complete example games from the weekly report's in-memory release frames.

The caller supplies frames in the same order as the checked release receipts. The
parent digests identify those downloads. Only the extracted files are hashed here.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

MAX_FILE_BYTES = 32 * 1024 * 1024
MAX_MANIFEST_BYTES = 64 * 1024
MAX_ROWS = 20_000


def validate_inputs(name: str, season: int, inputs: list[dict]) -> list[str]:
    """Allow only the registered source's exact ordered tags as output names."""
    from tools.validation import box_report

    if name not in box_report.SOURCES or type(season) is not int or not 1000 <= season <= 9999:
        raise ValueError("Unknown capture source or season")
    tags = box_report.SOURCES[name][0]
    if not isinstance(inputs, list) or len(inputs) != len(tags) or not tags:
        raise ValueError("Incomplete capture receipts")
    checked: list[str] = []
    for tag, item in zip(tags, inputs, strict=True):
        if (
            not isinstance(tag, str)
            or tag in checked
            or not re.fullmatch("[a-z][a-z0-9_]*", tag)
            or not isinstance(item, dict)
            or set(item) != {"tag", "name", "size", "digest", "rows"}
            or not isinstance(item["tag"], str)
            or item["tag"] != tag
            or not isinstance(item["name"], str)
            or not re.fullmatch(rf"[A-Za-z0-9][A-Za-z0-9_.-]*_{season}\.parquet", item["name"])
            or not box_report.valid_asset_metadata(item["size"], item["digest"])
            or type(item["rows"]) is not int
            or item["rows"] <= 0
        ):
            raise ValueError("Invalid capture receipt")
        # Never let a consumer mutate the source registry through the return value.
        checked.append(tag)
    return checked


def examples_for(source: dict) -> tuple[dict[str, dict], list[str | int]]:
    """Collect one exact comparison per level and at most two distinct game keys."""
    examples: dict[str, dict] = {}
    games: list[str | int] = []
    for level in ("team", "player"):
        example = source["levels"].get(level, {}).get("example")
        if example is None:
            continue
        keys = {"game_id", "team_id", "stat", "official", "rebuilt"}
        if level == "player":
            keys.add("player_id")
        if not isinstance(example, dict) or set(example) != keys:
            raise ValueError("Invalid capture example")
        kind = source["levels"][level].get("example_kind")
        if (
            not isinstance(example["stat"], str)
            or not example["stat"].strip()
            or type(example["official"]) is not int
            or type(example["rebuilt"]) is not int
            or example["official"] == example["rebuilt"]
            or kind not in ("different value", "missing rebuilt row")
            or (kind == "missing rebuilt row" and example["rebuilt"] != 0)
        ):
            raise ValueError("Invalid capture discrepancy")
        game = example["game_id"]
        if type(game) not in (str, int) or not str(game).strip():
            raise ValueError("Invalid capture game key")
        if games and type(game) is not type(games[0]):
            raise ValueError("Inconsistent capture game keys")
        if game not in games:
            games.append(game)
        examples[level] = example
    return examples, games


def _extract(frame: pl.DataFrame, key: str, games: list[str | int]) -> pl.DataFrame:
    """Bound the selection before materializing it. Preserve key dtype and source order."""
    dtype = frame.schema.get(key)
    if dtype is None or (dtype != pl.String if isinstance(games[0], str) else not dtype.is_integer()):
        raise ValueError("Mismatched capture game key type")
    selected = frame[key] == games[0]
    for game in games[1:]:
        selected = selected | (frame[key] == game)
    if selected.sum() > MAX_ROWS:
        raise ValueError("Capture row limit exceeded")
    part = frame.filter(selected)
    if set(part[key]) != set(games):
        raise ValueError("Missing capture game")
    if part.estimated_size() > MAX_FILE_BYTES:
        raise ValueError("Capture byte limit exceeded")
    return part


def _write_slice(folder: Path, tag: str, part: pl.DataFrame) -> dict:
    path = folder / f"{tag}.parquet"
    part.write_parquet(path)
    size = path.stat().st_size
    if not 0 < size <= MAX_FILE_BYTES:
        raise ValueError("Capture byte limit exceeded")
    return {
        "tag": tag,
        "path": path.name,
        "rows": part.height,
        "bytes": size,
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    }


def _check_levels(name: str, source: dict) -> bool:
    """Return whether this source includes weekly grades as well as selected examples."""
    from tools.validation import box_history

    levels = source.get("levels")
    if (
        "error" in source
        or not isinstance(levels, dict)
        or not levels
        or set(levels) - {"team", "player"}
        or any(not isinstance(grade, dict) for grade in levels.values())
    ):
        raise ValueError("Invalid capture levels")
    # Full weekly grades must obey the same miss, coverage and receipt rules as history.
    # Older example-only extracts do not carry the season-wide counts.
    graded = any(set(grade) - {"example", "example_kind"} for grade in levels.values())
    if graded:
        box_history._check_sources({name: source})
    return graded


def capture(directory: Path, name: str, frames: list[pl.DataFrame], source: dict) -> dict:
    """Publish all game slices and their manifest in one rename, or raise without publishing."""
    from tools.validation import box_history, box_replay, box_report

    graded = _check_levels(name, source)
    levels = source["levels"]
    examples, games = examples_for(source)
    if not games:
        return {"status": "no_examples"}
    current_rules = box_report.credit_rules(name)
    rules = source.get("credit_rules")
    if rules not in (current_rules, "partial-credits-v1"):
        raise ValueError("Unknown capture credit rules")
    inputs = source["inputs"]
    tags = validate_inputs(name, source["season"], inputs)
    metadata = source if graded else {key: source[key] for key in ("inputs", "season", "newest")}
    if box_history._input_problem(name, metadata):
        raise ValueError("Missing, stale or inconsistent capture receipt")
    if len(frames) != len(tags) or any(f.height != item["rows"] for f, item in zip(frames, inputs, strict=True)):
        raise ValueError("Capture frames do not match receipts")
    if ".." in directory.parts or any(path.is_symlink() for path in (directory, *directory.parents)):
        raise ValueError("Unsafe capture directory")
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / tags[0]
    if os.path.lexists(target):
        raise FileExistsError("Capture destination already exists")
    key = "contest_id" if name == "NCAA baseball" else "game_id"
    with TemporaryDirectory(dir=directory) as tmp:
        stage = Path(tmp) / tags[0]
        stage.mkdir()
        slices = [_extract(frame, key, games) for frame in frames]
        # Reuse replay's exact key and official-value checks before publishing. Only a
        # current-rules example must still produce the original discrepancy.
        pairs = box_report.SOURCES[name][1](*slices)
        for level, example in examples.items():
            if level not in pairs:
                raise ValueError("Unsupported capture level")
            result = box_replay._compare(pairs[level], level, example, levels[level]["example_kind"])
            if rules == current_rules and result["status"] != "reproduced":
                raise ValueError(f"Unreproducible {level} capture example")
        files = [_write_slice(stage, tag, part) for tag, part in zip(tags, slices, strict=True)]
        manifest = {
            "version": 1,
            "source": name,
            "season": source["season"],
            "inputs": inputs,
            "credit_rules": source["credit_rules"],
            "kinds": {level: source["levels"][level]["example_kind"] for level in examples},
            "examples": examples,
            "games": games,
            "files": files,
        }
        data = json.dumps(manifest, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()
        if len(data) > MAX_MANIFEST_BYTES:
            raise ValueError("Capture manifest limit exceeded")
        (stage / "manifest.json").write_bytes(data)
        stage.rename(target)
    return {
        "status": "captured",
        "manifest": f"{tags[0]}/manifest.json",
        "sha256": hashlib.sha256(data).hexdigest(),
        "games": games,
    }
