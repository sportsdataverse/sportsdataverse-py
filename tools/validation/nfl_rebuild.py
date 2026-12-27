"""Record the NFL producer's installed revision and review differences between two season files.

Run ``python -m tools.validation.nfl_rebuild --help`` with the producer's
interpreter. A release stamp abbreviates the sdv-py revision to eight
characters. Only a capture from the actual build environment records the
full pin. This tool never fetches, writes or republishes release data.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from importlib import metadata
from io import BytesIO
from pathlib import Path
from typing import Any

import polars as pl

_KEYS = ["game_id", "play_id"]
_PUNT = "sportsdataverse/nfl/models/punt_data.parquet"
# These are the only punt-table bytes with the 606-play sample exceptions.
_APPROVED_PUNT = "1325157d400287936768171243565cbf4d00aa084511e5ad17f1c3248d75bb3c"

# polars panics on some damaged files, and a panic is not an Exception
_BAD_INPUT = (
    ValueError,
    OSError,
    metadata.PackageNotFoundError,
    pl.exceptions.PolarsError,
    pl.exceptions.PanicException,
)


def _stamp(pins: Any) -> str:
    if not isinstance(pins, dict):
        raise ValueError("Expected a pin record")
    for key in ("sdv_py", "producer", "raw"):
        if not isinstance(pins.get(key), str) or not re.fullmatch(r"[0-9a-f]{40}", pins[key]):
            raise ValueError(f"Expected a full Git revision for {key}")
    if pins.get("punt_sha256") != _APPROVED_PUNT:
        raise ValueError("Review the 606-play punt limits before evaluating a new table")
    rev = pins.get("schema_rev")
    if type(rev) is not int or rev < 1:
        raise ValueError("Expected a positive schema revision")
    if not isinstance(pins.get("version"), str) or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)+", pins["version"]):
        raise ValueError("Missing or unsupported installed version")
    return f"{pins['version']}+{pins['sdv_py'][:8]}.{rev}"


def capture(producer: str, raw: str, schema_rev: int) -> dict[str, Any]:
    """Read PEP 610 provenance from the installed wheel rather than resolving a moving branch."""
    dist = metadata.distribution("sportsdataverse")
    direct = json.loads(dist.read_text("direct_url.json") or "{}")
    vcs = direct.get("vcs_info", {})
    if vcs.get("vcs") != "git" or direct.get("url", "").removesuffix(".git") != (
        "https://github.com/sportsdataverse/sportsdataverse-py"
    ):
        raise ValueError("Expected the producer's Git installation of sportsdataverse")
    pins = {
        "sdv_py": vcs.get("commit_id"),
        "version": dist.version,
        "schema_rev": schema_rev,
        "producer": producer,
        "raw": raw,
        "punt_sha256": hashlib.sha256(Path(str(dist.locate_file(_PUNT))).read_bytes()).hexdigest(),
    }
    pins["processing_version"] = _stamp(pins)
    return pins


def _positions(frame: pl.DataFrame) -> dict[tuple[str, int], int]:
    keys = frame.select(_KEYS)
    if any(keys.null_count().row(0)) or keys.is_duplicated().any():
        raise ValueError("Missing or repeated game_id/play_id")
    return {key: pos for pos, key in enumerate(keys.iter_rows())}


def play_differences(before: pl.DataFrame, after: pl.DataFrame) -> list[dict[str, Any]]:
    """Compare all columns by play key, recording order changes independently of value changes."""
    if list(before.schema.items()) != list(after.schema.items()):
        raise ValueError("Column order, names or types differ. Review the schema before comparing plays.")
    old = _positions(before)
    new = _positions(after)
    shared = [key for key in old if key in new]
    old_rows = [old[key] for key in shared]
    new_rows = [new[key] for key in shared]
    changed: dict[int, dict[str, list[str]]] = {}
    # Compare one column at a time so two wide season files need no full-width join.
    for col in before.columns:
        left = before[col].gather(old_rows)
        right = after[col].gather(new_rows)
        differs = left.ne_missing(right)
        if left.dtype.is_float():
            differs |= (1 / left).ne_missing(1 / right)  # -0.0 equals 0.0, their reciprocals don't
        for i in differs.arg_true():
            # A list cell comes back as a Series, whose repr leaves out the middle.
            changed.setdefault(i, {})[col] = [
                repr(v.to_list() if isinstance(v, pl.Series) else v) for v in (left[i], right[i])
            ]
    rows = []
    for i, key in enumerate(shared):
        if i in changed or old[key] != new[key]:
            rows.append(
                dict(game_id=key[0], play_id=key[1], before=old[key], after=new[key], changes=changed.get(i, {}))
            )
    for key in sorted(old.keys() ^ new.keys()):
        rows.append(dict(game_id=key[0], play_id=key[1], before=old.get(key), after=new.get(key)))
    return rows


def compare(before: Path, after: Path, stamp: str) -> dict[str, Any]:
    """Compare one rebuilt season against its predecessor and reject stale or mixed inputs."""
    if not stamp:
        raise ValueError("A processing stamp is required")
    # One read per file: the digest, metadata and rows describe the same bytes even if the file is replaced meanwhile.
    old, new = before.read_bytes(), after.read_bytes()
    left_meta, right_meta = (pl.read_parquet_metadata(BytesIO(data)) for data in (old, new))
    if right_meta.get("processing_version") != stamp:
        raise ValueError(f"Candidate is not stamped {stamp}")
    season = right_meta.get("season")
    if not season or season != left_meta.get("season") or not left_meta.get("processing_version"):
        raise ValueError("Expected two stamped releases of the same season")
    left, right = pl.read_parquet(BytesIO(old)), pl.read_parquet(BytesIO(new))
    if any(frame["season"].unique().to_list() != [int(season)] for frame in (left, right)):
        raise ValueError("Missing rows or season values inconsistent with the metadata")
    return {
        "after_stamp": stamp,
        "season": int(season),
        "before_stamp": left_meta["processing_version"],
        "before_sha256": hashlib.sha256(old).hexdigest(),
        "after_sha256": hashlib.sha256(new).hexdigest(),
        "row_counts": [left.height, right.height],
        "plays": play_differences(left, right),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True, dest="command")
    pin = commands.add_parser("pin", help="Capture from the producer's active environment before processing")
    pin.add_argument("--producer", required=True, help="Full nfl-data revision")
    pin.add_argument("--raw", required=True, help="Full nfl-raw revision")
    pin.add_argument("--schema-rev", type=int, required=True)
    diff = commands.add_parser("compare", help="Review one season with the previously captured pins")
    diff.add_argument("pins", type=Path)
    diff.add_argument("before", type=Path)
    diff.add_argument("after", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "pin":
            print(json.dumps(capture(args.producer, args.raw, args.schema_rev), indent=2))
            return 0
        pins = json.loads(args.pins.read_text(encoding="utf-8-sig"))
        stamp = _stamp(pins)
        if pins.get("processing_version") != stamp:
            raise ValueError("Inconsistent pin record")
        report = {"pins": pins, **compare(args.before, args.after, stamp)}
    except _BAD_INPUT as exc:
        parser.error(str(exc))  # exit 2: 1 means that plays differ
    print(json.dumps(report, indent=2))
    return int(bool(report["plays"]))


if __name__ == "__main__":
    raise SystemExit(main())
