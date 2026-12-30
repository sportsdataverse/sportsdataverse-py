"""Verify published college basketball rate and staff assets, strictly offline."""

from __future__ import annotations

import argparse
import hashlib
import json
from importlib import import_module
from pathlib import Path
from unittest.mock import patch

import polars as pl

START = {
    "mbb_adjusted_breakdowns": 2005,
    "wbb_adjusted_breakdowns": 2017,
    "mbb_head_coaches": 2010,
    "wbb_head_coaches": 2011,
    "mbb_assistant_coaches": 2013,
    "wbb_assistant_coaches": 2024,
}


def _check_rates(frame: pl.DataFrame) -> None:
    """Use only within-season comparisons. A release slice may omit higher ranked teams."""
    for name in frame.columns:
        if not name.endswith("_raw"):
            continue
        # eFG gives made threes 1.5 field goals. Adjusted estimates are not observed percentages.
        ceiling = 150 if name.startswith("efg_") else 100
        if not frame[name].is_between(0, ceiling).fill_null(False).all():
            raise ValueError(f"out-of-range raw rate {name}")
        prefix = name.removesuffix("_raw")
        shrunk = pl.col(prefix + "_shrunk")
        rank = pl.col(prefix + "_rank")
        # Compare ordering and ties without treating rank gaps as evidence of missing teams.
        descending = prefix.endswith("_off")
        ordered = shrunk.rank("dense", descending=descending).over("season")
        minimum = shrunk.rank("min", descending=descending).over("season")
        if frame.filter((rank.rank("dense").over("season") != ordered) | (rank < minimum)).height:
            raise ValueError(f"inconsistent release rank {prefix}")


def _check_head(frame: pl.DataFrame) -> None:
    """Shared or unresolved records are coach totals. Never sum them across a team."""
    games, wins, losses = (pl.col(k) for k in ("games", "wins", "losses"))
    # Subtract only nonnegative counts to avoid accepting a wrapped Int64 sum.
    record = (games >= 0) & (wins >= 0) & (losses >= 0) & (games - wins == losses)
    if frame.filter(~record.fill_null(False)).height:
        raise ValueError("inconsistent head coach record")
    start, end, first, last = (pl.col(k) for k in ("start_date", "end_date", "first_game_id", "last_game_id"))
    season_record = pl.col("basis").is_in(["co_head", "unresolved"])
    dated = pl.col("basis").is_in(["season_only", "dated_change", "record_split"])
    no_span = pl.all_horizontal([k.is_null() for k in (start, end, first, last)])
    endpoints = ((games == 1) & (first == last) & (start == end)) | ((games > 1) & (first != last))
    span = (start <= end) & (first > 0) & (last > 0) & endpoints
    if frame.filter(~((season_record & no_span) | (dated & span)).fill_null(False)).height:
        raise ValueError("inconsistent head coach stint")


def _check_assistant(frame: pl.DataFrame) -> None:
    """Check release attribution offline. A live article URL does not identify a revision."""
    revision = pl.col("source_url").str.contains(
        r"^https://en\.wikipedia\.org/(?:w/index\.php\?(?:title=[^&#\s]+&)?oldid=|wiki/Special:PermanentLink/)[1-9][0-9]*$"
    )
    if frame.filter(~(revision & (pl.col("license") == "CC BY-SA 4.0")).fill_null(False)).height:
        raise ValueError("invalid assistant coach revision or license")


def _check_rows(tag: str, frame: pl.DataFrame, first: int, last: int) -> None:
    keys = ["season", "team_id"]
    labels = ["team"]
    if tag.endswith("coaches"):
        labels.append("coach_name")
        if tag.endswith("assistant_coaches"):
            labels.extend(["source_article", "source_url", "license"])
            keys.append("coach_order")
        else:
            keys.append("stint_order")
            labels.append("coach_id")
    if set(frame["season"]) != set(range(first, last + 1)) or frame.is_empty():
        raise ValueError("unexpected season coverage")
    if (
        frame.select(keys).is_duplicated().any()
        or frame.filter(pl.any_horizontal([pl.col(k).is_null() | (pl.col(k) <= 0) for k in keys])).height
    ):
        raise ValueError("duplicate, missing or invalid key")
    if frame.filter(
        pl.any_horizontal([pl.col(k).cast(pl.String).fill_null("").str.strip_chars() == "" for k in labels])
    ).height:
        raise ValueError("missing identity or attribution")
    for name, dtype in frame.schema.items():
        if dtype.is_float() and not frame[name].is_finite().fill_null(False).all():
            raise ValueError(f"invalid rate {name}")
        if name.endswith(("_n", "_rank")) and not (frame[name] > 0).fill_null(False).all():
            raise ValueError(f"invalid count {name}")
    if tag.endswith("breakdowns"):
        _check_rates(frame)
    elif tag.endswith("head_coaches"):
        _check_head(frame)
    else:
        _check_assistant(frame)


def _verify_tag(tag: str, assets: list[dict], directory: Path, through: int) -> dict:
    league = tag.split("_")[0]
    module = import_module(f"sportsdataverse.{league}.{league}_loaders")
    loader = getattr(module, "load_" + tag)
    schema = module._empty_from_schema("loader_schemas:load_" + tag).schema
    seasonal = tag.endswith("breakdowns")
    first = START[tag]
    years = list(range(first, through + 1))
    names = {f"{tag}_{y}.parquet": y for y in years} if seasonal else {tag + ".parquet": first}
    if not years or len(assets) != len(names) or {a["name"] for a in assets} != set(names):
        raise ValueError("missing, duplicate or unexpected asset")
    frames = {}
    prefix = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/" + tag + "/"
    for asset in assets:
        name = asset["name"]
        raw = (directory / tag / name).read_bytes()
        if len(raw) != asset["size"] or "sha256:" + hashlib.sha256(raw).hexdigest() != asset["digest"]:
            raise ValueError(f"{name} size or digest mismatch")
        frame = pl.read_parquet(raw)
        if frame.schema != schema:
            raise ValueError(f"{name} schema mismatch")
        _check_rows(tag, frame, names[name], names[name] if seasonal else through)
        frames[prefix + name] = frame
    expected = pl.concat([frames[prefix + name] for name in names])
    # Exercise the public entry point including a missing partition. Never fall
    # through to the network, even on a malformed generated URL.
    with (
        patch.object(module, "_read_release_parquet", side_effect=frames.get),
        patch.object(module, "cli_warn") as warn,
    ):
        args = {"seasons": years + [through + 1]} if seasonal else {}
        if not loader(**args).equals(expected) or warn.call_count != int(seasonal):
            raise ValueError("loader readback or missing-season warning mismatch")
        if seasonal:
            missing = loader(seasons=[through + 1])
            if missing.height or missing.schema != schema or warn.call_count != 2:
                raise ValueError("invalid missing-season result")
        if not pl.from_pandas(loader(return_as_pandas=True, **args)).equals(expected):
            raise ValueError("pandas readback mismatch")
    return {"files": len(names), "rows": expected.height, "first": first, "last": through}


def assess(assets: list[dict], directory: Path, through: int) -> dict:
    results: dict = {}
    failures: dict = {}
    if not isinstance(assets, list) or any(
        not isinstance(a, dict) or not isinstance(a.get("tag"), str) or a["tag"] not in START for a in assets
    ):
        raise ValueError("expected an inventory of college release assets")
    for tag in START:
        try:
            results[tag] = _verify_tag(tag, [a for a in assets if a["tag"] == tag], directory, through)
        except (ValueError, OSError, KeyError, TypeError, pl.exceptions.PolarsError) as exc:
            failures[tag] = str(exc)
    return {"verified": results, "failures": failures}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--through", type=int, choices=range(2026, 2101), metavar="YEAR", required=True)
    args = parser.parse_args()
    try:
        result = assess(json.loads(args.assets.read_text(encoding="utf-8-sig")), args.directory, args.through)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2))
    return int(bool(result["failures"]))


if __name__ == "__main__":
    raise SystemExit(main())
