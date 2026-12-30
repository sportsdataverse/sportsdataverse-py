"""Compare pre-linked MLB game captures without dropping absent source fields.

Run python -m tools.validation.diamond_review GAME.json.gz on a JSON object
containing mlb, espn and yahoo provider payloads for one independently linked
game. Optional statcast rows are audited against the same official box. The scorecard reports evidence, never selects a winning provider.
"""

from __future__ import annotations

import argparse
import gzip
import json
import zlib
from collections.abc import Callable
from pathlib import Path
from typing import Any

import polars as pl

from tools.validation.checks import boxscore_parity_mlb_milb as box

_MLB = (*box.MLB_BATTING, "e")
_SOURCES: dict[str, tuple[str, Callable[[dict[str, Any]], box.Lines], tuple[str, ...]]] = {
    "official": ("mlb", box.feed_box_lines, _MLB),
    "plays": ("mlb", box.feed_lines, _MLB),
    "espn": ("espn", box.espn_box_lines, tuple(box.ESPN_BATTING)),
    "yahoo": ("yahoo", box.yahoo_box_lines, ("r", "h", "e")),
}


def _savant(
    rows: Any, pk: int | None, official: box.Lines, failures: dict[str, str]
) -> list[tuple[str, str, int, int]]:
    """Reconcile terminal pitches without folding them into the four-provider denominator."""
    if not isinstance(rows, list) or not rows or not all(isinstance(row, dict) for row in rows):
        failures["statcast"] = "invalid_payload"
        return []
    if any("game_pk" in row for row in rows) and any(
        type(row.get("game_pk")) is not int or row["game_pk"] != pk for row in rows
    ):
        failures["statcast"] = "wrong_game"
        return []
    if any(type(row.get(key)) is not int for row in rows for key in ("at_bat_number", "pitch_number")):
        failures["statcast"] = "invalid_order"
        return []
    try:
        pitches = pl.DataFrame(rows, infer_schema_length=None)
        totals = box.statcast_lines(pitches)
        if pitches["inning_topbot"].n_unique() != 2:
            failures["statcast"] = "missing_half"
            return []
        if pitches["at_bat_number"].n_unique() != pitches["at_bat_number"].max():
            failures["statcast"] = "missing_at_bat"
        compared = box.compare_lines(totals, official)
    except (KeyError, TypeError, ValueError, OverflowError, pl.exceptions.PolarsError) as exc:
        failures["statcast"] = type(exc).__name__
        return []
    if len(compared) != 18:
        failures["statcast_box"] = "incomplete"
    if any(left != right for _, _, left, right in compared):
        failures["statcast_box"] = "conflict"
    return compared


def review(game: dict[str, Any]) -> dict[str, Any]:
    """Report every required count, incomplete feed and disagreement by side."""
    lines: dict[str, box.Lines] = {}
    failures = {}
    for source, (provider, reader, _) in _SOURCES.items():
        if not isinstance(game.get(provider), dict):
            failures[source] = "missing_payload"
            continue
        try:
            lines[source] = reader(game[provider])
        except (
            AttributeError,
            KeyError,
            IndexError,
            TypeError,
            ValueError,
            OverflowError,
            pl.exceptions.PolarsError,
        ) as exc:
            failures[source] = type(exc).__name__
    # The play reader also serves isolated runner and fielding examples.
    # A whole-game comparison needs actual plate appearances for both sides.
    if "plays" in lines:
        for side in ("away", "home"):
            if not lines["plays"][side]["pa"]:
                lines["plays"][side] = {k: v for k, v in lines["plays"][side].items() if k == "e"}
                other = "home" if side == "away" else "away"
                lines["plays"][other].pop("e", None)
                failures[f"plays_{side}"] = "no_plate_appearances"
    mlb = game.get("mlb")
    pk = mlb.get("gamePk") if isinstance(mlb, dict) else None
    if not isinstance(pk, int) or isinstance(pk, bool) or pk <= 0:
        failures["game_pk"] = "invalid"
        pk = None
    rows: list[dict[str, Any]] = []
    for side in ("away", "home"):
        for stat in _MLB:
            values = {
                s: lines.get(s, {}).get(side, {}).get(stat) for s, (_, _, fields) in _SOURCES.items() if stat in fields
            }
            missing = [s for s, v in values.items() if v is None]
            conflict = len({v for v in values.values() if v is not None}) > 1
            rows.append({"side": side, "stat": stat, "values": values, "missing": missing, "conflict": conflict})
    statcast = _savant(game["statcast"], pk, lines.get("official", {}), failures) if "statcast" in game else None
    unknown = sum(len(r["missing"]) for r in rows)
    conflicts = sum(r["conflict"] for r in rows)
    return {
        "game_pk": pk,
        "statcast": statcast,
        "status": "review" if failures or unknown or conflicts else "clean",
        "missing_counts": unknown,
        "conflicts": conflicts,
        "failures": failures,
        "rows": rows,
    }


def main(argv: list[str] | None = None) -> int:
    """Write the scorecard and exit 0 on agreement, 1 for review or 2 on invalid input."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    args = parser.parse_args(argv)
    try:
        raw = args.capture.read_bytes()
        game = json.loads(gzip.decompress(raw) if raw.startswith(b"\x1f\x8b") else raw)
        if not isinstance(game, dict):
            raise ValueError("expected one capture object")
        output = review(game)
        print(json.dumps(output, allow_nan=False))
    except (OSError, EOFError, ValueError, zlib.error) as exc:
        parser.error(str(exc))
    return int(output["status"] != "clean")


if __name__ == "__main__":
    raise SystemExit(main())
