"""Compare historical CFB core market quotes without fetching or publishing data.

Run from the repo with python -m tools.compare_cfb_lines <cfb/betting/json>.
Pass --summaries tests/cfb/fixtures to score both lines on matching ESPN games.
Unplayed postponements and cancellations report a skip reason.
One JSON object per matched core capture. Untimed quotes are historical only.
"""

from __future__ import annotations

import argparse
import gzip
import json
from pathlib import Path

import polars as pl

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _pregame_line


def _read_summary(path: Path) -> dict:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf8") as stream:
        return json.load(stream)


def _score(summary: dict, game: int, odds: dict) -> pl.DataFrame:
    processor = CFBPlayProcess(gameId=game, join_participants=False, odds_override=odds)
    processor.espn_cfb_pbp(summary=summary)
    processor.run_processing_pipeline()
    if processor.plays_frame is None:
        raise ValueError(f"No processed plays for {game}")
    return processor.plays_frame.select("id", "EPA", "wp_before")


def compare(capture: dict, summaries: Path | None = None) -> dict | None:
    """Compare recorded core outputs to the selected quote on identical raw data."""
    if capture.get("odds_source") != "core_odds_api":
        return None
    items = (capture.get("odds_full") or {}).get("items")
    game = int(capture["game_id"])
    row = {"game": game, "season": capture["season"], "old": capture["game_spread"]}
    if not items:
        return {**row, "status": "missing capture"}
    quote = _pregame_line(items)
    spread, total, favorite, kind, book = quote or (2.5, None, True, None, None)
    prior = {
        "gameSpread": capture["game_spread"],
        "homeFavorite": capture["home_favorite"],
        "gameSpreadAvailable": capture["game_spread_available"],
        "overUnder": capture["over_under"],
    }
    new = {
        "gameSpread": spread,
        "homeFavorite": favorite,
        "gameSpreadAvailable": quote is not None,
        "overUnder": total if total is not None else 55.5,
        "overUnderAvailable": total is not None,
    }
    changed = any(value != new[key] for key, value in prior.items())
    row.update(
        status="changed" if changed else "same",
        spread=spread if quote else None,
        provider=book,
        line_type=kind,
        total=total,
        old_total=prior["overUnder"],
    )
    if changed and summaries is not None:
        summary = next(
            (p for suffix in (".json", ".json.gz") if (p := summaries / f"summary_{game}{suffix}").is_file()), None
        )
        if summary:
            data = _read_summary(summary)
            competitions = (data.get("header") or {}).get("competitions") or [{}]
            status = ((competitions[0].get("status") or {}).get("type") or {}).get("name")
            if not data.get("drives") and status in {"STATUS_POSTPONED", "STATUS_CANCELED", "STATUS_CANCELLED"}:
                return {**row, "replay_skipped": status}
            # Processing annotates the summary in place. Start each run from the original.
            before = _score(data, game, prior)
            after = _score(_read_summary(summary), game, new)
            if not before["id"].equals(after["id"]):
                raise ValueError(f"Play identity changed for {game}")
            row["plays"] = before.height
            for col in ("EPA", "wp_before"):
                if not before[col].is_null().equals(after[col].is_null()):
                    raise ValueError(f"{col} availability changed for {game}")
                row[f"max_abs_{col}"] = (after[col] - before[col]).abs().max()
    return row


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--summaries", type=Path)
    args = parser.parse_args()
    if not args.directory.is_dir() or (args.summaries is not None and not args.summaries.is_dir()):
        parser.error("supply existing capture directories")
    for path in sorted(args.directory.glob("*.json")):
        row = compare(json.loads(path.read_bytes()), args.summaries)
        if row is not None:
            print(json.dumps(row, allow_nan=False))


if __name__ == "__main__":
    main()
