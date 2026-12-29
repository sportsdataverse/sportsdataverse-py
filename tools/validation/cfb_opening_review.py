"""Attribute opening Brier changes to the games with and without eligible prices.

Run python -m tools.validation.cfb_opening_review REPLAY.jsonl. The first paired
play of each changed game gets one vote. This is a diagnosis of a historical
selection change, never a substitute for quotes captured before kickoff.
"""

from __future__ import annotations

import argparse
import json
import math
from collections import Counter, defaultdict
from pathlib import Path


def review(path: Path) -> dict:
    seen = set()
    groups: dict[str, list[tuple[float, float]]] = {"eligible": [], "no eligible book": []}
    sources: dict[tuple[str, str], list[tuple[float, float]]] = defaultdict(list)
    skipped: Counter[str] = Counter()
    unscored = []
    needs_quotes = []
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            game = row["game"]
            if not isinstance(game, int) or isinstance(game, bool) or game <= 0 or game in seen:
                raise ValueError(f"Missing or repeated game {game}")
            seen.add(game)
            if not row.get("paired"):
                skipped[row["status"]] += 1
                if row["status"] == "changed":
                    unscored.append({"season": row["season"], "game": game, "reason": row.get("replay_skipped")})
                continue
            opening = row["paired"][0]
            if row["status"] != "changed" or not str(opening["id"]).startswith(str(game)):
                raise ValueError(f"Invalid pair for {game}")
            outcome = row["home_win"]
            p, q = opening["home_wp_before"], opening["new_home_wp"]
            if not isinstance(outcome, bool) or not all(
                isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= 1 for value in (p, q)
            ):
                raise ValueError(f"Invalid home outcome or probability for {game}")
            if row["cohort"] not in {"same book correction", "ambiguous prior", "inferred switch", "no eligible book"}:
                raise ValueError(f"Unknown opening cohort for {game}")
            missing = row["cohort"] == "no eligible book"
            provider, line_type = row.get("provider"), row.get("line_type")
            if missing:
                if provider is not None or line_type is not None:
                    raise ValueError(f"Unexpected source for game without a book: {game}")
                needs_quotes.append({"season": row["season"], "game": game})
            elif not isinstance(provider, str) or not provider.strip() or line_type not in {"current", "close", "open"}:
                raise ValueError(f"Missing or invalid opening source for {game}")
            errors = ((p - outcome) ** 2, (q - outcome) ** 2)
            groups["no eligible book" if missing else "eligible"].append(errors)
            if not missing:
                sources[(provider, line_type)].append(errors)

    pairs = groups["eligible"] + groups["no eligible book"]
    if not pairs:
        raise ValueError("No scored games")

    def summarize(rows: list[tuple[float, float]]) -> dict[str, int | float]:
        if not rows:
            return {"games": 0}
        before = math.fsum(a for a, _ in rows)
        after = math.fsum(b for _, b in rows)
        return {
            "games": len(rows),
            "before": before / len(rows),
            "after": after / len(rows),
            "delta": (after - before) / len(rows),
            "contribution": (after - before) / len(pairs),
        }

    return {
        "changed_games": len(pairs) + len(unscored),
        "changed_unscored": sorted(unscored, key=lambda row: (row["season"], row["game"])),
        "overall": summarize(pairs),
        "eligible_by_source": [
            {"provider": book, "line_type": kind, **summarize(rows)} for (book, kind), rows in sorted(sources.items())
        ],
        "by_availability": {name: summarize(rows) for name, rows in groups.items()},
        "unscored_by_status": dict(skipped),
        "needs_dated_quotes": sorted(needs_quotes, key=lambda item: (item["season"], item["game"])),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("replay", type=Path)
    parser.add_argument("--captures", type=Path, help="Audit trusted pregame receipts for games missing a book")
    parser.add_argument(
        "--schedule", type=Path, help="Independent cfb_schedule_master.parquet for capture verification"
    )
    parser.add_argument("--require-decision", action="store_true", help="Require a dated pregame decision per receipt")
    args = parser.parse_args()
    if args.require_decision and not args.schedule:
        parser.error("--require-decision requires --schedule and --captures")
    if args.schedule and not args.captures:
        parser.error("--schedule requires --captures")
    report = review(args.replay)
    if args.captures:
        import polars as pl

        from tools.validation.cfb_betting_release import receipt_candidates

        schedule = pl.read_parquet(args.schedule) if args.schedule else None
        report["schedule_checked"] = schedule is not None
        report["receipt_audit"] = receipt_candidates(
            report["needs_dated_quotes"], args.captures, schedule=schedule, require_decision=args.require_decision
        )
    print(json.dumps(report, indent=2, allow_nan=False))
    if any(entry["status"] != "candidate" for entry in report.get("receipt_audit", [])):
        raise SystemExit(1)
