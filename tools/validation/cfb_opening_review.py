"""Attribute opening Brier changes to the games with and without eligible prices.

Run python -m tools.validation.cfb_opening_review REPLAY.jsonl. The first paired
play of each changed game gets one vote. This is a diagnosis of a historical
selection change, never a substitute for quotes captured before kickoff.
"""

from __future__ import annotations

import argparse
import json
import math
from collections import Counter
from pathlib import Path


def review(path: Path) -> dict:
    seen = set()
    groups: dict[str, list[tuple[float, float]]] = {"eligible": [], "no eligible book": []}
    skipped: Counter[str] = Counter()
    needs_quotes = []
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            game = row["game"]
            if not isinstance(game, int) or game in seen:
                raise ValueError(f"Missing or repeated game {game}")
            seen.add(game)
            if not row.get("paired"):
                skipped[row["status"]] += 1
                continue
            opening = row["paired"][0]
            if row["status"] != "changed" or not str(opening["id"]).startswith(str(game)):
                raise ValueError(f"Invalid pair for {game}")
            outcome = row["home_win"]
            p, q = opening["home_wp_before"], opening["new_home_wp"]
            if not isinstance(outcome, bool) or not (0 <= p <= 1 and 0 <= q <= 1):
                raise ValueError(f"Invalid home outcome or probability for {game}")
            missing = row["cohort"] == "no eligible book"
            if missing:
                needs_quotes.append({"season": row["season"], "game": game})
            groups["no eligible book" if missing else "eligible"].append(((p - outcome) ** 2, (q - outcome) ** 2))

    pairs = groups["eligible"] + groups["no eligible book"]
    if not pairs:
        raise ValueError("No scored games")

    def summarize(rows):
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
        "overall": summarize(pairs),
        "by_availability": {name: summarize(rows) for name, rows in groups.items()},
        "unscored_by_status": dict(skipped),
        "needs_dated_quotes": sorted(needs_quotes, key=lambda item: (item["season"], item["game"])),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("replay", type=Path)
    print(json.dumps(review(parser.parse_args().replay), indent=2, allow_nan=False))
