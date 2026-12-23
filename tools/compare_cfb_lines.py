"""Compare historical CFB core market quotes without fetching or publishing data.

Run from the repo with python -m tools.compare_cfb_lines <cfb/betting/json>.
Pass --summaries <cfb/json/raw> to score both lines on matching ESPN games.
Use --details for per-play IDs, values and changes. --report FILE aggregates
home-team calibration by season and by cohort. See cfb-line-replay.md.
Unplayed postponements and cancellations report a skip reason.
One JSON object per matched core capture. Untimed quotes are historical only.
"""

from __future__ import annotations

import argparse
import gzip
import json
from collections import Counter, defaultdict
from copy import deepcopy
from pathlib import Path
from statistics import fmean

import polars as pl

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _book_name, _pregame_line, _quote_number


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
    if processor.odds_source != "injected" or any(getattr(processor, k) != v for k, v in odds.items()):
        raise ValueError(f"Odds override lost for {game}")
    return processor.plays_frame.select("id", "EPA", "wp_before", "home_wp_before")


def _cohort(items: list, prior: dict, provider: str | None) -> tuple[str, list[str]]:
    """Identify switches only when the archived top-level spread and total uniquely identify a book."""
    candidates = sorted(
        {
            _book_name(item)
            for item in items
            if isinstance(item, dict)
            and _book_name(item)
            and _quote_number(item.get("spread")) == prior["gameSpread"]
            and _quote_number(item.get("overUnder")) == prior["overUnder"]
        }
    )
    if not provider:
        return "no eligible book", candidates
    if not prior["gameSpreadAvailable"]:
        return "newly available", candidates
    if len(candidates) != 1:
        return "ambiguous prior", candidates
    return ("same book correction" if candidates[0] == provider else "inferred switch"), candidates


def _paired_plays(before: pl.DataFrame, after: pl.DataFrame, game: int) -> list[dict]:
    if (
        not before.height
        or not before["id"].equals(after["id"], check_dtypes=True)
        or before["id"].null_count()
        or before["id"].n_unique() != before.height
    ):
        raise ValueError(f"Play identity changed or missing for {game}")
    for col in ("EPA", "wp_before", "home_wp_before"):
        if not before[col].is_null().equals(after[col].is_null()):
            raise ValueError(f"{col} availability changed for {game}")
        for frame in (before, after):
            if frame[col].null_count() == frame.height or not frame[col].is_finite().all():
                raise ValueError(f"Non-finite {col} in {game}")
    return before.with_columns(
        (after["EPA"] - before["EPA"]).alias("delta_epa"),
        (after["wp_before"] - before["wp_before"]).alias("delta_wp"),
        after["home_wp_before"].alias("new_home_wp"),
    ).to_dicts()


def _summary_path(directory: Path, game: int) -> Path | None:
    for name in (f"summary_{game}", str(game)):
        for suffix in (".json", ".json.gz"):
            path = directory / (name + suffix)
            if path.is_file():
                return path
    return None


def compare(capture: dict, summaries: Path | None = None, *, details: bool = False) -> dict | None:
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
        old_home_favorite=prior["homeFavorite"],
        old_spread_available=prior["gameSpreadAvailable"],
        new_home_favorite=new["homeFavorite"],
        default_spread=quote is None,
        default_total=total is None,
    )
    if changed and summaries is not None:
        row["cohort"], row["prior_candidates"] = _cohort(items, prior, book)
        summary = _summary_path(summaries, game)
        if summary is None:
            return {**row, "replay_skipped": "missing summary"}
        data = _read_summary(summary)
        competition = ((data.get("header") or {}).get("competitions") or [{}])[0]
        status = (competition.get("status") or {}).get("type") or {}
        if "id" in competition and int(competition["id"]) != game:
            raise ValueError(f"Wrong summary for {game}")
        if status.get("completed") is not True or not data.get("drives"):
            return {
                **row,
                "replay_skipped": status.get("name", "unknown status")
                if not status.get("completed")
                else "missing drives",
            }
        if "id" not in competition or len(competition["competitors"]) != 2:
            raise ValueError(f"Incomplete summary for {game}")
        scores = {team["homeAway"]: int(team["score"]) for team in competition["competitors"]}
        if scores["home"] == scores["away"]:
            return {**row, "replay_skipped": "tie"}
        row["home_win"] = scores["home"] > scores["away"]
        # Processing annotates the summary in place. Start each run from the original.
        before = _score(deepcopy(data), game, prior)
        after = _score(data, game, new)
        paired = _paired_plays(before, after, game)
        row["plays"] = before.height
        for col in ("EPA", "wp_before"):
            row[f"max_abs_{col}"] = (after[col] - before[col]).abs().max()
        if details:
            row["paired"] = paired
    return row


def _calibration(rows: list[dict]) -> dict:
    """Game-weighted calibration at the first pre-play estimate. Archived quotes can be untimed."""
    if not rows:
        return {"games": 0}
    first = [r["paired"][0] for r in rows]
    if any(p["home_wp_before"] is None or p["new_home_wp"] is None for p in first):
        raise ValueError("Missing first home probability")
    wins = [r["home_win"] for r in rows]
    result = {
        "games": len(rows),
        "plays": sum(r["plays"] for r in rows),
        "home_win_rate": fmean(wins),
        "max_abs_EPA": max(r["max_abs_EPA"] for r in rows),
        "max_abs_wp_before": max(r["max_abs_wp_before"] for r in rows),
        "default_spreads": sum(r["default_spread"] for r in rows),
        "default_totals": sum(r["default_total"] for r in rows),
    }
    for label, field in (("prior", "home_wp_before"), ("selected", "new_home_wp")):
        values = [p[field] for p in first]
        result[label] = {
            "mean": fmean(values),
            "calibration_bias": fmean(values) - fmean(wins),
            "brier": fmean((p - y) ** 2 for p, y in zip(values, wins, strict=True)),
        }
    return result


def report(rows: list[dict]) -> dict:
    """Count every exclusion and stratify only games with a matched replay."""
    if len({r["game"] for r in rows}) != len(rows):
        raise ValueError("Duplicate game in comparison")
    cohorts = defaultdict(list)
    seasons = defaultdict(list)
    by_season = defaultdict(list)
    played = []
    skipped: Counter[str] = Counter()
    for row in rows:
        if row["status"] != "changed":
            continue
        if "replay_skipped" in row:
            skipped[row["replay_skipped"]] += 1
            continue
        if not row.get("paired") or len(row["paired"]) != row.get("plays"):
            raise ValueError(f"Incomplete replay for {row['game']}")
        played.append(row)
        cohorts[row["cohort"]].append(row)
        seasons[str(row["season"])].append(row)
        by_season[f"{row['season']} / {row['cohort']}"].append(row)
    return {
        "captures": dict(Counter(r["status"] for r in rows)),
        "skipped": dict(skipped),
        "overall": _calibration(played),
        "cohorts": {k: _calibration(v) for k, v in sorted(cohorts.items())},
        "seasons": {k: _calibration(v) for k, v in sorted(seasons.items())},
        "season_cohorts": {k: _calibration(v) for k, v in sorted(by_season.items())},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--summaries", type=Path)
    parser.add_argument("--details", action="store_true")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    if (args.details or args.report) and not args.summaries:
        parser.error("--details and --report require --summaries")
    rows = []
    if not args.directory.is_dir() or (args.summaries is not None and not args.summaries.is_dir()):
        parser.error("supply existing capture directories")
    for path in sorted(args.directory.glob("*.json")):
        row = compare(json.loads(path.read_bytes()), args.summaries, details=args.details or bool(args.report))
        if row is not None:
            if args.report:
                rows.append(row)
            emitted = row if args.details else {k: v for k, v in row.items() if k != "paired"}
            print(json.dumps(emitted, allow_nan=False))
    if args.report:
        result = report(rows)
        with args.report.open("x", encoding="utf8") as output:
            json.dump(result, output, indent=2, allow_nan=False)
            output.write("\n")


if __name__ == "__main__":
    main()
