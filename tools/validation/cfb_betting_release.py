"""Check the espn_cfb_betting release before rollout. No odds are recomputed.

Run python -m tools.validation.cfb_betting_release 2024 2025 2026
or add --directory DIR for staged betting_{season}.parquet files.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

import polars as pl

from sportsdataverse.cfb import load_cfb_betting
from sportsdataverse.cfb.cfb_pbp import _DEFAULT_TOTAL, _PREGAME_BOOKS, _pregame_line


def verify(frame: pl.DataFrame, season: int) -> int:
    """Require a named pregame quote for each core line and no invented labels elsewhere."""
    if frame.is_empty() or frame["season"].unique().to_list() != [season]:
        raise ValueError(f"Missing or mixed betting release for {season}")
    if frame["game_id"].null_count() or frame["game_id"].n_unique() != frame.height:
        raise ValueError("Missing or duplicate game ID")
    for name in ("odds_source", "odds_provider", "odds_line_type"):
        if frame.schema.get(name) != pl.String:
            raise ValueError(f"Missing or mistyped {name}")
    core = pl.col("odds_source") == "core_odds_api"
    provider = pl.col("odds_provider")
    period = pl.col("odds_line_type")
    valid = (
        pl.col("game_spread_available")
        & pl.col("game_spread").is_finite()
        & provider.str.to_lowercase().is_in(_PREGAME_BOOKS)
        & period.is_in(["close", "current", "open"])
    )
    ok = pl.when(core).then(valid).otherwise(provider.is_null() & period.is_null())
    invalid = frame.filter(pl.col("odds_source").is_null() | ~ok.fill_null(False))
    if invalid.height:
        raise ValueError(
            f"Invalid quote provenance in {invalid.height} games, including {invalid['game_id'].head(5).to_list()}"
        )
    return frame.filter(core).height


def _quote(game: str, response: dict) -> dict:
    """Apply the same response completeness and identity checks as the raw collector."""
    items = response.get("items")
    if (
        not isinstance(items, list)
        or not items
        or any(type(response.get(field)) is not int for field in ("count", "pageIndex", "pageCount"))
        or response.get("pageIndex") != 1
        or len(items) != response.get("count")
        or response.get("pageCount") != 1
    ):
        raise ValueError(f"Missing or partial core odds response for {game}")
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get("provider"), dict):
            raise ValueError(f"Invalid provider for {game}")
        ref = urlsplit(str(item.get("$ref")))
        provider = str(item["provider"].get("id"))
        path = f"/v2/sports/football/leagues/college-football/events/{game}/competitions/{game}/odds/{provider}"
        if (
            not provider.isascii()
            or not provider.isdecimal()
            or ref.scheme not in ("https", "http")
            or ref.hostname != "sports.core.api.espn.com"
            or ref.path != path
        ):
            raise ValueError(f"Wrong game or provider in odds response for {game}")
    json.dumps(response, allow_nan=False)
    quote = _pregame_line(items)
    if quote is None:
        raise ValueError(f"No eligible pregame book for {game}")
    spread, total, favorite, period, book = quote
    return {
        "odds_source": "core_odds_api",
        "odds_provider": book,
        "odds_line_type": period,
        "game_spread": spread,
        "game_spread_available": True,
        "home_favorite": favorite,
        "home_team_spread": spread,
        "over_under": total if total is not None else _DEFAULT_TOTAL,
        "over_under_available": total is not None,
    }


def verify_response(row: dict, response: dict) -> None:
    """Replay the exact core response used by the processor, before checking capture time."""
    game = row["game_id"]
    for key, value in _quote(str(game), response).items():
        if row.get(key) != value or (isinstance(value, bool) and row[key] is not value):
            raise ValueError(f"Selected {key} differs from captured quote for {game}")


def _instant(raw: object) -> datetime:
    if isinstance(raw, str):
        parsed = datetime.fromisoformat(raw.removesuffix("Z") + "+00:00" if raw.endswith("Z") else raw)
        if parsed.tzinfo is not None:
            return parsed
    raise ValueError("Require timezone-aware observed_at, kickoff and any decision timestamp")


def _check_schedule(schedule: pl.DataFrame, game: str, capture: dict) -> None:
    """Cross-check a collector's kickoff against the independent raw schedule master."""
    rows = schedule.filter(pl.col("game_id").cast(pl.String) == game)
    if rows.height != 1:
        raise ValueError(f"Require one schedule entry for {game}, found {rows.height}")
    row = rows.row(0, named=True)
    if row.get("date_valid") is not True or row.get("time_valid") is not True:
        raise ValueError(f"Schedule lacks a confirmed date or time for {game}")
    if _instant(row.get("start_date")) != _instant(capture.get("kickoff")):
        raise ValueError(f"Collector kickoff differs from schedule for {game}")


def _capture(
    directory: Path, game: str, schedule: pl.DataFrame | None = None, *, require_decision: bool = False
) -> dict:
    if not game.isascii() or not game.isdecimal():
        raise ValueError("Expected numeric game ID")
    capture = json.loads((directory / f"{game}.json").read_bytes())
    if not isinstance(capture, dict) or not isinstance(capture.get("response"), dict):
        raise ValueError(f"Missing processor response for {game}")
    observed = _instant(capture.get("observed_at"))
    kickoff = _instant(capture.get("kickoff"))
    if observed >= kickoff:
        raise ValueError(f"Quote was not observed before kickoff for {game}")
    if require_decision and schedule is None:
        raise ValueError("Decision audit requires an independent schedule")
    if require_decision or "decided_at" in capture:
        if not capture.get("decided_at"):
            raise ValueError(f"Missing timezone-aware decision timestamp for {game}")
        if not observed <= _instant(capture.get("decided_at")) < kickoff:
            raise ValueError(f"Decision must follow observation and precede kickoff for {game}")
    if schedule is not None:
        _check_schedule(schedule, game, capture)
    return capture


def receipt_candidates(
    games: list[dict], directory: Path, *, schedule: pl.DataFrame | None = None, require_decision: bool = False
) -> list[dict]:
    """Find dated candidates for a separate replay. Never impute a missing price."""
    if not directory.is_dir():
        raise NotADirectoryError(directory)
    evidence = []
    for key in games:
        game = str(key["game"])
        try:
            capture = _capture(directory, game, schedule, require_decision=require_decision)
            quote = _quote(game, capture["response"])
        except FileNotFoundError:
            evidence.append({**key, "status": "missing"})
        except ValueError as exc:
            evidence.append({**key, "status": "invalid", "reason": str(exc)})
        else:
            evidence.append(
                {
                    **key,
                    "status": "candidate",
                    "observed_at": capture["observed_at"],
                    "kickoff": capture["kickoff"],
                    "decided_at": capture.get("decided_at"),
                    **quote,
                }
            )
    return evidence


def verify_captures(
    frame: pl.DataFrame, directory: Path, *, schedule: pl.DataFrame | None = None, require_decision: bool = False
) -> None:
    """Require trusted, dated pregame evidence for every staged core row."""
    rows = frame.filter(pl.col("odds_source") == "core_odds_api")
    if not rows.height:
        raise ValueError("No core quotes to verify")
    for row in rows.iter_rows(named=True):
        capture = _capture(directory, str(row["game_id"]), schedule, require_decision=require_decision)
        verify_response(row, capture["response"])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("seasons", nargs="+", type=int)
    parser.add_argument("--directory", type=Path)
    parser.add_argument(
        "--captures", type=Path, help="Require dated processor responses (see tools/cfb-line-replay.md)"
    )
    parser.add_argument(
        "--schedule", type=Path, help="Independent cfb_schedule_master.parquet for capture verification"
    )
    parser.add_argument("--require-decision", action="store_true", help="Require a dated pregame decision per receipt")
    args = parser.parse_args()
    if args.require_decision and not args.schedule:
        parser.error("--require-decision requires --schedule and --captures")
    if args.schedule and not args.captures:
        parser.error("--schedule requires --captures")
    schedule = pl.read_parquet(args.schedule) if args.schedule else None
    failed = False
    for season in args.seasons:
        name = f"betting_{season}.parquet"
        try:
            frame = pl.read_parquet(args.directory / name) if args.directory else load_cfb_betting([season])
            quotes = verify(frame, season)
            if args.captures:
                verify_captures(frame, args.captures, schedule=schedule, require_decision=args.require_decision)
            print(name, quotes, "core quotes in", frame.height, "games")
        except (ValueError, OSError, pl.exceptions.PolarsError) as exc:
            print(name, "FAILED", exc)
            failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
