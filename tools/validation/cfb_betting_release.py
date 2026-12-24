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


def verify_response(row: dict, response: dict) -> None:
    """Replay the exact core response used by the processor, before checking capture time."""
    game = row["game_id"]
    items = response.get("items")
    if (
        not isinstance(items, list)
        or not items
        or len(items) != response.get("count")
        or response.get("pageCount") != 1
    ):
        raise ValueError(f"Missing or partial core odds response for {game}")
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get("provider"), dict):
            raise ValueError(f"Invalid provider for {game}")
        ref = urlsplit(str(item.get("$ref")))
        provider = item["provider"].get("id")
        path = f"/v2/sports/football/leagues/college-football/events/{game}/competitions/{game}/odds/{provider}"
        if (
            not provider
            or ref.scheme not in ("https", "http")
            or ref.hostname != "sports.core.api.espn.com"
            or ref.path != path
        ):
            raise ValueError(f"Wrong game or provider in odds response for {game}")
    quote = _pregame_line(items)
    if quote is None:
        raise ValueError(f"No eligible pregame book for {game}")
    spread, total, favorite, period, book = quote
    expected = {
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
    for key, value in expected.items():
        if row.get(key) != value or (isinstance(value, bool) and row[key] is not value):
            raise ValueError(f"Selected {key} differs from captured quote for {game}")


def _instant(raw: object) -> datetime:
    if isinstance(raw, str):
        parsed = datetime.fromisoformat(raw.removesuffix("Z") + "+00:00" if raw.endswith("Z") else raw)
        if parsed.tzinfo is not None:
            return parsed
    raise ValueError("Require timezone-aware observed_at and kickoff on each capture")


def verify_captures(frame: pl.DataFrame, directory: Path) -> None:
    """Require trusted, dated pregame evidence for every staged core row."""
    rows = frame.filter(pl.col("odds_source") == "core_odds_api")
    if not rows.height:
        raise ValueError("No core quotes to verify")
    for row in rows.iter_rows(named=True):
        game = str(row["game_id"])
        if not game.isascii() or not game.isdecimal():
            raise ValueError("Expected numeric game ID")
        capture = json.loads((directory / f"{game}.json").read_bytes())
        if not isinstance(capture, dict) or not isinstance(capture.get("response"), dict):
            raise ValueError(f"Missing processor response for {game}")
        verify_response(row, capture["response"])
        if _instant(capture.get("observed_at")) >= _instant(capture.get("kickoff")):
            raise ValueError(f"Quote was not observed before kickoff for {game}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("seasons", nargs="+", type=int)
    parser.add_argument("--directory", type=Path)
    parser.add_argument(
        "--captures", type=Path, help="Require dated processor responses (see tools/cfb-line-replay.md)"
    )
    args = parser.parse_args()
    failed = False
    for season in args.seasons:
        name = f"betting_{season}.parquet"
        try:
            frame = pl.read_parquet(args.directory / name) if args.directory else load_cfb_betting([season])
            quotes = verify(frame, season)
            if args.captures:
                verify_captures(frame, args.captures)
            print(name, quotes, "core quotes in", frame.height, "games")
        except (ValueError, OSError, pl.exceptions.PolarsError) as exc:
            print(name, "FAILED", exc)
            failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
