"""Torvik schedule decoding and validation for basketball crosswalks."""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Any

import polars as pl

# The 55 positional fields of barttorvik's {year}_super_sked.json, per Torvik's
# documentation (https://adamcwisports.blogspot.com/p/data.html). Transcribed
# verbatim from hoopR::torvik_game_schedule / wehoop::bart_wbb_game_schedule.
SUPER_SKED_FIELDS = [
    "muid", "date", "conmatch", "matchup", "prediction", "ttq", "conf", "venue",
    "team1", "t1oe", "t1de", "t1py", "t1wp", "t1propt",
    "team2", "t2oe", "t2de", "t2py", "t2wp", "t2propt",
    "tpro", "t1qual", "t2qual", "gp", "result", "tempo", "possessions", "t1pts",
    "t2pts", "winner", "loser", "t1adjt", "t2adjt", "t1adjo", "t1adjd", "t2adjo",
    "t2adjd", "gamevalue", "mismatch", "blowout", "t1elite", "t2elite", "ord_date",
    "t1ppp", "t2ppp", "gameppp", "t1rk", "t2rk", "t1gs", "t2gs", "gamestats",
    "overtimes", "t1fun", "t2fun", "results",
]  # fmt: skip


def _sked_value(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, list):
        return ";".join("" if v is None else str(v) for v in value) or None
    return str(value)


def _sked_rows(payload: Any) -> list[dict[str, str | None]]:
    """Keep full-width records in source order, including unknown teams and dates."""
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except (ValueError, RecursionError):
            return []
    if not isinstance(payload, list):
        return []
    return [
        {name: _sked_value(v) for name, v in zip(SUPER_SKED_FIELDS, game, strict=True)}
        for game in payload
        if isinstance(game, list) and len(game) == len(SUPER_SKED_FIELDS)
    ]


def _sked_date(value: str | None) -> date | None:
    if not value:
        return None
    try:
        return datetime.strptime(value, "%m/%d/%y").date()
    except ValueError:
        return None


def check_bart_games(bart_games: pl.DataFrame, season: int) -> pl.DataFrame:
    """Validate a caller-supplied Torvik super schedule before a schedule build uses it.

    A snapshot read back from CSV loses the ``Date`` dtype, and one from another
    season would join against the wrong team crosswalk without an error, so both
    are rejected here instead of producing a wrong crosswalk.

    Args:
        bart_games: A :func:`bart_super_sked` frame (``muid``, ``game_date``,
            ``team1``, ``team2``, ``winner``, ``year``).
        season: The season the crosswalk is being built for.

    Returns:
        ``bart_games`` unchanged.

    Raises:
        ValueError: A column is missing, ``game_date`` is not ``pl.Date``, or a
            row's ``year`` is not ``season``.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import bart_super_sked
            from sportsdataverse._crosswalk_basketball_torvik import check_bart_games
            games = check_bart_games(bart_super_sked("mbb", 2026), 2026)
    """
    missing = [c for c in ("muid", "game_date", "team1", "team2", "winner", "year") if c not in bart_games.columns]
    if missing:
        raise ValueError(f"bart_games is missing {missing}; pass the bart_super_sked() frame")
    if bart_games.schema["game_date"] != pl.Date:
        raise ValueError(f"bart_games.game_date is {bart_games.schema['game_date']}, expected Date")
    years = sorted(set(bart_games["year"].cast(pl.Int64, strict=False).to_list()) - {season})
    if years:
        raise ValueError(f"bart_games holds season(s) {years}, not {season}; the snapshot is stale")
    return bart_games
