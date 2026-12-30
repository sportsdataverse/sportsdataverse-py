"""Optional, bounded game evidence for examples selected by the weekly grader."""

from __future__ import annotations

import json
import re

import polars as pl

from tools.validation.box_baseball_evidence import baseball
from tools.validation.box_basketball_evidence import basketball
from tools.validation.box_football_evidence import football
from tools.validation.box_hockey_evidence import hockey


def _trace(name: str, plays: pl.DataFrame, pairs: dict, example: dict) -> dict:
    key = "contest_id" if name == "NCAA baseball" else "game_id"
    selected = plays[key] == example["game_id"]
    # Prevent a corrupt constant game key from materializing a season as Python rows.
    if selected.sum() > 10_000:
        return {"flags": ["Too many events for a single game"], "status": "unavailable"}
    game = plays.filter(selected)
    if game.is_empty():
        return {"flags": ["No plays for example game"], "status": "unavailable"}
    if name == "NCAA baseball":
        return baseball(game, example, pairs["player"])
    if name in ("NHL.com", "PWHL"):
        return hockey(game, example, nhl=name == "NHL.com")
    if name == "ESPN NFL players":
        return football(game, example)
    return basketball(game, example)


def attach(name: str, frames: list[pl.DataFrame], pairs: dict, levels: dict) -> None:
    """Enrich examples independently. Neither errors nor missing keys can erase a grade."""
    if name not in ("NBA.com", "WNBA.com", "NHL.com", "PWHL", "NCAA baseball", "ESPN NFL players"):
        return
    for grade in levels.values():
        if not (example := grade.get("example")):
            continue
        try:
            evidence = _trace(name, frames[0], pairs, example)
            flags = evidence["flags"]
            if not isinstance(flags, list) or not all(isinstance(flag, str) for flag in flags):
                raise TypeError("invalid evidence flags")
            json.dumps(evidence, allow_nan=False)
        except (Exception, pl.exceptions.PanicException) as exc:  # noqa: BLE001 -- optional evidence only
            evidence = {"status": "unavailable", "reason": type(exc).__name__, "flags": ["Game evidence unavailable"]}
        grade["evidence"] = evidence


def summary(grade: dict) -> str:
    """Only emit numeric game IDs and short plain-text flags into the job summary."""
    game = str((grade.get("example") or {}).get("game_id", ""))
    label = f"game {game}" if re.fullmatch("[0-9]{1,24}", game) else "example"
    flags = [flag for flag in grade["evidence"]["flags"] if re.fullmatch("[a-zA-Z0-9 /-]{1,90}", flag)]
    return label + " — " + (", ".join(flags) or "see JSON counts")
