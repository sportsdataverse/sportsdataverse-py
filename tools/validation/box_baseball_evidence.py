"""Side and player evidence for weekly NCAA batting examples. No name reassignment."""

from __future__ import annotations

import polars as pl

from tools.validation.checks import boxscore_parity_sources as src


def _lines(frame: pl.DataFrame, example: dict) -> dict[str, int | None]:
    rows = frame.filter((pl.col("game_id") == example["game_id"]) & (pl.col("team_id") == example["team_id"])).select(
        "player_id", "ab"
    )
    if rows["player_id"].null_count() or rows["player_id"].n_unique() != rows.height:
        raise ValueError("ambiguous batting keys")
    return dict(rows.iter_rows())


def _sum(lines: dict) -> int | None:
    return sum(lines.values()) if lines and None not in lines.values() else None


def _candidate(ours: dict, official: dict, player: str | None) -> bool:
    # A single long prefix on just one side is a clue, never a safe join.
    if not player or player in ours or not official.get(player):
        return False
    candidates = [key for key in ours if len(key) >= 10 and player.startswith(key)]
    if len(candidates) != 1:
        return False
    prefix = candidates[0]
    return (
        prefix not in official
        and ours[prefix] == official[player]
        and sum(key.startswith(prefix) for key in official) == 1
    )


def baseball(plays: pl.DataFrame, example: dict, player_pair: tuple) -> dict:
    """Compare available player AB lines within one school and contest, preserving missing values."""
    side = plays.filter(pl.col("batting") == example["team_id"])
    if side.is_empty():
        return {"flags": ["School label absent from raw plays"]}
    ours, official = (_lines(frame, example) for frame in player_pair[:2])
    shared = ours.keys() & official.keys()
    deltas = sorted(ours[k] - official[k] for k in shared if ours[k] is not None and official[k] is not None)
    differences = [d for d in deltas if d]
    flags = []
    if differences:
        flags.append("Shared batter lines disagree on at bats")
    if ours.keys() != official.keys():
        flags.append("Unpaired batter keys")
    if len(shared) != len(deltas) or not ours or not official or None in ours.values() or None in official.values():
        flags.append("Incomplete batting lines")
    possible = _candidate(ours, official, example.get("player_id"))
    if possible:
        flags.append("Possible shortened batter name")
    sac = pl.col("sac_type").fill_null("").str.strip_chars()
    bunt = pl.col("description").fill_null("").str.contains(r"(?i)\bbunt\b")
    ab = src._ncaa_at_bat()
    counts = (
        side.with_columns(description=src._runner_text())
        .select(
            at_bats=ab.sum(),
            sacrifices=(sac != "").sum(),
            unnamed_at_bats=(ab & src._surname(pl.col("batter")).is_null()).sum(),
            bunt_choices=(ab & (pl.col("play_type") == "fielders_choice") & bunt).sum(),
            unknown_types=pl.col("play_type").fill_null("unknown").is_in(["unknown", ""]).sum(),
        )
        .row(0, named=True)
    )
    if counts["bunt_choices"]:
        flags.append("Check bunt choices counted as at bats")
    if counts["unnamed_at_bats"] or counts["unknown_types"]:
        flags.append("Incomplete batter or play evidence")
    return {
        "flags": flags,
        "scope": "school_game_ab",
        **counts,
        "rebuilt_player_ab": _sum(ours),
        "official_player_ab": _sum(official),
        "shared_batters_compared": len(deltas),
        "different_batters": len(differences),
        "rebuilt_minus_official_sample": differences[:5],
        "rebuilt_only_batters": len(ours.keys() - official.keys()),
        "official_only_batters": len(official.keys() - ours.keys()),
        "possible_short_name": possible,
    }
