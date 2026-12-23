"""Matching category expressions on the enriched CFB and NFL play frames.

The processors supply their own play-type vocabularies and decide what
constitutes a try, a live snap, a possession change or a scoring override.
"""

from __future__ import annotations

from collections.abc import Collection

import polars as pl


def fill_start_distance(kickoff_types: Collection[str]) -> pl.Expr:
    """Fill a missing distance only after the league has placed its kicks."""
    needs_spot = pl.col("start.yardsToEndzone").is_null() & ~pl.col("type.text").is_in(kickoff_types)
    yard_line = pl.col("start.yardLine").cast(pl.Int32)
    return (
        pl.when(needs_spot & (pl.col("start.pos_team.id") == pl.col("homeTeamId")))
        .then(100 - yard_line)
        .when(needs_spot & (pl.col("start.pos_team.id") == pl.col("awayTeamId")))
        .then(yard_line)
        .otherwise(pl.col("start.yardsToEndzone"))
        .alias("start.yardsToEndzone")
    )


def units_and_special_teams() -> dict[str, pl.Expr]:
    """Punts take precedence over kickoffs, then field goals, then ordinary snaps."""

    def unit(punt: str, kickoff: str, field_goal: str, default: str) -> pl.Expr:
        return (
            pl.when(pl.col("punt"))
            .then(pl.lit(punt))
            .when(pl.col("kickoff_play"))
            .then(pl.lit(kickoff))
            .when(pl.col("fg_attempt"))
            .then(pl.lit(field_goal))
            .otherwise(pl.lit(default))
        )

    return {
        "pos_unit": unit("Punt Offense", "Kickoff Return", "Field Goal Offense", "Offense"),
        "def_pos_unit": unit("Punt Return", "Kickoff Defense", "Field Goal Defense", "Defense"),
        "lead_play_type": pl.col("type.text").shift(-1),
        "sp": (pl.col("fg_attempt") | pl.col("punt") | pl.col("kickoff_play")).fill_null(False),
    }


def possession_margin(end_change_types: Collection[str]) -> dict[str, pl.Expr]:
    """Normalize the change flag and sign the margin before league-specific corrections."""
    switch = pl.col("type.text").is_in(end_change_types) & (pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
    return {
        "change_of_pos_team": pl.when(pl.col("change_of_poss").is_null())
        .then(False)
        .otherwise(pl.col("change_of_pos_team")),
        "pos_score_diff_end": pl.when(switch | pl.col("downs_turnover"))
        .then(-1 * pl.col("pos_score_diff"))
        .otherwise(pl.col("pos_score_diff")),
    }


def fumble_outcomes() -> dict[str, pl.Expr]:
    """An unknown change of possession supports neither outcome."""
    changed = pl.col("change_of_pos_team")
    fumble = pl.col("fumble_vec")
    return {
        "fumble_lost": (fumble & changed).fill_null(False),
        "fumble_recovered": (fumble & ~changed).fill_null(False),
    }
