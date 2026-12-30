"""Game-local evidence behind weekly NHL and PWHL box differences."""

from __future__ import annotations

import polars as pl

from tools.validation.checks import boxscore_parity_sources as src

c = pl.col


def _events(plays: pl.DataFrame, nhl: bool) -> pl.DataFrame:
    """Keep shootout attempts distinct from credited goals and ordinary shots."""
    if nhl:
        event, period = c("event_type"), c("period_type")
        side = c("event_team_abbr").cast(pl.String)
        return plays.select(
            side=pl.when(side.str.strip_chars() != "").then(side),
            scorer=src._hockey_number(plays, "event_player_1_id"),
            goal=(event == "GOAL") & (period != "SHOOTOUT"),
            overtime=period == "OVERTIME",
            unknown_period=(event == "GOAL") & ~period.is_in(["REGULAR", "OVERTIME", "SHOOTOUT"]).fill_null(False),
            attempt=(period == "SHOOTOUT") & event.is_in(["SHOT", "GOAL", "MISSED_SHOT"]),
            converted=event == "GOAL",
        )
    home, away = src._hockey_number(plays, "home_team_id"), src._hockey_number(plays, "away_team_id")
    side = (
        pl.when(c("team_id").is_null())
        .then(src._hockey_number(plays, "player_team_id"))
        .otherwise(src._hockey_number(plays, "team_id"))
    )
    matchup = home.is_not_null() & away.is_not_null() & (home != away)
    period = c("period_of_game").cast(pl.String) if "period_of_game" in plays else pl.lit(None, dtype=pl.String)
    regular = period.is_in(["1", "2", "3"])
    overtime = period.str.contains(r"^(?:OT[0-9]*|[4-9])$")
    return plays.select(
        # pwhl_box retains direct scoring credits even if the matchup is incomplete.
        side=pl.when(~matchup | (side == home) | (side == away)).then(side),
        matchup=matchup,
        scorer=src._hockey_number(plays, "player_id"),
        goal=c("event") == "goal",
        overtime=overtime,
        unknown_period=(c("event") == "goal") & ~(regular | overtime).fill_null(False),
        attempt=c("event") == "shootout",
        converted=c("goal") if plays.schema.get("goal") == pl.Boolean else pl.lit(None, dtype=pl.Boolean),
    )


def _blocks(plays: pl.DataFrame, example: dict, nhl: bool, flags: list[str]) -> dict:
    """Locate this player's block rows across the game, including those left unassigned."""
    player, team = example["player_id"], example["team_id"]
    if nhl:
        events = plays.filter(
            (c("event_type") == "BLOCKED_SHOT") & (src._hockey_number(plays, "event_player_2_id") == player)
        )
        side = events.filter(c("event_team_abbr") == team)
        eligible = side.filter(c("period_type") != "SHOOTOUT")
        counted = eligible.filter(c("reason").fill_null("blocked") == "blocked")
        if side.height != counted.height:
            flags.append("Block rows excluded by period or reason")
        return {
            "game_block_rows": events.height,
            "side_raw_block_rows": side.height,
            "side_excluded_period_rows": side.height - eligible.height,
            "side_excluded_reason_rows": eligible.height - counted.height,
            "side_credited_blocks": counted.height,
        }
    blocks = plays.filter((c("event") == "blocked_shot") & (src._hockey_number(plays, "player_two_id") == player))
    shooters = plays.filter(
        c("event").is_in(["goal", "shot", "penaltyshot"]) & (src._hockey_number(plays, "player_id") == player)
    )
    sides = _events(shooters, False).filter(c("matchup"))["side"].drop_nulls().n_unique()
    invalid_matchup = _events(blocks, False).filter(~c("matchup")).height
    if invalid_matchup:
        flags.append("Missing or invalid matchup on block rows")
    if blocks.height and sides == 0:
        flags.append("No independent shooting side for this blocker")
    if blocks.height and sides > 1:
        flags.append("Conflicting shooting sides for this blocker")
    _, credits = src.pwhl_box(plays)
    rows = credits.filter(c("player_id") == player)
    if rows.filter(c("team_id").is_null())["blocked_shots"].sum():
        flags.append("Unassigned block credits")
    return {
        "game_block_rows": blocks.height,
        "game_block_rows_invalid_matchup": invalid_matchup,
        "independent_shooting_sides": sides,
        "side_credited_blocks": rows.filter(c("team_id") == team)["blocked_shots"].sum(),
        "unassigned_blocks": rows.filter(c("team_id").is_null())["blocked_shots"].sum(),
    }


def hockey(plays: pl.DataFrame, example: dict, *, nhl: bool) -> dict:
    """Summarize observed rows for one team and, when available, a specific skater."""
    if plays.is_empty() or set(plays["game_id"]) != {example["game_id"]}:
        raise ValueError("Expected one matching hockey game")
    team = example["team_id"]
    flags: list[str] = []
    rows = _events(plays, nhl)
    goals = rows.filter(c("goal"))
    side = goals.filter(c("side") == team)
    attempts = rows.filter(c("attempt"))
    ours = attempts.filter(c("side") == team)
    opponents = attempts.filter(c("side") != team)
    unknown_team = rows.filter((c("attempt") | c("goal") | c("unknown_period")) & c("side").is_null()).height
    report: dict = {
        "scope": "game_and_team",
        "flags": flags,
        "side_goals": side.height,
        "side_overtime_goals": side.filter(c("overtime")).height,
        "side_goals_without_scorer": side["scorer"].null_count(),
        "game_goals_unknown_period": rows.filter(c("unknown_period")).height,
        "game_scoring_rows_unknown_side": unknown_team,
        "side_shootout_attempts": ours.height,
        "side_shootout_conversions": ours.filter(c("converted")).height,
        "other_sides_shootout_attempts": opponents.height,
        "other_sides_shootout_conversions": opponents.filter(c("converted")).height,
        "game_unknown_shootout_outcomes": attempts["converted"].null_count(),
    }
    if not nhl:
        invalid_matchup = rows.filter((c("goal") | c("attempt")) & ~c("matchup")).height
        report["game_scoring_rows_invalid_matchup"] = invalid_matchup
        if invalid_matchup:
            flags.append("Missing or invalid matchup on scoring rows")
    if unknown_team or report["game_goals_unknown_period"]:
        flags.append("Incomplete scoring side or period")
    if report["game_unknown_shootout_outcomes"]:
        flags.append("Unknown shootout outcomes")
    if report["side_goals_without_scorer"] and example["stat"] == "goals":
        flags.append("Team goals with missing or invalid scorer")
    if example.get("player_id") is not None:
        report["scope"] = "game_team_and_player"
        report["player_goals"] = side.filter(c("scorer") == example["player_id"]).height
        if example["stat"] == "blocked_shots":
            report.update(_blocks(plays, example, nhl, flags))
    elif (
        example["stat"] == "goals"
        and not flags
        and ours.height
        and opponents.height
        and rows.filter(c("goal") | c("attempt"))["side"].n_unique() == 2
        and goals.height == 2 * side.height
        and report["side_shootout_conversions"] > report["other_sides_shootout_conversions"]
        and side.height == example.get("rebuilt")
        and side.height + 1 == example.get("official")
    ):
        flags.append("Check the one-goal shootout convention")
    return report
