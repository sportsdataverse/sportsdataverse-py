"""Game-local evidence behind weekly NHL and PWHL box differences."""

from __future__ import annotations

from collections import Counter
import re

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


def _blocks(plays: pl.DataFrame, example: dict, nhl: bool, flags: list[str], credits: pl.DataFrame) -> dict:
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


def _nhl_score_path(goals: pl.DataFrame, flags: list[str]) -> dict:
    """The scoreboard is cumulative. Never treat shootout conversions as skater goals."""
    tally = {"home": 0, "away": 0}
    issues: Counter[str] = Counter()
    samples: list[int] = []
    for row in goals.sort("_idx").iter_rows(named=True):
        side = "home" if row["event_team_abbr"] == row["home_abbr"] else "away"
        tally[side] += 1
        problems = []
        if row.get("event_team_type") != side:
            problems.append("scoring_side")
        for team, count in tally.items():
            reported = row.get(team + "_score")
            if type(reported) is not int or reported < 0:
                problems.append(team + "_unverified")
            elif reported != count:
                problems.append(team + "_mismatch")
        if problems and len(samples) < 5:
            samples.append(row["_idx"])
        issues.update(problems)
    if issues:
        flags.append("Check NHL goal scoreboard against scoring order")
    return {"goals": tally, "issues": issues, "event_idx_sample": samples}


def _scoring_context(plays: pl.DataFrame, rows: pl.DataFrame, nhl: bool, flags: list[str]) -> dict:
    """A one-goal discrepancy needs a single identified matchup, not just two distinct labels."""
    scoring = rows["goal"] | rows["unknown_period"] | rows["attempt"]
    subset = plays.filter(scoring)
    owners = rows.filter(scoring)["side"]
    if subset.is_empty():
        return {}
    if nhl:
        missing = {"home_abbr", "away_abbr", "event_idx"} - set(plays.columns)
        if missing:
            flags.append("Missing scoring matchup or event keys")
            return {}
        keys = plays.select(idx=src._hockey_number(plays, "event_idx", minimum=0))["idx"]
        duplicates = keys.is_duplicated() | keys.is_null()
        if duplicates.filter(scoring).any():
            flags.append("Repeated or missing scoring event index")
        games = subset.select(home=c("home_abbr"), away=c("away_abbr"))
    else:
        games = subset.with_columns(
            home=src._hockey_number(subset, "home_team_id"), away=src._hockey_number(subset, "away_team_id")
        ).select("home", "away")
    conflicts = 0
    for (home, away), side in zip(games.iter_rows(), owners, strict=True):
        if not home or not away or home == away or side not in (home, away):
            conflicts += 1
    matchups = games.unique().height
    if conflicts or matchups > 1:
        flags.append("Conflicting or incomplete scoring matchup")
    result: dict = {"game_scoring_matchups": matchups, "game_scoring_matchup_conflicts": conflicts}
    if (
        nhl
        and not conflicts
        and matchups == 1
        and not rows["unknown_period"].any()
        and not duplicates.filter(scoring).any()
    ):
        goals = plays.with_columns(_idx=keys).filter(rows["goal"])
        result["nhl_score_path"] = _nhl_score_path(goals, flags)
        result["nhl_goal_clocks"] = _nhl_goal_clocks(goals, flags)
    return result


def _assist_slots(goals: pl.DataFrame, nhl: bool, flags: list[str]) -> dict:
    """Inspect helper identities before self-credits and repeated helpers disappear."""
    ids = (
        ("event_player_1_id", "event_player_2_id", "event_player_3_id")
        if nhl
        else ("player_id", "player_two_id", "player_three_id")
    )
    players = goals.with_columns(*(src._hockey_number(goals, key).alias(key) for key in ids)).select(*ids)
    invalid = duplicate = own = secondary_only = 0
    for raw, (scorer, first, second) in zip(goals.iter_rows(named=True), players.iter_rows(), strict=True):
        helpers: list[int] = []
        for index, helper in enumerate((first, second), 2):
            if nhl and raw[f"event_player_{index}_type"] != "Assist":
                continue
            if helper is None:
                if nhl or raw[ids[index - 1]] is not None:
                    invalid += 1
            elif helper == scorer:
                own += 1
            elif helper in helpers:
                duplicate += 1
            else:
                if index == 3 and not helpers:
                    secondary_only += 1
                helpers.append(helper)
    if invalid or duplicate or own:
        flags.append("Invalid repeated or self assist slots")
    return {
        "invalid_helpers": invalid,
        "repeated_helpers": duplicate,
        "self_helpers": own,
        "second_helper_without_first": secondary_only,
    }


def _regulation_clock(value: object) -> int | None:
    if not isinstance(value, str) or not re.fullmatch("[0-9]{1,2}:[0-5][0-9]", value):
        return None
    minute, second = map(int, value.split(":"))
    total = 60 * minute + second
    return total if total <= 1200 else None


def _nhl_goal_clocks(goals: pl.DataFrame, flags: list[str]) -> dict:
    """Validate regulation only. Shootout timestamps are not regulation time."""
    issues: Counter[str] = Counter()
    samples: list[int] = []
    regular = goals.filter(period_type="REGULAR").sort("_idx")
    previous = None
    for row in regular.iter_rows(named=True):
        elapsed = _regulation_clock(row.get("period_time"))
        remaining = _regulation_clock(row.get("period_time_remaining"))
        period = row.get("period")
        problems = []
        if elapsed is None or remaining is None:
            problems.append("incomplete_clock")
        elif elapsed + remaining != 1200:
            problems.append("complement")
        expected = {"period_seconds": elapsed, "period_seconds_remaining": remaining}
        if type(period) is not int or period not in (1, 2, 3):
            problems.append("period")
        elif elapsed is not None:
            seconds = 1200 * (period - 1) + elapsed
            expected.update(game_seconds=seconds, game_seconds_remaining=3600 - seconds)
            if previous is not None and seconds < previous:
                problems.append("clock_reversal")
            previous = seconds
        for key, value in expected.items():
            if value is not None and (type(row.get(key)) is not int or row[key] != value):
                problems.append(key)
        if problems and len(samples) < 5:
            samples.append(row["_idx"])
        issues.update(problems)
    if issues:
        flags.append("Review NHL regulation goal clocks")
    return dict(checked=regular.height, issues=issues, event_index_sample=samples)


def _pwhl_goal_clocks(goals: pl.DataFrame, flags: list[str]) -> dict:
    """Check elapsed and remaining regulation clocks without assuming an overtime format."""

    issues: Counter[str] = Counter()
    samples: list[int] = []
    checked = 0
    for index, row in enumerate(goals.iter_rows(named=True)):
        period = str(row.get("period_of_game"))
        if period not in ("1", "2", "3"):
            continue
        checked += 1
        elapsed = _regulation_clock(row.get("time_of_period"))
        remaining = _regulation_clock(row.get("clock"))
        problems = []
        if remaining is None:
            problems.append("remaining")
        if elapsed is None:
            problems.append("elapsed")
        else:
            if remaining is not None and elapsed + remaining != 1200:
                problems.append("complement")
            expected = {
                "minute_start": elapsed // 60,
                "second_start": elapsed % 60,
                "sec_from_start": 1200 * (int(period) - 1) + elapsed,
            }
            for key, value in expected.items():
                if type(row.get(key)) is not int or row[key] != value:
                    problems.append(key)
        if problems and len(samples) < 5:
            samples.append(index + 1)
        issues.update(problems)
    if issues:
        flags.append("Review PWHL regulation goal clocks")
    return {
        "regulation_goals_checked": checked,
        "other_goals": goals.height - checked,
        "issues": issues,
        "side_goal_ordinal_sample": samples,
    }


def _nhl_lineups(goals: pl.DataFrame, flags: list[str]) -> dict:
    """NHL skater slots exclude the goalie. Retain official goals during lineup review."""
    issues: Counter[str] = Counter()
    examples: list[dict] = []
    for row in goals.iter_rows(named=True):
        errors: set[str] = set()
        rosters: dict[str, set[int]] = {}
        for side in ("home", "away"):
            keys = [f"{side}_on_{n}_id" for n in range(1, 8)]
            if any(key not in row for key in keys):
                errors.add("incomplete_slots")
            slots = [row.get(k) for k in keys if row.get(k) is not None]
            ids = {p for p in slots if type(p) is int and p > 0}
            if len(ids) != len(slots):
                errors.add(f"{side}_invalid_or_repeated")
            count = row.get(f"{side}_skaters")
            if type(count) is not int or count != len(ids) or not 3 <= count <= 6:
                errors.add(f"{side}_skater_count")
            goalie = row.get(f"{side}_goalie_id")
            present = row.get(f"{side}_goalie_in")
            if (
                type(present) is not int
                or present not in (0, 1)
                or (present == 0 and goalie is not None)
                or (present == 1 and (type(goalie) is not int or goalie <= 0))
            ):
                errors.add(f"{side}_goalie_status")
            if type(goalie) is int and goalie > 0:
                if goalie in ids or len(ids) >= 6:
                    errors.add(f"{side}_goalie_conflict")
                ids.add(goalie)
            rosters[side] = ids
        if rosters["home"] & rosters["away"]:
            errors.add("both_sides")
        team = row.get("event_team_type")
        if not isinstance(team, str) or team not in rosters or row.get(f"{team}_abbr") != row.get("event_team_abbr"):
            errors.add("scoring_side")
        elif type(row.get("event_player_1_id")) is int and row["event_player_1_id"] not in rosters[team]:
            errors.add("scorer_not_listed")
        if errors and len(examples) < 5:
            examples.append(dict(event_idx=row.get("event_idx"), issues=sorted(errors)))
        issues.update(sorted(errors))
    if issues:
        flags.append("Review NHL goal lineups")
    return dict(goals=goals.height, issues=issues, sample=examples)


def _pwhl_on_ice(goals: pl.DataFrame, flags: list[str]) -> dict:
    """Review recorded goal lineups without imposing five skaters or changing scorer credit."""
    issues: Counter[str] = Counter()
    covered = 0
    for row in goals.iter_rows(named=True):
        sides: list[set[int]] = []
        problems: set[str] = set()
        for prefix in ("plus", "minus"):
            players: set[int] = set()
            for slot in ("one", "two", "three", "four", "five"):
                key = f"{prefix}_player_{slot}_id"
                if key not in row:
                    problems.add("missing_columns")
                    continue
                value = row[key]
                if value is None:
                    continue
                if type(value) is not int or value <= 0:
                    problems.add("invalid_skater")
                elif value in players:
                    problems.add(f"repeated_{prefix}")
                else:
                    players.add(value)
            if not players:
                problems.add(f"unidentified_{prefix}")
            sides.append(players)
        plus, minus = sides
        if plus & minus:
            problems.add("both_sides")
        if not problems:
            covered += 1
            # A line change can explain this discrepancy. Never remove the official credit.
            scorer = row.get("player_id")
            if type(scorer) is int and scorer > 0 and scorer not in plus:
                problems.add("scorer_not_listed")
        issues.update(sorted(problems))
    if issues:
        flags.append("Review PWHL on-ice goal lineups")
    return {"goals_with_identified_lineups": covered, "on_ice_issues": issues}


def _pair_context(goal: dict, shot: dict) -> set[str]:
    """Do not collapse unknown attributes into agreement or select a winning version."""
    issues = set()
    for field in (
        "sec_from_start",
        "strength_state",
        "x_coord_original",
        "y_coord_original",
        "on_ice_home",
        "on_ice_away",
    ):
        left, right = goal.get(field), shot.get(field)
        if left is None or right is None:
            issues.add(f"unverified_{field}")
            continue
        if field.startswith("on_ice_"):
            if not all(isinstance(v, str) and re.fullmatch(r"[1-9][0-9]*(?:,[1-9][0-9]*)*", v) for v in (left, right)):
                issues.add(f"unverified_{field}")
                continue
            left, right = sorted(left.split(",")), sorted(right.split(","))
        if left != right:
            issues.add(field)
    return issues


def _pwhl_pairs(side: pl.DataFrame, flags: list[str]) -> dict:
    """Use a side-specific join. A repeated clock and scorer cannot identify a unique pair."""
    goals: Counter = Counter()
    shots: Counter = Counter()
    records: dict[tuple, dict] = {}
    missing = 0
    for row in side.iter_rows(named=True):
        if row["event"] == "goal":
            table = goals
        elif row["event"] in ("shot", "penaltyshot") and row.get("goal") is True:
            table = shots
        else:
            continue
        period, clock, actor = row.get("period_of_game"), row.get("time_of_period"), row.get("player_id")
        if (
            period is None
            or not str(period).strip()
            or not isinstance(clock, str)
            or not clock.strip()
            or type(actor) is not int
            or actor <= 0
        ):
            missing += 1
            continue
        link = (str(period), clock, actor)
        table[link] += 1
        records[link, table is goals] = row
    keys = goals.keys() | shots.keys()
    conflicts: Counter[str] = Counter()
    samples: list[dict] = []
    for link in sorted(keys):
        if goals[link] != 1 or shots[link] != 1:
            continue
        issues = _pair_context(records[link, True], records[link, False])
        if issues and len(samples) < 5:
            samples.append(dict(period=link[0], clock=link[1], player_id=link[2], issues=sorted(issues)))
        conflicts.update(issues)
    if conflicts:
        flags.append("Review PWHL paired conversion context")
    repeated = sum(max(goals[key], shots[key]) > 1 for key in keys)
    if missing or repeated or goals != shots:
        flags.append("Unresolved PWHL shot and goal pairs")
    return {
        "pair_context_issues": conflicts,
        "pair_context_sample": samples,
        "paired_conversions": sum(goals[k] == shots[k] == 1 for k in keys),
        "repeated_conversion_keys": repeated,
        "unidentified_scoring_rows": missing,
        "unmatched_conversions": sum((shots - goals).values()),
        "unmatched_goals": sum((goals - shots).values()),
    }


def _shot_rows(side: pl.DataFrame, nhl: bool, flags: list[str]) -> dict:
    if nhl:
        shot = side.filter(c("event_type") == "SHOT")
        goals = side.filter(c("event_type") == "GOAL")
        missing = goals["secondary_type"].null_count()
        if missing:
            flags.append("Goals excluded from shots without shot type")
        return {
            "shot_rows": shot.height,
            "goals_counted_as_shots": goals.height - missing,
            "goals_without_shot_type": missing,
        }
    # PWHL publishes scoring events separately from the corresponding shots.
    shots = side.filter(c("event").is_in(["shot", "penaltyshot"]))
    outcomes = shots["goal"] if shots.schema.get("goal") == pl.Boolean else None
    unknown = shots.height if outcomes is None else outcomes.null_count()
    if unknown:
        flags.append("Unknown shot outcomes")
    return {
        **_pwhl_pairs(side, flags),
        "shot_rows": shots.height,
        "converted_shot_rows": None if outcomes is None or unknown else outcomes.sum(),
        "unknown_shot_outcomes": unknown,
        "separate_goal_rows": side.filter(c("event") == "goal").height,
    }


def _penalties(side: pl.DataFrame, plays: pl.DataFrame, nhl: bool, flags: list[str]) -> dict:
    goalies: set[int] = set()
    if nhl:
        roster = plays.filter(c("period_type") != "SHOOTOUT")
        for key in ("home_goalie_id", "away_goalie_id"):
            goalies.update(roster.select(src._hockey_number(roster, key)).to_series().drop_nulls().to_list())
        penalties = side.filter(c("event_type") == "PENALTY")
        owner = src._hockey_number(penalties, "event_player_1_id")
        minutes = (
            pl.when(c("secondary_type") == "match-penalty")
            .then(15)
            .otherwise(src._hockey_number(penalties, "penalty_minutes", minimum=0))
        )
    else:
        penalties = side.filter(c("event") == "penalty")
        owner = src._hockey_number(penalties, "player_two_id")
        minutes = src._hockey_number(penalties, "penalty_length", minimum=0)
    assigned = penalties.with_columns(owner=owner, minutes=minutes)
    goalie = assigned.filter(c("owner").is_in(sorted(goalies))) if goalies else assigned.head(0)
    credited = assigned.filter(c("owner").is_not_null()) if nhl else assigned
    if nhl and goalies:
        credited = credited.filter(~c("owner").is_in(sorted(goalies)))
    if credited["minutes"].null_count():
        flags.append("Unknown penalty amounts")
    return {
        "penalty_rows": penalties.height,
        "goalie_penalties_excluded": goalie.height,
        "penalties_without_actor": assigned["owner"].null_count(),
        "unknown_credited_minutes": credited["minutes"].null_count(),
        "known_minutes_subtotal": credited["minutes"].sum(),
    }


def _reconcile(plays: pl.DataFrame, rows: pl.DataFrame, example: dict, nhl: bool, flags: list[str]) -> dict:
    """Re-use the weekly credit functions. Null amounts and absent players are different failures."""
    team, stat = example["team_id"], example["stat"]
    teams, players = src.nhl_box(plays) if nhl else src.pwhl_box(plays)
    total = teams.filter(c("team_id") == team)[stat]
    individuals = players.filter(c("team_id") == team)
    side_total = total.item() if total.len() else None
    skaters = individuals[stat]
    subtotal = skaters.sum() if not skaters.null_count() else None
    if total.is_empty():
        flags.append("No rebuilt team row")
    elif side_total is not None and subtotal is not None and side_total != subtotal:
        flags.append("Team total differs from identified skaters")
    result: dict = {"stat": stat, "side_total": side_total, "identified_skaters_total": subtotal}
    if example.get("player_id") is not None:
        selected = individuals.filter(c("player_id") == example["player_id"])[stat]
        if selected.is_empty():
            flags.append("No rebuilt skater row for this side")
        result.update(player_present=bool(selected.len()), player_total=selected.item() if selected.len() else None)
    side = plays.filter(rows["side"] == team)
    if stat == "blocked_shots" and example.get("player_id") is not None:
        result.update(_blocks(plays, example, nhl, flags, players))
    if nhl:
        side = side.filter(c("period_type") != "SHOOTOUT")
    if stat == "assists":
        goals = side.filter(c("event_type") == "GOAL") if nhl else side.filter(c("event") == "goal")
        result.update(_assist_slots(goals, nhl, flags))
    elif stat in ("shots_on_goal", "shots"):
        result.update(_shot_rows(side, nhl, flags))
    elif stat in ("pim", "penalty_minutes"):
        result.update(_penalties(side, plays, nhl, flags))
    return result


def _shootout_evidence(attempts: pl.DataFrame, goals: pl.DataFrame, flags: list[str]) -> dict:
    """Check terminal evidence independently of event order and repeated shooters."""
    if attempts.is_empty():
        return {}
    sides = set(attempts["side"].drop_nulls())
    missing = attempts["scorer"].null_count()
    if missing:
        flags.append("Unidentified shootout shooters")
    conflicting = (
        attempts.drop_nulls(["side", "scorer"])
        .group_by("scorer")
        .agg(c("side").n_unique())
        .filter(c("side") > 1)
        .height
    )
    if conflicting:
        flags.append("Shootout shooter credited to both sides")
    if goals["overtime"].any():
        flags.append("Shootout alongside an overtime goal")
    if len(sides) == 2:
        first, second = sides
        if (goals["side"] == first).sum() != (goals["side"] == second).sum():
            flags.append("Unequal goal counts entering shootout")
        if not attempts["converted"].null_count():
            converted = attempts.filter(c("converted"))["side"]
            if (converted == first).sum() == (converted == second).sum():
                flags.append("No deciding shootout margin")
    return {"shootout_missing_shooters": missing, "shootout_conflicting_shooters": conflicting}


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
    report.update(_scoring_context(plays, rows, nhl, flags))
    report.update(_shootout_evidence(attempts, goals, flags))
    try:
        report.update(_reconcile(plays, rows, example, nhl, flags))
    except (KeyError, ValueError, TypeError, pl.exceptions.PolarsError, pl.exceptions.PanicException) as exc:
        flags.append("Skater reconciliation unavailable")
        report["credit_error"] = type(exc).__name__
    # A side that took one extra attempt and leads by only one can still be tied.
    extra = ours.height - opponents.height
    margin = report["side_shootout_conversions"] - report["other_sides_shootout_conversions"]
    if attempts.height and (abs(extra) > 1 or min(ours.height, opponents.height) == 0 or extra * margin == 1):
        flags.append("Incomplete shootout attempt coverage")
    if nhl:
        report["nhl_lineups"] = _nhl_lineups(plays.filter(rows["goal"]), flags)
    else:
        side_goals = plays.filter(rows["goal"] & (rows["side"] == team))
        report.update(_pwhl_on_ice(side_goals, flags))
        report["pwhl_goal_clocks"] = _pwhl_goal_clocks(side_goals, flags)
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
