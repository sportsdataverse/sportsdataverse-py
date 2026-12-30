"""Parsers for the UFC live event statistics (``ufc_*``)."""

from __future__ import annotations

from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import BOOL, DATE, FLOAT, INT, STR, UTC, at, nodes, table

__all__ = [
    "parse_ufc_event",
    "parse_ufc_fight_stats",
    "parse_ufc_fighters",
    "parse_ufc_scorecards",
]


def _full_name(name: Any) -> str | None:
    parts = [at(name, "FirstName"), at(name, "LastName")]
    return " ".join(p for p in parts if p) or None


def _corner(corner: str, path: str) -> Any:
    """A column source: ``path`` of the bout's fighter in ``corner`` (Red or Blue)."""

    def value(bout: dict[str, Any]) -> Any:
        return next((at(f, path) for f in nodes(bout, "Fighters") if f.get("Corner") == corner), None)

    return value


def _fighter_name(corner: str) -> Any:
    return lambda bout: _full_name(_corner(corner, "Name")(bout))


def _seconds(key: str) -> Any:
    """A column source: the seconds of an ``m:ss`` time."""

    def value(row: dict[str, Any]) -> Any:
        minutes, colon, seconds = str(row.get(key) or "").partition(":")
        return int(minutes) * 60 + int(seconds) if colon and minutes.isdigit() and seconds.isdigit() else row.get(key)

    return value


EVENT = {
    "event_id": INT,
    "event_name": STR,
    "event_start": UTC,
    "venue": STR,
    "city": STR,
    "country": STR,
    "fight_id": ("FightId", INT),
    "bout_order": ("FightOrder", INT),
    "card_segment": ("CardSegment", STR),
    "segment_start": ("CardSegmentStartTime", UTC),
    "broadcaster": ("CardSegmentBroadcaster", STR),
    "status": ("Status", STR),
    "weight_class": ("WeightClass.Description", STR),
    "weight_limits": ("WeightClass.Weight", STR),
    "possible_rounds": ("RuleSet.PossibleRounds", INT),
    "red_fighter_id": (_corner("Red", "FighterId"), INT),
    "red_mma_id": (_corner("Red", "MMAId"), INT),
    "red_name": (_fighter_name("Red"), STR),
    "red_outcome": (_corner("Red", "Outcome.Outcome"), STR),
    "blue_fighter_id": (_corner("Blue", "FighterId"), INT),
    "blue_mma_id": (_corner("Blue", "MMAId"), INT),
    "blue_name": (_fighter_name("Blue"), STR),
    "blue_outcome": (_corner("Blue", "Outcome.Outcome"), STR),
    "method": ("Result.Method", STR),
    "ending_round": ("Result.EndingRound", INT),
    "ending_time": ("Result.EndingTime", STR),
    "ending_strike": ("Result.EndingStrike", STR),
    "ending_target": ("Result.EndingTarget", STR),
    "ending_position": ("Result.EndingPosition", STR),
    "ending_submission": ("Result.EndingSubmission", STR),
    "ending_notes": ("Result.EndingNotes", STR),
    "fight_of_the_night": ("Result.FightOfTheNight", BOOL),
    "referee_id": ("Referee.RefereeId", INT),
    "referee_name": (lambda bout: _full_name(bout.get("Referee")), STR),
}

FIGHTERS = {
    "event_id": INT,
    "fight_id": INT,
    "fighter_id": ("FighterId", INT),
    "mma_id": ("MMAId", INT),
    "fighter_name": (lambda fighter: _full_name(fighter.get("Name")), STR),
    "nickname": ("Name.NickName", STR),
    "corner": ("Corner", STR),
    "outcome": ("Outcome.Outcome", STR),
    "wins": ("Record.Wins", INT),
    "losses": ("Record.Losses", INT),
    "draws": ("Record.Draws", INT),
    "no_contests": ("Record.NoContests", INT),
    "birth_date": ("DOB", DATE),
    "age": ("Age", INT),
    "stance": ("Stance", STR),
    "height": ("Height", FLOAT),
    "reach": ("Reach", FLOAT),
    "weight": ("Weight", FLOAT),
    "weigh_in": ("WeighIn", FLOAT),
    "born_city": ("Born.City", STR),
    "born_country": ("Born.Country", STR),
    "fighting_out_of_city": ("FightingOutOf.City", STR),
    "fighting_out_of_country": ("FightingOutOf.Country", STR),
    "knockout_of_the_night": ("KOOfTheNight", BOOL),
    "submission_of_the_night": ("SubmissionOfTheNight", BOOL),
    "performance_of_the_night": ("PerformanceOfTheNight", BOOL),
}

SCORECARDS = {
    "event_id": INT,
    "fight_id": INT,
    "judge_id": INT,
    "judge_name": STR,
    "fighter_id": ("FighterId", INT),
    "score": ("Score", INT),
}

FIGHT_STATS = {
    "event_id": INT,
    "fight_id": INT,
    "fighter_id": INT,
    "fighter_name": STR,
    "corner": STR,
    "round": ("RoundNumber", INT),
    "knockdowns": ("Knockdowns", INT),
    "total_strikes_attempted": ("TotalStrikesAttempted", INT),
    "total_strikes_landed": ("TotalStrikesLanded", INT),
    "total_head_strikes_attempted": ("TotalHeadStrikesAttempted", INT),
    "total_head_strikes_landed": ("TotalHeadStrikesLanded", INT),
    "total_body_strikes_attempted": ("TotalBodyStrikesAttempted", INT),
    "total_body_strikes_landed": ("TotalBodyStrikesLanded", INT),
    "total_leg_strikes_attempted": ("TotalLegStrikesAttempted", INT),
    "total_leg_strikes_landed": ("TotalLegStrikesLanded", INT),
    "total_clinch_strikes_attempted": ("TotalClinchStrikesAttempted", INT),
    "total_clinch_strikes_landed": ("TotalClinchStrikesLanded", INT),
    "total_ground_strikes_attempted": ("TotalGroundStrikesAttempted", INT),
    "total_ground_strikes_landed": ("TotalGroundStrikesLanded", INT),
    "sig_strikes_attempted": ("SigStrikesAttempted", INT),
    "sig_strikes_landed": ("SigStrikesLanded", INT),
    "sig_head_strikes_attempted": ("SigHeadStrikesAttempted", INT),
    "sig_head_strikes_landed": ("SigHeadStrikesLanded", INT),
    "sig_body_strikes_attempted": ("SigBodyStrikesAttempted", INT),
    "sig_body_strikes_landed": ("SigBodyStrikesLanded", INT),
    "sig_leg_strikes_attempted": ("SigLegStrikesAttempted", INT),
    "sig_leg_strikes_landed": ("SigLegStrikesLanded", INT),
    "sig_distance_strikes_attempted": ("SigDistanceStrikesAttempted", INT),
    "sig_distance_strikes_landed": ("SigDistanceStrikesLanded", INT),
    "sig_clinch_strikes_attempted": ("SigClinchStrikesAttempted", INT),
    "sig_clinch_strikes_landed": ("SigClinchStrikesLanded", INT),
    "sig_ground_strikes_attempted": ("SigGroundStrikesAttempted", INT),
    "sig_ground_strikes_landed": ("SigGroundStrikesLanded", INT),
    "sig_distance_head_strikes_attempted": ("SigDistanceHeadStrikesAttempted", INT),
    "sig_distance_head_strikes_landed": ("SigDistanceHeadStrikesLanded", INT),
    "sig_distance_body_strikes_attempted": ("SigDistanceBodyStrikesAttempted", INT),
    "sig_distance_body_strikes_landed": ("SigDistanceBodyStrikesLanded", INT),
    "sig_distance_leg_strikes_attempted": ("SigDistanceLegStrikesAttempted", INT),
    "sig_distance_leg_strikes_landed": ("SigDistanceLegStrikesLanded", INT),
    "sig_clinch_head_strikes_attempted": ("SigClinchHeadStrikesAttempted", INT),
    "sig_clinch_head_strikes_landed": ("SigClinchHeadStrikesLanded", INT),
    "sig_clinch_body_strikes_attempted": ("SigClinchBodyStrikesAttempted", INT),
    "sig_clinch_body_strikes_landed": ("SigClinchBodyStrikesLanded", INT),
    "sig_clinch_leg_strikes_attempted": ("SigClinchLegStrikesAttempted", INT),
    "sig_clinch_leg_strikes_landed": ("SigClinchLegStrikesLanded", INT),
    "sig_ground_head_strikes_attempted": ("SigGroundHeadStrikesAttempted", INT),
    "sig_ground_head_strikes_landed": ("SigGroundHeadStrikesLanded", INT),
    "sig_ground_body_strikes_attempted": ("SigGroundBodyStrikesAttempted", INT),
    "sig_ground_body_strikes_landed": ("SigGroundBodyStrikesLanded", INT),
    "sig_ground_leg_strikes_attempted": ("SigGroundLegStrikesAttempted", INT),
    "sig_ground_leg_strikes_landed": ("SigGroundLegStrikesLanded", INT),
    "takedowns_attempted": ("TakedownsAttempted", INT),
    "takedowns_landed": ("TakedownsLanded", INT),
    "reversals": ("Reversals", INT),
    "submissions_attempted": ("SubmissionsAttempted", INT),
    "neutral_seconds": (_seconds("NeutralTime"), INT),
    "standing_seconds": (_seconds("StandingTime"), INT),
    "distance_seconds": (_seconds("DistanceTime"), INT),
    "clinch_seconds": (_seconds("ClinchTime"), INT),
    "ground_seconds": (_seconds("GroundTime"), INT),
    "control_seconds": (_seconds("ControlTime"), INT),
    "clinch_control_seconds": (_seconds("ClinchControlTime"), INT),
    "ground_control_seconds": (_seconds("GroundControlTime"), INT),
    "misc_ground_control_seconds": (_seconds("MiscGroundControlTime"), INT),
    "guard_control_seconds": (_seconds("GuardControlTime"), INT),
    "half_guard_control_seconds": (_seconds("HalfGuardControlTime"), INT),
    "side_control_seconds": (_seconds("SideControlTime"), INT),
    "mount_control_seconds": (_seconds("MountControlTime"), INT),
    "back_control_seconds": (_seconds("BackControlTime"), INT),
}


def _bouts(raw: Any) -> list[dict[str, Any]]:
    """The card's bouts, each carrying its event's id."""
    event = at(raw, "LiveEventDetail")
    return [{**bout, "event_id": at(event, "EventId")} for bout in nodes(event, "FightCard")]


def parse_ufc_event(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per bout of a UFC card, with both corners and the result.

    Bout 1 is the main event.

    Args:
        raw: The event file.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`EVENT` columns.

    Example:
        Quick start::

            from sportsdataverse.mma import ufc_event
            from sportsdataverse.mma.ufc_parsers import parse_ufc_event

            df = parse_ufc_event(ufc_event(event_id=1300, return_parsed=False))
            print(df.shape)
    """
    event = at(raw, "LiveEventDetail")
    head = {
        "event_name": at(event, "Name"),
        "event_start": at(event, "StartTime"),
        "venue": at(event, "Location.Venue"),
        "city": at(event, "Location.City"),
        "country": at(event, "Location.Country"),
    }
    return table([{**bout, **head} for bout in _bouts(raw)], EVENT, return_as_pandas)


def parse_ufc_fighters(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per fighter per bout of a UFC card: record, measurements, corner, outcome, bonuses.

    Args:
        raw: The event file.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`FIGHTERS` columns.

    Example:
        Quick start::

            from sportsdataverse.mma import ufc_fighters
            from sportsdataverse.mma.ufc_parsers import parse_ufc_fighters

            df = parse_ufc_fighters(ufc_fighters(event_id=1300, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {**fighter, "event_id": bout["event_id"], "fight_id": bout.get("FightId")}
        for bout in _bouts(raw)
        for fighter in nodes(bout, "Fighters")
    ]
    return table(rows, FIGHTERS, return_as_pandas)


def parse_ufc_scorecards(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per judge per fighter of the bouts that went to the judges.

    Args:
        raw: The event file.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`SCORECARDS` columns.

    Example:
        Quick start::

            from sportsdataverse.mma import ufc_scorecards
            from sportsdataverse.mma.ufc_parsers import parse_ufc_scorecards

            df = parse_ufc_scorecards(ufc_scorecards(event_id=1300, return_parsed=False))
            print(df.shape)
    """
    rows = [
        {
            **score,
            "event_id": bout["event_id"],
            "fight_id": bout.get("FightId"),
            "judge_id": judge.get("JudgeId"),
            "judge_name": " ".join(filter(None, (judge.get("JudgeFirstName"), judge.get("JudgeLastName")))),
        }
        for bout in _bouts(raw)
        for judge in nodes(bout, "Result.FightScores")
        for score in nodes(judge, "Fighters")
    ]
    return table(rows, SCORECARDS, return_as_pandas)


def parse_ufc_fight_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per fighter per round, and one with the whole fight's totals (``round`` null).

    Striking counts split by target (head, body, leg) and position (distance, clinch, ground); times are in seconds.

    Args:
        raw: The fight file.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`FIGHT_STATS` columns.

    Example:
        Quick start::

            from sportsdataverse.mma import ufc_fight_stats
            from sportsdataverse.mma.ufc_parsers import parse_ufc_fight_stats

            df = parse_ufc_fight_stats(ufc_fight_stats(fight_id=12617, return_parsed=False))
            print(df.shape)
    """
    fight = at(raw, "LiveFightDetail")
    totals = nodes(fight, "FightStats")
    rounds = [{**r, "FighterId": f.get("FighterId")} for f in nodes(fight, "RoundStats") for r in nodes(f, "Rounds")]
    fighters = {
        f.get("FighterId"): {"fighter_name": _full_name(f.get("Name")), "corner": f.get("Corner")}
        for f in nodes(fight, "Fighters")
    }
    head = {"event_id": at(fight, "Event.EventId"), "fight_id": at(fight, "FightId")}
    rows = [
        {**row, **head, "fighter_id": row.get("FighterId"), **fighters.get(row.get("FighterId"), {})}
        for row in rounds + totals
    ]
    return table(rows, FIGHT_STATS, return_as_pandas)
