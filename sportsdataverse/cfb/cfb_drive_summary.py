"""Drive summary + drive chart, StatBroadcast-style.

Computed from two sources, deliberately split:
- the ESPN drives grouping (ordered, with ``team.id``) for anything drive-level
  -- drive ids on PLAYS span both teams, so per-drive attribution must come
  from ``drive.team``, never from plays grouped by drive id;
- the enriched plays frame produced by :meth:`CFBPlayProcess.run_processing_pipeline`
  (retained as ``plays_frame``) for play-flag aggregates (third downs,
  first-down sources, long plays, score-state clock).

Definitions follow the StatBroadcast game book where one exists:
- three-and-out: <= 3 offensive plays, lost by punt;
- a 3rd/4th-down TD counts as a conversion;
- points off turnovers: points the defense scores during the turnover drive
  (pick-six et al) plus points on the ensuing possession;
- drive success ships under TWO named metrics (maintainer decision):
  ``drive_success_rate_fd`` (>= 1 first down or score) and
  ``drive_success_rate_ay`` (>= 50% of available yards, TDs are 100%).
Known approximation: a drive's time of possession is assigned to the quarter
it STARTED in (a drive spanning the break books whole to the earlier quarter).
A drive whose plays are all in overtime books zero seconds and is excluded from
duration buckets (overtime has no game clock). It belongs to the overtime its first play takes in the
plays frame's ``period`` (the possession order), whatever start period ESPN
gives it. A single team record spanning consecutive rounds is split only
when the surviving plays establish distinct, complete possessions. ESPN
drives that mix regulation and overtime plays, or both teams'
overtime possessions, are still taken as filed.
"""

from __future__ import annotations

import re
from typing import NamedTuple

import polars as pl

__all__ = ["create_drive_summary"]

_TURNOVER_RESULTS = {"INT", "FUMBLE", "INT TD", "FUMBLE TD"}
_SCORING_KICKOFF_NEXT = {"TD", "FG", "INT TD", "FUMBLE TD", "MADE FG"}


def _top_seconds(drive: dict) -> int | None:
    raw = ((drive.get("timeElapsed") or {}).get("displayValue") or "").strip()
    parts = raw.split(":")
    if len(parts) == 2 and all(p.isdigit() for p in parts):
        return int(parts[0]) * 60 + int(parts[1])
    return None


def _spot(drive: dict, which: str) -> str | None:
    node = drive.get(which) or {}
    return (node.get("text") or "").strip() or None


def _clock(drive: dict, which: str) -> str | None:
    node = drive.get(which) or {}
    return ((node.get("clock") or {}).get("displayValue") or "").strip() or None


def _period(drive: dict) -> int | None:
    return ((drive.get("start") or {}).get("period") or {}).get("number")


def _overtime_only(drive: dict) -> bool:
    """Every play of the drive is filed in an overtime period (none without a period number)."""
    numbers = [(p.get("period") or {}).get("number") for p in drive.get("plays") or []]
    return bool(numbers) and all(isinstance(n, int) and n >= 5 for n in numbers)


def _drive_period(drive: dict, ot_periods: dict | None = None) -> int | None:
    """The drive's period: ESPN's start period, or for an overtime-only drive the overtime of its first play.

    That is the ``period`` of its first play still in the plays frame (``ot_periods``, play id to period), which
    counts possessions where ESPN files later overtimes under period 5 (401112081 files all three under 5). A
    play processing dropped (a stale copy, an end-of-period row) says nothing about it. A drive with no play in
    the frame (an "END OF GAME" drive of one end-of-period row), or a frame without periods, takes its first
    play's label: the frame counts none of its snaps in any overtime. ESPN can also start such a drive in
    regulation: 401112489 starts Virginia Tech's second-overtime touchdown drive and its third- and
    fourth-overtime field goal tries in periods 2, 3 and 4.
    """
    if not _overtime_only(drive):
        return _period(drive)
    if drive.get("_mixed_ot"):
        return _period(drive)
    label = (drive["plays"][0].get("period") or {}).get("number")
    if not ot_periods:
        return label
    surviving = (ot_periods[str(p.get("id"))] for p in drive["plays"] if str(p.get("id")) in ot_periods)
    return next(surviving, label)


def _drive_top_seconds(drive: dict) -> int | None:
    """Time of possession: none in overtime, which has no game clock. ESPN stamps some overtime-only
    drives 15:00 (401677087, 401282717, 401762461), which booked 900 s of possession each."""
    return 0 if _overtime_only(drive) else _top_seconds(drive)


def _team_id(drive: dict) -> str | None:
    tid = (drive.get("team") or {}).get("id")
    return str(tid) if tid is not None else None


def _yards_to_endzone(drive: dict, is_home: bool) -> float | None:
    """Distance to the end zone at the drive start, for the DRIVING team.

    ESPN's drive ``start.yardLine`` runs on a HOME-oriented 0-100 axis, so
    the away team's distance is ``yardLine`` and the home team's is
    ``100 - yardLine``. The ``start.text`` ("TCU 25") is authoritative when
    it parses: the named side says whose half the ball is on.
    """
    start = drive.get("start") or {}
    text = (start.get("text") or "").strip()
    abbr = ((drive.get("team") or {}).get("abbreviation") or "").upper()
    m = re.match(r"([A-Z&'-]+)\s+(\d{1,2})$", text.upper()) if text else None
    if m and abbr:
        side, num = m.group(1), int(m.group(2))
        return (100 - num) if side == abbr else num
    yl = start.get("yardLine")
    if not isinstance(yl, (int, float)):
        return None
    return (100 - yl) if is_home else yl


def _score_after(drive: dict, prev_home: int, prev_away: int) -> tuple[int, int]:
    """(home, away) after the drive's last play; carried forward when absent."""
    plays = drive.get("plays") or []
    for p in reversed(plays):
        h, a = p.get("homeScore"), p.get("awayScore")
        if h is not None and a is not None:
            return int(h), int(a)
    return prev_home, prev_away


def _obtained(prev_result: str | None, is_first_of_half: bool) -> str:
    if is_first_of_half or prev_result is None:
        return "KO"
    r = prev_result.upper()
    if r in _SCORING_KICKOFF_NEXT:
        return "KO"
    if r == "PUNT":
        return "PUNT"
    if "INT" in r:
        return "INT"
    if "FUMBLE" in r:
        return "FUM"
    if r == "DOWNS":
        return "DOWNS"
    if "FG" in r:  # missed FG variants
        return "FG MISS"
    return r


# Regulation runs 3600 game-seconds down to 0, so quarter q spans
# 3600 - 900*(q-1) down to 3600 - 900*q. `middle_8` is defined against the same
# axis in cfb_pbp (1560 <= t <= 2040, i.e. halftime +/- 4:00).
_REG_SECONDS = 3600
_QUARTER_SECONDS = 900


def _clock_intervals(periods: set[int] | str | None) -> list[tuple[int, int]] | None:
    """The window's ``adj_TimeSecsRem`` intervals, or None when it has no clock.

    One ``(high, low)`` interval per CONTIGUOUS run of selected quarters, so a
    gapped set like ``{1, 3}`` yields two intervals and never charges the second
    quarter it did not ask for.

    Returns None for overtime: from 2023 ESPN files every OT play under one
    ``period.number`` and the clock-derived ``adj_TimeSecsRem`` collapses (see
    the sort note in ``cfb_pbp``), so there is no axis to integrate time over.
    A window of only OT therefore reports ``largest_lead`` but no time split.
    """
    if periods is None:
        return [(_REG_SECONDS, 0)]
    if isinstance(periods, str):  # the "ot" sentinel, and any other string
        return None
    reg = sorted(p for p in periods if 1 <= p <= 4)
    if not reg:
        return None
    runs: list[tuple[int, int]] = []
    first = prev = reg[0]
    for q in reg[1:]:
        if q != prev + 1:
            runs.append((first, prev))
            first = q
        prev = q
    runs.append((first, prev))
    return [
        (_REG_SECONDS - _QUARTER_SECONDS * (lo_q - 1), _REG_SECONDS - _QUARTER_SECONDS * hi_q) for lo_q, hi_q in runs
    ]


def _prefer_live_drive(first: dict, current: dict, played: set[str]) -> bool:
    """A surviving mixed drive keeps its filed window ahead of an overtime-only update."""
    if not played or not (_overtime_only(first) or _overtime_only(current)):
        return False

    def rank(drive: dict) -> tuple[bool, int]:
        members = {str(p["id"]) for p in drive.get("plays") or [] if p.get("id") is not None}
        kept = len(members & played)
        return (kept > 0 and not _overtime_only(drive), kept)

    return rank(current) > rank(first)


def _unique_by_id(drives: list, played: set[str]) -> list:
    """Keep the first slot for each drive, preferring the most complete surviving OT record."""

    seen: dict[str | int, int] = {}
    unique: list[dict] = []
    for drive in drives:
        key = drive.get("id") if isinstance(drive, dict) else None
        if key is not None:
            if key in seen:
                slot = seen[key]
                if _prefer_live_drive(unique[slot], drive, played):
                    unique[slot] = drive
                continue
            seen[key] = len(unique)
        unique.append(drive)
    return unique


_OT_RESULTS = {
    "Touchdown": "TD",
    "Field goal": "FG",
    "Missed field goal": "MISSED FG",
    "Turnover on downs": "DOWNS",
}


def _ot_goal_line(drive: dict, plays: list[dict]) -> str | None:
    """Read the opponent's abbreviation from a spot in this possession, even if the TD lacks one."""
    offense = (drive.get("team") or {}).get("abbreviation")
    for play in plays:
        start = play.get("start") or {}
        side, _, yard = (start.get("possessionText") or "").rpartition(" ")
        if side and side != offense and yard.isdigit() and int(yard) == start.get("yardsToEndzone"):
            return f"{side} 0"
    return None


def _ot_part(drive: dict, plays: list[dict], rows: list[dict]) -> dict:
    """Recover the chart fields for one complete possession inside a combined ESPN drive."""
    result = _OT_RESULTS[rows[0]["fixed_drive_result"]]
    kick = result in {"FG", "MISSED FG"}
    snaps = [(p, r) for p, r in zip(plays, rows, strict=True) if r["start.down"] in (1, 2, 3, 4)]
    # ESPN counts kneels in the drive book even though analytics exclude them from scrimmage plays.
    offensive_plays, yards = int(kick), 0
    for _, row in snaps:
        counted = bool(row["scrimmage_play"] or row.get("kneel_down"))
        offensive_plays += int(counted)
        if counted or row["type.text"] == "Penalty":
            yards += row["statYardage"] or 0
    finish = snaps[-1][0]
    end = finish.get("start" if kick else "end") or {}
    end_spot = end.get("possessionText")
    if result == "TD":
        end_spot = _ot_goal_line(drive, plays) or end_spot
    start = plays[0].get("start") or {}
    return {
        **drive,
        "plays": plays,
        "start": {**start, "text": start.get("possessionText")},
        "end": {**end, "text": end_spot},
        "description": None,
        "result": result,
        "isScore": result in {"TD", "FG"},
        "offensivePlays": offensive_plays,
        "yards": yards,
        "_ot_ids": [str(p["id"]) for p in plays],
    }


def _ot_parts(drive: dict, members: dict[str, dict]) -> list[dict]:
    """Avoid splitting a single possession at a late score or an inconsistent period label."""
    if not _overtime_only(drive):
        return [drive]
    plays = drive["plays"]
    rows = [members[str(p.get("id"))] for p in plays if str(p.get("id")) in members]
    offenses = {str(r["start.pos_team.id"]) for r in rows if r["scrimmage_play"] and r["start.pos_team.id"] is not None}
    if len(offenses) > 1:
        return [{**drive, "_mixed_ot": True}]
    if len(rows) != len(plays) or offenses != {_team_id(drive)}:
        return [drive]
    rounds = [r["period"] for r in rows]
    if None in rounds or len(set(rounds)) != 2 or rounds[-1] != rounds[0] + 1 or rounds != sorted(rounds):
        return [drive]
    cut = rounds.index(rounds[-1])
    if rows[0]["fixed_drive"] == rows[cut]["fixed_drive"]:
        return [drive]
    parts = []
    for chunk, group in ((plays[:cut], rows[:cut]), (plays[cut:], rows[cut:])):
        if not _complete_ot_possession(group):
            return [drive]
        parts.append(_ot_part(drive, chunk, group))
    return parts


def _complete_ot_possession(rows: list[dict]) -> bool:
    return (
        rows[0]["fixed_drive"] is not None
        and len(rows) == rows[0]["_drive_size"]
        and rows[0]["fixed_drive_result"] in _OT_RESULTS
        and all(r["fixed_drive"] == rows[0]["fixed_drive"] for r in rows)
        and any(r["start.down"] in (1, 2, 3, 4) for r in rows)
    )


def _overtime_drives(drives: list[dict], ot: pl.DataFrame) -> list[dict]:
    """Use raw play membership, never a join on ESPN's reused drive id."""
    columns = [
        "id",
        "period",
        "type.text",
        "start.down",
        "start.pos_team.id",
        "scrimmage_play",
        "statYardage",
        "fixed_drive",
        "fixed_drive_result",
    ]
    if ot.is_empty() or not set(columns).issubset(ot.columns):
        return drives
    if "kneel_down" in ot.columns:
        columns.append("kneel_down")
    indexed = ot.select(*columns, pl.len().over("fixed_drive").alias("_drive_size"))
    members = {str(r["id"]): r for r in indexed.iter_rows(named=True) if r["id"] is not None}
    return [part for drive in drives for part in _ot_parts(drive, members)]


def _regulation_segments(frame: pl.DataFrame, final_score: tuple[int, int]) -> list[tuple[float, float, int, int]]:
    """Build intervals (start, end, home score, away score) on the countdown clock.

    The next snap's start score applies to the stretch after a play. Use the whole
    game before clipping: a drive starting in Q2 can score in Q3, so drive outcomes
    alone cannot determine the score at a window boundary.
    """
    reg_all = (
        frame.filter((pl.col("scrimmage_play") == True) & (pl.col("period") <= 4))  # noqa: E712
        .sort("game_play_number")
        .select(["start.adj_TimeSecsRem", "start.homeScore", "start.awayScore"])
        .to_dicts()
    )
    final_h, final_a = final_score
    segments: list[tuple[float, float, int, int]] = []
    if reg_all:
        first_rem = reg_all[0].get("start.adj_TimeSecsRem")
        if first_rem is not None and first_rem < _REG_SECONDS:
            # kickoff to the first snap, at 0-0
            segments.append((_REG_SECONDS, first_rem, 0, 0))
        for j, r in enumerate(reg_all):
            t0 = r.get("start.adj_TimeSecsRem")
            if t0 is None:
                continue
            if j + 1 < len(reg_all):
                nxt = reg_all[j + 1]
                t1 = nxt.get("start.adj_TimeSecsRem")
                sh = nxt.get("start.homeScore") or 0
                sa = nxt.get("start.awayScore") or 0
            else:
                t1, sh, sa = 0, final_h, final_a
            if t1 is not None and t0 > t1:
                segments.append((t0, t1, sh, sa))
    return segments


def _score_clock(
    frame: pl.DataFrame,
    home_id: str,
    away_id: str,
    *,
    periods: set[int] | str | None,
    final_score: tuple[int, int],
    win_open: tuple[int, int] | None,
    win_close: tuple[int, int],
) -> dict[str, dict[str, int]]:
    """Return each team's lead and regulation clock totals for the selected window."""
    lead = {home_id: 0, away_id: 0}
    clockstate = {home_id: 0.0, away_id: 0.0, "tied": 0.0}
    intervals = _clock_intervals(periods)
    segments = _regulation_segments(frame, final_score)
    if intervals is not None:
        for hi, lo in intervals:
            for t0, t1, sh, sa in segments:
                overlap = min(t0, hi) - max(t1, lo)
                if overlap <= 0:
                    continue
                key = home_id if sh > sa else away_id if sa > sh else "tied"
                clockstate[key] += overlap
                # only states the window actually saw can set its largest lead
                lead[home_id] = max(lead[home_id], sh - sa)
                lead[away_id] = max(lead[away_id], sa - sh)
    else:
        # overtime: no clock axis, so the lead comes from the drive boundaries
        open_h, open_a = win_open if win_open is not None else (0, 0)
        for ph, pa in ((open_h, open_a), win_close):
            lead[home_id] = max(lead[home_id], ph - pa)
            lead[away_id] = max(lead[away_id], pa - ph)

    result = {tid: {"largest_lead": value} for tid, value in lead.items()}
    if intervals is not None:
        tied_s = round(clockstate["tied"])
        for tid, stats in result.items():
            stats["time_leading_seconds"] = round(clockstate[tid])
            stats["time_tied_seconds"] = tied_s
    return result


class _ResolvedDrive(NamedTuple):
    drive: dict
    team: str
    period: int | None


def _flatten_drives(drives: list[dict] | dict) -> list[dict]:
    """Accept a flat sequence or ESPN's live grouping without mutating either input."""
    if not isinstance(drives, dict):
        return drives
    flat = list(drives.get("previous") or [])
    if drives.get("current"):
        flat.append(drives["current"])
    return flat


def _resolve_drives(drives: list[dict], frame: pl.DataFrame, team_ids: set[str]) -> list[_ResolvedDrive]:
    """Resolve each drive once, keeping the full sequence for cross-window context."""
    ot = pl.DataFrame()
    ot_periods = None
    if {"id", "period", "period.number"} <= set(frame.columns):
        ot = frame.filter(pl.col("period.number") >= 5)
        ot_periods = dict(zip(ot["id"].cast(pl.Utf8).to_list(), ot["period"].to_list(), strict=True))
    # A live feed can repeat drives.current in drives.previous with different play membership.
    # Choose the record before splitting it, so two real possessions can still share a drive id.
    played = set(frame["id"].drop_nulls().cast(pl.String).to_list()) if ot_periods else set()
    drives = _overtime_drives(_unique_by_id(drives, played), ot)
    ordered = []
    for drive in drives:
        team = _team_id(drive)
        if team is not None and team in team_ids:
            ordered.append(_ResolvedDrive(drive, team, _drive_period(drive, ot_periods)))
    return ordered


def _team_totals() -> dict:
    return {
        "total_drives": 0,
        "scoring_drives": 0,
        "td_drives": 0,
        "yards": 0,
        "plays": 0,
        "top_seconds": 0,
        "long_drives_70yds": 0,
        "long_drives_10plays": 0,
        "drives_over_5min": 0,
        "drives_under_1min": 0,
        # DURATION, not clock position: a drive that took under two minutes
        # of game clock, whenever it happened. `under_2` on the plays frame
        # is the other thing -- snaps inside the final two minutes of a half.
        "drives_under_2min": 0,
        "scoring_drives_under_2min": 0,
        "three_and_outs": 0,
        "forced_three_and_outs": 0,
        "points_off_turnovers": 0,
        "success_fd": 0,
        "success_ay": 0,
        "start_yte_sum": 0,
        "start_yte_n": 0,
        "top_by_quarter": {},
    }


def _record_duration(t: dict, d: dict, top: int | None, period: int | None) -> None:
    if top is not None:
        t["top_seconds"] += top
        if period is not None:
            q = t["top_by_quarter"].setdefault(int(period), 0)
            t["top_by_quarter"][int(period)] = q + top
    # Clockless possessions contribute zero seconds but have no measured duration.
    if top is not None and not _overtime_only(d):
        if top >= 300:
            t["drives_over_5min"] += 1
        if top < 60:
            t["drives_under_1min"] += 1
        if top < 120:
            t["drives_under_2min"] += 1
            if d.get("isScore"):
                t["scoring_drives_under_2min"] += 1


def _finishing_play(d: dict) -> str | None:
    """Prefer a scoring play over trailing penalties and PAT notes."""
    last: str | None = None
    for play in reversed(d.get("plays") or []):
        text: str | None = play.get("text")
        if text and play.get("scoringPlay"):
            return text
        if text and last is None:
            last = text
    return last


def _succeeded_by_first_down(d: dict, frame: pl.DataFrame, tid: str) -> bool:
    if d.get("isScore"):
        return True
    sub = frame.filter((pl.col("drive.id") == d.get("id")) & (pl.col("pos_team").cast(pl.Utf8) == tid))
    if "_ot_ids" in d:
        sub = sub.filter(pl.col("id").cast(pl.String).is_in(d["_ot_ids"]))
    return bool(
        sub.select(
            (pl.col("first_down_created") == True).any()  # noqa: E712
            | (pl.col("firstD_by_penalty") == True).any()  # noqa: E712
        ).item()
    )


def _conversions(downs: pl.DataFrame) -> int:
    return int(
        downs.select(((pl.col("first_down_created") == True) | (pl.col("touchdown") == True)).sum()).item()  # noqa: E712
    )


def _summarize_scrimmage(teams: dict[str, dict], frame: pl.DataFrame, periods: set[int] | str | None) -> pl.DataFrame:
    """Add down and rate statistics, returning the same play window for long gains."""
    scrim = frame.filter(pl.col("scrimmage_play") == True)  # noqa: E712
    if periods == "ot":
        scrim = scrim.filter(pl.col("period") > 4)
    elif periods is not None:
        scrim = scrim.filter(pl.col("period").is_in(sorted(periods)))
    for tid, t in teams.items():
        mine = scrim.filter(pl.col("pos_team").cast(pl.Utf8) == tid)
        third = mine.filter(pl.col("down") == 3)
        fourth = mine.filter(pl.col("down") == 4)
        _third_dist = third["distance"].mean() if third.height else None
        t["avg_third_down_distance"] = round(_third_dist, 1) if _third_dist is not None else None
        t["third_downs"] = {"made": _conversions(third), "att": third.height}
        t["fourth_downs"] = {"made": _conversions(fourth), "att": fourth.height}
        t["first_downs"] = {
            "rush": int(mine.select(((pl.col("first_down_created") == True) & (pl.col("rush") == True)).sum()).item()),  # noqa: E712
            "pass": int(mine.select(((pl.col("first_down_created") == True) & (pl.col("pass") == True)).sum()).item()),  # noqa: E712
            "penalty": int(mine.select(pl.col("firstD_by_penalty").sum()).item()),
        }

        n = t["total_drives"] or 1
        t["scoring_pct"] = round(t["scoring_drives"] / n, 3)
        t["td_rate"] = round(t["td_drives"] / n, 3)
        t["drive_success_rate_fd"] = round(t["success_fd"] / n, 3)
        t["drive_success_rate_ay"] = round(t["success_ay"] / n, 3)
        t["avg_yards"] = round(t["yards"] / n, 1)
        t["avg_plays"] = round(t["plays"] / n, 1)
        t["avg_top_seconds"] = round(t["top_seconds"] / n)
        if t["start_yte_n"]:
            yte = t["start_yte_sum"] / t["start_yte_n"]
            own = round(100 - yte)
            t["avg_start_yards_to_endzone"] = round(yte, 1)
            t["avg_start_text"] = f"OWN {own}" if own <= 50 else f"OPP {100 - own}"
        else:
            t["avg_start_yards_to_endzone"] = None
            t["avg_start_text"] = None
        del t["success_fd"], t["success_ay"], t["start_yte_sum"], t["start_yte_n"]
    return scrim


def _in_window(p: int | None, periods: set[int] | str | None) -> bool:
    if periods is None:
        return True
    if periods == "ot":
        return p is not None and p > 4
    return p in periods


def _chart_entry(current: _ResolvedDrive, prior: _ResolvedDrive | None) -> dict:
    d, tid, period = current
    result = (d.get("result") or "").upper()
    top = _drive_top_seconds(d)
    yards = d.get("yards") or 0
    plays = d.get("offensivePlays") or 0

    prev = prior.drive if prior else None
    prev_period = prior.period if prior else None
    first_of_half = prev is None or (prev_period is not None and period is not None and (prev_period <= 2 < period))

    return {
        "team_id": tid,
        "period": period,
        "start_spot": _spot(d, "start"),
        "start_clock": _clock(d, "start"),
        "obtained": _obtained((prev.get("result") if prev else None), first_of_half),
        "end_spot": _spot(d, "end"),
        "end_clock": _clock(d, "end"),
        "result": result or None,
        "plays": plays,
        "yards": yards,
        "top_seconds": top,
    }


def _record_drive(
    current: _ResolvedDrive, entry: dict, frame: pl.DataFrame, team: dict, opponent: dict, is_home: bool
) -> None:
    """Update the two teams' possession counts for one in-window drive."""
    drive, tid, period = current
    yards, plays, result = entry["yards"], entry["plays"], entry["result"]
    yte = _yards_to_endzone(drive, is_home)
    team["total_drives"] += 1
    team["yards"] += yards
    team["plays"] += plays
    _record_duration(team, drive, entry["top_seconds"], period)
    if yards >= 70:
        team["long_drives_70yds"] += 1
    if plays >= 10:
        team["long_drives_10plays"] += 1
    if yte is not None:
        team["start_yte_sum"] += yte
        team["start_yte_n"] += 1
    if drive.get("isScore"):
        team["scoring_drives"] += 1
    if result == "TD":
        team["td_drives"] += 1
    if plays <= 3 and result == "PUNT":
        team["three_and_outs"] += 1
        opponent["forced_three_and_outs"] += 1

    # drive success, both named metrics
    if _succeeded_by_first_down(drive, frame, tid):
        team["success_fd"] += 1
    if yte and (yards / yte) >= 0.5:
        team["success_ay"] += 1
    elif result == "TD":
        team["success_ay"] += 1


def _record_turnover_points(
    teams: dict[str, dict],
    current: _ResolvedDrive,
    prior: _ResolvedDrive | None,
    home_id: str,
    away_id: str,
    before: tuple[int, int],
    after: tuple[int, int],
) -> None:
    """Credit returns on this drive and conversions of the preceding takeaway."""
    drive, tid, _ = current
    opp = away_id if tid == home_id else home_id
    result = (drive.get("result") or "").upper()
    h, a = before
    h2, a2 = after
    own_delta = (h2 - h) if tid == home_id else (a2 - a)
    opp_delta = (a2 - a) if tid == home_id else (h2 - h)
    # a defensive score during the turnover drive itself (pick-six)
    if result in _TURNOVER_RESULTS and opp_delta > 0:
        teams[opp]["points_off_turnovers"] += opp_delta
    # the ensuing possession after a turnover
    if (
        prior is not None
        and (prior.drive.get("result") or "").upper() in _TURNOVER_RESULTS
        and prior.team == opp
        and own_delta > 0
    ):
        teams[tid]["points_off_turnovers"] += own_delta


def _long_plays(scrim: pl.DataFrame, team_ids: set[str]) -> dict[str, list[dict]]:
    """Up to five positive scrimmage gains per team, in descending yardage order."""
    long_plays = {}
    for tid in team_ids:
        top5 = (
            scrim.filter(pl.col("pos_team").cast(pl.Utf8) == tid)
            .sort("statYardage", descending=True, nulls_last=True)
            .head(5)
            .select(["statYardage", "period", "text"])
            .to_dicts()
        )
        long_plays[tid] = [
            {"yards": p["statYardage"], "period": p["period"], "text": p["text"]}
            for p in top5
            if (p["statYardage"] or 0) > 0
        ]
    return long_plays


def create_drive_summary(
    drives: list[dict] | dict,
    frame: pl.DataFrame,
    home_id: str | int,
    away_id: str | int,
    periods: set[int] | str | None = None,
) -> dict | None:
    """Build the StatBroadcast-style drive summary, chart, and long-play lists.

    A drive belongs to the quarter it STARTED in. On a windowed build the
    full drive sequence still provides context (running score, the previous
    drive for OBTAINED and points-off-turnovers), but only in-window drives
    are counted, charted, or listed. ``largest_lead`` and the time-leading /
    time-tied split window too: the score state is read from the whole
    regulation play sequence and then clipped to the window's clock intervals
    (one per contiguous run of quarters, so a gapped set never charges the
    quarter it skipped). Under ``"ot"`` the clock has no axis to integrate over
    and only ``largest_lead`` ships.

    Args:
        drives (list[dict]): the ESPN drives grouping, in game order
            (``previous`` plus the in-progress ``current`` drive, if any).
        frame (pl.DataFrame): the enriched plays frame from
            :meth:`CFBPlayProcess.run_processing_pipeline` (``plays_frame``).
        home_id: ESPN home team id.
        away_id: ESPN away team id.
        periods: optional window -- a set of quarter numbers (e.g. ``{1, 2}``)
            or the string ``"ot"`` (every period > 4). ``None`` = full game.

    Returns:
        dict: ``{"teams": {...}, "chart": [...], "scores": [...],
        "longPlays": {...}}`` keyed by team id, or ``None`` when the inputs
        are unusable (no drives, empty frame, or an empty window).

    Example:
        Full-game summary from a processed game::

            summary = create_drive_summary(drives, game.plays_frame, "52", "61")
    """
    drives = _flatten_drives(drives)
    if not drives or not isinstance(frame, pl.DataFrame) or frame.height == 0:
        return None

    home_id, away_id = str(home_id), str(away_id)
    team_ids = {home_id, away_id}
    teams = {home_id: _team_totals(), away_id: _team_totals()}
    chart = []
    scores = []

    h, a = 0, 0
    # score entering and leaving the window, for the score-state clock below.
    # On a full-game build these collapse to 0-0 and the final score.
    win_open: tuple[int, int] | None = None
    win_close = (0, 0)
    ordered = _resolve_drives(drives, frame, team_ids)
    for i, current in enumerate(ordered):
        d, tid, period = current
        if not _in_window(period, periods):
            # out-of-window drives still advance the running score so
            # points-off-turnovers and OBTAINED stay correct at the seams
            h, a = _score_after(d, h, a)
            continue

        if win_open is None:
            win_open = (h, a)

        prior = ordered[i - 1] if i else None
        entry = _chart_entry(current, prior)
        chart.append(entry)
        opp = away_id if tid == home_id else home_id
        _record_drive(current, entry, frame, teams[tid], teams[opp], tid == home_id)
        h2, a2 = _score_after(d, h, a)
        _record_turnover_points(teams, current, prior, home_id, away_id, (h, a), (h2, a2))
        if d.get("isScore"):
            scores.append(
                {
                    "team_id": tid,
                    "period": period,
                    "result": entry["result"] or "",
                    "description": d.get("description"),
                    "finishing_play": _finishing_play(d),
                }
            )

        h, a = h2, a2
        win_close = (h, a)

    scrim = _summarize_scrimmage(teams, frame, periods)
    clock = _score_clock(
        frame, home_id, away_id, periods=periods, final_score=(h, a), win_open=win_open, win_close=win_close
    )
    for tid, t in teams.items():
        t.update(clock[tid])

    long_plays = _long_plays(scrim, team_ids)

    if periods is not None and not chart:
        return None  # nothing happened in this window
    return {"teams": teams, "chart": chart, "scores": scores, "longPlays": long_plays}
