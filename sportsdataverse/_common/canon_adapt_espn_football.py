"""ESPN's football summary payload (NFL and college) as the shared play-by-play record.

Values come from the fields the payload has for them, never from the words of a play. Where ESPN's play type is too
vague to say what was attempted, the event stays ``unknown`` and ``event_flags.needs_text`` says so.

What ESPN folds or leaves out, and what is done about it:

* A touchdown and its try are one ESPN row. With ``pointAfterAttempt`` they become two events, the try keyed
  ``"{play id}.7"`` and linked to the touchdown (``try_after``). Without it, a touchdown worth 7 or 8 points has the
  try its points show, and one worth 6 has none.
* ``isTurnover``, ``scoringPlay`` and the scores are per row, so a play's points are the change in the score from the
  row before. Where both scores change, or one goes down, points are 0 and no team is named. ESPN often raises the
  score a row late (on the kickoff after a touchdown): the points stay on the row that shows them,
  ``event_flags.score_disagrees`` marks both rows, and the score's ``provenance`` row has ``conflict``.
* On a kickoff ESPN's ``start.team`` is the kicking team, which has no possession: ``team_key`` is the kicking team and
  ``offense_team_key`` the receiving one, as in nflverse.
* ``yardsToEndzone`` is wrong on about one row in twenty (often where an incomplete pass was thrown to), so
  ``yardline_100`` comes from ``yardLine``, the yards from the home team's goal line: on the captured games ESPN's own
  "TB 40" agrees with ``yardLine`` on every row where the two differ. On a kickoff it is the other way round.
* ``statYardage`` adds a penalty's yards to the play's, and a fumble's. ``yards_gained`` is null where the words of the
  play name either (the one thing they are asked), and ``needs_text`` is set.

Not in the record yet: participants, rosters and box scores.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime, timezone
from typing import Any, NamedTuple
from zoneinfo import ZoneInfo

from sportsdataverse._common.canon_record import GameRecord, make_record
from sportsdataverse._common.canon_render_espn_summary import skeleton
from sportsdataverse._common.canon_schema import CANON_VERSION
from sportsdataverse._common.canon_vocab import EventType, canonical_vocab, event_type, source_values, sources

__all__ = ["espn_football_record"]

#: ESPN's league ids.
_LEAGUES = {"23": "cfb", "28": "nfl"}
_SEASON_TYPES = {1: "preseason", 2: "regular", 3: "postseason", 4: "offseason"}
_PERIODS = 4
_PERIOD_SECONDS = 900.0
#: ``statYardage`` is the play's yards from scrimmage only on these; elsewhere it can be a return or a kick.
_SCRIMMAGE_YARDS = {("rush", "gain"), ("pass", "complete"), ("pass", "incomplete"), ("pass", "sacked")}

Row = dict[str, Any]
Json = dict[str, Any]


class _Game(NamedTuple):
    """What the plays need to know about their game."""

    key: str
    home: str | None
    away: str | None
    ot_seconds: float | None

    def other(self, team: str | None) -> str | None:
        return {self.home: self.away, self.away: self.home}.get(team) if team else None


class _Score(NamedTuple):
    home: int
    away: int

    def plus(self, points: int, *, to_home: bool) -> _Score:
        return _Score(self.home + points, self.away) if to_home else _Score(self.home, self.away + points)


class _Play(NamedTuple):
    """One ESPN row as the record reads it."""

    raw: Json
    drive: Json
    type: EventType
    before: _Score
    after: _Score

    @property
    def key(self) -> str:
        return str(self.raw["id"])

    @property
    def points(self) -> int:
        """Points one team scored on the row; 0 when both scores moved, or one fell."""
        home, away = self.after.home - self.before.home, self.after.away - self.before.away
        return max(home, away) if min(home, away) == 0 else 0

    @property
    def home_scored(self) -> bool:
        return self.after.home > self.before.home

    @property
    def from_scrimmage(self) -> bool:
        return (self.type.type, self.type.outcome) in _SCRIMMAGE_YARDS

    @property
    def mixed_yards(self) -> bool:
        """``statYardage`` has a penalty's or a fumble's yards in it; ESPN says so only in the play's words."""
        words = str(self.raw.get("text") or "").lower()
        return self.from_scrimmage and ("penalty" in words or "fumble" in words)

    @property
    def score_disagrees(self) -> bool:
        """ESPN marks a score on a row that adds no points, or none on a row that does."""
        marked = self.raw.get("scoringPlay")
        return marked is not None and marked != (self.points > 0)


def espn_football_record(payload: Json) -> GameRecord:
    """The record of one game, from ESPN's football ``summary`` payload.

    Args:
        payload: The payload, as parsed from ESPN's JSON. It needs ``header``; without ``drives`` the record has no
            events.

    Returns:
        The record, including the ``source_payload`` that
        :func:`sportsdataverse._common.canon_render_espn_summary.render_espn_summary` gives the payload back from.

    Raises:
        ValueError: The payload is not a football game of a league the record knows.

    Example:
        >>> from sportsdataverse._common.canon_adapt_espn_football import espn_football_record  # doctest: +SKIP
        >>> from sportsdataverse.cfb import espn_cfb_pbp  # doctest: +SKIP
        >>> espn_football_record(espn_cfb_pbp(401767509, raw=True))["events"].height > 100  # doctest: +SKIP
        True
    """
    row = _game_row(payload)
    game = _Game(row["game_key"], row["home_team_key"], row["away_team_key"], row["ot_period_seconds"])
    plays = list(_plays(payload.get("drives") or {}))
    events = _numbered([event for play in plays for event in _events(play, game)])
    row["has_text"] = any(play.raw.get("text") for play in plays)
    periods = [event["period"] for event in events if event["period"] is not None]
    if row["status"] == "final" and periods:
        row["decided_by"] = "ot" if max(periods) > _PERIODS else "regulation"
    record = make_record(
        "football",
        {
            "games": [row],
            "events": events,
            "possessions": _possessions(plays, events, game),
            "text": [_text_row(play, events, game) for play in plays if play.raw.get("text") is not None],
            "provenance": _provenance(game, plays, (row["home_final"], row["away_final"])),
            "event_flags": [flags for play in plays if (flags := _flags(play, game))],
            "football_plays": _football_plays(plays, events, game),
            "football_penalties": [_penalty_row(play, game) for play in plays if play.raw.get("penalty")],
        },
    )
    kept = make_record("football", {"source_payload": skeleton(payload, record, game.key)})
    return GameRecord("football", {**record.tables, "source_payload": kept["source_payload"]})


def _game_row(payload: Json) -> Row:
    header: Json = payload.get("header") or {}
    competition: Json = (header.get("competitions") or [{}])[0]
    ids = dict(part.split(":", 1) for part in str(header.get("uid") or "").split("~") if ":" in part)
    league = _LEAGUES.get(ids.get("l", ""))
    if header.get("id") is None or ids.get("s") != "20" or league is None:
        raise ValueError(f"not an NFL or college football summary (header uid {header.get('uid')!r})")
    sides = {side.get("homeAway"): side for side in competition.get("competitors") or []}
    season = header.get("season") or {}
    status = ((competition.get("status") or {}).get("type") or {}).get("name")
    info: Json = payload.get("gameInfo") or {}
    start = _moment(competition.get("date"))
    return {
        "game_key": str(header["id"]),
        "sport": "football",
        "league": league,
        "season": season.get("year"),
        "season_type": _SEASON_TYPES.get(season.get("type", 0)),
        "season_type_id": season.get("type"),
        "is_postseason": None if season.get("type") is None else season["type"] == 3,
        "week": header.get("week"),
        "week_continuous": None if season.get("type") != 2 else header.get("week"),
        "game_date": _eastern_date(start),
        "start_time_utc": start,
        "home_team_key": _id(sides.get("home")),
        "away_team_key": _id(sides.get("away")),
        "neutral_site": competition.get("neutralSite"),
        "conference_game": competition.get("conferenceCompetition"),
        "venue_key": _id(info.get("venue")),
        "attendance": info.get("attendance"),
        "status": status.removeprefix("STATUS_").lower() if status else None,
        "regulation_periods": _PERIODS,
        "period_seconds": _PERIOD_SECONDS,
        **_overtime(league, season),
        "home_final": _score((sides.get("home") or {}).get("score")),
        "away_final": _score((sides.get("away") or {}).get("score")),
        "final_source": "espn",
        "has_participants": False,
        "has_coords": False,
        "has_lineups": False,
        "has_box_official": False,
        "sources": ["espn"],
        "canon_version": CANON_VERSION,
    }


def _overtime(league: str, season: Json) -> Row:
    """The overtime rule: its format and the seconds in a period (none in college, which has no overtime clock)."""
    if league == "cfb":
        return {"ot_format": "cfb_alternating", "ot_period_seconds": None}
    year = season.get("year")
    if year is None:
        return {}
    postseason = season.get("type") == 3
    # both teams get the ball: playoffs from the 2010 season, every game from 2012; 10 minutes outside the playoffs
    # from 2017
    modified = year >= (2010 if postseason else 2012)
    return {
        "ot_format": "nfl_modified_sudden_death" if modified else "nfl_sudden_death",
        "ot_period_seconds": 900.0 if postseason or year < 2017 else 600.0,
    }


def _plays(drives: Json) -> Iterator[_Play]:
    """Each play once, in the payload's order. A live payload repeats its last drive as ``current``."""
    before, seen = _Score(0, 0), set()
    current = drives.get("current")
    for drive in [*(drives.get("previous") or []), *([current] if current else [])]:
        for raw in drive.get("plays") or []:
            if raw["id"] in seen:
                continue
            seen.add(raw["id"])
            after = _Score(
                before.home if raw.get("homeScore") is None else int(raw["homeScore"]),
                before.away if raw.get("awayScore") is None else int(raw["awayScore"]),
            )
            kind = event_type("football", "espn", "type.text", (raw.get("type") or {}).get("text"))
            yield _Play(raw, drive, kind, before, after)
            before = after


def _events(play: _Play, game: _Game) -> list[Row]:
    """The play's event, and its try when ESPN folded one into the row."""
    raw = play.raw
    period = (raw.get("period") or {}).get("number") or None
    clock = _seconds((raw.get("clock") or {}).get("displayValue"))
    offense, after = _offense(play, game), _id((raw.get("end") or {}).get("team"))
    points = play.points
    outcome = play.type.outcome
    if play.type.family == "try" and outcome is None:
        outcome = "good" if points else "no_good"
    scorer = (game.home if play.home_scored else game.away) if points else None
    event = {
        "game_key": game.key,
        "event_key": play.key,
        "source": "espn",
        "source_event_id": play.key,
        "source_row_key": play.key,
        "period": period,
        "period_type": None if period is None else "regulation" if period <= _PERIODS else "overtime",
        **_clocks(period, clock, game.ot_seconds),
        "wallclock_utc": _moment(raw.get("wallclock")),
        "team_key": _team(play),
        "offense_team_key": offense,
        "offense_team_key_after": after,
        "possession_key": _drive_key(play.drive),
        "event_family": play.type.family,
        "event_type": play.type.type,
        "event_subtype": play.type.subtype,
        "outcome": outcome,
        "points": points,
        "scoring_team_key": scorer,
        **_scores(play.before, play.after),
        "is_nullified": None,
        "source_type_id": _id(raw.get("type")),
        "source_type_text": (raw.get("type") or {}).get("text"),
        "source_mask": 1 << sources()["espn"]["bit"],
    }
    folded = _folded_try(play)
    if folded is None:
        return [event]
    middle = play.before.plus(6, to_home=play.home_scored)
    event.update(_scores(play.before, middle), points=6)
    return [event, _try_event(event, folded, _scores(middle, play.after), points - 6)]


def _folded_try(play: _Play) -> EventType | None:
    """The try in a touchdown's row; None when ESPN has none, or the score does not show a touchdown."""
    if play.points < 6:
        return None
    attempt = (play.raw.get("pointAfterAttempt") or {}).get("id")
    kind = event_type("football", "espn", "pointAfterAttempt.id", None if attempt is None else str(attempt))
    if kind.family != "try" and _touchdown(play):
        kind = event_type("football", "espn", "touchdown.points", str(play.points))
    return kind if kind.family == "try" else None


def _touchdown(play: _Play) -> bool | None:
    """Whether the row is a touchdown, by ESPN's play type or its scoring type; null when neither says."""
    scoring = _scoring_type(play)
    return play.type.facts.get(
        "touchdown", scoring == "touchdown" if scoring or not play.raw.get("scoringPlay") else None
    )


def _scoring_type(play: _Play) -> str | None:
    name = (play.raw.get("scoringType") or {}).get("name", "")
    return source_values("football", "espn", "scoringType.name").get(name)


def _try_event(touchdown: Row, kind: EventType, scores: Row, points: int) -> Row:
    scorer = touchdown["scoring_team_key"]
    return {
        **touchdown,
        "event_key": f"{touchdown['event_key']}.7",
        "parent_event_key": touchdown["event_key"],
        "link_type": "try_after",
        "team_key": scorer,
        "offense_team_key": scorer,
        "event_family": kind.family,
        "event_type": kind.type,
        "event_subtype": kind.subtype,
        "outcome": kind.outcome or ("good" if points else "no_good"),
        **scores,
        "points": points,
        "scoring_team_key": scorer if points else None,
    }


def _team(play: _Play) -> str | None:
    """The team the play is charged to; none on a penalty, whose side only the text names."""
    if play.type.type == "timeout":
        named = [side for side in play.raw.get("teamParticipants") or [] if side.get("timeout") is True]
        return _id(named[0]) if len(named) == 1 else None
    if play.type.family in ("penalty", "admin"):
        return None
    return _id((play.raw.get("start") or {}).get("team"))


def _offense(play: _Play, game: _Game) -> str | None:
    """The team with the ball before the play: the receiving team on a kickoff."""
    start = _id((play.raw.get("start") or {}).get("team"))
    if play.type.type != "kickoff":
        return start
    named = [side for side in play.raw.get("teamParticipants") or [] if side.get("type") == "offense"]
    return (_id(named[0]) if len(named) == 1 else None) or game.other(start)


def _clocks(period: int | None, clock: float | None, ot_seconds: float | None) -> Row:
    """The clock three ways. College overtime is untimed, so its clocks are null."""
    if period is None or clock is None:
        return {"clock_s": clock}
    if period <= _PERIODS:
        left = (_PERIODS - period) * _PERIOD_SECONDS + clock
        return {"clock_s": clock, "game_s_remaining": left, "game_s_elapsed": _PERIODS * _PERIOD_SECONDS - left}
    if ot_seconds is None:
        return {}
    played = _PERIODS * _PERIOD_SECONDS + (period - _PERIODS) * ot_seconds
    return {"clock_s": clock, "game_s_elapsed": played - clock}


def _scores(before: _Score, after: _Score) -> Row:
    return {
        "home_score_before": before.home,
        "away_score_before": before.away,
        "home_score_after": after.home,
        "away_score_after": after.away,
    }


def _numbered(events: list[Row]) -> list[Row]:
    rows = {row: number for number, row in enumerate(dict.fromkeys(event["source_row_key"] for event in events), 1)}
    return [
        {**event, "event_seq": number, "source_seq": rows[event["source_row_key"]]}
        for number, event in enumerate(events, 1)
    ]


def _football_plays(plays: list[_Play], events: list[Row], game: _Game) -> list[Row]:
    families = canonical_vocab("football")["play_families"]
    by_key = {play.key: play for play in plays}
    drives = {key: number for number, key in enumerate(dict.fromkeys(_drive_key(play.drive) for play in plays), 1)}
    rows = []
    for event in events:
        if event["event_family"] not in families:
            continue
        play = by_key[event["source_row_key"]]
        row = {
            "game_key": event["game_key"],
            "event_key": event["event_key"],
            "drive_number": drives[event["possession_key"]],
        }
        folded = event.get("parent_event_key")
        rows.append({**row, **(_folded_try_row(event) if folded else _play_row(play, event, game))})
    return rows


def _folded_try_row(event: Row) -> Row:
    kind = "extra_point" if event["event_type"] == "extra_point" else "two_point"
    return {"touchdown": False, "scoring_type": kind if event["points"] else None}


def _play_row(play: _Play, event: Row, game: _Game) -> Row:
    raw, facts = play.raw, play.type.facts
    before, after = event["offense_team_key"], event["offense_team_key_after"]
    situation = _situation(raw.get("start"), None if before is None else before == game.home)
    if event["event_type"] == "kickoff":
        situation["yardline_100"] = _kickoff_spot(raw.get("start"))
    end = _situation(raw.get("end"), None if after is None else after == game.home)
    distance, yardline = situation["distance"], situation["yardline_100"]
    scoring = _scoring_type(play)
    scored = bool(raw.get("scoringPlay"))
    return {
        **situation,
        **{f"end_{name}": value for name, value in end.items()},
        "goal_to_go": None if distance is None or yardline is None else distance >= yardline,
        "yards_gained": None if play.mixed_yards else raw.get("statYardage") if play.from_scrimmage else None,
        "yards_after_catch": raw.get("yardsAfterCatch"),
        "sack": _is(event, "sacked"),
        "interception": _is(event, "intercepted"),
        "fumble": facts.get("fumble"),
        "fumble_lost": facts.get("fumble_lost"),
        "muffed": facts.get("muffed"),
        "touchdown": _touchdown(play),
        "safety": facts.get("safety", scoring == "safety" if scoring or not scored else None),
        "turnover": raw.get("isTurnover"),
        "possession_change": None if before is None or after is None else before != after,
        "scoring_type": scoring,
    }


def _is(event: Row, outcome: str) -> bool | None:
    """Whether the play ended so; null when ESPN's type does not say."""
    if event["event_family"] == "unknown" or (event["event_type"] == "pass" and event["outcome"] is None):
        return None
    return bool(event["outcome"] == outcome)


def _situation(at: Json | None, home: bool | None) -> Row:
    """Down, distance and the yards to a touchdown for the team with the ball (``home`` says which side it is).

    ESPN gives down 0 or -1 where there is none.
    """
    at = at or {}
    down, line = at.get("down"), at.get("yardLine")
    real = down in (1, 2, 3, 4)
    yardline = None if line is None or home is None else 100 - line if home else line
    return {
        "down": down if real else None,
        "distance": at.get("distance") if real else None,
        "yardline_100": yardline if yardline is not None and 0 <= yardline <= 100 else None,
    }


def _kickoff_spot(at: Json | None) -> int | None:
    """The kicking team's yard line, which is the receiving team's ``yardline_100``.

    ``yardLine`` is often where the kick was caught, and ``yardsToEndzone`` (the kicking team's) 0 where ESPN has none.
    """
    left = (at or {}).get("yardsToEndzone")
    return 100 - left if left is not None and 0 < left <= 100 else None


def _penalty_row(play: _Play, game: _Game) -> Row:
    penalty: Json = play.raw["penalty"]
    kind, status = penalty.get("type") or {}, (penalty.get("status") or {}).get("slug")
    return {
        "game_key": game.key,
        "event_key": play.key,
        "penalty_seq": 1,
        "penalty_type": kind.get("slug"),
        "penalty_text": kind.get("text"),
        "yards": penalty.get("yards"),
        "accepted": None if status is None else status == "accepted",
        "offsetting": None if status is None else status == "offsetting",
        "source": "espn",
    }


def _possessions(plays: list[_Play], events: list[Row], game: _Game) -> list[Row]:
    """ESPN's drives: its own boundaries, which put a kickoff in the receiving team's drive."""
    ends = source_values("football", "espn", "drive.result")
    drives = {_drive_key(play.drive): play.drive for play in reversed(plays)}
    inside: dict[str, list[Row]] = {}
    for event in events:
        inside.setdefault(event["possession_key"], []).append(event)
    rows = []
    for number, (key, own) in enumerate(inside.items(), 1):
        drive = drives[key]
        team = _id(drive.get("team"))
        start, end = drive.get("start") or {}, drive.get("end") or {}
        rows.append(
            {
                "game_key": game.key,
                "possession_key": key,
                "possession_seq": number,
                "team_key": team,
                "opp_team_key": game.other(team),
                "start_event_key": own[0]["event_key"],
                "end_event_key": own[-1]["event_key"],
                "start_period": (start.get("period") or {}).get("number") or None,
                "end_period": (end.get("period") or {}).get("number") or None,
                "start_clock_s": _seconds((start.get("clock") or {}).get("displayValue")),
                "end_clock_s": _seconds((end.get("clock") or {}).get("displayValue")),
                "end_type": ends.get(str(drive.get("result")).upper()),
                "points": None if team is None else sum(e["points"] for e in own if e["scoring_team_key"] == team),
                "n_events": len(own),
                "method": "structured",
                "definition": "espn_drive",
                "plays": drive.get("offensivePlays"),
                "yards": drive.get("yards"),
                "time_of_possession_s": _seconds((drive.get("timeElapsed") or {}).get("displayValue")),
                "source_drive_id": key,
                "source_result": drive.get("result"),
            }
        )
    return rows


def _drive_key(drive: Json) -> str:
    return str(drive["id"])


def _text_row(play: _Play, events: list[Row], game: _Game) -> Row:
    return {
        "game_key": game.key,
        "row_key": play.key,
        "style": "espn",
        "origin": "verbatim",
        "covers": [event["event_key"] for event in events if event["source_row_key"] == play.key],
        "text": play.raw["text"],
        "parse_status": "not_attempted",
    }


def _flags(play: _Play, game: _Game) -> Row | None:
    """What a reader must know about the play: ESPN's type was not in the map, only the text can settle it, or ESPN's
    scores and its ``scoringPlay`` disagree."""
    unmapped = play.type.status == "unmapped"
    flags = {
        "type_unmapped": unmapped,
        "needs_text": unmapped or play.type.needs_text or play.mixed_yards,
        "score_disagrees": play.score_disagrees,
    }
    return {"game_key": game.key, "event_key": play.key, **flags} if any(flags.values()) else None


def _provenance(game: _Game, plays: list[_Play], final: tuple[int | None, int | None]) -> list[Row]:
    if not plays:
        return []
    conflict = any(play.score_disagrees for play in plays) or tuple(plays[-1].after) != final
    return [
        {
            "game_key": game.key,
            "table": "events",
            "field_group": "score",
            "source": "espn",
            "method": "derived",
            "rule": "score_delta@1",
            "conflict": conflict,
        }
    ]


def _id(entity: Json | None) -> str | None:
    value = (entity or {}).get("id")
    return None if value is None else str(value)


def _score(value: Any) -> int | None:
    return None if value in (None, "") else int(value)


def _seconds(display: str | None) -> float | None:
    """``"12:34"`` as seconds; null for anything that is not minutes and seconds."""
    minutes, _, seconds = (display or "").partition(":")
    return float(int(minutes) * 60 + int(seconds)) if minutes.isdigit() and seconds.isdigit() else None


def _moment(text: str | None) -> datetime | None:
    if not text:
        return None
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)


def _eastern_date(moment: datetime | None) -> date | None:
    return None if moment is None else moment.astimezone(ZoneInfo("America/New_York")).date()
