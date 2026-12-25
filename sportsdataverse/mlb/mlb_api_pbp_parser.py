"""One row per pitch, pickoff throw, substitution or other event of a game, from the MLB Stats API live feed.

:func:`parse_mlb_api_pbp` is the parser of :func:`sportsdataverse.mlb.mlb_pbp`. The feed has the same shape for the
majors, every minor league and the winter, Mexican and college summer leagues, so the columns are fixed: what a level
doesn't measure is null, and games of any two levels stack.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _pandas_ids
from sportsdataverse._parser_common import _as_dict
from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import _SHAPE_ERRORS, _object_rows, _warn_schema_drift

__all__ = ["parse_mlb_api_pbp"]

_TEXT, _INT, _REAL, _BOOL = pl.Utf8, pl.Int64, pl.Float64, pl.Boolean

#: Fields of a ``playEvents[]`` entry, by type, as paths in the feed. ``link`` repeats the id beside it: left out.
_EVENT_FIELDS: dict[Any, str] = {
    _INT: """index pitchNumber player.id details.awayScore details.homeScore details.disengagementNum base
        count.balls count.strikes count.outs pitchData.zone pitchData.breaks.spinRate pitchData.breaks.spinDirection
        replacedPlayer.id umpire.id details.violation.player.id reviewDetails.challengeTeamId
        reviewDetails.player.id""",
    _TEXT: """startTime endTime type playId pfxId actionPlayId battingOrder injuryType details.description details.event
        details.eventType details.code details.call.code details.call.description details.type.code
        details.type.description details.ballColor details.trailColor details.violation.type
        details.violation.description details.violation.player.fullName hitData.trajectory hitData.hardness
        hitData.location position.code position.name position.type position.abbreviation reviewDetails.reviewType
        reviewDetails.player.fullName""",
    _BOOL: """isPitch isBaseRunningPlay isSubstitution details.isInPlay details.isStrike details.isBall details.isOut
        details.isScoringPlay details.hasReview details.fromCatcher details.runnerGoing reviewDetails.isOverturned
        reviewDetails.inProgress""",
    _REAL: """pitchData.startSpeed pitchData.endSpeed pitchData.strikeZoneTop pitchData.strikeZoneBottom
        pitchData.strikeZoneWidth pitchData.strikeZoneDepth pitchData.typeConfidence pitchData.plateTime
        pitchData.extension pitchData.coordinates.aX pitchData.coordinates.aY pitchData.coordinates.aZ
        pitchData.coordinates.pfxX pitchData.coordinates.pfxZ pitchData.coordinates.pX pitchData.coordinates.pZ
        pitchData.coordinates.vX0 pitchData.coordinates.vY0 pitchData.coordinates.vZ0 pitchData.coordinates.x
        pitchData.coordinates.y pitchData.coordinates.x0 pitchData.coordinates.y0 pitchData.coordinates.z0
        pitchData.breaks.breakAngle pitchData.breaks.breakLength pitchData.breaks.breakY
        pitchData.breaks.breakVertical pitchData.breaks.breakVerticalInduced pitchData.breaks.breakHorizontal
        hitData.launchSpeed hitData.launchAngle hitData.totalDistance hitData.coordinates.coordX
        hitData.coordinates.coordY""",
}
#: Fields of the plate appearance (an ``allPlays[]`` entry), on each of its events.
_PLAY_FIELDS: dict[Any, str] = {
    _INT: """result.rbi result.awayScore result.homeScore about.inning about.captivatingIndex matchup.batter.id
        matchup.pitcher.id matchup.postOnFirst.id matchup.postOnSecond.id matchup.postOnThird.id""",
    _TEXT: """result.type result.event result.eventType result.description about.halfInning about.startTime about.endTime
        matchup.batter.fullName matchup.batSide.code matchup.batSide.description matchup.pitcher.fullName
        matchup.pitchHand.code matchup.pitchHand.description matchup.splits.batter matchup.splits.pitcher
        matchup.splits.menOnBase matchup.postOnFirst.fullName matchup.postOnSecond.fullName
        matchup.postOnThird.fullName""",
    _BOOL: """result.isOut about.isTopInning about.isComplete about.isScoringPlay about.hasReview about.hasOut""",
}
#: Fields of a review of the plate appearance's last play, which the feed keeps apart from the reviews of its events.
_REVIEW_FIELDS: dict[Any, str] = {
    _INT: "reviewDetails.challengeTeamId reviewDetails.player.id",
    _TEXT: "reviewDetails.reviewType reviewDetails.player.fullName",
    _BOOL: "reviewDetails.isOverturned reviewDetails.inProgress",
}
#: Fields of ``gameData.teams.<side>``, with the names they get after ``home_`` or ``away_``.
_TEAM_FIELDS = {
    "team": ("name", _TEXT),
    "team_id": ("id", _INT),
    "level_id": ("sport.id", _INT),
    "level_name": ("sport.name", _TEXT),
    "parent_org_id": ("parentOrgId", _INT),
    "parent_org_name": ("parentOrgName", _TEXT),
    "league_id": ("league.id", _INT),
    "league_name": ("league.name", _TEXT),
}
_BASES = ("1B", "2B", "3B")
_POST = {"1B": "postOnFirst", "2B": "postOnSecond", "3B": "postOnThird"}
_PLACED = {"1st": "1B", "2nd": "2B", "3rd": "3B"}


def _named(fields: dict[Any, str]) -> dict[str, tuple[tuple[str, ...], Any]]:
    """Column name -> (path in the feed, dtype)."""
    return {
        underscore(path).replace(".", "_"): (tuple(path.split(".")), dtype)
        for dtype, paths in fields.items()
        for path in paths.split()
    }


_EVENT = _named(_EVENT_FIELDS)
_PLAY = _named(_PLAY_FIELDS) | {f"play_{name}": field for name, field in _named(_REVIEW_FIELDS).items()}
_SCHEMA: dict[str, Any] = {
    "game_pk": _INT,
    "game_date": _TEXT,
    "at_bat_index": _INT,
    **{name: dtype for name, (_, dtype) in _EVENT.items()},
    **{f"count_{part}_start": _INT for part in ("balls", "strikes", "outs")},
    **{f"count_{part}_end": _INT for part in ("balls", "strikes", "outs")},
    **{f"pre_on_{base.lower()}": _INT for base in _BASES},
    "last_pitch_of_ab": _BOOL,
    **{name: dtype for name, (_, dtype) in _PLAY.items()},
    "batting_team": _TEXT,
    "fielding_team": _TEXT,
    **{f"{side}_{name}": dtype for side in ("home", "away") for name, (_, dtype) in _TEAM_FIELDS.items()},
}


def _at(node: Any, path: tuple[str, ...]) -> Any:
    for key in path:
        if not isinstance(node, dict):
            return None
        node = node.get(key)
    return node


def _movements(play: dict[str, Any]) -> list[tuple[int, int | None, str | None, str | None]]:
    """The play's runner movements in order: event index, runner, base left, base reached (None when put out)."""
    out = []
    for runner in _object_rows(play.get("runners")):
        move, details = _as_dict(runner.get("movement")), _as_dict(runner.get("details"))
        if details.get("playIndex") is not None:
            end = None if move.get("isOut") else move.get("end")
            out.append((details["playIndex"], _at(details, ("runner", "id")), move.get("start"), end))
    return sorted(out, key=lambda m: m[0])


class _Bases:
    """Who is on each base before each event of a half-inning."""

    def __init__(self) -> None:
        self.on: dict[str, int | None] = dict.fromkeys(_BASES)

    def move(self, batch: list[tuple[int, int | None, str | None, str | None]]) -> None:
        """Move every runner of ``batch`` at once: all leave their bases, then each stands where he ended."""
        for _, _, start, _ in batch:
            if start in self.on:
                self.on[start] = None
        for runner, end in {runner: end for _, runner, _, end in batch}.items():
            if end in self.on:
                self.on[end] = runner

    def change(self, event: dict[str, Any]) -> None:
        """A pinch runner, or the runner an extra inning opens with: neither is a movement in the feed."""
        player = _at(event, ("player", "id"))
        details = _as_dict(event.get("details"))
        if details.get("eventType") == "runner_placed":
            text = str(details.get("description"))
            self.on[next((base for word, base in _PLACED.items() if word in text), "2B")] = player
        elif event.get("isSubstitution"):
            replaced = _at(event, ("replacedPlayer", "id"))
            for base, runner in self.on.items():
                if runner is not None and runner == replaced:
                    self.on[base] = player

    def settle(self, play: dict[str, Any]) -> None:
        """Take the feed's own word for the bases after the plate appearance."""
        self.on = {base: _at(play, ("matchup", where, "id")) for base, where in _POST.items()}


def _play_rows(play: dict[str, Any], bases: _Bases, outs: int) -> Iterator[dict[str, Any]]:
    """The events of one plate appearance. One without events (it can happen in an old game) is one row."""
    events: list[dict[str, Any]] = _object_rows(play.get("playEvents")) or [{}]
    shared = {name: _at(play, path) for name, (path, _) in _PLAY.items()}
    final = _as_dict(play.get("count"))
    shared |= {f"count_{part}_end": final.get(part) for part in ("balls", "strikes", "outs")}
    index = _at(play, ("about", "atBatIndex"))
    shared["at_bat_index"] = play.get("atBatIndex") if index is None else index
    pitches = [event.get("index") for event in events if event.get("isPitch")]
    count = {"balls": 0, "strikes": 0, "outs": outs}
    waiting = _movements(play)
    for event in events:
        at = event.get("index")
        if at is not None:
            bases.move([m for m in waiting if m[0] < at])
            waiting = [m for m in waiting if m[0] >= at]
        row = {name: _at(event, path) for name, (path, _) in _EVENT.items()}
        row |= {f"count_{part}_start": n for part, n in count.items()}
        row |= {f"pre_on_{base.lower()}": runner for base, runner in bases.on.items()}
        row["last_pitch_of_ab"] = at == pitches[-1] if event.get("isPitch") else None
        yield row | shared
        bases.change(event)
        count = {part: n if row[f"count_{part}"] is None else row[f"count_{part}"] for part, n in count.items()}


def _game(payload: dict[str, Any]) -> dict[str, Any]:
    """What is the same on every row: the game and its two teams."""
    data = _as_dict(payload.get("gameData"))
    when = _as_dict(data.get("datetime"))
    out = {"game_pk": payload.get("gamePk"), "game_date": when.get("officialDate") or when.get("originalDate")}
    for side in ("home", "away"):
        team = _at(data, ("teams", side))
        out |= {f"{side}_{name}": _at(team, tuple(path.split("."))) for name, (path, _) in _TEAM_FIELDS.items()}
    return out


def _rows(payload: dict[str, Any]) -> Iterator[dict[str, Any]]:
    game = _game(payload)
    plays = _as_dict(_at(payload, ("liveData", "plays"))) or payload
    half, bases, outs = None, _Bases(), 0
    for play in _object_rows(plays.get("allPlays")):
        about = _as_dict(play.get("about"))
        if (about.get("inning"), about.get("halfInning")) != half:
            half, bases, outs = (about.get("inning"), about.get("halfInning")), _Bases(), 0
        batting, fielding = ("home", "away") if about.get("halfInning") == "bottom" else ("away", "home")
        sides = {"batting_team": game[f"{batting}_team"], "fielding_team": game[f"{fielding}_team"]}
        for row in _play_rows(play, bases, outs):
            yield game | row | sides
        bases.settle(play)
        outs = _at(play, ("count", "outs")) or 0


def parse_mlb_api_pbp(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a live feed into one row per event: each pitch, pickoff throw, substitution, steal or timeout.

    Every field of the event and of its plate appearance is a column, named by its place in the feed
    (``details.call.code`` is ``details_call_code``); hot and cold zones, links and URL names are left out. The columns
    are the same for every game. Before 2008, and in many minor-league parks still, no pitch is tracked: the pitch
    columns are null there, and what the scorer entered (the call, the count, ``pitch_data_coordinates_x`` and ``_y``)
    is what there is.

    Four things are worked out from the feed: the count and outs before the event (``count_*_start``), the runners on
    base before it (``pre_on_*``), the last pitch of the plate appearance, and which team bats.

    Args:
        payload: Raw JSON from :func:`mlb_pbp_live`, or from :func:`mlb_pbp` with ``return_parsed=False``. The
            play-by-play of :func:`mlb_play_by_play` works too; it has no game or team columns to fill.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) in the order played. Zero rows with the same columns when the payload has no plays.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_pbp_live, parse_mlb_api_pbp
            pbp = parse_mlb_api_pbp(mlb_pbp_live(716390))
            print(pbp.filter(pbp["is_pitch"])["details_type_code"].value_counts())
    """
    try:
        df = pl.DataFrame(list(_rows(_as_dict(payload))), schema=_SCHEMA, strict=False)
    except (*_SHAPE_ERRORS, pl.exceptions.PolarsError) as exc:
        _warn_schema_drift("parse_mlb_api_pbp: allPlays[].playEvents[]", exc, stacklevel=3)
        df = pl.DataFrame(schema=_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df
