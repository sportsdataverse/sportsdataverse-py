"""MLB's own live feed as the tables of the shared play-by-play record.

The map is data: ``_common/data/canon/map_baseball_mlb.yaml`` says what each play, credit and pitch code is called in
the record, and where each field of the feed goes or why it has no place. :func:`mlb_record` applies it to what
``mlb_pbp_live(game_pk, return_parsed=False)`` returns. Pass its tables to
:func:`sportsdataverse._common.canon_record.make_record` for a full baseball record, in the same tables as
``sportsdataverse/_common/canon_adapt_retrosheet.py`` gives.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from functools import lru_cache
from importlib import resources
from typing import Any, NamedTuple

import polars as pl

from sportsdataverse._common.canon_schema import frame, tables
from sportsdataverse._common.canon_vocab import sources
from sportsdataverse.mlb.mlb_api_pbp_parser import _at, _Bases

__all__ = ["mlb_map", "mlb_record"]

Row = dict[str, Any]

_SOURCE = "mlb"
_HOME_PLATE = 4
_OUTS = 3
_BASES = {"1B": 1, "2B": 2, "3B": 3}
_ENDS = {**_BASES, "score": _HOME_PLATE}
_SIDES = {"top": ("away", "home"), "bottom": ("home", "away")}
_CALLED = ("isBall", "isStrike", "isInPlay")
#: The share of plate appearances with no pitch to spare from which a game's pitches are taken for placeholders. It is
#: at least 0.89 in four games of 1968 and 1978 and a Mexican League one of 2006, and at most 0.25 in 46 other whole
#: games, 1992 to 2026.
_PLACEHOLDERS = 0.75
_PLAY_TABLES = (
    "events",
    "event_participants",
    "baseball_plays",
    "baseball_runner_movements",
    "baseball_pitches",
)


class _Move(NamedTuple):
    """What one play did to one runner: the feed's steps of it as one."""

    row: int  # of the feed, which it calls playIndex
    runner: int
    start: str | None
    end: str | None
    out: bool
    steps: list[Mapping[str, Any]]


class _Play(NamedTuple):
    """One event: a finished plate appearance, or a base-running play during one."""

    at_bat: Mapping[str, Any]
    row: int | None  # of the base-running play; None for the plate appearance
    moves: list[_Move]
    pitches: list[Mapping[str, Any]]  # since the event before it, with throws to a base
    balls_strikes: tuple[int | None, int | None]  # before the last of those pitches
    people: tuple[int | None, int | None]  # batter and pitcher


class _Game(NamedTuple):
    key: str
    teams: dict[str, int | None]
    slots: dict[tuple[str, int], int]  # side and batter to his place in the batting order
    has_pitches: bool
    has_starts: bool  # a feed cut down to its results does not say where a runner came from
    status: str | None


@lru_cache(maxsize=1)
def mlb_map() -> dict[str, Any]:
    """The map file, read once."""
    import yaml

    path = resources.files("sportsdataverse._common") / "data" / "canon" / "map_baseball_mlb.yaml"
    loaded: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return loaded


def _key(number: int | None) -> str | None:
    """MLB's id of a game, team, venue or player as a key."""
    return None if number is None else f"{_SOURCE}:{int(number)}"


def _batting(at_bat: Mapping[str, Any]) -> str:
    """The side at bat."""
    return _SIDES[at_bat["about"]["halfInning"].lower()][0]


def _event_type(name: str | None) -> tuple[str, str]:
    """The family and type of the feed's ``eventType``."""
    mapped = mlb_map()
    name = mapped["renamed"].get(name, name)
    family = next((family for family, types in mapped["event_types"].items() if name in types), None)
    return (family, name) if family and name else ("unknown", "unknown")


def _utc(text: str | None) -> datetime | None:
    return datetime.fromisoformat(text.replace("Z", "+00:00")) if text else None


def _pitch_rows(at_bat: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """The pitches, automatic calls, throws to a base and step-offs of a plate appearance."""
    return [event for event in at_bat.get("playEvents") or [] if event.get("type") != "action"]


def _has_pitches(at_bats: list[Mapping[str, Any]]) -> bool:
    """Whether the feed lists the pitches thrown. For old games it lists the fewest the result needs: a strikeout is
    three swinging strikes, a walk four balls and anything else one pitch."""
    spare, bare = 0, 0
    for at_bat in at_bats:
        thrown = sum(event.get("isPitch") is True for event in _pitch_rows(at_bat))
        kind = _at(at_bat, ("result", "eventType")) or ""
        fewest = 3 if kind.startswith("strikeout") else 4 if kind.endswith("walk") else 1
        spare += thrown > fewest
        bare += thrown == fewest
    return spare + bare > 0 and bare < _PLACEHOLDERS * (spare + bare)


def _moves(at_bat: Mapping[str, Any]) -> list[_Move]:
    """Each play's runners, the lead runner first. A runner's steps of one play (first to second on the hit, second to
    third on the throw) are one move."""
    steps: dict[tuple[int, int], list[Mapping[str, Any]]] = {}
    for step in at_bat.get("runners") or []:
        details = step["details"]
        steps.setdefault((details["playIndex"], details["runner"]["id"]), []).append(step)
    moves = []
    for (index, runner), found in steps.items():
        ends = [step["movement"].get("end") for step in found]
        out = any(step["movement"].get("isOut") for step in found)
        end = None if out else next((end for end in reversed(ends) if end), None)
        moves.append(_Move(index, runner, found[0]["movement"].get("start"), end, out, found))
    return sorted(moves, key=lambda move: (move.row, -_BASES.get(move.start or "", 0)))


def _own_index(at_bat: Mapping[str, Any], moves: list[_Move]) -> int | None:
    """Which of the feed's rows the plate appearance ended on."""
    kind, batter = _at(at_bat, ("result", "eventType")), _at(at_bat, ("matchup", "batter", "id"))
    named = [move.row for move in moves if any(step["details"].get("eventType") == kind for step in move.steps)]
    return max(named or [move.row for move in moves if move.runner == batter], default=None)


def _people(at_bat: Mapping[str, Any], index: int | None, before: int | None) -> tuple[int | None, int | None]:
    """The batter and the pitcher at a row of the feed, which names those at the end of the plate appearance.

    ``before`` is the team's pitcher of the plate appearance before, for a change of pitcher that names only the new
    one.
    """
    batter, pitcher = (_at(at_bat, ("matchup", who, "id")) for who in ("batter", "pitcher"))
    later = [e for e in at_bat.get("playEvents") or [] if index is not None and (e.get("index") or 0) > index]
    for event in reversed(later):
        came, left = (_at(event, (who, "id")) for who in ("player", "replacedPlayer"))
        kind = _at(event, ("details", "eventType"))
        if kind == "offensive_substitution" and came == batter and left:
            batter = left
        elif kind == "pitching_substitution" and came == pitcher:
            pitcher = left or before
    return batter, pitcher


def _plays(at_bat: Mapping[str, Any], pitcher_before: int | None) -> list[_Play]:
    """The events of a plate appearance in order: the base-running plays during it, then how it ended."""
    moves = _moves(at_bat)
    own = _own_index(at_bat, moves)
    finished = _at(at_bat, ("about", "isComplete")) is not False
    stops: list[int | None] = [i for i in sorted({move.row for move in moves}) if not finished or i != own]
    plays, waiting = [], _pitch_rows(at_bat)
    count: tuple[int | None, int | None] = (0, 0)
    for stop in [*stops, *([None] if finished else [])]:
        mine = [event for event in waiting if stop is None or event["index"] <= stop]
        waiting = waiting[len(mine) :]
        before = count
        for event in mine:
            if any(_at(event, ("details", call)) for call in _CALLED):
                before, count = count, (_at(event, ("count", "balls")), _at(event, ("count", "strikes")))
        made = [move for move in moves if move.row == (own if stop is None else stop)]
        plays.append(_Play(at_bat, stop, made, mine, before, _people(at_bat, stop, pitcher_before)))
    return plays


def _named(play: _Play) -> tuple[str | None, str | None]:
    """The feed's type of the event and its words for it."""
    if play.row is None:
        result = play.at_bat.get("result") or {}
        return result.get("eventType"), result.get("event")
    rows = [event for event in play.at_bat.get("playEvents") or [] if event.get("index") == play.row]
    details = [event["details"] for event in rows if event.get("type") == "action"]
    details += [step["details"] for move in play.moves for step in move.steps]
    known = [d for d in details if d.get("eventType") not in (None, "error", "other_out")] or details
    return known[0].get("eventType"), known[0].get("event")


def _movement_row(move: _Move, batter: int | None) -> Row:
    scored = move.end == "score"
    run: Mapping[str, Any] = next(
        (step["details"] for step in move.steps if step["movement"].get("end") == "score"), {}
    )
    reasons = [mlb_map()["steal_reasons"].get(step["details"].get("movementReason")) for step in move.steps]
    start = _BASES.get(move.start or "", 0 if move.runner == batter else None)
    return {
        "runner_key": _key(move.runner),
        "start_base": start,
        "end_base": _ENDS.get(move.end or ""),
        "is_out": move.out,
        "is_scoring": scored,
        "earned": run.get("earned"),
        "rbi": run.get("rbi"),
        "responsible_pitcher_key": _key(_at(run, ("responsiblePitcher", "id"))),
        "movement_reason": next((reason for reason in reasons if reason), "play"),
    }


def _pitch_row(event: Mapping[str, Any]) -> Row:
    details = event.get("details") or {}
    code = _at(details, ("call", "code")) or details.get("code")
    return {
        "code": code,
        "result": mlb_map()["pitches"].get((code or "").removeprefix("+"), "unknown"),
        "is_pitch": event.get("isPitch"),
        "pickoff_by_catcher": bool(details.get("fromCatcher")) or (code or "").startswith("+"),
        "blocked": code in mlb_map()["blocked"],
        "runner_going": details.get("runnerGoing"),
    }


def _dropped_fouls(at_bat: Mapping[str, Any]) -> list[int]:
    """The fielders of the errors that moved nobody. The feed has them among the pitches; it lists the others twice."""
    roles = mlb_map()["credits"]
    steps = at_bat.get("runners") or []
    moved = {
        s["details"]["playIndex"] for s in steps for c in s.get("credits") or [] if roles.get(c["credit"]) == "error"
    }
    lines = [event for event in at_bat.get("playEvents") or [] if _at(event, ("details", "eventType")) == "error"]
    return [event["player"]["id"] for event in lines if event.get("index") not in moved and event.get("player")]


def _credits(play: _Play) -> list[tuple[str, int, int | None, int]]:
    """Role, fielder, position and how often, for each fielder with a putout, an assist or an error."""
    found: Counter[tuple[str, int, int]] = Counter()
    errors: set[tuple[int, str]] = set()
    for credit in (credit for move in play.moves for step in move.steps for credit in step.get("credits") or []):
        role, player = mlb_map()["credits"].get(credit.get("credit")), credit["player"]["id"]
        # the feed repeats an error for every runner it moved
        if role is None or (player, credit["credit"]) in errors:
            continue
        if role == "error":
            errors.add((player, credit["credit"]))
        position = _at(credit, ("position", "code")) or ""
        found[role, player, int(position) if position.isdecimal() else 0] += 1
    for player in _dropped_fouls(play.at_bat) if play.row is None else []:
        found["error", player, 0] += 1
    order = ("putout", "assist", "error")
    ranked = sorted(found.items(), key=lambda item: (order.index(item[0][0]), item[0][2]))
    return [(role, player, position or None, count) for (role, player, position), count in ranked]


def _participants(play: _Play, offense: int | None, defense: int | None) -> list[Row]:
    batter, pitcher = play.people
    people = [("batter", batter, None, 1, offense), ("pitcher", pitcher, 1, 1, defense)]
    people += [(*credit, defense) for credit in _credits(play)]
    slots: Counter[str] = Counter()
    rows = []
    for role, player, position, count, team in people:
        if player is None:
            continue
        slots[role] += 1
        rows.append(
            {
                "role": role,
                "slot": slots[role],
                "player_key": _key(player),
                "team_key": _key(team),
                "position": None if position is None else str(position),
                "count": count,
                "source": _SOURCE,
                "source_player_id": str(player),
            }
        )
    return rows


def _batted_ball(play: _Play, family: str, kind: str) -> Row:
    """Whether the ball was put in play, and what the feed says of how and where."""
    if family != "pa":
        return {"in_play": False if family == "baserunning" else None}
    mapped = mlb_map()
    in_play = None if kind in mapped["play_unknown"] else kind not in mapped["not_in_play"]
    hit: Mapping[str, Any] = (
        next((event["hitData"] for event in reversed(play.pitches) if event.get("hitData")), {}) if in_play else {}
    )
    trajectory = hit.get("trajectory") or None
    last = next((_pitch_row(event)["code"] for event in reversed(play.pitches) if event.get("isPitch")), None)
    bunt = trajectory.startswith("bunt_") if trajectory else None
    if kind.startswith("sac_bunt") or (in_play is False and last in mapped["bunts"]):
        bunt = True
    elif in_play is False:
        bunt = False if last else None
    return {
        "in_play": in_play,
        "bunt": bunt,
        "trajectory": mapped["trajectories"].get(trajectory),
        "hit_location": hit.get("location") or None,
    }


def _play_row(game: _Game, play: _Play, family: str, kind: str) -> Row:
    """The event's own columns but for the bases and the outs."""
    mapped, (batter, pitcher) = mlb_map(), play.people
    matchup = play.at_bat.get("matchup") or {}
    runs = [step["details"] for move in play.moves for step in move.steps if step["movement"].get("end") == "score"]
    known = all("rbi" in run and "teamUnearned" in run for run in runs)
    fielders = [
        _at(credit, ("position", "code"))
        for move in play.moves
        for step in move.steps
        for credit in step.get("credits") or []
        if credit.get("credit") == "f_fielded_ball"
    ]
    is_pa = None if family == "unknown" else family == "pa"
    is_ab = None if is_pa is None or kind in mapped["play_unknown"] else is_pa and kind not in mapped["no_at_bat"]
    return {
        "balls": play.balls_strikes[0] if game.has_pitches else None,
        "strikes": play.balls_strikes[1] if game.has_pitches else None,
        "batting_order_slot": game.slots.get((_batting(play.at_bat), batter or 0)),
        "bat_side": _at(matchup, ("batSide", "code")) if batter == _at(matchup, ("batter", "id")) else None,
        "pitch_hand": _at(matchup, ("pitchHand", "code")) if pitcher == _at(matchup, ("pitcher", "id")) else None,
        "is_pa": is_pa,
        "is_ab": is_ab,
        **_batted_ball(play, family, kind),
        "fielded_by": next((int(code) for code in fielders if code and code.isdecimal()), None),
        "rbi": _at(play.at_bat, ("result", "rbi"))
        if play.row is None
        else (sum(run["rbi"] for run in runs) if known else None),
        "team_unearned_runs": sum(run["teamUnearned"] for run in runs) if known else None,
    }


class _Tally:
    """What changes as a game goes on: the runners, the outs and the score."""

    def __init__(self) -> None:
        self.half: tuple[int, str] | None = None
        self.bases, self.outs, self.score = _Bases(), 0, {"home": 0, "away": 0}
        self.pitchers: dict[str, int | None] = {}
        self.changes: list[dict[str, Any]] = []

    def open(self, at_bat: Mapping[str, Any]) -> tuple[int, str]:
        """The half inning of a plate appearance; a new one starts with nobody on and nobody out."""
        half = (at_bat["about"]["inning"], at_bat["about"]["halfInning"].lower())
        if half != self.half:
            self.half, self.bases, self.outs = half, _Bases(), 0
        self.changes = [event for event in at_bat.get("playEvents") or [] if event.get("type") == "action"]
        return half

    def substitute(self, index: int | None) -> None:
        """Put the pinch runners who came in before a row of the feed on their bases."""
        while self.changes and (index is None or self.changes[0]["index"] < index):
            self.bases.change(self.changes.pop(0))

    def standing(self, when: str) -> Row:
        """The runners on base. Nobody is after the third out."""
        over = when == "after" and self.outs == _OUTS
        return {f"b{n}_{when}": None if over else _key(self.bases.on[base]) for base, n in _BASES.items()}

    def move(self, moves: list[_Move]) -> None:
        self.bases.move([(move.row, move.runner, move.start, move.end) for move in moves])
        self.outs += sum(move.out for move in moves)


def _event_row(game: _Game, play: _Play, half: tuple[int, str], kind: tuple[str, str], seq: int) -> Row:
    named, words = _named(play)
    batter, at_bat = play.people[0], play.at_bat
    safe = any(move.runner == batter and not move.out and move.end for move in play.moves)
    number = str(_at(at_bat, ("about", "atBatIndex")))
    offense = _key(game.teams[_SIDES[half[1]][0]])
    row: Mapping[str, Any] = next(
        (e for e in at_bat.get("playEvents") or [] if play.row is not None and e.get("index") == play.row), {}
    )
    ended = row.get("endTime") if play.row is not None else _at(at_bat, ("about", "endTime"))
    ids = [event["playId"] for event in play.pitches if event.get("isPitch") and event.get("playId")]
    return {
        "event_seq": seq,
        "source": _SOURCE,
        "source_event_id": number if play.row is None else f"{number}:{play.row}",
        "source_row_key": ids[-1] if ids and game.has_pitches else None,
        "source_mask": 1 << sources()[_SOURCE]["bit"],
        "period": half[0],
        "half": half[1],
        "wallclock_utc": _utc(ended),
        "possession_key": f"{game.key}:{half[0]}:{half[1]}",
        "team_key": offense,
        "offense_team_key": offense,
        "event_family": kind[0],
        "event_type": kind[1],
        "outcome": "safe" if kind[1] == "strikeout" and safe else None,
        "source_type_id": named,
        "source_type_text": words,
    }


def _add_play(game: _Game, tally: _Tally, play: _Play, half: tuple[int, str], rows: dict[str, list[Row]]) -> None:
    """Add one event to the tables, and what it did to the bases, the outs and the score."""
    kind = _event_type(_named(play)[0])
    event = _event_row(game, play, half, kind, len(rows["events"]) + 1)
    keys = {"game_key": game.key, "event_key": f"{game.key}:{event['source_event_id']}"}
    batting, fielding = _SIDES[half[1]]
    tally.substitute(play.row)
    was = {**tally.standing("before"), "outs_before": tally.outs}
    score = {f"{side}_score_before": runs for side, runs in tally.score.items()}
    runs = sum(move.end == "score" for move in play.moves)
    tally.move(play.moves)
    tally.score[batting] += runs
    score |= {f"{side}_score_after": now for side, now in tally.score.items()}
    scorer = event["team_key"] if runs else None
    rows["events"].append({**keys, **event, "points": runs, "scoring_team_key": scorer, **score})
    bases = {**was, **tally.standing("after")}
    if not game.has_starts:
        bases = {**dict.fromkeys(bases), "outs_before": was["outs_before"]}
    rows["baseball_plays"].append({**keys, **bases, "outs_after": tally.outs, **_play_row(game, play, *kind)})
    people = _participants(play, game.teams[batting], game.teams[fielding])
    rows["event_participants"] += [{**keys, **row} for row in people]
    # a strikeout whose batter got to first has a step that goes nowhere
    moved = [_movement_row(move, play.people[0]) for move in play.moves if move.out or move.end]
    rows["baseball_runner_movements"] += [{**keys, "movement_seq": i, **row} for i, row in enumerate(moved, 1)]
    if game.has_pitches:
        thrown = [_pitch_row(pitch) for pitch in play.pitches]
        rows["baseball_pitches"] += [{**keys, "pitch_seq": i, **row} for i, row in enumerate(thrown, 1)]


def _possessions(game: _Game, events: list[Row], outs: list[int]) -> list[Row]:
    """One row per half inning, the batting team's turn. It ends on three outs or, short of them, with the game.

    Null for the half inning a game still being played, or stopped, is in.
    """
    over = game.status == "final"
    halves: dict[str, list[tuple[Row, int]]] = {}
    for event, after in zip(events, outs, strict=True):
        halves.setdefault(event["possession_key"], []).append((event, after))
    rows = []
    for number, (key, found) in enumerate(halves.items(), 1):
        first, (last, after) = found[0][0], found[-1]
        end = "three_outs" if after == _OUTS else "end_of_game" if over and number == len(halves) else None
        rows.append(
            {
                "game_key": game.key,
                "possession_key": key,
                "possession_seq": number,
                "team_key": first["team_key"],
                "opp_team_key": _key(game.teams[_SIDES[first["half"]][1]]),
                "start_event_key": first["event_key"],
                "end_event_key": last["event_key"],
                "start_period": first["period"],
                "end_period": first["period"],
                "end_type": end,
                "points": sum(event["points"] for event, _ in found),
                "n_events": len(found),
                "method": "structured",
                "definition": "half_inning",
            }
        )
    return rows


def _said(word: str | None) -> str | None:
    """A word of the weather, or null where the feed has a word for no word."""
    return None if word in (None, "", "None", "Unknown") else word


def _game_row(payload: Mapping[str, Any], game: _Game, at_bats: list[Mapping[str, Any]]) -> Row:
    """The game's own row. A game still being played has the score so far."""
    data, mapped = payload.get("gameData") or {}, mlb_map()
    kind, when = _at(data, ("game", "type")), data.get("datetime") or {}
    known = _at(data, ("status", "startTimeTBD")) is False
    local = f"{when['time']}{when['ampm']}" if when.get("time") and when.get("ampm") else None
    wind = re.match(r"(\d+) mph, *(.*)", _at(data, ("weather", "wind")) or "")
    temperature = _at(data, ("weather", "temp")) or ""
    season, resumed = _at(data, ("game", "season")), when.get("resumeDate")
    double = _at(data, ("game", "doubleHeader"))
    season_type = mapped["season_types"].get(kind)
    line = _at(payload, ("liveData", "linescore")) or {}
    last = at_bats[-1].get("result") or {} if at_bats else {}
    final = {side: _at(line, ("teams", side, "runs")) for side in game.teams}
    events = [event for at_bat in at_bats for event in at_bat.get("playEvents") or []]
    extra = bool(at_bats) and at_bats[-1]["about"]["inning"] > (line.get("scheduledInnings") or 99)
    placed = any(_at(event, ("details", "eventType")) == "runner_placed" for event in events)
    return {
        "game_key": game.key,
        "sport": "baseball",
        "league": mapped["leagues"].get(_at(data, ("teams", "home", "sport", "id"))),
        "season": int(season) if season else None,
        "season_type": season_type,
        "is_postseason": None if season_type is None else season_type == "postseason",
        "source_season_type": kind,
        "game_date": date.fromisoformat(when["officialDate"]) if when.get("officialDate") else None,
        "start_time_utc": _utc(when.get("resumedFromDateTime") or when.get("dateTime")) if known else None,
        "start_time_local": local if known and not resumed else None,
        "day_night": None if resumed else when.get("dayNight"),
        "doubleheader_game": None if double is None else 0 if double == "N" else _at(data, ("game", "gameNumber")),
        **{f"{side}_team_key": _key(team) for side, team in game.teams.items()},
        "venue_key": _key(_at(data, ("venue", "id"))),
        "attendance": _at(data, ("gameInfo", "attendance")),
        "duration_minutes": _at(data, ("gameInfo", "gameDurationMinutes")),
        "status": game.status,
        "scheduled_innings": line.get("scheduledInnings"),
        "extra_inning_rule": "runner_on_2b" if placed else "none" if extra else None,
        "resumed_date": date.fromisoformat(resumed[:10]) if resumed else None,
        "temperature_f": int(temperature) if temperature.isdecimal() else None,
        "sky": _said(_at(data, ("weather", "condition"))),
        "wind_mph": int(wind[1]) if wind else None,
        "wind_direction": _said(wind[2]) if wind else None,
        **{f"{side}_final": last.get(f"{side}Score") if runs is None else runs for side, runs in final.items()},
        "final_source": _SOURCE,
        "has_participants": True,
        "has_text": False,
        "has_coords": False,
        "has_lineups": False,
        "has_box_official": bool(_at(payload, ("liveData", "boxscore"))),
        "sources": [_SOURCE],
    }


def _read_game(payload: Mapping[str, Any], at_bats: list[Mapping[str, Any]]) -> _Game:
    if payload.get("gamePk") is None:
        raise ValueError("a live feed without a gamePk: pass what mlb_pbp_live(game_pk, return_parsed=False) returns")
    box = _at(payload, ("liveData", "boxscore", "teams")) or {}
    sides = ("home", "away")
    players = [(side, player) for side in sides for player in (_at(box, (side, "players")) or {}).values()]
    steps = [step["movement"] for at_bat in at_bats for step in at_bat.get("runners") or []]
    return _Game(
        key=f"{_SOURCE}:{int(payload['gamePk'])}",
        teams={s: _at(payload, ("gameData", "teams", s, "id")) or _at(box, (s, "team", "id")) for s in sides},
        slots={(s, p["person"]["id"]): int(p["battingOrder"]) // 100 for s, p in players if p.get("battingOrder")},
        has_pitches=_has_pitches(at_bats),
        has_starts=all("start" in step for step in steps),
        status=mlb_map()["statuses"].get(_at(payload, ("gameData", "status", "codedGameState"))),
    )


def _one_game(payload: Mapping[str, Any]) -> dict[str, list[Row]]:
    at_bats: list[Mapping[str, Any]] = _at(payload, ("liveData", "plays", "allPlays")) or []
    game, tally = _read_game(payload, at_bats), _Tally()
    rows: dict[str, list[Row]] = {name: [] for name in _PLAY_TABLES}
    for at_bat in at_bats:
        half = tally.open(at_bat)
        fielding = _SIDES[half[1]][1]
        for play in _plays(at_bat, tally.pitchers.get(fielding)):
            _add_play(game, tally, play, half, rows)
        tally.substitute(None)
        tally.pitchers[fielding] = _at(at_bat, ("matchup", "pitcher", "id"))
    outs = [row["outs_after"] for row in rows["baseball_plays"]]
    return {
        "games": [_game_row(payload, game, at_bats)],
        "possessions": _possessions(game, rows["events"], outs),
        **rows,
    }


def mlb_record(games: Iterable[Mapping[str, Any]]) -> dict[str, pl.DataFrame]:
    """MLB's live feed as the tables of the shared play-by-play record.

    An event is a finished plate appearance, or a base-running play during one: a steal, a pickoff, a wild pitch. An
    error or an out on the bases that is part of a play belongs to that play. Substitutions, mound visits and reviews
    are no events. The runners, the outs and the score are counted from the feed's runner movements, and the home team
    is the one that bats in the bottom halves.

    The feed names one pitcher for a plate appearance, the one who finished it. Where the pitcher changed on the way,
    the pitches of both are in that event, and a walk that the scorer charges to the first is under the second.

    What the feed does not say is null: the catcher and the batter's position, the order of the throws, and the pitcher
    responsible for a runner who did not score. For the games of 1968 and 1978 looked at, and a minor-league one of
    2006, the feed lists placeholders in place of the pitches (every strikeout is three swinging strikes). Such a game
    has no ``baseball_pitches``, and its balls and strikes are null. That is told from the share of plate appearances
    with no pitch to spare, so pass whole games.

    Args:
        games: One raw live feed per game, from ``mlb_pbp_live(game_pk, return_parsed=False)``.

    Returns:
        dict[str, pl.DataFrame]: ``games``, ``possessions`` (half innings), ``events``, ``event_participants``,
        ``baseball_plays`` (the plate appearances), ``baseball_runner_movements`` and ``baseball_pitches``. Every id is
        text that starts with ``mlb:``. Umpires, decisions and lineups are not mapped yet.

    Raises:
        ValueError: A payload has no ``gamePk``.

    Example:
        Quick start::

            from sportsdataverse._common.canon_record import make_record, validate_record
            from sportsdataverse.mlb import mlb_pbp_live
            from sportsdataverse.mlb._canon_adapt import mlb_record
            game = mlb_pbp_live(813032, return_parsed=False)
            record = validate_record(make_record("baseball", mlb_record([game])))
    """
    rows: dict[str, list[Row]] = {}
    for payload in games:
        for name, found in _one_game(payload).items():
            rows.setdefault(name, []).extend(found)
    schema = tables("baseball")
    return {name: frame(schema[name], found) for name, found in rows.items()}
