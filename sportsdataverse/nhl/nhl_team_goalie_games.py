"""Team and goalie game tables, and how long everyone had been out for each shot.

The other half of :mod:`sportsdataverse.nhl.nhl_on_ice`, built on the same line changes and situations:

* :func:`nhl_team_games` -- one row per team, game and situation: time, every shot value for and against,
  and the box counts both ways.
* :func:`nhl_goalie_games` -- one row per goalie, game and situation: time in goal, what they faced and what
  got in, against what was expected.
* :func:`nhl_shot_shift_context` -- one row per shot: how long the shooter and both groups had been on the ice.

The columns cover what MoneyPuck.com publishes per team, per goalie and per shot; none of its numbers are used.
"""

from __future__ import annotations

import itertools
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

import numpy as np
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.nhl._skater_positions import _with_unlisted
from sportsdataverse.nhl.nhl_on_ice import (
    SITUATIONS,
    _attempts,
    _box,
    _Chart,
    _charted_nets,
    _charts,
    _filled,
    _positions,
    _prepare,
    _summed,
    _TEAM_BOX,
    _unlisted_fives,
    _with_all,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nhl_goalie_games", "nhl_shot_shift_context", "nhl_team_games"]

_ORDER = {"all": 0, **{s: i + 1 for i, s in enumerate(SITUATIONS)}}
_MIRROR = {"5v4": "4v5", "4v5": "5v4"}
_GOALIE_BOX = ("penalties_taken", "penalty_minutes")
#: Seconds in a period, regulation and playoff overtime alike.
_PERIOD = 1200
_SHARES = (("shot_attempts", "attempt"), ("unblocked_attempts", "unblocked"), ("goals", "goal"), ("xg", "xg"))


def _teams(p: pl.DataFrame) -> pl.DataFrame:
    return p.group_by("game_id").agg(pl.col("season", "home_abbr", "away_abbr").drop_nulls().first())


def _named(out: pl.DataFrame) -> pl.DataFrame:
    return out.with_columns(
        team_abbr=pl.when("home").then("home_abbr").otherwise("away_abbr"),
        opponent_abbr=pl.when("home").then("away_abbr").otherwise("home_abbr"),
        is_home=pl.col("home"),
        _o=pl.col("situation").replace_strict(_ORDER, return_dtype=pl.Int64),
    ).drop("home", "home_abbr", "away_abbr")


def nhl_team_games(
    pbp: pl.DataFrame,
    shots: pl.DataFrame,
    *,
    shifts: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """One row per team, game and situation: time played, shot values for and against, box counts both ways.

    ``situation`` is read from the team's side as in :func:`nhl_skater_games`: ``all``, ``5v5``, ``5v4`` (this team
    on the power play), ``4v5`` or ``other``. The four add up to ``all``.

    ``for_*`` / ``against_*`` hold every column of :func:`nhl_shot_value_summary` for the team's shots and the
    opponent's, and hits, takeaways, giveaways, faceoffs won, blocks and penalties for each side. A bench penalty
    counts here though no player took it. ``*_share`` is the team's part of the two; recompute it after summing.

    Args:
        pbp: the ``load_nhl_pbp_full``-shaped frame ``shots`` came from, line changes included.
        shots: :func:`nhl_shot_value` output for the same games.
        shifts: line changes for plays that carry none, as in :func:`nhl_skater_games`.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: five rows per team and game, zeros where a situation never came up. Games without line
        changes are absent.

    Raises:
        ValueError: ``pbp`` or ``shifts`` lacks a column the calculation needs.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shot_value, nhl_team_games
            pbp = load_nhl_pbp_full([2026])
            teams = nhl_team_games(pbp, nhl_shot_value(pbp, xg_scored=True))

        Season share of expected goals at 5v5::

            five = teams.filter(pl.col("situation") == "5v5").group_by("team_abbr").agg(pl.col("for_xg", "against_xg").sum())
            five.with_columns(share=pl.col("for_xg") / (pl.col("for_xg") + pl.col("against_xg"))).sort("share")
    """
    p, changes, goalies = _prepare(pbp, shifts)
    charts = dict(_charts(p, changes, goalies))
    p = _charted_nets(p, charts)
    time = [(g, h, s, int(m.sum())) for g, c in charts.items() for h in (True, False) for s, m in c.masks[h].items()]
    schema = {"game_id": pl.Int64(), "home": pl.Boolean(), "situation": pl.Utf8(), "ice_time": pl.Int64()}
    by = ["game_id", "home", "situation"]
    out = _with_all(pl.DataFrame(time, schema=schema, orient="row")).group_by(by).agg(pl.col("ice_time").sum())
    a = _attempts(p, shots, charts)
    box = _box(p, "home")
    box = box.select(*by, *[pl.col(c) if c in box.columns else pl.lit(0).cast(pl.Int64).alias(c) for c in _TEAM_BOX])
    theirs = box.with_columns(home=pl.col("home").not_(), situation=pl.col("situation").replace(_MIRROR))
    for d, home, counts in (("for", pl.col("is_home"), box), ("against", pl.col("is_home").not_(), theirs)):
        value = _summed(_with_all(a.with_columns(situation=pl.col(f"sit_{d}"), home=home)), by, f"{d}_")
        out = out.join(value, on=by, how="left")
        out = out.join(counts.rename({c: f"{d}_{c}" for c in _TEAM_BOX}), on=by, how="left")
    out = _named(_filled(out).join(_teams(p), on="game_id", how="left"))
    share = []
    for m, n in _SHARES:
        both = pl.col(f"for_{m}") + pl.col(f"against_{m}")
        share.append(pl.when(both > 0).then(pl.col(f"for_{m}") / both).alias(f"{n}_share"))
    lead = ["season", "game_id", "team_abbr", "opponent_abbr", "is_home", "situation", "ice_time"]
    lead += [f"{n}_share" for _, n in _SHARES]
    out = out.with_columns(share).sort("game_id", "is_home", "_o").drop("_o")
    out = out.select(*lead, *[c for c in out.columns if c not in lead])
    return _as_pandas(out) if return_as_pandas else out


def _goalie_runs(start: int, stop: int, who: list[tuple[int, int]]) -> list[tuple[int, int, int]]:
    """``(start, stop, goalie)`` for a stretch in which the shots name ``who``: ``(second, goalie)`` in time order.

    One goalie takes over from another at the period break between their shots, or, without one, right after the last
    shot the first of them faced.
    """
    runs = []
    for (last, i), (first, j) in itertools.pairwise(who):
        if i != j:
            whistle = -(-last // _PERIOD) * _PERIOD
            change = whistle if whistle < first else last
            runs.append((start, change, i))
            start = change
    return [*runs, (start, stop, who[-1][1])]


def _goalie_time(
    g: int, c: _Chart, named: list[tuple[int, bool, int]], faced: list[tuple[int, bool, int]]
) -> tuple[list[tuple], list[tuple], list[tuple]]:
    """Seconds in goal per goalie and situation, each side's starter, and the stretches the chart had wrong.

    ``named`` is the goalie on each play, ``faced`` the one the league names on a shot. Where the chart lists somebody
    else than the shots do, or two goalies in one net, the shots decide.
    """
    on: dict[tuple[bool, int], np.ndarray] = {
        (bool(c.home[r]), c.players[r]): c.on[r].copy() for r in np.flatnonzero(c.goalie)
    }
    back = _restore_goalies(c, on, named)
    for h in (True, False):
        back += _follow_shots(h, on, sorted((t, i) for t, home, i in faced if home == h))
    time = [(g, i, h, s, int(sec[c.masks[h][s]].sum())) for (h, i), sec in on.items() for s in SITUATIONS]
    first_in = []
    for h in (True, False):
        entered = [(int(np.argmax(sec)), i) for (home, i), sec in on.items() if home == h and sec.any()]
        if entered:
            first_in.append((g, min(entered)[1], True))
    return time, first_in, [(g, *stretch) for stretch in back]


def _restore_goalies(c: _Chart, on: dict[tuple[bool, int], np.ndarray], named: list[tuple[int, bool, int]]) -> list:
    """Give the stretches whose goalie the chart forgot to the goalie most plays inside them name."""
    back = []
    for h, start, stop in c.filled:
        who = [i for t, home, i in named if home == h and start < t < stop]
        if who:
            i = max(set(who), key=who.count)
            on.setdefault((h, i), np.zeros(c.on.shape[1], dtype=bool))[start:stop] = True
            back.append((h, start, stop, i))
    return back


def _follow_shots(h: bool, on: dict[tuple[bool, int], np.ndarray], shots: list[tuple[int, int]]) -> list:
    """Rewrite one net's chart wherever its shots, ``(second, goalie)``, say somebody else was in it."""
    back: list[tuple] = []
    charted = {i: sec for (home, i), sec in on.items() if home == h}
    if not charted or not shots:
        return back
    lists = np.array(list(charted.values()))
    edge: list[int] = (np.flatnonzero((lists[:, 1:] != lists[:, :-1]).any(0)) + 1).tolist()
    for start, stop in zip([0, *edge], [*edge, lists.shape[1]], strict=True):
        there = {i for i, here in zip(charted, lists[:, start], strict=True) if here}
        # a shot belongs to the second before it, as for the skaters
        by = [x for x in shots if start < x[0] <= stop]
        if not there or (len(there) == 1 and {i for _, i in by} <= there):
            continue
        by = by or [max([x for x in shots if x[0] <= start], default=shots[0])]
        for i in there:
            on[h, i][start:stop] = False
        for first, last, i in _goalie_runs(start, stop, by):
            on.setdefault((h, i), np.zeros(lists.shape[1], dtype=bool))[first:last] = True
            back.append((h, first, last, i))
    return back


def _goalies_seen(p: pl.DataFrame) -> tuple[dict[int, list], dict[int, list]]:
    """``(second, home side, goalie)`` by game: who each play lists in either net, and who the league says faced a shot."""
    named: dict[int, list[tuple[int, bool, int]]] = {}
    plays = p.filter(pl.col("event_type") != "CHANGE")
    for side, h in (("home", True), ("away", False)):
        # A stale chart entry at an empty-net attempt cannot restore the defending goalie.
        present = pl.lit(True)
        if "empty_net" in plays.columns:
            defending = pl.col("event_team_abbr") == pl.col("away_abbr" if h else "home_abbr")
            present = ~(pl.col("empty_net").cast(pl.Boolean) & defending).fill_null(False)
        who = plays.filter(present).select("game_id", "game_seconds", pl.col(f"{side}_goalie_id").cast(pl.Int64))
        for g, t, i in who.drop_nulls().iter_rows():
            named.setdefault(g, []).append((t, h, i))
    faced: dict[int, list[tuple[int, bool, int]]] = {}
    if "event_goalie_id" in p.columns:
        shot = pl.col("event_type").is_in(["SHOT", "MISSED_SHOT", "GOAL"])
        if "empty_net" in p.columns:
            shot &= ~pl.col("empty_net").cast(pl.Boolean).fill_null(False)
        by_home = pl.col("event_team_abbr") == pl.col("home_abbr")
        for g, *row in (
            p.filter(shot)
            .select("game_id", "game_seconds", by_home.not_(), pl.col("event_goalie_id").cast(pl.Int64))
            .drop_nulls()
            .iter_rows()
        ):
            faced.setdefault(g, []).append(tuple(row))
    return named, faced


def _faced_attempts(p: pl.DataFrame, shots: pl.DataFrame, charts: dict[int, _Chart], back: list[tuple]) -> pl.DataFrame:
    """The attempts of ``shots`` with the goalie who faced each, from the goalie's side; none for an empty net."""
    net = p.select("game_id", "event_id", "home_goalie_id", "away_goalie_id").unique(["game_id", "event_id"])
    a = _attempts(p, shots, charts).filter(pl.col("game_id").is_in(list(charts)))
    a = a.join(net, on=["game_id", "event_id"], how="left")
    behind = pl.when("is_home").then("away_goalie_id").otherwise("home_goalie_id").cast(pl.Int64)
    # a blocked shot names no goalie, so where the chart had the wrong one or none it takes the goalie put there
    gaps = pl.DataFrame(back, schema={"game_id": pl.Int64(), "home": pl.Boolean(), "start": pl.Int64(), "stop": pl.Int64(), "_back": pl.Int64()}, orient="row")  # fmt: skip
    lost = a.select("game_id", "event_id", "game_seconds", home=pl.col("is_home").not_()).join(
        gaps, on=["game_id", "home"]
    )
    lost = lost.filter(pl.col("game_seconds").is_between("start", "stop", closed="right"))
    a = a.join(
        lost.select("game_id", "event_id", "_back").unique(["game_id", "event_id"]),
        on=["game_id", "event_id"],
        how="left",
    )
    return a.with_columns(
        player_id=pl.coalesce(
            pl.when(pl.col("is_unblocked") & ~pl.col("empty_net").fill_null(False)).then("goalie_id"),
            pl.when(pl.col("empty_net") == False).then(pl.coalesce("_back", "goalie_id", behind)),
        ),
        situation=pl.col("sit_against"),
        home=pl.col("is_home").not_(),
    ).filter(pl.col("player_id").is_not_null())


def nhl_goalie_games(
    pbp: pl.DataFrame,
    shots: pl.DataFrame,
    *,
    shifts: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """One row per goalie, game and situation: time in goal, shots and expected goals faced, goals saved.

    ``situation`` is read from the goalie's side: ``5v4`` means their own team has the power play. Shots into an
    empty net belong to nobody, and neither does a shot the plays name no goalie for.

    Every column of :func:`nhl_shot_value_summary` counts what the goalie faced, by danger and by what came next.
    ``goals_saved_above_expected`` is ``xg`` less ``goals``, unadjusted; :func:`nhl_goalie_gsax` rates goalies from it.
    A goal whose shot has no ``xg`` is in ``goals`` but not in that difference.

    Args:
        pbp: the ``load_nhl_pbp_full``-shaped frame ``shots`` came from, line changes included.
        shots: :func:`nhl_shot_value` output for the same games.
        shifts: line changes for plays that carry none, as in :func:`nhl_skater_games`.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: one row per goalie, game and situation played, plus ``all``. ``started`` marks the goalie in
        net when the game began. Games without line changes are absent.

    Raises:
        ValueError: ``pbp`` or ``shifts`` lacks a column the calculation needs.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import load_nhl_pbp_full, nhl_goalie_games, nhl_shot_value
            pbp = load_nhl_pbp_full([2026])
            goalies = nhl_goalie_games(pbp, nhl_shot_value(pbp, xg_scored=True))

        Goals saved above expected this season::

            whole = goalies.filter(pl.col("situation") == "all")
            whole.group_by("player_id").agg(pl.col("goals_saved_above_expected").sum()).sort("goals_saved_above_expected")
    """
    p, changes, goalies = _prepare(pbp, shifts)
    named, faced = _goalies_seen(p)
    charts: dict[int, _Chart] = {}
    time: list[tuple] = []
    first: list[tuple] = []
    back: list[tuple] = []
    for g, c in _charts(p, changes, goalies):
        charts[g] = c
        seconds, starters, restored = _goalie_time(g, c, named.get(g, []), faced.get(g, []))
        time += seconds
        first += starters
        back += restored
    p = _charted_nets(p, charts)
    ids = {"game_id": pl.Int64(), "player_id": pl.Int64()}
    schema = {**ids, "home": pl.Boolean(), "situation": pl.Utf8(), "ice_time": pl.Int64()}
    by = ["game_id", "player_id", "home", "situation"]
    out = _with_all(pl.DataFrame(time, schema=schema, orient="row")).group_by(by).agg(pl.col("ice_time").sum())
    a = _with_all(_faced_attempts(p, shots, charts, back))
    # a goal without an xG (no location in the feed, or left empty by nhl_xg) says nothing about the goalie
    rated = a.filter(pl.col("xg").is_not_null()).group_by(by).agg(_rated=pl.col("is_goal").sum().cast(pl.Int64))
    out = out.join(_summed(a, by, ""), on=by, how="full", coalesce=True).join(rated, on=by, how="left")
    box = _box(p)
    box = box.select("game_id", "player_id", "situation", *[c for c in _GOALIE_BOX if c in box.columns])
    out = out.join(box, on=["game_id", "player_id", "situation"], how="left")
    out = _filled(out)
    out = out.filter((pl.col("ice_time") > 0) | (pl.col("shot_attempts") > 0))
    starter = pl.DataFrame(first, schema={**ids, "started": pl.Boolean()}, orient="row")
    out = _named(out.join(_teams(p), on="game_id", how="left").join(starter, on=["game_id", "player_id"], how="left"))
    out = out.with_columns(
        started=pl.col("started").fill_null(False),
        saves=pl.col("shots_on_goal") - pl.col("goals"),
        goals_saved_above_expected=pl.col("xg") - pl.col("_rated").fill_null(0),
    ).drop("_rated")
    lead = [
        "season",
        "game_id",
        "player_id",
        "team_abbr",
        "opponent_abbr",
        "is_home",
        "started",
        "situation",
        "ice_time",
    ]
    lead += ["goals_saved_above_expected", "saves"]
    out = out.sort("game_id", "is_home", "player_id", "_o").drop("_o")
    out = out.select(*lead, *[c for c in out.columns if c not in lead])
    return _as_pandas(out) if return_as_pandas else out


_GROUPS = (("", None), ("forwards_", "F"), ("defence_", "D"))
_TIMES = ("average_time_on_ice", "max_time_on_ice", "min_time_on_ice")


def _spread(v: np.ndarray) -> tuple[float | None, int | None, int | None]:
    return (float(v.mean()), int(v.max()), int(v.min())) if v.size else (None, None, None)


class _Box:
    """One side's penalty box: at most two terms run at once, one per player, and the rest wait their turn."""

    def __init__(self) -> None:
        self.serving: list[list[Any]] = []  # start, end, length, player, whether a goal can end it
        self.waiting: list[tuple[int, Any, bool]] = []

    def _fill(self, t: int) -> None:
        for term in list(self.waiting):
            length, player, ends = term
            if len(self.serving) < 2 and (player is None or player not in [x[3] for x in self.serving]):
                self.waiting.remove(term)
                self.serving.append([t, t + length, length, player, ends])

    def until(self, t: int) -> None:
        """Let out everyone whose term is over by second ``t``, and start the terms that waited for them."""
        while self.serving and (over := min(self.serving, key=lambda x: x[1]))[1] <= t:
            self.serving.remove(over)
            self._fill(over[1])

    def add(self, t: int, length: int, player: Any, ends: bool) -> None:
        self.waiting.append((length, player, ends))
        self._fill(t)

    def scored_on(self, t: int) -> None:
        """A goal ends the minor that would end first, or the half of a double minor being served."""
        minors = [x for x in self.serving if x[4] and x[2] in (120, 240)]
        if minors:
            over = min(minors, key=lambda x: x[1])
            over[1] = t + 120 if over[2] == 240 and over[1] - t > 120 else t
            self.until(t)

    def first(self, t: int) -> tuple[int, int]:
        """``(length, seconds left)`` of the term that ends first, ``(0, 0)`` for an empty box."""
        over = min((x for x in self.serving if x[0] <= t), key=lambda x: x[1], default=None)
        return (over[2], over[1] - t) if over else (0, 0)


def _uneven(home: list[tuple[int, Any]], away: list[tuple[int, Any]]) -> tuple[list, list]:
    """What is left of each side's ``(length, player)`` terms once equal ones called together cancel.

    Two minutes against a double minor cancel one of its halves.
    """
    left = (list(home), list(away))
    for term in home:
        twin = next((x for x in left[1] if x[0] == term[0]), None)
        if twin:
            left[0].remove(term)
            left[1].remove(twin)
    for own, other in (left, left[::-1]):
        for minor in [x for x in own if x[0] == 120]:
            # the second of two minors meets what the first left of the double minor
            against = next((x for x in other if x[0] == 240), None) or next((x for x in other if x[0] == 120), None)
            if against:
                own.remove(minor)
                other.remove(against)
                other.extend([(120, against[1])] if against[0] == 240 else [])
    return left


def _penalties_and_goals(p: pl.DataFrame) -> dict[int, list[tuple]]:
    """By game, ``(second, 1, (home scored, home skaters, away skaters))`` and ``(second, 2, (home's, away's terms))``."""
    events: dict[int, list[tuple]] = {}
    skaters = []
    for side in ("home", "away"):
        n = pl.col(f"{side}_skaters").cast(pl.Int64)
        if f"{side}_goalie_in" in p.columns:  # the sixth skater of an empty net hides a man short
            n = n - (pl.col(f"{side}_goalie_in").cast(pl.Int64) == 0).fill_null(False).cast(pl.Int64)
        skaters.append(n.alias(side))
    named = {"_player": ("event_player_1_id", pl.Int64()), "_severity": ("penalty_severity", pl.Utf8())}
    extra = {k: (pl.col(c) if c in p.columns else pl.lit(None)).cast(t) for k, (c, t) in named.items()}
    # a match penalty is logged as 5, 10 or 15 minutes by season; the team is short for five
    minutes = pl.when(pl.col("_severity") == "Match").then(5.0).otherwise(pl.col("penalty_minutes").cast(pl.Float64))
    rows = (
        p.filter(pl.col("event_type").is_in(["GOAL", "PENALTY"]))
        .with_columns(_home=pl.col("event_team_abbr") == pl.col("home_abbr"), **extra)
        .select("game_id", "game_seconds", "event_type", "_home", minutes.alias("_minutes"), "_player", *skaters)
    )
    called: dict[tuple[int, int], tuple[list, list]] = {}
    for g, t, kind, home, length, player, own, other in rows.iter_rows():
        if t is None or home is None:
            continue
        if kind == "GOAL":
            events.setdefault(g, []).append((t, 1, (home, own, other)))
        elif length and length <= 5:  # a misconduct costs a player, not a skater on the ice
            called.setdefault((g, t), ([], []))[0 if home else 1].append((int(60 * length), player))
    for (g, t), both in called.items():
        events.setdefault(g, []).append((t, 2, both))
    return events


def _lone_minors(called: tuple[list, list], boxes: tuple[_Box, _Box]) -> bool:
    """A lone minor each with nobody in either box: played four a side, and no goal ends those."""
    lengths = [[length for length, _ in side] for side in called]
    return lengths == [[120], [120]] and not any(box.serving for box in boxes)


def _step(boxes: tuple[_Box, _Box], t: int, kind: int, what: Any, jailbreak: bool) -> None:
    """Carry one goal (kind 1) or one second's penalties (kind 2) into the two boxes."""
    if kind == 1:
        home, own, other = what
        if own is None or other is None or own == other:
            return
        short = 0 if own < other else 1
        if jailbreak or (short == 0) != home:
            boxes[short].scored_on(t)
        return
    even = _lone_minors(what, boxes)
    for box, side in zip(boxes, what if even else _uneven(*what), strict=True):
        for length, player in side:
            box.add(t, length, player, not even)


def _penalty_clock(p: pl.DataFrame, shots: dict[int, list[tuple]], jailbreak: bool) -> dict[tuple[int, int], tuple]:
    """``(game, second)`` of a shot -> per side ``(length, seconds left)`` of the penalty that ends first."""
    if "penalty_minutes" not in p.columns:
        return {}
    events = _penalties_and_goals(p)
    out: dict[tuple[int, int], tuple] = {}
    for g, taken in shots.items():
        times = {shot[1] for shot in taken if shot[1] is not None}
        # what stood when the shot was taken: a shot comes before the goal, and the goal before the penalty
        steps = sorted([*events.get(g, []), *[(t, 0, None) for t in times]], key=lambda e: e[:2])
        boxes = (_Box(), _Box())
        for t, kind, what in steps:
            for box in boxes:
                box.until(t)
            if kind == 0:
                out[g, t] = (boxes[0].first(t), boxes[1].first(t))
            else:
                _step(boxes, t, kind, what, jailbreak)
    return out


def _context_rows(
    found: Iterable[tuple[int, _Chart]], taken: dict[int, list[tuple]], clock: dict[tuple[int, int], tuple], pos: dict
) -> list[tuple]:
    """One row per shot, in the column order of :func:`nhl_shot_shift_context`."""
    rows: list[tuple] = []
    for g, c in found:
        since: np.ndarray[tuple[int, int], np.dtype[np.int32]] = np.full(c.on.shape, -1, dtype=np.int32)
        for r, start, stop in c.shifts:
            since[r, start:stop] = start
        kind = np.array(["G" if k else pos.get(i, "F") for i, k in zip(c.players, c.goalie, strict=True)])
        row = {i: r for r, i in enumerate(c.players)}
        for event, t, home, shooter, dropped in taken.get(g, []):
            if t is None:
                continue
            # the chart's second before the shot, as for the on-ice lists
            began = since[:, max(min(t, c.on.shape[1] - 1) - 1, 0)]
            whistle = None if dropped is None else t - int(dropped)
            at = row.get(shooter)
            own = None if at is None or began[at] < 0 else t - int(began[at])
            plain: list = []
            fresh: list = []
            counts: list = []
            for h in (home, not home):
                for _, want in _GROUPS:
                    here = (c.home == h) & (began >= 0) & ((kind != "G") if want is None else (kind == want))
                    toi = t - began[here]
                    if want is not None:
                        counts.append(int(here.sum()))
                    plain += _spread(toi)
                    fresh += _spread(toi if whistle is None else np.minimum(toi, whistle))
            mine = own if own is None or whistle is None else min(own, whistle)
            box = clock.get((g, t), ((None, None), (None, None)))
            box = box if home else box[::-1]
            rows.append((g, event, own, whistle, *counts, *plain, mine, *fresh, *box[0], *box[1]))
    return rows


def nhl_shot_shift_context(
    pbp: pl.DataFrame,
    shots: pl.DataFrame,
    positions: pl.DataFrame,
    *,
    shifts: pl.DataFrame | None = None,
    league: str = "nhl",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """How long both sides had been on the ice, and how long their penalties had left, when each shot was taken.

    Times are seconds since the player came on. The ``*_since_faceoff`` twin of each counts from the last faceoff when
    that is later: a player who took a breather through a whistle is fresher than their shift says.

    * ``shooter_time_on_ice`` is the shooter's own.
    * ``for_*`` / ``against_*`` are the average, longest and shortest of the shooting and the defending skaters, all
      together and for ``forwards`` and ``defence`` apart.
    * ``rest_difference`` is the shooting side's average since the faceoff less the defending side's: below zero, the
      defence is the more tired. ``change_difference`` compares the two sides' freshest skaters the same way.
    * ``for_penalty_length`` and ``for_penalty_time_left`` (and ``against_*``) are the seconds of the penalty that side
      is serving that ends first, 0 when it is serving none. A power-play goal ends a minor. Equal penalties called
      together cancel, except a lone minor each with nobody else in the box, which is played four a side and which no
      goal ends. Two minutes against a double minor leave two. A player's
      second penalty waits for the first, a team's third for a place in the box, and misconducts don't count.

    **Describe with these, don't predict with them.** The league edits its shift charts after goals, so who is listed
    at a goal, and since when, already depends on the goal. For that reason no expected-goals model here reads them.

    Args:
        pbp: the ``load_nhl_pbp_full``-shaped frame ``shots`` came from, line changes included.
        shots: :func:`nhl_shot_value` output for the same games.
        positions: a frame with ``player_id`` and ``position`` or ``position_code``, as in :func:`nhl_line_games`.
        shifts: line changes for plays that carry none, as in :func:`nhl_skater_games`.
        league: ``"pwhl"`` ends a minor at a short-handed goal too, that league's own rule.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: one row per shot of ``shots`` in a game with line changes, keyed by ``game_id`` and
        ``event_id``. Times are null where the chart names nobody.

    Raises:
        ValueError: a frame lacks a column the calculation needs.

    Example:
        Quick start::

            from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_rosters, nhl_shot_shift_context, nhl_shot_value
            pbp = load_nhl_pbp_full([2026])
            shots = nhl_shot_value(pbp, xg_scored=True)
            context = nhl_shot_shift_context(pbp, shots, load_nhl_rosters([2026]))

        Join it back to the shots::

            shots.join(context, on=["game_id", "event_id"], how="left")
    """
    p, changes, goalies = _prepare(pbp, shifts)
    place = _positions(positions)
    keeper = place.filter(pl.col("pos") == "G").select("player_id")
    goalies = pl.concat([goalies, changes.select("game_id").unique().join(keeper, how="cross")]).unique()
    # by row order, not the clock: the faceoff after a goal is dropped at the same second as the goal
    drop = pl.when(pl.col("event_type") == "FACEOFF").then("game_seconds").forward_fill().over("game_id")
    drops = p.with_columns(_drop=drop).select("game_id", "event_id", "_drop").unique(["game_id", "event_id"])
    taken: dict[int, list[tuple]] = {}
    with_drop = shots.join(drops, on=["game_id", "event_id"], how="left")
    for g, *shot in with_drop.select(
        "game_id", "event_id", "game_seconds", "is_home", "shooter_id", "_drop"
    ).iter_rows():
        taken.setdefault(g, []).append(tuple(shot))
    charts = dict(_charts(p, changes, goalies))
    pos = dict(place.iter_rows())
    pos = _with_unlisted(pos, _unlisted_fives(charts, pos), "nhl_shot_shift_context")
    clock = _penalty_clock(_charted_nets(p, charts), taken, league == "pwhl")
    rows = _context_rows(charts.items(), taken, clock, pos)
    names = [f"{d}_{k}{t}" for d in ("for", "against") for k, _ in _GROUPS for t in _TIMES]
    columns = ["game_id", "event_id", "shooter_time_on_ice", "time_since_faceoff"]
    columns += [f"{d}_{k}" for d in ("for", "against") for k in ("forwards", "defence")] + names
    columns += ["shooter_time_on_ice_since_faceoff", *[f"{n}_since_faceoff" for n in names]]
    columns += [f"{d}_penalty_{k}" for d in ("for", "against") for k in ("length", "time_left")]
    schema: dict[str, Any] = {n: pl.Float64() if "average" in n else pl.Int64() for n in columns}
    out = pl.DataFrame(rows, schema=schema, orient="row").with_columns(
        rest_difference=pl.col("for_average_time_on_ice_since_faceoff")
        - pl.col("against_average_time_on_ice_since_faceoff"),
        change_difference=pl.col("for_min_time_on_ice_since_faceoff") - pl.col("against_min_time_on_ice_since_faceoff"),
    )
    return _as_pandas(out) if return_as_pandas else out
