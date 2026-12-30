"""Per-player and per-line ice time, shifts and on-ice results, from the play-by-play's own line changes.

:func:`nhl_shot_value` says what every shot was worth. This module says who was out there for it:

* :func:`nhl_skater_games` -- one row per skater, game and situation: ice time, shifts and where they
  began and ended, box-score counts, the skater's own shots, everything for and against while they were on
  the ice and on the bench, and what happened in the five seconds after they changed.
* :func:`nhl_skater_totals` -- the same columns summed over a season (or any grouping), with shares.
* :func:`nhl_line_games` -- forward trios and defence pairs at 5v5, with the same for and against columns.

The column set covers what MoneyPuck.com publishes per skater and per line, so the two can be compared
column by column; the numbers are computed here from the league's play-by-play and use none of theirs.
"""

from __future__ import annotations

from itertools import groupby, product
from typing import TYPE_CHECKING, Any
from collections.abc import Iterable, Sequence

import numpy as np
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.nhl._skater_positions import _with_unlisted
from sportsdataverse.nhl.nhl_shot_quality import _penalty_shot
from sportsdataverse.nhl.nhl_shot_value import _positions, nhl_shot_value_summary
from sportsdataverse.nhl.nhl_xg import _named_goalies

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nhl_line_games", "nhl_skater_games", "nhl_skater_totals"]

#: Situations from the player's own side: skaters for, skaters against, with both goalies in.
SITUATIONS = ("5v5", "5v4", "4v5", "other")
#: Seconds after a change on the fly that still belong to the player who left.
_AFTER_SHIFT = 5
_BLUE_LINE_X = 25.0
_ZONES = ("offensive", "defensive", "neutral", "fly")
_AFTER = ("shot_attempts", "unblocked_attempts", "xg")
_OFF = ("shot_attempts", "unblocked_attempts", "goals", "xg")

#: Game Score (Dom Luszczyszyn, 2016): the weights are part of the public definition, not a fit of ours.
GAME_SCORE_WEIGHTS: dict[str, float] = {
    "goals": 0.75,
    "primary_assists": 0.7,
    "secondary_assists": 0.55,
    "shots_on_goal": 0.075,
    "blocks": 0.05,
    "penalties_drawn": 0.15,
    "penalties_taken": -0.15,
    "faceoffs_won": 0.01,
    "faceoffs_lost": -0.01,
    "on_for_shot_attempts": 0.05,
    "on_against_shot_attempts": -0.05,
    "on_for_goals": 0.15,
    "on_against_goals": -0.15,
}

_ON_ICE = [(s, f"{s}_on_{i}_id") for s in ("home", "away") for i in range(1, 8)]
_KEYS = ["game_id", "player_id", "situation"]


def _ids(text: str | None) -> list[int]:
    return [int(p) for p in (text or "").split(",") if p.strip().isdigit() and int(p) > 0]


def _all_ids(texts: pl.Series) -> list[int]:
    return [i for text in texts for i in _ids(text)]


def _goalies(p: pl.DataFrame) -> pl.DataFrame:
    """``game_id`` / ``player_id`` of everyone who was in goal."""
    both = [p.select("game_id", player_id=pl.col(c).cast(pl.Int64)) for c in ("home_goalie_id", "away_goalie_id")]
    return pl.concat(both).drop_nulls().unique()


def _in_goal(p: pl.DataFrame, side: str) -> pl.Expr:
    """Whether ``side``'s goalie is in the net on a play: the feed's own flag, else that a goalie is charted."""
    charted = pl.col(f"{side}_goalie_id").is_not_null()
    if f"{side}_goalie_in" not in p.columns:
        return charted
    return pl.coalesce(pl.col(f"{side}_goalie_in").cast(pl.Int64) == 1, charted)


def _both_nets(p: pl.DataFrame) -> pl.Expr:
    """Whether both goalies are in on a play. Plays with nothing to say so count as both in."""
    if "home_goalie_in" in p.columns or any(c in p.columns for _, c in _ON_ICE):
        return _in_goal(p, "home") & _in_goal(p, "away")
    return pl.lit(True)


def _rosters(p: pl.DataFrame) -> dict[int, dict[int, bool]]:
    """Per game, which side (``True`` home) every player seen on the ice plays for."""
    cols = [(s, c) for s, c in _ON_ICE if c in p.columns]
    cols += [("home", "home_goalie_id"), ("away", "away_goalie_id")]
    frames = [
        p.select("game_id", player_id=pl.col(c).cast(pl.Int64), home=pl.lit(s == "home")).drop_nulls().unique()
        for s, c in cols
    ]
    out: dict[int, dict[int, bool]] = {}
    for g, i, h in pl.concat(frames).unique().iter_rows():
        out.setdefault(g, {})[i] = h
    return out


def _situation(own: Any, other: Any) -> pl.Expr:
    return (
        pl.when((own == 5) & (other == 5))
        .then(pl.lit("5v5"))
        .when((own == 5) & (other == 4))
        .then(pl.lit("5v4"))
        .when((own == 4) & (other == 5))
        .then(pl.lit("4v5"))
        .otherwise(pl.lit("other"))
    )


def _changes_by_player(changes: list[tuple], sides: dict[int, bool]) -> dict[int, list[tuple[int, int]]]:
    """Each player's ``(second, 1 on or 0 off)`` changes. ``sides`` gains the players only the changes place."""
    events: dict[int, list[tuple[int, int]]] = {}
    for t, on, off, home in changes:
        for k, text in ((1, on), (0, off)):
            for i in _ids(text):
                if home is not None:
                    sides.setdefault(i, home)
                if i in sides:
                    events.setdefault(i, []).append((t, k))
    return events


class _Chart:
    """The game's line changes as shifts: who was on the ice at every second."""

    def __init__(
        self,
        changes: list[tuple],
        sides: dict[int, bool],
        goalies: set[int],
        end: int,
        seen: list[tuple[int, bool | None, bool | None]] | None = None,
    ) -> None:
        events = _changes_by_player([c[:4] for c in changes], sides)
        self.players = sorted(events)
        self.home = np.array([sides[i] for i in self.players], dtype=bool)
        self.goalie = np.array([i in goalies for i in self.players], dtype=bool)
        self.on: np.ndarray[tuple[int, int], np.dtype[np.bool_]] = np.zeros((len(self.players), end + 1), dtype=bool)
        self.shifts: list[tuple[int, int, int]] = []
        for row, i in enumerate(self.players):
            self._add_shifts(row, events[i], end)
        skaters = self.on[~self.goalie]
        side = self.home[~self.goalie]
        self.count = {h: skaters[side == h].sum(0) for h in (True, False)}
        #: (home, start, stop) of the stretches :meth:`_uncharted_goalie` put a goalie back for
        self.filled: list[tuple[bool, int, int]] = []
        self.in_net = {h: self.on[self.goalie & (self.home == h)].any(0) for h in (True, False)}
        for h in (True, False):
            self._uncharted_goalie(h, seen or [])
        # a chart without goalies can't show an empty net
        full = self.in_net[True] & self.in_net[False] if self.goalie.any() else np.ones(end + 1, dtype=bool)
        self.stated = self._stated_skaters([(c[0], *c[4:]) for c in changes if len(c) > 4 and c[4] is not None], end)
        self.masks: dict[bool, dict[str, np.ndarray]] = {h: self._seconds(h, full, end) for h in (True, False)}

    def _stated_skaters(self, rows: list[tuple[int, int, int]], end: int) -> dict[bool, np.ndarray]:
        """The skaters of each side as the line changes state them, or as the chart has them when they don't."""
        if not rows:
            return self.count
        times = np.array([t for t, *_ in rows])
        at = np.searchsorted(times, np.arange(end + 1), side="right") - 1
        return {h: np.array([r[1 if h else 2] for r in rows])[np.maximum(at, 0)] for h in (True, False)}

    def _seconds(self, home: bool, full: np.ndarray, end: int) -> dict[str, np.ndarray]:
        """Which seconds belong to each situation, from one side."""
        own, other = self.stated[home], self.stated[not home]
        m = {
            "5v5": full & (own == 5) & (other == 5),
            "5v4": full & (own == 5) & (other == 4),
            "4v5": full & (own == 4) & (other == 5),
        }
        m["other"] = ~(m["5v5"] | m["5v4"] | m["4v5"])
        m["other"][end:] = False  # nobody plays the second the game ends on
        for seconds in m.values():
            seconds[self.count[True] + self.count[False] == 0] = False  # a stretch the chart lacks
        return m

    def _uncharted_goalie(self, home: bool, seen: list[tuple[int, bool | None, bool | None]]) -> None:
        """Put a goalie the chart forgot back in the net where the plays say one was there.

        ``seen`` holds ``(second, home goalie in, away goalie in)`` per play, null where the play doesn't say (the
        start and end of a period don't). A pulled goalie nearly always means a sixth skater, so only stretches
        without one are looked at.
        """
        empty = ~self.in_net[home] & (self.count[home] > 0) & (self.count[home] < 6)
        edge = np.flatnonzero(np.diff(np.r_[0, empty.astype(np.int8), 0]))
        for start, stop in zip(edge[::2], edge[1::2], strict=True):
            said = [x for t, *both in seen if start < t < stop and (x := both[0 if home else 1]) is not None]
            if said and all(said):
                self.in_net[home][start:stop] = True
                self.filled.append((home, int(start), int(stop)))

    def goalie_at(self, home: bool, t: int) -> int | None:
        """The id of the goalie charted on ``home``'s side at second ``t``."""
        found = np.flatnonzero(self.on[:, t] & self.goalie & (self.home == home))
        return self.players[found[0]] if len(found) else None

    def _add_shifts(self, row: int, changes: list[tuple[int, int]], end: int) -> None:
        """One player's ``(second, on or off)`` changes as shifts; one still open runs to the end."""
        start = None
        # off before on within a second: a player whose shifts meet there left before coming back
        for t, k in sorted(changes):
            if k:
                start = t if start is None else start
            elif start is not None:
                self._add(row, start, t)
                start = None
        if start is not None:
            self._add(row, start, end)

    def _add(self, row: int, start: int, stop: int) -> None:
        stop = min(stop, self.on.shape[1] - 1)
        if stop > start:
            self.on[row, start:stop] = True
            self.shifts.append((row, start, stop))


def _prepare(pbp: pl.DataFrame, shifts: pl.DataFrame | None) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Plays without the shootout, their line changes, and the goalies."""
    need = ["game_id", "event_type", "game_seconds", "period", "period_type", "event_team_abbr", "home_abbr"]
    need += ["away_abbr", "x_fixed", "home_skaters", "away_skaters", "home_goalie_id", "away_goalie_id"]
    need += [
        "event_id",
        "season",
        "event_player_1_id",
        "event_player_2_id",
        *(() if shifts is not None else ("ids_on", "ids_off")),
    ]
    missing = [c for c in need if c not in pbp.columns]
    if missing:
        raise ValueError(f"pbp lacks {missing}, which the on-ice tables need")
    ints = ["game_id", "event_id", "season", "period", "game_seconds", "home_skaters", "away_skaters"]
    p = (
        _named_goalies(pbp)
        .filter(pl.col("game_id").is_not_null() & (pl.col("period_type") != "SHOOTOUT").fill_null(True))
        .with_columns(pl.col(ints).cast(pl.Int64, strict=False))
    )
    if "event_idx" in p.columns:  # "the last faceoff" and the like need the plays in the order they happened
        p = p.sort("game_id", "event_idx", maintain_order=True)
    if shifts is None:
        changes = p.filter(pl.col("event_type") == "CHANGE").select(
            "game_id", "game_seconds", "ids_on", "ids_off", home=pl.lit(None, dtype=pl.Boolean)
        )
    else:
        lacking = [c for c in ("game_id", "game_seconds", "team_abbr", "ids_on", "ids_off") if c not in shifts.columns]
        if lacking:
            raise ValueError(f"shifts lacks {lacking}")
        teams = p.group_by("game_id").agg(pl.col("home_abbr").drop_nulls().first())
        changes = (
            shifts.with_columns(pl.col("game_id", "game_seconds").cast(pl.Int64))
            .join(teams, on="game_id")
            .select(
                "game_id",
                "game_seconds",
                "ids_on",
                "ids_off",
                # a chart that lacks skaters (the PWHL's) states how many each side has from that second on
                *[c for c in ("home_skaters", "away_skaters") if "home_skaters" in shifts.columns],
                home=pl.col("team_abbr") == pl.col("home_abbr"),
            )
            .select(pl.exclude("home_skaters", "away_skaters"), pl.col("^(home|away)_skaters$"))
        )
    changes = changes.filter(pl.col("game_seconds").is_not_null()).sort("game_id", "game_seconds", maintain_order=True)
    goalies = _goalies(p)
    if shifts is not None and "is_goalie" in shifts.columns:
        # a goalie who faced nobody is named only by the change that sent them in
        sent = shifts.filter(pl.col("is_goalie") == True).select(
            pl.col("game_id").cast(pl.Int64),
            player_id=pl.concat_list("ids_on", "ids_off").map_elements(_all_ids, return_dtype=pl.List(pl.Int64)),
        )
        goalies = pl.concat([goalies, sent.explode("player_id", empty_as_null=True).drop_nulls()]).unique()
    return p, changes, goalies


def _charts(p: pl.DataFrame, changes: pl.DataFrame, goalies: pl.DataFrame) -> Any:
    """Yield ``(game_id, _Chart)`` for every game with line changes."""
    sides = _rosters(p)
    in_goal: dict[int, set[int]] = {}
    for g, i in goalies.iter_rows():
        in_goal.setdefault(g, set()).add(i)
    end = dict(p.group_by("game_id").agg(pl.col("game_seconds").max()).iter_rows())
    seen: dict[int, list[tuple[int, bool | None, bool | None]]] = {}
    if {"home_goalie_in", "away_goalie_in"} <= set(p.columns):
        flags = p.filter(pl.col("event_type") != "CHANGE").select(
            "game_id", "game_seconds", *[pl.col(f"{s}_goalie_in").cast(pl.Int64) == 1 for s in ("home", "away")]
        )
        for g, *play in flags.iter_rows():
            seen.setdefault(g, []).append(tuple(play))
    for g, rows in groupby(changes.iter_rows(), key=lambda r: r[0]):
        plays = seen.get(g)
        yield g, _Chart([r[1:] for r in rows], sides.setdefault(g, {}), in_goal.get(g, set()), end[g], plays)


def _on_at(c: _Chart, t: int, kind: str) -> int:
    """The chart's second that shows who was on for a play at ``t``.

    The one before it, since a line change logged at the play's own second came after it; a faceoff is the other way
    round, taken by the players who just came on.
    """
    last = c.on.shape[1] - 1
    return min(t, last - 1) if kind == "FACEOFF" else max(min(t, last) - 1, 0)


def _charted_nets(p: pl.DataFrame, charts: dict[int, _Chart]) -> pl.DataFrame:
    """Plays without on-ice columns, with who was in goal read off the chart: ``*_goalie_in`` and ``*_goalie_id``.

    The second before the play, or a faceoff's own, as for the skaters. Plays that name the goalie keep that name.
    """
    if "home_goalie_in" in p.columns or any(c in p.columns for _, c in _ON_ICE):
        return p
    if not any(c.goalie.any() for c in charts.values()):
        return p
    rows: dict[str, list[Any]] = {"home_in": [], "away_in": [], "home_who": [], "away_who": []}
    for g, t, kind in p.select("game_id", "game_seconds", "event_type").iter_rows():
        c = charts.get(g)
        at = None if c is None or t is None else _on_at(c, t, kind)
        for side, h in (("home", True), ("away", False)):
            who = None if c is None or at is None else c.goalie_at(h, at)
            rows[f"{side}_in"].append(None if c is None or not c.goalie.any() else int(who is not None))
            rows[f"{side}_who"].append(who)
    extra = pl.DataFrame(rows, schema=dict.fromkeys(rows, pl.Int64()))
    return pl.concat([p, extra], how="horizontal").with_columns(
        home_goalie_in=pl.when(pl.col("home_goalie_id").is_not_null()).then(1).otherwise("home_in"),
        away_goalie_in=pl.when(pl.col("away_goalie_id").is_not_null()).then(1).otherwise("away_in"),
        home_goalie_id=pl.coalesce(pl.col("home_goalie_id").cast(pl.Int64), "home_who"),
        away_goalie_id=pl.coalesce(pl.col("away_goalie_id").cast(pl.Int64), "away_who"),
    ).drop(list(rows))  # fmt: skip


def _filled(out: pl.DataFrame, columns: list[str] | None = None) -> pl.DataFrame:
    """Nulls the joins left in the numeric ``columns`` as 0.

    The chances of what follows a shot stay null in a game whose plays carry none (an older model scored it).
    """
    columns = [c for c, t in out.schema.items() if t.is_numeric()] if columns is None else columns
    chance = {c for c in columns if c.startswith("x_") or "_x_" in c or c.endswith("created_xg")}
    known = {c: pl.col(c).is_not_null().any().over("game_id") for c in chance}
    return out.with_columns(
        pl.when(known[c]).then(pl.col(c).fill_null(0)) if c in chance else pl.col(c).fill_null(0) for c in columns
    )


def _present(here: pl.DataFrame, charts: dict[int, _Chart] | None) -> pl.DataFrame:
    """``ids_home`` / ``ids_away``: the skaters on the ice at each play of ``here``, in its row order.

    The play's own columns say so. Without them it is the chart, at the second :func:`_on_at` gives.
    """
    if any(c in here.columns for _, c in _ON_ICE):
        lists = {
            f"ids_{s}": pl.concat_list([pl.col(c).cast(pl.Int64) for t, c in _ON_ICE if t == s and c in here.columns])
            for s in ("home", "away")
        }
        return here.select(**{n: e.list.drop_nulls() for n, e in lists.items()})
    found: list[dict[str, list[int]]] = []
    for g, t, kind in here.select("game_id", "game_seconds", "event_type").iter_rows():
        c = (charts or {}).get(g)
        if c is None or t is None:
            found.append({"ids_home": [], "ids_away": []})
        else:
            found.append(_second(c, _on_at(c, t, kind)))
    return pl.DataFrame(found, schema={"ids_home": pl.List(pl.Int64()), "ids_away": pl.List(pl.Int64())})


def _attempts(p: pl.DataFrame, shots: pl.DataFrame, charts: dict[int, _Chart] | None) -> pl.DataFrame:
    """``shots`` with each side's situation and the lists of who was on the ice (``ids_home`` / ``ids_away``)."""
    key = ["game_id", "event_id"]
    here = p.filter(pl.col("event_type").is_in(["SHOT", "MISSED_SHOT", "GOAL", "BLOCKED_SHOT"]))
    here = here.unique(key, keep="first", maintain_order=True)
    on = here.select(*key, "home_skaters", "away_skaters", _nets=_both_nets(p)).hstack(_present(here, charts))
    # a penalty shot is the shooter against the goalie, whatever strength the feed names around it
    named = [pl.lit(None, dtype=pl.Utf8).alias("secondary_type")] if "secondary_type" not in here.columns else []
    alone = here.with_columns(named).filter(_penalty_shot()).select(*key, _ps=pl.lit(True))
    on = on.join(alone, on=key, how="left").with_columns(_nets=pl.col("_nets") & pl.col("_ps").is_null())
    own = pl.when("is_home").then("home_skaters").otherwise("away_skaters")
    other = pl.when("is_home").then("away_skaters").otherwise("home_skaters")
    out = shots.join(on, on=key, how="inner")
    shooter = pl.concat_list(pl.col("shooter_id").cast(pl.Int64)).list.drop_nulls()
    return out.with_columns(
        sit_for=pl.when(pl.col("_nets").fill_null(False)).then(_situation(own, other)).otherwise(pl.lit("other")),
        sit_against=pl.when(pl.col("_nets").fill_null(False)).then(_situation(other, own)).otherwise(pl.lit("other")),
        ids_for=pl.when("_ps").then(shooter).when("is_home").then("ids_home").otherwise("ids_away"),
        ids_against=pl.when("_ps")
        .then(pl.lit([], dtype=pl.List(pl.Int64)))
        .when("is_home")
        .then("ids_away")
        .otherwise("ids_home"),
    ).drop("ids_home", "ids_away", "_nets", "_ps", "home_skaters", "away_skaters")


def _second(c: _Chart, t: int) -> dict[str, list[int]]:
    ids = np.array(c.players, dtype=np.int64)
    return {
        f"ids_{n}": ids[c.on[:, t] & (c.home == h) & ~c.goalie].tolist() for n, h in (("home", True), ("away", False))
    }


def _with_all(f: pl.DataFrame) -> pl.DataFrame:
    """Every row again under situation ``all``."""
    return pl.concat([f, f.with_columns(situation=pl.lit("all"))])


def _summed(f: pl.DataFrame, by: list[str], prefix: str) -> pl.DataFrame:
    s = nhl_shot_value_summary(f, by)
    assert isinstance(s, pl.DataFrame)
    return s.rename({c: prefix + c for c in s.columns if c not in by})


def _on_ice(a: pl.DataFrame, key: str) -> pl.DataFrame:
    """For and against totals of every value in the list columns ``{key}_for`` / ``{key}_against``."""
    name = "player_id" if key == "ids" else "unit_ids"
    by = ["game_id", name, "situation"]
    sides = []
    for d in ("for", "against"):
        f = a.with_columns(situation=pl.col(f"sit_{d}")).explode(f"{key}_{d}", empty_as_null=True)
        f = f.rename({f"{key}_{d}": name}).filter(pl.col(name).is_not_null())
        sides.append(_summed(_with_all(f), by, f"on_{d}_"))
    return sides[0].join(sides[1], on=by, how="full", coalesce=True)


def _team_totals(a: pl.DataFrame) -> pl.DataFrame:
    """Each team's own and allowed totals per game and situation, for the bench columns."""
    by = ["game_id", "home", "situation"]
    sides = []
    # a shot nobody is charted for says nothing about who was on the bench
    a = a.filter(pl.col("ids_for").list.len() + pl.col("ids_against").list.len() > 0)
    for d, home in (("for", pl.col("is_home")), ("against", pl.col("is_home").not_())):
        f = _summed(_with_all(a.with_columns(situation=pl.col(f"sit_{d}"), home=home)), by, f"team_{d}_")
        sides.append(f.select(*by, *[f"team_{d}_{m}" for m in _OFF]))
    return sides[0].join(sides[1], on=by, how="full", coalesce=True)


def _faceoffs(p: pl.DataFrame) -> dict[int, dict[int, float]]:
    """Per game: second -> x of the faceoff taken then (home attacks positive x)."""
    out: dict[int, dict[int, float]] = {}
    f = p.filter(pl.col("event_type") == "FACEOFF").select("game_id", "game_seconds", pl.col("x_fixed").fill_null(0.0))
    for g, t, x in f.iter_rows():
        out.setdefault(g, {})[t] = x
    return out


def _zone(x: float | None, home: bool) -> int:
    """Index in ``_ZONES`` of a faceoff at ``x`` for this side; no faceoff is a change on the fly."""
    if x is None:
        return 3
    x = x if home else -x
    return 0 if x > _BLUE_LINE_X else 1 if x < -_BLUE_LINE_X else 2


def _box_events(p: pl.DataFrame) -> tuple[list[str], pl.DataFrame]:
    """The names of the counts that come from the play itself, and one row for every time a play adds to one.

    ``_row`` is the play's place in ``p``, ``home`` the side the count belongs to and ``situation`` that side's.
    """
    has = p.columns
    one, two, three = (pl.col(f"event_player_{i}_id") for i in (1, 2, 3))
    kind, minutes = pl.col("event_type"), pl.col("penalty_minutes")
    by_home = pl.col("event_team_abbr") == pl.col("home_abbr")
    own_x = pl.col("x_fixed") * pl.when(by_home).then(1.0).otherwise(-1.0)
    # (column, row filter, who, whether that player is on the event's team, amount)
    parts: list[tuple[str, pl.Expr, pl.Expr, bool, pl.Expr]] = [
        ("hits", kind == "HIT", one, True, pl.lit(1)),
        ("takeaways", kind == "TAKEAWAY", one, True, pl.lit(1)),
        ("giveaways", kind == "GIVEAWAY", one, True, pl.lit(1)),
        ("defensive_zone_giveaways", (kind == "GIVEAWAY") & (own_x < -_BLUE_LINE_X), one, True, pl.lit(1)),
        ("faceoffs_won", kind == "FACEOFF", one, True, pl.lit(1)),
        ("faceoffs_lost", kind == "FACEOFF", two, False, pl.lit(1)),
        ("primary_assists", kind == "GOAL", two, True, pl.lit(1)),
    ]
    # a teammate's block helps nobody, so only the other team's blockers count
    blocked = kind == "BLOCKED_SHOT"
    if "reason" in has:
        blocked = blocked & (pl.col("reason") != "teammate-blocked").fill_null(True)
    parts.append(("blocks", blocked, two, True, pl.lit(1)))
    if "event_player_3_id" in has:
        parts.append(("secondary_assists", kind == "GOAL", three, True, pl.lit(1)))
    parts.append(("penalties_taken", kind == "PENALTY", one, True, pl.lit(1)))
    parts.append(("penalties_drawn", kind == "PENALTY", two, False, pl.lit(1)))
    if "penalty_minutes" in has:
        parts.append(("penalty_minutes", kind == "PENALTY", one, True, minutes))
        parts.append(("penalty_minutes_drawn", kind == "PENALTY", two, False, minutes))
    nets = _both_nets(p)
    # the team about to get a power play pulls its goalie for the delay, so the call itself finds six skaters:
    # read it as the five-a-side play it was
    # (six skaters on the penalized team is a team that had pulled its goalie to chase the game)
    delayed = {
        s: (kind == "PENALTY")
        & (pl.col("event_team_abbr") != pl.col(f"{s}_abbr"))
        & (pl.col(f"{s}_skaters") == 6)
        & _in_goal(p, s).not_()
        for s in ("home", "away")
    }
    nets = nets | delayed["home"] | delayed["away"]
    p = p.with_row_index("_row").with_columns(
        _nets=nets, **{f"_{s}": pl.when(d).then(5).otherwise(f"{s}_skaters") for s, d in delayed.items()}
    )
    rows = []
    for name, keep, who, same, amount in parts:
        home = by_home if same else by_home.not_()
        own, other = pl.when(home).then("_home").otherwise("_away"), pl.when(home).then("_away").otherwise("_home")
        rows.append(
            p.filter(keep).select(
                "_row",
                "game_id",
                player_id=who.cast(pl.Int64),
                home=home,
                situation=pl.when("_nets").then(_situation(own, other)).otherwise(pl.lit("other")),
                stat=pl.lit(name),
                n=amount.cast(pl.Int64, strict=False),
            )
        )
    return [n for n, *_ in parts], pl.concat(rows)


def _counted(names: Sequence[str], prefix: str = "") -> list[pl.Expr]:
    return [pl.col("n").filter(pl.col("stat") == n).sum().cast(pl.Int64).alias(prefix + n) for n in names]


def _box(p: pl.DataFrame, by: str = "player_id") -> pl.DataFrame:
    """Per player (or, with ``by="home"``, side), game and situation: the counts that come from the play itself."""
    names, events = _box_events(p)
    long = _with_all(events.filter(pl.col(by).is_not_null()))
    return long.group_by(["game_id", by, "situation"]).agg(_counted(names))


_BOX = ("hits", "takeaways", "giveaways", "defensive_zone_giveaways", "faceoffs_won", "faceoffs_lost", "primary_assists", "secondary_assists", "blocks", "penalties_taken", "penalties_drawn", "penalty_minutes", "penalty_minutes_drawn")  # fmt: skip
#: The counts a side has as a side: the ones about the other team's half of the same play say nothing new.
_TEAM_BOX = ("hits", "takeaways", "giveaways", "defensive_zone_giveaways", "faceoffs_won", "blocks", "penalties_taken", "penalty_minutes")  # fmt: skip


def nhl_skater_games(
    pbp: pl.DataFrame,
    shots: pl.DataFrame,
    *,
    shifts: pl.DataFrame | None = None,
    positions: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """One row per skater, game and situation: ice time, shifts, box counts, own and on-ice shot values.

    ``situation`` is ``all``, ``5v5``, ``5v4`` (the skater's team is on the power play), ``4v5`` or ``other``
    (anything else, and any time a net is empty). The four add up to ``all``. A penalty called while the other
    team has its goalie off for the delay counts as if that goalie were in.

    * ``shift_starts_*`` / ``shift_ends_*`` split shifts by the faceoff they began or ended on, from the
      skater's side; ``fly`` is a change with no faceoff in that second. A shift belongs to the situation of
      the second it starts (or ends) in.
    * ``on_for_*`` / ``on_against_*`` are every column of :func:`nhl_shot_value_summary`, summed over the
      shots taken by and against the skater's team while they were on the ice.
    * ``bench_for_*`` / ``bench_against_*`` are the same game's shots while they were not.
    * ``after_shift_for_*`` / ``after_shift_against_*`` are the shots in the five seconds after the skater
      left on the fly: a change with the puck going the right way, or one that left teammates exposed.
    * ``game_score`` (on ``all`` rows) is Dom Luszczyszyn's public one-number game summary.

    Args:
        pbp: the ``load_nhl_pbp_full``-shaped frame ``shots`` came from, line changes included.
        shots: :func:`nhl_shot_value` output for the same games.
        shifts: line changes as ``game_id``, ``game_seconds``, ``team_abbr``, ``ids_on``, ``ids_off``, for
            plays that carry none of their own. ``pwhl_skater_games`` passes it.
        positions: a frame with ``player_id`` and ``position`` (or ``position_code``, as ``load_nhl_rosters``
            names it). ``ice_time_rank`` then ranks forwards and defencemen apart, and goalies the feed never
            names in net are left out.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: one row per skater, game and situation played. Games without line changes are absent.
        A stretch the feed has no line changes for (the overtime of about 130 games in 2025-26) adds nothing to
        ice time, bench time or on-ice totals; what a skater did in it still counts in their own columns.

    Raises:
        ValueError: ``pbp`` or ``shifts`` lacks a column the calculation needs.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shot_value, nhl_skater_games
            pbp = load_nhl_pbp_full([2026])
            games = nhl_skater_games(pbp, nhl_shot_value(pbp, xg_scored=True))
            print(games.shape)

        The season so far, best 5v5 share of expected goals first::

            from sportsdataverse.nhl import nhl_skater_totals
            nhl_skater_totals(games).filter(pl.col("situation") == "5v5").sort("on_ice_xg_share").tail()

        See Also:
            * `fastRhockey`_ -- hockey in R
            * `MoneyPuck`_ -- the same kind of table from its own model

        .. _fastRhockey: https://fastRhockey.sportsdataverse.org
        .. _MoneyPuck: https://moneypuck.com/data.htm
    """
    p, changes, goalies = _prepare(pbp, shifts)
    place = None if positions is None else _positions(positions)
    if place is not None:
        keeper = place.filter(pl.col("pos") == "G").select("player_id")
        goalies = pl.concat([goalies, changes.select("game_id").unique().join(keeper, how="cross")]).unique()
    charts, time, shift_rows = _chart_rows(_charts(p, changes, goalies), _faceoffs(p))
    p = _charted_nets(p, charts)
    out, sh = _ice_and_shifts(time, shift_rows)
    a = _attempts(p, shots, charts)
    own = a.with_columns(situation=pl.col("sit_for"), player_id=pl.col("shooter_id"))
    out = out.join(_box(p), on=_KEYS, how="left")
    out = out.join(_summed(_with_all(own), _KEYS, ""), on=_KEYS, how="left")
    out = out.join(_on_ice(a, "ids"), on=_KEYS, how="left")
    out = out.join(_after_shifts(sh, p, a), on=_KEYS, how="left")
    out = out.join(_team_totals(a), on=["game_id", "home", "situation"], how="left")
    out = out.with_columns([pl.lit(0, dtype=pl.Int64).alias(c) for c in _BOX if c not in out.columns])
    out = _filled(out)
    out = _finished_skaters(out, p, place)
    return _as_pandas(out) if return_as_pandas else out


def _chart_rows(
    found: Iterable[tuple[int, _Chart]], faceoffs: dict[int, dict]
) -> tuple[dict[int, _Chart], list[tuple], list[tuple]]:
    """The charts by game, each skater's seconds on the ice and the bench by situation, and every skater shift."""
    charts: dict[int, _Chart] = {}
    time: list[tuple] = []
    shift_rows: list[tuple] = []
    for g, c in found:
        charts[g] = c
        faced = faceoffs.get(g, {})
        label = {h: _labels(c, h) for h in (True, False)}
        for h in (True, False):
            rows = np.flatnonzero((c.home == h) & ~c.goalie)
            for s in SITUATIONS:
                sec = c.on[rows][:, c.masks[h][s]].sum(1)
                team = int(c.masks[h][s].sum())
                time.extend((g, c.players[r], h, s, int(n), team - int(n)) for r, n in zip(rows, sec, strict=True))
        for r, t0, t1 in c.shifts:
            if c.goalie[r]:
                continue
            h = bool(c.home[r])
            shift_rows.append(
                (g, c.players[r], h, t0, t1, label[h][t0], label[h][t1 - 1], _zone(faced.get(t0), h), _zone(faced.get(t1), h))
            )  # fmt: skip
    return charts, time, shift_rows


def _ice_and_shifts(time: list[tuple], shift_rows: list[tuple]) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Ice time, bench time and shift counts per skater, game and situation; and the shifts themselves."""
    k = {"game_id": pl.Int64(), "player_id": pl.Int64(), "home": pl.Boolean()}
    ice = pl.DataFrame(
        time, schema={**k, "situation": pl.Utf8(), "ice_time": pl.Int64(), "bench_time": pl.Int64()}, orient="row"
    )
    names = {**k, "t0": pl.Int64(), "t1": pl.Int64(), "sit0": pl.Utf8(), "sit1": pl.Utf8(), "z0": pl.Int64(), "z1": pl.Int64()}  # fmt: skip
    sh = pl.DataFrame(shift_rows, schema=names, orient="row")
    out = (
        _with_all(ice)
        .group_by(["game_id", "player_id", "home", "situation"])
        .agg(pl.col("ice_time", "bench_time").sum())
    )
    for end, t in ((0, "starts"), (1, "ends")):
        cnt = _with_all(sh.with_columns(situation=pl.col(f"sit{end}"))).group_by(_KEYS).agg(
            *([pl.len().cast(pl.Int64).alias("shifts")] if end == 0 else []),
            *[(pl.col(f"z{end}") == i).sum().cast(pl.Int64).alias(f"shift_{t}_{z}") for i, z in enumerate(_ZONES)],
        )  # fmt: skip
        out = out.join(cnt, on=_KEYS, how="left")
    return out, sh


def _finished_skaters(out: pl.DataFrame, p: pl.DataFrame, place: pl.DataFrame | None) -> pl.DataFrame:
    """The table with positions, bench totals, game score and rank, in its published order."""
    if place is None:
        out = out.with_columns(pos=pl.lit(None, dtype=pl.Utf8))
    else:
        out = out.join(place, on="player_id", how="left", validate="m:1")
    info = p.group_by("game_id").agg(pl.col("season", "home_abbr", "away_abbr").drop_nulls().first())
    bench = [
        (pl.col(f"team_{d}_{m}") - pl.col(f"on_{d}_{m}")).alias(f"bench_{d}_{m}") for d in ("for", "against") for m in _OFF
    ]  # fmt: skip
    at_even = [c for c in GAME_SCORE_WEIGHTS if c.startswith("on_")]
    five = out.filter(pl.col("situation") == "5v5").select(
        "game_id", "player_id", *[pl.col(c).alias(f"_5_{c}") for c in at_even]
    )
    score = pl.sum_horizontal(
        [pl.col(f"_5_{c}" if c in at_even else c) * w for c, w in GAME_SCORE_WEIGHTS.items()]
    )  # fmt: skip
    played = pl.col("ice_time").filter(pl.col("situation") == "all").max().over("game_id", "player_id") > 0
    out = (
        out.join(info, on="game_id", how="left")
        .join(five, on=["game_id", "player_id"], how="left", validate="m:1")
        .with_columns(
            *bench,
            team_abbr=pl.when("home").then("home_abbr").otherwise("away_abbr"),
            opponent_abbr=pl.when("home").then("away_abbr").otherwise("home_abbr"),
            is_home=pl.col("home"),
            position=pl.col("pos"),
            game_score=pl.when(pl.col("situation") == "all").then(score),
            ice_time_rank=pl.col("ice_time")
            .rank("min", descending=True)
            .over("game_id", "home", "situation", pl.col("pos").fill_null(""))
            .cast(pl.Int64),
        )
        .filter(played)
    )
    lead = ["season", "game_id", "player_id", "position", "team_abbr", "opponent_abbr", "is_home", "situation"]
    lead += ["ice_time", "bench_time", "ice_time_rank", "game_score", "shifts"]
    lead += [f"shift_{t}_{z}" for t in ("starts", "ends") for z in _ZONES] + list(_BOX)
    rest = [c for c in out.columns if c not in lead and not c.startswith(("team_", "_5_"))]
    rest = [c for c in rest if c not in ("home", "pos", "home_abbr", "away_abbr")]
    order = {"all": 0, **{s: i + 1 for i, s in enumerate(SITUATIONS)}}
    return (
        out.with_columns(_o=pl.col("situation").replace_strict(order, return_dtype=pl.Int64))
        .sort("game_id", "player_id", "_o")
        .select(*lead, *rest)
    )


def _labels(c: _Chart, home: bool) -> list[str]:
    """The situation of every second, from one side."""
    names: np.ndarray = np.full(c.on.shape[1], "other", dtype=object)
    for s in SITUATIONS[:3]:
        names[c.masks[home][s]] = s
    labels: list[str] = names.tolist()
    return labels


def _after_shifts(sh: pl.DataFrame, p: pl.DataFrame, a: pl.DataFrame) -> pl.DataFrame:
    """Shots by and against in the five seconds after each shift that ended on the fly, same period."""
    fly = sh.filter(pl.col("z1") == _ZONES.index("fly")).select("game_id", "player_id", "home", "t1")
    spread = fly.with_columns(game_seconds=pl.int_ranges(pl.col("t1") + 1, pl.col("t1") + _AFTER_SHIFT + 1)).explode(
        "game_seconds", empty_as_null=True
    )
    # the shift ended in the period its last second belongs to
    ends = p.group_by("game_id", "period").agg(start=pl.col("game_seconds").min()).sort("start")
    spread = (
        spread.with_columns(_last=pl.col("t1") - 1)
        .sort("_last")
        .join_asof(
            ends.rename({"period": "_per"}),
            left_on="_last",
            right_on="start",
            by="game_id",
            strategy="backward",
            check_sortedness=False,
        )
    )
    hit = a.join(spread.select("game_id", "game_seconds", "player_id", "home", "_per"), on=["game_id", "game_seconds"])
    hit = hit.filter(pl.col("period") == pl.col("_per"))
    out: pl.DataFrame | None = None
    for d, mine in (("for", pl.col("home") == pl.col("is_home")), ("against", pl.col("home") != pl.col("is_home"))):
        f = _with_all(hit.filter(mine).with_columns(situation=pl.col(f"sit_{d}")))
        s = _summed(f, _KEYS, f"after_shift_{d}_").select(*_KEYS, *[f"after_shift_{d}_{m}" for m in _AFTER])
        out = s if out is None else out.join(s, on=_KEYS, how="full", coalesce=True)
    assert out is not None
    return out


def nhl_skater_totals(
    games: pl.DataFrame,
    by: str | Sequence[str] = ("season", "player_id", "situation"),
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Sum :func:`nhl_skater_games` over a season or any other grouping, and add the shares.

    ``games_played`` counts the games the skater dressed for, in every situation; ``ice_time_rank`` becomes the average rank, and four pairs of shares say
    how much of the play belonged to the skater's team: ``on_ice_*_share`` with them on the ice,
    ``bench_*_share`` with them off it, for shot attempts, unblocked attempts, goals and expected goals.

    Args:
        games: :func:`nhl_skater_games` output, filtered first for one season type if you want one.
        by: grouping columns. Keep ``situation`` among them: ``all`` already contains the other four.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: one row per group, most ice time first.

    Raises:
        ValueError: a ``by`` column is not in ``games``, or ``situation`` is neither grouped nor constant.

    Example:
        Quick start::

            from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shot_value, nhl_skater_games, nhl_skater_totals
            pbp = load_nhl_pbp_full([2026])
            nhl_skater_totals(nhl_skater_games(pbp, nhl_shot_value(pbp, xg_scored=True))).head()
    """
    keys = [by] if isinstance(by, str) else list(by)
    missing = [k for k in keys if k not in games.columns]
    if not keys or missing:
        raise ValueError(f"by must name one or more columns of the games frame, not {missing}")
    if "situation" not in keys and games["situation"].n_unique() > 1:
        raise ValueError("group by situation or filter to one: 'all' already contains the others")
    skip = {*keys, "season", "game_id", "player_id", "ice_time_rank"}
    sums = [c for c, t in games.schema.items() if c not in skip and t.is_numeric()]
    out = games.group_by(keys).agg(
        games_played=pl.col("game_id").n_unique().cast(pl.Int64),
        ice_time_rank=pl.col("ice_time_rank").mean(),
        # all null means "not in these plays"; a sum of nulls would read as 0
        **{c: pl.when(pl.col(c).count() > 0).then(pl.col(c).sum()) for c in sums},
    )
    share = []
    for side, name in (("on", "on_ice"), ("bench", "bench")):
        for m, n in (
            ("shot_attempts", "attempt"),
            ("unblocked_attempts", "unblocked"),
            ("goals", "goal"),
            ("xg", "xg"),
        ):
            both = pl.col(f"{side}_for_{m}") + pl.col(f"{side}_against_{m}")
            share.append(pl.when(both > 0).then(pl.col(f"{side}_for_{m}") / both).alias(f"{name}_{n}_share"))
    lead = [*keys, "games_played", "ice_time", "bench_time", "ice_time_rank", "game_score"]
    out = out.with_columns(share).sort("ice_time", *keys, descending=[True, *[False] * len(keys)])
    names = [s.meta.output_name() for s in share]
    out = out.select(*lead, *names, *[c for c in sums if c not in lead])
    return _as_pandas(out) if return_as_pandas else out


_LINES = (("F", 3, "line"), ("D", 2, "pair"))


def _unlisted_fives(charts: dict[int, _Chart], pos: dict[int, str]) -> list[tuple[list[int], float]]:
    """Each group of skaters with somebody ``pos`` lacks, and its seconds together at 5v5, from every chart."""
    fives: list[tuple[list[int], float]] = []
    for c in charts.values():
        ids = np.array(c.players, dtype=np.int64)
        lacks = np.array([i not in pos for i in c.players], dtype=bool) & ~c.goalie
        fives += [([int(i)], 0.0) for i in ids[lacks]]
        for h in (True, False):
            if not (lacks & (c.home == h)).any():
                continue
            who = np.flatnonzero((c.home == h) & ~c.goalie)
            on = c.on[who][:, c.masks[h]["5v5"]]
            sets, seconds = np.unique(on[:, on[lacks[who]].any(0)], axis=1, return_counts=True)
            fives += [(ids[who[u]].tolist(), float(n)) for u, n in zip(sets.T, seconds, strict=True)]
    return fives


def _line_ice(charts: dict[int, _Chart], pos: dict[int, str]) -> pl.DataFrame:
    """Seconds every trio and pair played together at 5v5 per game."""
    rows: list[tuple] = []
    for g, c in charts.items():
        ids = np.array(c.players, dtype=np.int64)
        kind = np.array([pos.get(i, "F") for i in c.players])
        for h, (want, size, name) in product((True, False), _LINES):
            who = np.flatnonzero((c.home == h) & ~c.goalie & (kind == want))
            on = c.on[who][:, c.masks[h]["5v5"]]
            on = on[:, on.sum(0) == size]
            if not on.shape[1]:
                continue
            sets, seconds = np.unique(on, axis=1, return_counts=True)
            rows += [
                (g, "-".join(map(str, ids[who[u]])), name, h, int(n)) for u, n in zip(sets.T, seconds, strict=True)
            ]
    schema = {"game_id": pl.Int64(), "unit_ids": pl.Utf8(), "line_type": pl.Utf8(), "home": pl.Boolean(), "ice_time": pl.Int64()}  # fmt: skip
    return pl.DataFrame(rows, schema=schema, orient="row")


def _units(column: str, pos: dict[int, str]) -> pl.Expr:
    """The trio and the pair in one on-ice list, as ``unit_ids`` strings."""

    def one(who: pl.Series | list[int]) -> list[str]:
        found = []
        for want, size, _ in _LINES:
            ids = sorted(i for i in who if pos.get(i, "F") == want)
            if len(ids) == size:
                found.append("-".join(map(str, ids)))
        return found

    return pl.col(column).map_elements(one, return_dtype=pl.List(pl.Utf8))


def _line_box(p: pl.DataFrame, charts: dict[int, _Chart], pos: dict[int, str]) -> pl.DataFrame:
    """Hits, giveaways, faceoffs won and the like by and against every trio and pair on the ice at 5v5, per game."""
    events = _box_events(p)[1].filter((pl.col("situation") == "5v5") & pl.col("stat").is_in(_TEAM_BOX))
    plays = p.with_row_index("_row").join(events.select("_row").unique(), on="_row", how="semi")
    who = plays.select("_row").hstack(_present(plays, charts))
    who = who.with_columns(home_units=_units("ids_home", pos), away_units=_units("ids_away", pos))
    events = events.join(who.select("_row", "home_units", "away_units"), on="_row")
    sides = []
    for d, mine in (("for", pl.col("home")), ("against", pl.col("home").not_())):
        f = events.with_columns(unit_ids=pl.when(mine).then("home_units").otherwise("away_units"))
        f = f.explode("unit_ids", empty_as_null=True).filter(pl.col("unit_ids").is_not_null())
        sides.append(f.group_by("game_id", "unit_ids").agg(_counted(_TEAM_BOX, f"on_{d}_")))
    return sides[0].join(sides[1], on=["game_id", "unit_ids"], how="full", coalesce=True)


def nhl_line_games(
    pbp: pl.DataFrame,
    shots: pl.DataFrame,
    positions: pl.DataFrame,
    *,
    shifts: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Forward trios and defence pairs at 5v5: ice time together, and shots for and against, per game.

    A line is exactly three forwards (or two defencemen) on the ice together with both teams at five
    skaters and both goalies in; seconds with four forwards and one defenceman belong to no line. Sum
    over ``game_id`` for a season. ``nhl_unit_ratings(players=...)`` rates the same lines from their players'
    ratings; these are the plain totals.

    Args:
        pbp: the ``load_nhl_pbp_full``-shaped frame ``shots`` came from, line changes included.
        shots: :func:`nhl_shot_value` output for the same games.
        positions: a frame with ``player_id`` and ``position`` or ``position_code`` (``"D"``, ``"LD"`` or ``"RD"``
            for defencemen). A skater it leaves out is placed by who they played with, with a warning that names them.
        shifts: line changes for plays that carry none, as in :func:`nhl_skater_games`.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: one row per line and game, most ice time first. ``unit_ids`` is the players' ids in
        ascending order joined by ``-``; ``line_type`` is ``line`` or ``pair``. ``ice_time_rank`` is 1 for the
        team's most used line (or pair) of the game. Every line that shared a second has a row; MoneyPuck
        counts and ranks only those with about 15 seconds, so filter ``ice_time >= 15`` first to compare
        with its lines. ``on_for_*`` / ``on_against_*`` hold every column of
        :func:`nhl_shot_value_summary` plus each side's hits, takeaways, giveaways, faceoffs won, blocks and
        penalties while the line was on. ``on_against_penalties_taken`` runs about 10% low for trios: on a
        delayed call the line's team often has a sixth skater on for its goalie, and four forwards are no line.

    Raises:
        ValueError: ``pbp`` or ``shifts`` lacks a column the calculation needs.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_rosters, nhl_line_games, nhl_shot_value
            pbp = load_nhl_pbp_full([2026])
            lines = nhl_line_games(pbp, nhl_shot_value(pbp, xg_scored=True), load_nhl_rosters([2026]))
            lines.group_by("unit_ids").agg(pl.col("ice_time").sum()).sort("ice_time").tail()
    """
    p, changes, goalies = _prepare(pbp, shifts)
    place = _positions(positions)
    keeper = place.filter(pl.col("pos") == "G").select("player_id")
    goalies = pl.concat([goalies, changes.select("game_id").unique().join(keeper, how="cross")]).unique()
    charts = dict(_charts(p, changes, goalies))
    pos = dict(place.iter_rows())
    pos = _with_unlisted(pos, _unlisted_fives(charts, pos), "nhl_line_games")
    out = _line_ice(charts, pos)
    p = _charted_nets(p, charts)
    a = _attempts(p, shots, charts).filter(pl.col("sit_for") == "5v5")
    a = a.with_columns(line_for=_units("ids_for", pos), line_against=_units("ids_against", pos))
    on = _on_ice(a, "line").filter(pl.col("situation") == "5v5").drop("situation")
    on = on.join(_line_box(p, charts, pos), on=["game_id", "unit_ids"], how="full", coalesce=True)
    info = p.group_by("game_id").agg(pl.col("season", "home_abbr", "away_abbr").drop_nulls().first())
    out = (
        out.join(on, on=["game_id", "unit_ids"], how="left")
        .join(info, on="game_id", how="left")
        .with_columns(
            team_abbr=pl.when("home").then("home_abbr").otherwise("away_abbr"),
            opponent_abbr=pl.when("home").then("away_abbr").otherwise("home_abbr"),
            is_home=pl.col("home"),
            ice_time_rank=pl.col("ice_time")
            .rank("min", descending=True)
            .over("game_id", "home", "line_type")
            .cast(pl.Int64),
        )
    )
    value = [c for c in out.columns if c.startswith("on_")]
    out = _filled(out, value)
    lead = ["season", "game_id", "team_abbr", "opponent_abbr", "is_home", "line_type", "unit_ids"]
    lead += ["ice_time", "ice_time_rank"]
    out = out.select(*lead, *value).sort("ice_time", "game_id", "unit_ids", descending=[True, False, False])
    return _as_pandas(out) if return_as_pandas else out
