"""Overtime win probability for the ESPN play frame (``NFLPlayProcess``).

The regulation win probability models know nothing about overtime: a tie, a short clock and a team in field goal
range read as a coin flip. nflfastR scores overtime with a model of its own (:mod:`sportsdataverse.nfl._ot_wp`).
This module reads ESPN's plays as that model's states, so ``wp`` / ``vegas_wp`` and ``wp_before`` / ``wp_after``
of a game's overtime come from the same model as nflverse's.

A game without overtime has no rows here and keeps every value it had.
"""

from __future__ import annotations

from typing import Optional

import numpy as np
import polars as pl

from sportsdataverse.nfl import _ot_wp
from sportsdataverse.nfl.ep_wp import _TRY_TYPES
from sportsdataverse.nfl.model_vars import clock_stoppage_vec, kickoff_vec

#: A touchdown row that already tells its try failed: "TWO-POINT CONVERSION ATTEMPT. ... ATTEMPT FAILS.",
#: "extra point is No Good" / "is Blocked", ESPN's "(Two-Point Run Conversion Failed)" / "(... PAT failed)".
_FAILED_TRY = r"(?i)\battempt fails\b|\b(?:extra point|pat|kick|conversion)\b[^.]*\b(?:no good|blocked|failed|missed)\b"
_TOUCHDOWN = 6.0
_FIELD_GOAL = 3.0


def _column(plays: pl.DataFrame, name: str) -> np.ndarray:
    return plays[name].cast(pl.Float64, strict=False).to_numpy().astype(np.float64)


def _flag(plays: pl.DataFrame, name: str) -> np.ndarray:
    if name not in plays.columns:
        return np.zeros(plays.height, dtype=bool)
    return (plays[name] == True).fill_null(False).to_numpy()  # noqa: E712


def _fill_from_neighbor(values: np.ndarray, home: np.ndarray, last: Optional[float] = None) -> np.ndarray:
    """Give a row without a state (a timeout, a try, the end of a period) the next row's value.

    With no later row to read, as on a timeout that is the newest row of a live game, it takes ``last``, the home
    team's value once the last play was over, or else the last row's. A value is restated for the row's own team.
    ``values`` and ``home`` hold the overtime rows in play order.
    """
    home_wp = pl.Series(np.where(home, values, 1 - values)).fill_nan(None).fill_null(strategy="backward")
    if last is not None and np.isfinite(last):
        home_wp = home_wp.fill_null(last)
    filled = home_wp.fill_null(strategy="forward").cast(pl.Float64).to_numpy()
    return np.where(home, filled, 1 - filled)


class _EspnOvertime:
    """The overtime rows of one game's ESPN play frame, valued by nflfastR's overtime model.

    Args:
        plays: ``NFLPlayProcess``'s play frame, in play order.
        possession: The overtime possession number of every play (NaN in regulation), as
            :func:`sportsdataverse.nfl._ot_wp.ot_possession_number` counts it; ``None`` without overtime.
    """

    def __init__(self, plays: pl.DataFrame, possession: Optional[np.ndarray]) -> None:
        self._plays = plays
        ot = (plays["period"].cast(pl.Float64) > 4).fill_null(False).to_numpy()
        self.rows: np.ndarray = np.flatnonzero(ot) if possession is not None else np.empty(0, dtype=np.intp)
        if self.rows.size == 0 or possession is None:
            return
        self._phase = possession
        self._season = _column(plays, "season")
        self._post = (
            (plays["seasonType"].cast(pl.Int64, strict=False) == 3).fill_null(False).to_numpy()
            if "seasonType" in plays.columns
            else np.zeros(plays.height, dtype=bool)
        )
        self._home_spread = np.nan_to_num(_column(plays, "homeTeamSpread"), nan=1.5)
        self._roof = plays["roof"].cast(pl.Utf8).to_list() if "roof" in plays.columns else [None] * plays.height
        self._start_home = _flag(plays, "start.is_home")
        self._kickoff = plays["type.text"].is_in(kickoff_vec).fill_null(False).to_numpy()

    def _value(
        self,
        rows: np.ndarray,
        *,
        kind: np.ndarray,
        home: np.ndarray,
        margin: np.ndarray,
        secs: np.ndarray,
        phase: np.ndarray,
        yardline: np.ndarray,
        down: np.ndarray,
        distance: np.ndarray,
        p_make: Optional[np.ndarray] = None,
        use_spread: bool = True,
    ) -> np.ndarray:
        """The model's value of each state for the team ``home`` names; NaN for a row with no state."""
        out = np.full(rows.size, np.nan)
        keep = np.flatnonzero(
            (kind != None) & np.isfinite(phase) & np.isfinite(margin) & np.isfinite(secs)  # noqa: E711
        )
        if keep.size == 0:
            return out
        at = rows[keep]
        spread = self._home_spread[at]
        roof = [self._roof[i] for i in at]
        states = {
            "season": self._season[at],
            "post": self._post[at],
            "kind": kind[keep],
            "yardline_100": yardline[keep],
            "down": down[keep],
            "ydstogo": distance[keep],
            "secs": secs[keep],
            "d": margin[keep],
            "spread": np.where(home[keep], spread, -spread),
            "phase": phase[keep],
            "p_make": np.full(keep.size, np.nan) if p_make is None else p_make[keep],
            "p_fg": _ot_wp.fg_make_prob(self._season[at], roof, yardline[keep]),
        }
        out[keep] = _ot_wp._ot_wp_states(states, use_spread=use_spread)
        return out

    def put(self, scored: np.ndarray, values: np.ndarray) -> None:
        """Write the overtime rows' ``values`` into ``scored``, a regulation model's score of every play.

        A play without a state of its own holds a neighbor's value by now. Where no overtime play has one (a feed
        that names no drive), all of them keep their regulation scores.
        """
        valued = np.isfinite(values)
        scored[self.rows[valued]] = values[valued]

    def start(self, end_margin: np.ndarray, *, use_spread: bool = True) -> np.ndarray:
        """The start-of-play value of every overtime row, for the team that starts it with the ball.

        A kickoff is the receiving team's, valued at the usual start after a kickoff. A play that was run had time
        for it: ESPN stamps a last-second field goal 0:00, where the model sees a period already over.

        Args:
            end_margin: The end team's margin after each play of the whole frame, as :meth:`end` takes it.
            use_spread: ``False`` ignores the betting line (nflverse's ``wp``, not its ``vegas_wp``).
        """
        rows = self.rows
        down = _column(self._plays, "start.down")[rows]
        kind = np.where((down >= 1) & (down <= 4), "scrimmage", None).astype(object)
        kind[self._kickoff[rows]] = "kickoff"
        stoppage = self._plays["type.text"].is_in(clock_stoppage_vec).fill_null(False).to_numpy()[rows]
        values = self._value(
            rows,
            kind=kind,
            home=self._start_home[rows],
            margin=_column(self._plays, "pos_score_diff_start")[rows],
            secs=np.maximum(_column(self._plays, "start.TimeSecsRem")[rows], 1.0),
            phase=self._phase[rows],
            yardline=_column(self._plays, "start.yardsToEndzone")[rows],
            down=down,
            distance=_column(self._plays, "start.distance")[rows],
            use_spread=use_spread,
        )
        values = np.where(stoppage, np.nan, values)
        # a stoppage with nothing after it stands where the play before it ended (a score, say, not its snap)
        played = np.flatnonzero(~stoppage)
        last = None
        if played.size and played[-1] < rows.size - 1:
            ended = self.end(end_margin, use_spread=use_spread)[played[-1]]
            last = float(ended if _flag(self._plays, "end.is_home")[rows[played[-1]]] else 1 - ended)
        return _fill_from_neighbor(values, self._start_home[rows], last)

    def kickoff(self, rows: np.ndarray, margin: np.ndarray) -> np.ndarray:
        """The receiving team's value of the kickoffs ``rows`` at ``margin``; NaN for a row outside overtime."""
        blank = np.full(rows.size, np.nan)
        if self.rows.size == 0 or rows.size == 0:
            return blank
        return self._value(
            rows,
            kind=np.where(np.isin(rows, self.rows), "kickoff", None).astype(object),
            home=self._start_home[rows],
            margin=margin,
            secs=_column(self._plays, "start.TimeSecsRem")[rows],
            phase=self._phase[rows],
            yardline=blank,
            down=blank,
            distance=blank,
        )

    def _field_goal(
        self, rows: np.ndarray, lead: np.ndarray, before: np.ndarray, secs: np.ndarray, use_spread: bool
    ) -> np.ndarray:
        """The value of a field goal just made to the team that made it, ``lead`` ahead after it.

        By the game's rule it wins, loses, or kicks off to the other team.
        """
        phase = np.clip(self._phase[rows], 1, 3)
        out, onward = np.full(rows.size, np.nan), np.full(rows.size, np.nan)
        rules = _ot_wp._ot_rule(self._season[rows], self._post[rows])
        for i in np.flatnonzero(np.isfinite(phase) & np.isfinite(lead)):
            _, decided, _, possession, _ = _ot_wp._ot_trans(str(rules[i]), int(phase[i]), float(before[i]), "FG")[0]
            if decided is None:
                onward[i] = possession
            else:
                out[i] = decided
        blank = np.full(rows.size, np.nan)
        receiver = self._value(
            rows,
            kind=np.full(rows.size, "kickoff", dtype=object),
            home=~self._start_home[rows],
            margin=-lead,
            secs=secs,
            phase=onward,
            yardline=blank,
            down=blank,
            distance=blank,
            use_spread=use_spread,
        )
        return np.where(np.isfinite(receiver), 1 - receiver, out)

    def _touchdown(
        self, rows: np.ndarray, lead: np.ndarray, gain: np.ndarray, secs: np.ndarray, use_spread: bool
    ) -> np.ndarray:
        """The value of the offense's touchdown or try to it, ``lead`` ahead with the points on the board.

        A touchdown worth six still has its try to come, unless its text says the try failed: for two when the text
        says so or when that ties (a team that trailed by eight). NaN for a row that is neither.
        """
        types = self._plays["type.text"][rows]
        is_try = types.is_in(_TRY_TYPES).fill_null(False).to_numpy()
        text = self._plays["text"][rows].cast(pl.Utf8)
        failed = text.str.contains(_FAILED_TRY).fill_null(False).to_numpy()
        for_two = text.str.contains(r"(?i)\btwo-point conversion\b").fill_null(False).to_numpy()
        pending = (gain == _TOUCHDOWN) & ~failed & ~is_try
        kick = _ot_wp.pat_make_prob(self._season[rows], [self._roof[i] for i in rows])
        blank = np.full(rows.size, np.nan)
        kind = np.where((gain > 0) | is_try, "pat", None).astype(object)
        kind[pending & (for_two | (lead == -2))] = "twopt"
        return self._value(
            rows,
            kind=kind,
            home=self._start_home[rows],
            margin=np.where(pending, lead, lead - 1),  # a settled try is a kick sure to bring the last point
            secs=secs,
            phase=self._phase[rows],
            yardline=np.full(rows.size, 2.0),
            down=blank,
            distance=blank,
            p_make=np.where(pending, kick, 1.0),
            use_spread=use_spread,
        )

    def end(self, end_margin: np.ndarray, *, use_spread: bool = True) -> np.ndarray:
        """The end-of-play value of every overtime row, for the team ESPN's end state names.

        :func:`~sportsdataverse.nfl.ep_wp.calculate_wpa` ends a play at the next play's start or at the game's
        result; this is what stands where neither exists, above all on the newest play of a live game.

        Args:
            end_margin: The end team's margin after each play of the whole frame.
            use_spread: ``False`` ignores the betting line.
        """
        rows, plays = self.rows, self._plays
        home, start_home = _flag(plays, "end.is_home")[rows], self._start_home[rows]
        margin = end_margin[rows].astype(np.float64)
        secs, phase = _column(plays, "end.TimeSecsRem")[rows], self._phase[rows]
        yardline = _column(plays, "end.yardsToEndzone")[rows]
        down, distance = _column(plays, "end.down")[rows], _column(plays, "end.distance")[rows]
        fresh = ~((down >= 1) & (down <= 4))  # ESPN gives a new possession no down: it is 1st and 10
        value = self._value(
            rows,
            kind=np.full(rows.size, "scrimmage", dtype=object),
            home=home,
            margin=margin,
            secs=secs,
            phase=phase + (home != start_home),
            yardline=yardline,
            down=np.where(fresh, 1.0, down),
            distance=np.where(fresh, np.minimum(yardline, 10.0), distance),
            use_spread=use_spread,
        )
        # A score: the scorer's lead decides the game or hands the other team the ball, by the game's rule. Points
        # the offense scored count as its possession's; the defense's end the game.
        before = _column(plays, "pos_score_diff_start")[rows]
        lead = np.where(home == start_home, margin, -margin)
        gain = lead - before
        points = self._touchdown(rows, lead, gain, secs, use_spread)
        scored = np.isfinite(points) | (np.isfinite(gain) & (gain != 0))
        after = np.where(gain == _FIELD_GOAL, self._field_goal(rows, lead, before, secs, use_spread), points)
        # the defense's points win it, and so does its stop of a team that had to answer a score
        lost = (scored & (gain < 0)) | (~scored & (home != start_home) & (lead < 0))
        after = np.where(lost, 0.0, after)
        value = np.where(scored | lost, np.where(home == start_home, after, 1 - after), value)
        return np.where(np.isfinite(value), value, _fill_from_neighbor(value, home))
