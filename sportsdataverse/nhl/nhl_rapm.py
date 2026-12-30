"""Skater xG RAPM -- shift-stint builder + weighted sparse ridge (EvolvingHockey analog).

Reuses the NBA/MBB regularized-adjusted-plus-minus (RAPM) pattern: the shift **stint**
replaces the possession as the unit of observation, and xG-per-60 replaces
points-per-100. Two observations per stint (one per attacking team); response is the
attacking team's xGF per 60; features are ``+1`` indicators for each on-ice attacker
(``off_<player>``) and defender (``def_<player>``), a home-ice indicator, and an
intercept. ``lam`` is chosen by game-grouped k-fold CV over ``LEAGUE_CONSTANTS[league].rapm_lambda_grid``
unless given explicitly.

Follows the published EvolvingHockey / Emmanuel-Perry RAPM methodology; no license
obligation (see ``NOTICE``).
"""

from __future__ import annotations

import warnings
from bisect import bisect_left, bisect_right
from collections import Counter
from itertools import groupby
from typing import TYPE_CHECKING, Any

import numpy as np
import polars as pl
import scipy.sparse as sp

from sportsdataverse.errors import SchemaDriftWarning
from sportsdataverse.nhl._impact_xg import score_shots, shot_model
from sportsdataverse.nhl.nhl_gsax import _attribute_goalie  # noqa: F401  (re-export convenience)
from sportsdataverse.nhl.nhl_player_impact_constants import (
    NHL_TEAM_FULLNAME_TO_ABBR,
    get_constants,
    weighted_ridge,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["build_design", "build_stints", "nhl_skater_rapm"]

_STINTS_SCHEMA = {
    "game_id": pl.Int64,
    "period": pl.Int64,
    "start_s": pl.Int64,
    "end_s": pl.Int64,
    "duration": pl.Int64,
    "home_ids": pl.List(pl.Int64),
    "away_ids": pl.List(pl.Int64),
    "home_goalie": pl.Int64,
    "away_goalie": pl.Int64,
    "strength_state": pl.Utf8,
    "xgf_home": pl.Float64,
    "xgf_away": pl.Float64,
}

_RAPM_SCHEMA = {
    "player_id": pl.Int64,
    "xg_rapm_off": pl.Float64,
    "xg_rapm_def": pl.Float64,
    "xg_rapm": pl.Float64,
    "toi_minutes": pl.Float64,
}


def _parse_ids(s: str | None) -> list[int]:
    """Parse a comma-space-joined id string (``"1, 2, 3"``) into an int list, dropping ``"0"``."""
    if not s:
        return []
    tokens = (token.strip() for token in s.split(","))
    return [int(token) for token in tokens if token and token != "0"]


_STATE_COLS = ("home_goalie_id", "away_goalie_id", "strength_state")


class _GameEvents:
    """One game's scored events as plain lists in clock order, sliced per stint by bisection.

    A season has about 570,000 stints. Filtering a polars frame for each one took most of the RAPM / WAR
    run time, so a stint's events are found here by binary search on ``game_seconds`` instead.
    """

    def __init__(self, scored: pl.DataFrame) -> None:
        self.last_second: int | None = None
        clock: list[Any] = []
        self._state: list[list[Any]] = [[], [], []]
        self._xg: list[tuple[int, Any, Any]] = []
        if scored.height > 0:
            self.last_second = int(scored["game_seconds"].max())
            keep = [c for c in ("game_seconds", "event_team_abbr", "xg", *_STATE_COLS) if c in scored.columns]
            scored = scored.select(keep).with_row_index("_row").sort("game_seconds", maintain_order=True)
            clock = scored["game_seconds"].to_list()
            self._state = [scored[c].to_list() if c in scored.columns else [None] * scored.height for c in _STATE_COLS]
            self._xg = list(
                zip(scored["_row"].to_list(), scored["event_team_abbr"].to_list(), scored["xg"].to_list(), strict=True)
            )
        # events with no clock sort first and belong to no stint; they still name the game's goalies
        self._untimed = clock.count(None)
        self._clock = clock[self._untimed :]

    def span(self, lo: int, hi: int, *, after: bool = False) -> tuple[int, int]:
        """The positions of the events at seconds ``lo <= t < hi``, or ``lo < t <= hi`` with ``after``."""
        cut = bisect_right if after else bisect_left
        return self._untimed + cut(self._clock, lo), self._untimed + cut(self._clock, hi)

    def goalies(self) -> set[int]:
        """Every goalie the game's events name."""
        return {int(g) for col in self._state[:2] for g in col if g is not None}

    def first_state(self) -> tuple:
        """Each ``_STATE_COLS`` value at the game's first event naming it (None when none does)."""
        return tuple(next((v for v in col if v is not None), None) for col in self._state)

    def latest_state(self, span: tuple[int, int], prev: tuple) -> tuple:
        """Each ``_STATE_COLS`` value at the span's latest event naming it, else ``prev``'s."""
        a, b = span
        return tuple(
            next((v for v in reversed(col[a:b]) if v is not None), p) for col, p in zip(self._state, prev, strict=True)
        )

    def modal_state(self, span: tuple[int, int]) -> tuple:
        """Each ``_STATE_COLS`` column's modal value in the span (None when it names none).

        Equally common values (a line change or goalie pull mid-interval) tie; the smallest wins. Without
        a stable tiebreak ~9/1241 stints' strength_state flipped run-to-run ("5v4" vs "5v6"), which flips
        which stints survive a ``strength_states=["5v5"]`` filter and makes the whole RAPM/WAR fit
        nonreproducible.
        """
        a, b = span
        out = []
        for col in self._state:
            n = Counter(v for v in col[a:b] if v is not None)
            top = max(n.values(), default=0)
            out.append(min((v for v, k in n.items() if k == top), default=None))
        return tuple(out)

    def xg(self, span: tuple[int, int], team: str | None) -> float:
        """``team``'s summed xG in the span, added up in the frame's own row order."""
        if team is None:
            return 0.0
        shots = sorted((row, x) for row, t, x in self._xg[span[0] : span[1]] if t == team and x is not None)
        return float(sum(x for _, x in shots))


def _stint_events(shifts: pl.DataFrame, scored: pl.DataFrame, as_of: int | None) -> pl.DataFrame:
    if "event_type" in scored.columns and "team_abbr" not in shifts.columns:
        # The NHL play-by-play's line-change rows are not events: their goalie and strength describe a
        # moment mid-change, and they outnumber every other event together. Read as events they labelled
        # about 490 extra-attacker minutes of 2025-26 as 5v5 (8 to 9 xG per 60, against 2.5), and the 5v5
        # RAPM of the skaters over 200 minutes correlated only 0.41 with the fit without them (lambda 1000).
        # The PWHL adapter's own CHANGE rows (its chart names `team_abbr`) carry the last valid strength
        # on purpose, so they stay.
        scored = scored.filter(pl.col("event_type").ne_missing("CHANGE"))

    if as_of is not None:
        # Truncate the xG source *before* any per-interval aggregation. Filtering only
        # on the emitted `start_s < as_of` at the end is NOT sufficient: a stint that
        # straddles the cutoff (start_s < as_of <= end_s, which happens whenever as_of
        # doesn't land exactly on an existing shift-chart boundary) would otherwise keep
        # its full xgf_home/xgf_away sum, silently leaking post-cutoff xG into a
        # retained pre-cutoff interval. Dropping post-cutoff events here first means
        # every interval's xG sum reflects only games_seconds < as_of, regardless of
        # where its end_s falls.
        scored = scored.filter(pl.col("game_seconds") < as_of) if scored.height > 0 else scored
    return scored


def _shift_boundaries(sub: pl.DataFrame, events: _GameEvents) -> list[int]:
    boundaries: list[int] = sub["game_seconds"].unique().sort().to_list()
    if events.last_second is not None:
        end_boundary = events.last_second + 1
        if not boundaries or end_boundary > boundaries[-1]:
            boundaries.append(end_boundary)
    return boundaries


def _shift_snapshots(
    sub: pl.DataFrame, home_abbr: str | None, away_abbr: str | None
) -> tuple[dict[int, int], dict[int, tuple[set[int], set[int]]]]:
    running: dict[str, set[int]] = {"home": set(), "away": set()}
    period_at: dict[int, int] = {}
    snapshot_at: dict[int, tuple[set[int], set[int]]] = {}
    changes = sub.select("game_seconds", "team_abbr", "ids_off", "ids_on", "period").iter_rows()
    for t, at_t in groupby(changes, key=lambda r: r[0]):  # sorted by game_seconds above
        for _, team, ids_off, ids_on, period in at_t:
            side = "home" if team == home_abbr else ("away" if team == away_abbr else None)
            if side is None:
                continue
            running[side] -= set(_parse_ids(ids_off))
            running[side] |= set(_parse_ids(ids_on))
            period_at[t] = period
        # Snapshot the on-ice personnel *after* applying every delta at this
        # boundary -- this is the state that holds for the interval starting at t.
        snapshot_at[t] = (set(running["home"]), set(running["away"]))
    return period_at, snapshot_at


def _stint_windows(
    events: _GameEvents, start_s: int, end_s: int, *, first: bool
) -> tuple[tuple[int, int], tuple[int, int]]:
    window = events.span(start_s, end_s)
    # A shot at a change second belongs to the players on the ice BEFORE the change:
    # the shift chart changes lines at the goal second, so the half-open window
    # above handed most goals' xG to the line that came on after them (WB-hockey-1).
    # xG therefore uses (start_s, end_s] -- fastRhockey's within-second order
    # (R/nhl_game_feed.R:984-1006): shots, goals, stops, penalties before CHANGE,
    # faceoffs after -- and the first interval also keeps its own start second.
    # Goalie / strength stay on `window`: the faceoff row at start_s describes the
    # new interval.
    xg_lo = start_s - 1 if first else start_s
    xg_window = events.span(xg_lo, end_s, after=True)
    # An interval whose only event is a shot at end_s has an empty `window`; read goalie /
    # strength off the xG window then, or its xG would carry a null strength_state (dropped
    # by every strength filter) and the goalie would be fitted as a skater (R960-1).
    if window[0] == window[1]:
        window = xg_window
    return window, xg_window


def _stint_rows(
    shifts_work: pl.DataFrame, scored: pl.DataFrame, game_teams_map: dict[Any, tuple[str | None, str | None]]
) -> list[dict]:
    rows: list[dict] = []
    for game_id, sub in shifts_work.group_by("game_id", maintain_order=True):
        gid = game_id[0] if isinstance(game_id, tuple) else game_id
        home_abbr, away_abbr = game_teams_map.get(gid, (None, None))
        game_scored = scored.filter(pl.col("game_id") == gid) if scored.height > 0 else scored

        events = _GameEvents(game_scored)
        boundaries = _shift_boundaries(sub, events)
        period_at, snapshot_at = _shift_snapshots(sub, home_abbr, away_abbr)
        game_goalies = events.goalies()
        last_state = events.first_state()
        last_goalies_on: set[int] | None = None
        last_counts: tuple[int, int] | None = None
        for i in range(len(boundaries) - 1):
            start_s, end_s = boundaries[i], boundaries[i + 1]
            period = period_at.get(start_s, period_at.get(boundaries[0], 1))
            home_at_start, away_at_start = snapshot_at.get(start_s, (set(), set()))
            window, xg_window = _stint_windows(events, start_s, end_s, first=i == 0)
            xgf_home = events.xg(xg_window, home_abbr)
            xgf_away = events.xg(xg_window, away_abbr)
            # An interval with no event (most are seconds-long line-change transients) keeps the latest
            # event's goalies and strength; left null it fell out of every strength filter (~23% of NHL
            # game time) and its goalies stayed in the id lists as skaters. A goalie coming on or off at the
            # boundary (a pull, a substitution) makes the carry stale until the next event: drop it.
            goalies_on = (home_at_start | away_at_start) & game_goalies
            if last_goalies_on is not None and goalies_on != last_goalies_on:
                last_state = (None, None, None)
            last_goalies_on = goalies_on
            home_goalie, away_goalie, strength_state = last_state
            counts = (len(home_at_start - game_goalies), len(away_at_start - game_goalies))
            if window[0] < window[1]:
                home_goalie, away_goalie, strength_state = events.modal_state(window)
                last_state, last_counts = events.latest_state(window, last_state), counts
            elif counts != last_counts and strength_state not in (
                f"{counts[0]}v{counts[1]}",
                f"{counts[1]}v{counts[0]}",
            ):
                strength_state = None  # skaters changed without an event (an expired penalty): label unknown
            # A goalie the interval's events do not name (a pull or substitution before the next event) is
            # the one goalie the chart has on that side, and is never one of its skaters.
            home_on, away_on = home_at_start & game_goalies, away_at_start & game_goalies
            if home_goalie is None and len(home_on) == 1:
                (home_goalie,) = home_on
            if away_goalie is None and len(away_on) == 1:
                (away_goalie,) = away_on
            rows.append(
                {
                    "game_id": gid,
                    "period": period,
                    "start_s": start_s,
                    "end_s": end_s,
                    "duration": end_s - start_s,
                    "home_ids": sorted(home_at_start - game_goalies),
                    "away_ids": sorted(away_at_start - game_goalies),
                    "home_goalie": home_goalie,
                    "away_goalie": away_goalie,
                    "strength_state": strength_state,
                    "xgf_home": xgf_home,
                    "xgf_away": xgf_away,
                }
            )
    return rows


def build_stints(shifts: pl.DataFrame, scored: pl.DataFrame, *, as_of: int | None = None) -> pl.DataFrame:
    """Fold ``load_nhl_shifts`` CHANGE events into contiguous constant-personnel intervals.

    Per game: resolves each shift row's full team name (``event_team``) to home/away via
    ``team_fullname_to_abbr`` + the game's ``home_abbr``/``away_abbr`` (from ``scored``),
    then folds ``ids_on``/``ids_off`` deltas chronologically into a running on-ice set per
    side. A new interval begins at every distinct ``game_seconds`` boundary; the final
    interval is closed at the last ``scored`` event's ``game_seconds`` + 1 for that game
    (there is no explicit "end of game" CHANGE row in the shift-chart feed). A shot or goal
    at a change second credits its xG to the interval that ends there (the players on the
    ice before the change), following fastRhockey's within-second event order
    (``R/nhl_game_feed.R``: shots, goals, stops and penalties before a CHANGE, faceoffs
    after). So xG sums over ``(start_s, end_s]`` while goalie and ``strength_state`` read
    the events in ``[start_s, end_s)``, falling back to the xG window when that is empty. An
    interval no event falls in (typically a line-change transient) keeps the goalies and
    strength of the latest event before it (the game's first event, for an opening one), unless
    a goalie the game's events name came on or went off at its start (then both stay null until the
    next event), and its strength stays null when its skater counts match neither the label nor the
    interval that set it (a penalty that expired with no event).

    Shift-chart id lists do not distinguish position: ``home_goalie``/``away_goalie`` come
    from the overlapping ``scored`` events' ``home_goalie_id``/``away_goalie_id`` (the modal
    value in the interval, or the carried one, or the one goalie the chart has on that side).
    No goalie the game's events name stays in ``home_ids``/``away_ids``. The NHL play-by-play's own
    line-change rows (``event_type`` ``CHANGE``) are not read as events.

    Args:
        shifts: a ``load_nhl_shifts``-shaped frame. A ``team_abbr`` column, when present,
            names each row's team directly (the PWHL adapter supplies it).
        scored: an ``nhl_xg``-scored frame (for the game's ``home_abbr``/``away_abbr``
            and each interval's on-ice xG-for and goalie).
        as_of: an optional per-game ``game_seconds`` cutoff -- intervals starting at or
            after ``as_of`` are dropped and one that straddles it ends at ``as_of``. This is the leakage boundary for any
            forward-looking use: features for a game/date must use only stints strictly
            before that game's cutoff.

    Returns:
        polars.DataFrame: one row per interval -- ``game_id:Int64, period:Int64,
        start_s:Int64, end_s:Int64, duration:Int64, home_ids:List(Int64),
        away_ids:List(Int64), home_goalie:Int64, away_goalie:Int64,
        strength_state:Utf8, xgf_home:Float64, xgf_away:Float64``. Empty/malformed
        ``shifts`` returns a zero-row frame with this schema.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl.nhl_rapm import build_stints
            from sportsdataverse.nhl.nhl_xg import nhl_xg
            pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
            shifts = pl.read_parquet("tests/fixtures/nhl_player_impact/shifts_sample.parquet")
            scored = nhl_xg(pbp, model_dir="tests/fixtures/nhl_player_impact/xg_models")
            stints = build_stints(shifts, scored)
    """
    if shifts.height == 0:
        return pl.DataFrame(schema=_STINTS_SCHEMA)

    game_teams = (
        scored.filter(pl.col("home_abbr").is_not_null())
        .group_by("game_id")
        .agg(home_abbr=pl.col("home_abbr").first(), away_abbr=pl.col("away_abbr").first())
    )
    game_teams_map = {row["game_id"]: (row["home_abbr"], row["away_abbr"]) for row in game_teams.to_dicts()}
    scored = _stint_events(shifts, scored, as_of)
    # Vectorized dict lookup over the static crosswalk -- avoids a per-row Python UDF
    # call for what is otherwise a pure static-dict remap. (replace_strict, not replace:
    # the `default=` kwarg moved off .replace at polars 1.0.)
    # A shift chart that already names each row's team (the PWHL adapter's `team_abbr`) skips the
    # NHL full-name crosswalk, which knows no other league's teams.
    team_abbr = (
        pl.col("team_abbr")
        if "team_abbr" in shifts.columns
        else pl.col("event_team").replace_strict(NHL_TEAM_FULLNAME_TO_ABBR, default=None)
    )
    if "team_abbr" not in shifts.columns:
        unknown = sorted(set(shifts["event_team"].drop_nulls().unique()) - set(NHL_TEAM_FULLNAME_TO_ABBR))
        if unknown:
            warnings.warn(
                f"build_stints: no abbreviation for the shift-chart teams {unknown}; their shifts are left out",
                SchemaDriftWarning,
                stacklevel=2,
            )
    shifts_work = shifts.with_columns(team_abbr=team_abbr).sort("game_id", "game_seconds", maintain_order=True)
    rows = _stint_rows(shifts_work, scored, game_teams_map)
    if not rows:
        return pl.DataFrame(schema=_STINTS_SCHEMA)

    out = pl.DataFrame(rows, schema=_STINTS_SCHEMA)
    if as_of is not None:
        # a straddling stint keeps only its pre-cutoff seconds, or its TOI weight leaks past as_of
        out = out.filter(pl.col("start_s") < as_of).with_columns(end_s=pl.min_horizontal("end_s", pl.lit(as_of)))
        out = out.with_columns(duration=pl.col("end_s") - pl.col("start_s"))
    return out


def build_design(stints: pl.DataFrame) -> tuple[sp.csr_matrix, np.ndarray, np.ndarray, list[int]]:
    """Build the sparse RAPM design matrix -- two rows per stint (one per attacking team).

    Args:
        stints: a ``build_stints``-shaped frame.

    Returns:
        tuple: ``(X, y, w, player_index)`` where ``X`` is a ``scipy.sparse.csr_matrix``
        with columns ``off_<player>`` (all on-ice attackers), ``def_<player>`` (all on-ice
        defenders), then a trailing home-ice indicator and intercept column; ``y`` is the
        attacking team's xGF per 60; ``w`` is stint duration (seconds); ``player_index``
        maps each ``off_``/``def_`` column pair's position to a ``player_id`` (so column
        ``j`` is ``off_<player_index[j]>`` and column ``j + n_players`` is
        ``def_<player_index[j]>``).

    Example:
        Quick start::

            from sportsdataverse.nhl.nhl_rapm import build_design
            X, y, w, player_index = build_design(stints)
    """
    if stints.height == 0:
        return sp.csr_matrix((0, 0)), np.array([]), np.array([]), []

    # CSR construction sums repeated coordinates. Membership is binary on each side.
    stints = stints.with_columns(pl.col("home_ids", "away_ids").list.drop_nulls().list.unique())
    all_players: set[int] = set()
    for col in ("home_ids", "away_ids"):
        all_players.update(stints[col].explode().drop_nulls().to_list())
    player_index = sorted(all_players)
    pos = {p: i for i, p in enumerate(player_index)}
    n = len(player_index)

    rows_i: list[int] = []
    cols_j: list[int] = []
    data: list[float] = []
    y: list[float] = []
    w: list[float] = []
    r = 0
    for rec in stints.to_dicts():
        duration = rec["duration"]
        if duration <= 0:
            continue
        for attacker_col, defender_col, xgf, home_flag in (
            ("home_ids", "away_ids", rec["xgf_home"], 1.0),
            ("away_ids", "home_ids", rec["xgf_away"], 0.0),
        ):
            for pid in rec[attacker_col] or []:
                rows_i.append(r)
                cols_j.append(pos[pid])
                data.append(1.0)
            for pid in rec[defender_col] or []:
                rows_i.append(r)
                cols_j.append(n + pos[pid])
                data.append(1.0)
            rows_i.append(r)
            cols_j.append(2 * n)  # home-ice indicator
            data.append(home_flag)
            rows_i.append(r)
            cols_j.append(2 * n + 1)  # intercept
            data.append(1.0)
            y.append((xgf or 0.0) * 3600.0 / duration)
            w.append(float(duration))
            r += 1

    X = sp.csr_matrix((data, (rows_i, cols_j)), shape=(r, 2 * n + 2))
    return X, np.array(y), np.array(w), player_index


def _player_coefficients(stints: pl.DataFrame, player_index: list[int], beta: np.ndarray) -> pl.DataFrame:
    n = len(player_index)
    off_coef = beta[:n]
    def_coef = beta[n : 2 * n]

    toi_seconds = dict.fromkeys(player_index, 0.0)
    for rec in stints.to_dicts():
        for pid in (rec["home_ids"] or []) + (rec["away_ids"] or []):
            if pid in toi_seconds:
                toi_seconds[pid] += float(rec["duration"])

    out = pl.DataFrame(
        {
            "player_id": player_index,
            "xg_rapm_off": off_coef.tolist(),
            "xg_rapm_def": (-def_coef).tolist(),
            "toi_minutes": [toi_seconds[p] / 60.0 for p in player_index],
        }
    ).with_columns(xg_rapm=(pl.col("xg_rapm_off") + pl.col("xg_rapm_def")))
    return out.select("player_id", "xg_rapm_off", "xg_rapm_def", "xg_rapm", "toi_minutes")


def nhl_skater_rapm(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    *,
    model_dir: str | None = None,
    league: str = "nhl",
    lam: float | None = None,
    as_of: int | None = None,
    strength_states: list[str] | None = None,
    return_as_pandas: bool = False,
    xg_scored: bool = False,
    xg_model: str | None = None,
    players: pl.DataFrame | None = None,
    _stints: pl.DataFrame | None = None,
) -> pl.DataFrame | pd.DataFrame:
    """Per-skater xG-based Regularized Adjusted Plus-Minus (RAPM), per 60 minutes.

    Builds shift stints (``build_stints``), the sparse off/def design matrix
    (``build_design``), and solves the weighted ridge (``weighted_ridge``). Offensive
    rating is the ``off_<player>`` coefficient; defensive rating is the **negated**
    ``def_<player>`` coefficient (suppressing xG-against is positive value) --
    ``xg_rapm = xg_rapm_off + xg_rapm_def``.

    Args:
        pbp: a ``load_nhl_pbp_full``-shaped frame.
        shifts: a ``load_nhl_shifts``-shaped frame.
        model_dir: local models for the scorer ``xg_model`` names.
        league: ``"nhl"`` or ``"pwhl"`` -- selects the ridge lambda-grid via
            ``LEAGUE_CONSTANTS`` when ``lam`` is not given.
        lam: an explicit ridge penalty; ``None`` selects via game-grouped k-fold CV over
            ``LEAGUE_CONSTANTS[league].rapm_lambda_grid`` (whole games held out; with a
            single game the stint is the unit, so its stints fall on both sides of a split).
        as_of: forwarded to ``build_stints`` -- the leakage-boundary cutoff.
        strength_states: restrict the design matrix to these ``strength_state`` values
            (e.g. ``["5v5"]`` for an even-strength-only fit, as used by
            ``nhl_skater_war``'s ``ev_off``/``ev_def`` components so they don't overlap
            with ``nhl_special_teams_value``'s PP/PK components). ``None`` (default)
            uses every strength state, matching the general-purpose all-situations RAPM.
        return_as_pandas: return a pandas DataFrame instead of polars.
        xg_scored: ``pbp`` already carries the shot ``xg`` to use (another league's own xG
            model); skip re-scoring with the NHL boosters, which would replace it.
        xg_model: ``"v1"`` scores with ``nhl_xg``; ``"v2"`` (NHL only) with ``nhl_shot_quality``.
            ``None`` is ``"v2"`` for the NHL and ``"v1"`` for the PWHL. With ``xg_scored=True`` it names the model
            the ``xg`` came from, and ``None`` reads it off ``pbp``: ``"v2"`` when ``nhl_shot_quality`` scored it.
        players: ``load_nhl_rosters``-shaped, for the ``"v2"`` model: shooters' positions and shooting sides.
        _stints: internal test hook -- inject a pre-built stints frame, bypassing
            ``pbp``/``shifts``/scoring (not part of the public contract).

    Returns:
        polars.DataFrame: ``player_id:Int64, xg_rapm_off:Float64, xg_rapm_def:Float64,
        xg_rapm:Float64, toi_minutes:Float64``. Empty input returns a zero-row frame
        with this schema.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl.nhl_rapm import nhl_skater_rapm
            pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
            shifts = pl.read_parquet("tests/fixtures/nhl_player_impact/shifts_sample.parquet")
            rapm = nhl_skater_rapm(pbp, shifts, model_dir="tests/fixtures/nhl_player_impact/xg_v2_models")
            print(rapm.sort("xg_rapm", descending=True).head(10))

    See Also:
        * `EvolvingHockey`_ -- concurrent-validity oracle (data-blocked as of 2026-07-08;
          see the fixture README).

    .. _EvolvingHockey: https://evolving-hockey.com
    """
    xg_model = shot_model(pbp, league=league, xg_scored=xg_scored, xg_model=xg_model)
    cfg = get_constants(league, xg_model)  # an unknown league or model is an error on an empty frame too
    if _stints is not None:
        stints = _stints
    else:
        if pbp.height == 0 or shifts.height == 0:
            return pl.DataFrame(schema=_RAPM_SCHEMA)
        scored = score_shots(
            pbp, xg_scored=xg_scored, xg_model=xg_model, players=players, model_dir=model_dir, league=league
        )
        stints = build_stints(shifts, scored, as_of=as_of)

    if strength_states is not None and stints.height > 0:
        stints = stints.filter(pl.col("strength_state").is_in(strength_states))

    if stints.height == 0:
        return pl.DataFrame(schema=_RAPM_SCHEMA)

    X, y, w, player_index = build_design(stints)
    if not player_index:
        return pl.DataFrame(schema=_RAPM_SCHEMA)

    if lam is not None:
        best_lam = lam
    else:
        best_lam = _cv_select_lambda(X, y, w, cfg.rapm_lambda_grid, groups=_design_groups(stints))

    beta = weighted_ridge(X, y, w, best_lam)
    out = _player_coefficients(stints, player_index, beta)
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out


def _design_groups(stints: pl.DataFrame) -> np.ndarray:
    """``game_id`` of each ``build_design`` row, for grouping the CV folds.

    ``build_design`` writes two rows (home attacking, away attacking) per stint with a
    positive ``duration``, in stint order, so the groups are those stints' ``game_id``
    repeated twice.

    Args:
        stints: the frame passed to ``build_design``.

    Returns:
        numpy.ndarray: one ``game_id`` per design row.

    Raises:
        ValueError: a stint with a positive ``duration`` has a null ``game_id``.

    Example:
        Quick start::

            groups = _design_groups(stints)
    """
    game_id = stints.filter(pl.col("duration") > 0)["game_id"]
    if game_id.null_count():
        raise ValueError("_design_groups: a stint with a positive duration has no game_id")
    return np.repeat(game_id.to_numpy(), 2)


def _cv_folds(groups: np.ndarray) -> list[np.ndarray]:
    """Deterministic grouped CV folds: row indices per fold, whole games held out together.

    A row's fold is ``(dense rank of its game_id - 1) mod k`` with
    ``k = min(5, number of games)``. With fewer than two games the stint is the unit
    instead (``(row // 2) mod k``; ``build_design`` writes a stint's two rows next to each
    other). No random numbers, so fastRhockey reproduces the folds exactly.

    Args:
        groups: the ``game_id`` of each design row (``_design_groups``).

    Returns:
        list[numpy.ndarray]: ``k`` arrays of row indices, ascending; empty when there are
        fewer than two rows or two units.

    Example:
        Quick start::

            folds = _cv_folds(np.array([7, 7, 9, 9]))  # [array([0, 1]), array([2, 3])]
    """
    n = len(groups)
    if n < 2:
        return []
    unit = pl.Series(groups).rank("dense").to_numpy().astype(np.int64) - 1
    if unit.max() < 1:
        unit = np.arange(n) // 2
    k = min(5, int(unit.max()) + 1)
    if k < 2:
        return []
    fold_of = unit % k
    return [np.flatnonzero(fold_of == f) for f in range(k)]


def _cv_select_lambda(
    X: sp.csr_matrix, y: np.ndarray, w: np.ndarray, grid: list[float], *, groups: np.ndarray
) -> float:
    """Grouped k-fold CV over ``grid``, minimizing weighted out-of-fold MSE.

    Folds come from ``_cv_folds``: whole games are held out together, because stints
    within a game share personnel, score state and opponent, so a row-level split leaks.
    The first lambda with the smallest MSE wins (strict ``<``).

    Args:
        X: the ``build_design`` design matrix.
        y: per-row xG rate per 60.
        w: per-row weight (stint duration in seconds).
        grid: candidate ridge penalties, in order.
        groups: the ``game_id`` of each row (``_design_groups``).

    Returns:
        float: the selected lambda (``grid[0]`` when ``_cv_folds`` returns fewer than two
        folds).

    Raises:
        ValueError: ``groups`` does not have one entry per row of ``X``.

    Example:
        Quick start::

            lam = _cv_select_lambda(X, y, w, [10.0, 100.0], groups=_design_groups(stints))
    """
    if len(groups) != X.shape[0]:
        raise ValueError(f"_cv_select_lambda: {len(groups)} groups for {X.shape[0]} design rows")
    folds = _cv_folds(groups)
    if len(folds) < 2:
        return grid[0]
    k = len(folds)

    best_lam, best_mse = grid[0], np.inf
    for lam in grid:
        mse_total, w_total = 0.0, 0.0
        for i in range(k):
            test_idx = folds[i]
            train_idx = np.concatenate([folds[j] for j in range(k) if j != i])
            if len(train_idx) == 0 or len(test_idx) == 0:
                continue
            beta = weighted_ridge(X[train_idx], y[train_idx], w[train_idx], lam)
            pred = X[test_idx] @ beta
            resid2 = (y[test_idx] - pred) ** 2
            mse_total += float(np.sum(resid2 * w[test_idx]))
            w_total += float(np.sum(w[test_idx]))
        mse = mse_total / w_total if w_total > 0 else np.inf
        if mse < best_mse:
            best_mse, best_lam = mse, lam
    return best_lam
