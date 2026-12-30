"""NBA projected minutes and box line: every player's next game, before tip-off.

For each player whose latest game was for a team, one row per game of that team: the chance of
playing, and the minutes, points, rebounds, assists, threes, steals and turnovers to expect *if the
player plays*. Everything comes from games on earlier days and the official injury report.

**Chance of playing.** A boosted-tree classifier (``models/nba_play_chance.npz``, 400 trees on 23
inputs) on the player's recent run of played / not played, their status on the report (Available,
Probable, Questionable, Doubtful or not listed), rest, minutes and how crowded the rotation is. It
was fitted on the 2021-22 to 2023-24 regular seasons. A player listed Out gets 0 and no line.

**Minutes.** ``0.6 * m1.5 + 0.4 * m12`` (minutes per game played, weighted by half-lives of 1.5 and
12 games), moved by one amount per team on the logit scale (cap 38) until the team's expected
minutes, chance of playing times minutes, are 240. Too few known players to fill 240 (7 of 12,674 team
games from 2021-22 to December 23, 2026, most of them in December 2021) all end just under the cap, and
the team's total falls short.

**Box line.** Per-minute rates from recency-weighted totals, shrunk to last season's rate, itself
shrunk to last season's league rate (:data:`_RATES`). Points are then scaled by the square root of
(team projection / sum of the players' expected points): the team projection is from the two teams'
scoring averages, the league average as of the day (the mean of the scoring averages teams took into
their games so far) and home court.
``proj_team_pts`` is the sum of ``play_prob * proj_pts`` after that scaling, so the players always
add up to the team number printed beside them.

**Before a team files its report** (about one team game in six at 10 AM ET on game day), a player
listed Out for the team's last game gets a fixed chance instead (:data:`_OUT_LAST_GAME`).

**Measured** once, on 2024-25 and 2025-26, which the model never saw (mean absolute error, players
who played): minutes 4.57 against 5.29 for the season average and 5.01 for the last five games;
points 4.46 against 4.67; rebounds 1.86 / 1.93; assists 1.32 / 1.36; threes 0.886 / 0.893; steals
0.712 / 0.725; turnovers 0.878 / 0.901. Brier score of the chance of playing 0.077 against 0.095.
Blocks did not beat the season average and are not projected. Those numbers use the last report
before tip-off. A projection built earlier in the day (see ``report_datetime``) does worse: on 2026-27 to
December 23, minutes 4.54 from the 10 AM ET report against 4.36 from the last one (4.84 for the season
average), points 4.43 / 4.39 (4.51), Brier score 0.109 / 0.075.

Regular season only. A team's first three games have no rows, and neither does a player's first game
for a new team (until then a traded player stays with the old one).
"""

from __future__ import annotations

import datetime as dt
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from functools import lru_cache
from importlib import resources
from typing import TYPE_CHECKING, Any, Literal, overload
from zoneinfo import ZoneInfo

import numpy as np
import numpy.typing as _npt
import polars as pl

from sportsdataverse.nba.nba_loaders import (
    load_nba_stats_injury_report,
    load_nba_stats_player_game_logs,
    load_nba_stats_schedules,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["grade_projected_box", "nba_projected_box", "project_box"]

logger = logging.getLogger(__name__)

_STATS = ("pts", "reb", "ast", "fg3m", "stl", "tov")

#: Per stat: the half-life (games) of the rate, then the minutes of last season's rate and of last
#: season's league rate it is shrunk to. Picked on 2021-22 to 2023-24.
_RATES: dict[str, tuple[int, int, int]] = {
    "pts": (12, 25, 50),
    "reb": (30, 150, 50),
    "ast": (12, 75, 50),
    "fg3m": (30, 25, 50),
    "stl": (30, 600, 200),
    "tov": (30, 300, 50),
}
_HALF_LIVES = (1.5, 5.0, 12.0, 30.0)
_DECAY = 0.5 ** (1 / np.array(_HALF_LIVES))
_CAP = 38.0  # minutes
_TEAM_MINUTES = 240
_MIN_TEAM_GAMES = 3
#: Chance of playing for a player listed Out for the team's last 1-3, 4-9 or 10+ games, while the team has
#: not filed this game's report. Shares who played, 2021-22 to 2023-24, teams unfiled at 10 AM ET on game
#: day: 0.216, 0.105 and 0.049 of 1,860, 947 and 992 player games. The classifier only ever saw filed
#: reports, where not being listed means healthy.
_OUT_LAST_GAME = ((10, 0.05), (4, 0.11), (1, 0.22))
_STATUSES = ("Available", "Probable", "Questionable", "Doubtful")

#: :func:`project_box` output, one row per player and game.
PROJECTED_BOX_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int32(),
    "game_id": pl.Utf8(),
    "game_date": pl.Date(),
    "team_id": pl.Int64(),
    "opponent_team_id": pl.Int64(),
    "is_home": pl.Boolean(),
    "tip_off": pl.Datetime("us"),
    "player_id": pl.Int64(),
    "player_name": pl.Utf8(),
    "report_datetime": pl.Datetime("us"),
    "report_submitted": pl.Boolean(),
    "injury_status": pl.Utf8(),
    "play_prob": pl.Float64(),
    "proj_min": pl.Float64(),
    **{f"proj_{s}": pl.Float64() for s in _STATS},
    "proj_team_pts": pl.Float64(),
    "games": pl.Int32(),
    "avg_min": pl.Float64(),
    "last5_min": pl.Float64(),
    **{f"avg_{s}": pl.Float64() for s in _STATS},
}

#: :func:`grade_projected_box` output, one row per game date and stat.
PROJECTED_BOX_GRADE_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int32(),
    "game_date": pl.Date(),
    "stat": pl.Utf8(),
    "n": pl.Int32(),
    "error": pl.Float64(),
    "avg_error": pl.Float64(),
    "bias": pl.Float64(),
}

_LINE = len(_STATS)
_Array = np.ndarray[Any, Any]


# --- inputs --------------------------------------------------------------------------------------


def _regular_season(logs: pl.DataFrame) -> pl.DataFrame:
    """One row per player and regular-season game, sorted by day; team rows (no player id) dropped."""
    gid = pl.col("game_id").cast(pl.Utf8).str.zfill(10)
    return (
        logs.with_columns(gid, pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date().alias("day"))
        .filter(pl.col("game_id").str.slice(0, 3) == "002")
        .drop_nulls("player_id")
        .unique(["game_id", "player_id"], maintain_order=True)
        .sort("day", "game_id", maintain_order=True)
    )


def _tip_off() -> pl.Expr:
    """Tip-off (US Eastern, naive) from the report's 12-hour ``game_time``, which has no a.m. or p.m.

    Only 12 is midday. All 20 games listed at 11:00 from 2021-22 to December 2026 were Tuesday games on
    the West Coast at 11 p.m. Eastern.
    """
    hour = pl.col("game_time").str.extract(r"^(\d+):", 1).cast(pl.Int64)
    return pl.col("game_date").cast(pl.Datetime("us")) + pl.duration(
        hours=pl.when(hour == 12).then(hour).otherwise(hour + 12),
        minutes=pl.col("game_time").str.extract(r":(\d+)", 1).cast(pl.Int64),
    )


@dataclass
class _Reports:
    """The last report before each game's tip-off."""

    status: dict[tuple[str, int], str]
    time: dict[str, dt.datetime]
    tip_off: dict[str, dt.datetime]
    not_submitted: set[tuple[str, int]]


def _final_reports(injury_report: pl.DataFrame) -> _Reports:
    rows = (
        injury_report.with_columns(_tip_off().alias("tip_off"))
        .filter(pl.col("report_datetime") < pl.col("tip_off"))
        .with_columns(pl.col("game_id").str.zfill(10))
        .drop_nulls("game_id")
        .sort("report_datetime", maintain_order=True)
    )
    # A player keeps their last status when a later report leaves them off: of 180 last listed Out, from
    # 2021-22 to December 2026, 3 played.
    named = rows.drop_nulls(["person_id", "current_status"])
    status = named.group_by("game_id", "person_id", maintain_order=True).agg(pl.col("current_status").last())
    # The latest report's tip-off: a game can be moved after it was first listed.
    last = rows.group_by("game_id", maintain_order=True).agg(pl.col("report_datetime", "tip_off").last())
    # "NOT YET SUBMITTED" is one row with no player. Only the game's latest report counts: a team that
    # then files with nobody hurt has no rows at all.
    blank = rows.drop_nulls("team_id").filter(
        pl.col("report_datetime") == pl.col("report_datetime").max().over("game_id"),
        pl.col("reason").str.to_uppercase().str.contains("NOT YET SUBMITTED", literal=True),
    )
    return _Reports(
        status={(g, p): s for g, p, s in status.iter_rows()},
        time=dict(last.select("game_id", "report_datetime").iter_rows()),
        tip_off=dict(last.select("game_id", "tip_off").iter_rows()),
        not_submitted=set(blank.select("game_id", "team_id").iter_rows()),
    )


def _upcoming(schedule: pl.DataFrame, logs: pl.DataFrame, as_of: dt.date) -> list[tuple[dt.date, str, int, int]]:
    """``(day, game_id, home, away)`` of the unplayed games that are both teams' next one.

    A game is left out while either team has an earlier one with no box score: the player's state
    would be a game old. Once that team has a later box score the earlier game was postponed, and no
    longer counts.
    """
    played: dict[int, dt.date] = dict(logs.group_by("team_id").agg(pl.col("day").max()).iter_rows())
    sched = (
        schedule.with_columns(
            pl.col("game_id").cast(pl.Utf8).str.zfill(10),
            pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date().alias("day"),
        )
        .filter(pl.col("game_id").str.slice(0, 3) == "002")
        .drop_nulls(["home_team_id", "away_team_id"])
        .filter(~pl.col("game_id").is_in(logs.get_column("game_id").unique().to_list()))
        .sort("day", "game_id")
    )
    out: list[tuple[dt.date, str, int, int]] = []
    seen: set[int] = set()
    for day, gid, home, away in sched.select("day", "game_id", "home_team_id", "away_team_id").iter_rows():
        if home not in seen and away not in seen and day >= as_of:
            out.append((day, gid, home, away))
        waiting = {team for team in (home, away) if day >= played.get(team, day)}
        seen |= waiting
        if day < as_of and waiting:
            logger.warning("nba_projected_box: game %s of %s has no box score; its teams' next game waits", gid, day)
    return out


# --- each player's state before a game -------------------------------------------------------------


@dataclass
class _Player:
    """A player's season so far. ``flags`` since joining the team: 1 played, 0 did not, None listed Out."""

    team: int = 0
    name: str | None = None
    last: dt.date = dt.date.min
    games: int = 0
    minutes: float = 0.0
    recent: list[float] = field(default_factory=list)
    flags: list[int | None] = field(default_factory=list)
    weight: _Array = field(default_factory=lambda: np.zeros(len(_HALF_LIVES)))
    w_min: _Array = field(default_factory=lambda: np.zeros(len(_HALF_LIVES)))
    w_line: _Array = field(default_factory=lambda: np.zeros((len(_HALF_LIVES), _LINE)))
    line: _Array = field(default_factory=lambda: np.zeros(_LINE))

    def add_game(self, day: dt.date, team: int, name: str | None, minutes: float, line: _Array) -> None:
        if self.team != team:
            self.flags, self.team = [1], team
        self.name, self.last = name or self.name, day
        self.games += 1
        self.minutes += minutes
        self.recent = [*self.recent[-4:], minutes]
        self.weight = self.weight * _DECAY + 1
        self.w_min = self.w_min * _DECAY + minutes
        self.w_line = self.w_line * _DECAY[:, None] + line
        self.line = self.line + line

    def run(self) -> dict[str, float]:
        """The played / not played run, listed-Out games skipped except where named."""
        known = [f for f in self.flags if f is not None]
        last10 = known[-10:]
        return {
            "nav": len(last10),
            "share": float(np.mean(last10)) if last10 else np.nan,
            "ew2": _weighted(known, 2),
            "ew6": _weighted(known, 6),
            "dnp": _run_length(known, lambda f: f != 1),
            "outrun": _run_length(self.flags, lambda f: f is None),
            "missrun": _run_length(self.flags, lambda f: f != 1),
        }


def _weighted(flags: list[int], half_life: float) -> float:
    last = flags[-30:]
    if not last:
        return float("nan")
    w = 0.5 ** (np.arange(len(last))[::-1] / half_life)
    return float((w * np.array(last)).sum() / w.sum())


def _run_length(flags: list[Any], keep: Any) -> int:
    k = 0
    for f in reversed(flags):
        if not keep(f):
            break
        k += 1
    return k


@dataclass
class _Team:
    games: int = 0
    scored: float = 0.0
    allowed: float = 0.0


@dataclass
class _Season:
    """The season so far, walked day by day: :meth:`emit` reads it, :meth:`record` adds a game's result."""

    prior: dict[int, tuple[float, ...]]
    reports: _Reports
    players: dict[int, _Player] = field(default_factory=lambda: defaultdict(_Player))
    teams: dict[int, _Team] = field(default_factory=lambda: defaultdict(_Team))
    rows: list[dict[str, Any]] = field(default_factory=list)

    def emit(self, day: dt.date, gid: str, team: int, opp: int, home: bool, box: dict[int, tuple[Any, ...]]) -> None:
        """One row per player of ``team`` for this game (``box`` is empty for a game not played yet)."""
        reports, t = self.reports, self.teams[team]
        if t.games < _MIN_TEAM_GAMES or gid not in reports.time:
            return
        game = {
            "game_id": gid,
            "game_date": day,
            "team_id": team,
            "opponent_team_id": opp,
            "is_home": home,
            "tip_off": reports.tip_off[gid],
            "report_datetime": reports.time[gid],
            "report_submitted": (gid, team) not in reports.not_submitted,
            "team_scored": t.scored / t.games,
            "opp_allowed": self.teams[opp].allowed / max(self.teams[opp].games, 1),
        }
        for pid, p in self.players.items():
            if p.team == team:
                actual = _actual(box.get(pid), team)
                status = reports.status.get((gid, pid))
                last = self.prior.get(pid, (0.0,) * (_LINE + 1))
                ids = {"player_id": pid, "player_name": p.name, "injury_status": status}
                self.rows.append({**game, **ids, **actual, **_so_far(p, day, last)})

    def record(
        self, gid: str, day: dt.date, box: dict[int, tuple[Any, ...]], totals: tuple[tuple[int, Any, Any], ...]
    ) -> None:
        """A finished game: who played, was out or sat, both teams' points and every player's line."""
        for team, scored, allowed in totals:
            for pid, p in self.players.items():
                if p.team == team:
                    out = self.reports.status.get((gid, pid)) == "Out"
                    p.flags.append(1 if _played(box.get(pid)) else None if out else 0)
            t = self.teams[team]
            t.games, t.scored, t.allowed = t.games + 1, t.scored + scored, t.allowed + allowed
        for pid, (team, minutes, *line, name) in box.items():
            if _played(box[pid]):
                self.players[pid].add_game(day, team, name, float(minutes), np.array(line, dtype=float))


def _played(line: tuple[Any, ...] | None) -> bool:
    """A box line (team, minutes, ...) with minutes."""
    return line is not None and (line[1] or 0) > 0


def _actual(line: tuple[Any, ...] | None, team: int) -> dict[str, float | None]:
    """The player's own numbers in this game, null when they did not play it for ``team``."""
    names = ["actual_min", *[f"actual_{s}" for s in _STATS]]
    if line is None or line[0] != team or not _played(line):
        return dict.fromkeys(names)
    return dict(zip(names, map(float, line[1 : 2 + _LINE]), strict=True))


def _so_far(p: _Player, day: dt.date, last: tuple[float, ...]) -> dict[str, Any]:
    """The player's season before this game, and last season's totals."""
    return {
        "games": p.games,
        "avg_min": p.minutes / p.games,
        "last5_min": float(np.mean(p.recent)),
        **{f"avg_{s}": float(p.line[i]) / p.games for i, s in enumerate(_STATS)},
        **{f"m{h:g}": float(v) for h, v in zip(_HALF_LIVES, p.w_min / p.weight, strict=True)},
        **{f"M{h:g}": float(v) for h, v in zip(_HALF_LIVES, p.w_min, strict=True)},
        **{f"{s}_{_RATES[s][0]}": float(p.w_line[_HALF_LIVES.index(_RATES[s][0]), i]) for i, s in enumerate(_STATS)},
        "prior_min": last[0],
        **{f"prior_{s}": last[1 + i] for i, s in enumerate(_STATS)},
        **p.run(),
        "days_off": (day - p.last).days,
    }


def _player_games(
    logs: pl.DataFrame,
    prior: dict[int, tuple[float, ...]],
    reports: _Reports,
    upcoming: list[tuple[dt.date, str, int, int]],
) -> pl.DataFrame:
    """One row per player and team game after the team's third, from earlier days only."""
    season = _Season(prior, reports)
    cols = ["player_id", "team_id", "min", *_STATS, "player_name"]
    for (day,), day_logs in logs.group_by("day", maintain_order=True):
        assert isinstance(day, dt.date)
        updates = []
        for (gid,), game in day_logs.group_by("game_id", maintain_order=True):
            box = {r[0]: r[1:] for r in game.select(cols).iter_rows()}
            sides = game.group_by("team_id", maintain_order=True).agg(pl.col("matchup").first(), pl.col("pts").sum())
            if sides.height != 2:
                continue
            (a, a_match, a_pts), (b, b_match, b_pts) = sides.iter_rows()
            season.emit(day, str(gid), a, b, "vs" in a_match, box)
            season.emit(day, str(gid), b, a, "vs" in b_match, box)
            updates.append((str(gid), day, box, ((a, a_pts, b_pts), (b, b_pts, a_pts))))
        # the day's results only count from the next day on
        for update in updates:
            season.record(*update)
    for day, gid, home, away in upcoming:
        season.emit(day, gid, home, away, True, {})
        season.emit(day, gid, away, home, False, {})
    return pl.DataFrame(season.rows, infer_schema_length=None)


def _totals(logs: pl.DataFrame) -> dict[int, tuple[float, ...]]:
    """Each player's season minutes and stats."""
    g = logs.group_by("player_id").agg(pl.col("min").sum(), *[pl.col(s).sum() for s in _STATS])
    return {r[0]: tuple(float(x) for x in r[1:]) for r in g.iter_rows()}


# --- the method ------------------------------------------------------------------------------------


_FloatArray = np.ndarray[Any, np.dtype[np.float64]]


def _floats(values: _npt.ArrayLike) -> _FloatArray:
    """Keep missing numeric inputs as NaN, distinct from an explicit zero."""
    result: _FloatArray = np.asarray(values, dtype=np.float64)
    return result


def _col(d: pl.DataFrame, name: str) -> _FloatArray:
    return _floats(d.get_column(name).to_numpy())


def _rotation(rows: pl.DataFrame) -> pl.DataFrame:
    """Players not listed Out, with their team's expected load and their place in it."""
    key = ["game_id", "team_id"]
    out_last = pl.lit(None, dtype=pl.Float64)
    for games, chance in reversed(_OUT_LAST_GAME):
        out_last = pl.when(pl.col("outrun") >= games).then(chance).otherwise(out_last)
    usual = pl.when(pl.col("missrun") >= 10).then(0.0).otherwise(pl.col("ew6").fill_nan(None).fill_null(0.5))
    expected = pl.col("m5") * pl.coalesce("unfiled_prob", usual)
    return (
        rows.filter(pl.col("injury_status").ne_missing(pl.lit("Out")))
        .with_columns(pl.when(~pl.col("report_submitted")).then(out_last).alias("unfiled_prob"))
        .with_columns(pl.concat_str("game_id", "team_id", separator="_").alias("team_game"), expected.alias("em"))
        .sort("team_game", "player_id")
        .with_columns(
            pl.col("em").sum().over(key).alias("load"),
            pl.col("em").rank("ordinal", descending=True).over(key).alias("rank"),
        )
    )


def _play_inputs(d: pl.DataFrame) -> _FloatArray:
    nav = np.minimum(_col(d, "nav"), 10)

    def log_odds(name: str) -> _FloatArray:
        q = (np.nan_to_num(_col(d, name), nan=0.5) * nav + 0.4) / (nav + 0.8)
        return _floats(np.log(q / (1 - q)))

    status = d.get_column("injury_status").fill_null("None").to_numpy()
    dnp = np.minimum(_col(d, "dnp"), 10)
    miss = np.minimum(_col(d, "missrun"), 15)
    out = _col(d, "outrun")
    m5 = _col(d, "m5")
    load = (_col(d, "load") - _TEAM_MINUTES) / 40
    rank = _col(d, "rank")
    x = [log_odds("ew2"), log_odds("ew6"), log_odds("share")]
    x += [dnp == 0, dnp == 1, dnp == 2, np.log1p(dnp), miss >= 10, miss >= 15]
    x += [out > 0, (out > 0) & (out < 4), out >= 10, m5 / 30, np.minimum(_col(d, "days_off"), 30) / 30]
    x += [status == s for s in _STATUSES]
    x += [load, load * (m5 < 15), load * (dnp > 0), np.minimum(rank, 16) / 8, rank <= 9]
    return _floats(np.column_stack(x))


@lru_cache(maxsize=1)
def _play_model() -> dict[str, _Array]:
    path = resources.files("sportsdataverse.nba") / "models" / "nba_play_chance.npz"
    with path.open("rb") as fh, np.load(fh, allow_pickle=False) as z:
        return {k: z[k] for k in z.files}


def _play_prob(x: _FloatArray) -> _FloatArray:
    """Score the trees: left when the input is at or under the threshold, then a sigmoid of the summed leaves."""
    m = _play_model()
    feature, threshold, value = m["feature"], m["threshold"], m["value"]
    leaf: _Array = m["leaf"].astype(bool)
    score: _Array = np.full(len(x), m["baseline"].item())
    rows = np.arange(len(x))
    for start in m["offset"][:-1]:
        node = np.full(len(x), int(start))
        while not (done := leaf[node]).all():
            left = x[rows, feature[node]] <= threshold[node]
            node = np.where(done, node, start + np.where(left, m["left"][node], m["right"][node]))
        score += value[node]
    return _floats(1 / (1 + np.exp(-score)))


def _minutes(d: pl.DataFrame, p: _FloatArray, g: _npt.NDArray[np.intp]) -> _FloatArray:
    """Minutes if the player plays, each team's logits shifted until its expected minutes are 240."""
    base = np.clip(0.6 * _col(d, "m1.5") + 0.4 * _col(d, "m12"), 0.5, _CAP - 0.5)
    z = np.log(base / (_CAP - base))
    n = int(g.max()) + 1
    # wider bounds reach 240 in no more games (2021-22 on), and give a one-minute player the cap
    lo, hi = np.full(n, -4.0), np.full(n, 4.0)
    for _ in range(25):
        mid = (lo + hi) / 2
        under = np.bincount(g, p * _CAP / (1 + np.exp(-(z + mid[g]))), n) < _TEAM_MINUTES
        lo, hi = np.where(under, mid, lo), np.where(under, hi, mid)
    return _floats(_CAP / (1 + np.exp(-(z + ((lo + hi) / 2)[g]))))


def _team_points(d: pl.DataFrame, first: _npt.NDArray[np.intp]) -> _FloatArray:
    """Each team game's projected points: 80% of both sides' distance from the league average, and home court."""
    day = d.get_column("game_date").cast(pl.Int32).to_numpy()[first]
    scored = _col(d, "team_scored")[first]
    order = np.argsort(day, kind="stable")
    days, start = np.unique(day[order], return_index=True)
    end = np.r_[start[1:], len(order)] - 1
    league = (np.cumsum(scored[order])[end] / (end + 1))[np.searchsorted(days, day)]  # as of the day
    allowed, home = _col(d, "opp_allowed")[first], _col(d, "is_home")[first]
    return _floats(league + 0.8 * (scored - league + allowed - league) + (2 * home - 1))


def project_box(
    logs: pl.DataFrame,
    prior_logs: pl.DataFrame,
    injury_report: pl.DataFrame,
    prior_injury_report: pl.DataFrame,
    *,
    season: int,
    schedule: pl.DataFrame | None = None,
    as_of: dt.date | None = None,
) -> pl.DataFrame:
    """Project the box line of every player and game from frames already in hand.

    Args:
        logs: The season's player game logs
            (:func:`~sportsdataverse.nba.nba_loaders.load_nba_stats_player_game_logs`).
        prior_logs: Last season's.
        injury_report: The season's official injury reports
            (:func:`~sportsdataverse.nba.nba_loaders.load_nba_stats_injury_report`). The last one before
            each tip-off counts; a game in no report has no rows.
        prior_injury_report: Last season's (it decides which games last season's league rates use).
        season: The season, named by the year it ends.
        schedule: The season's schedule
            (:func:`~sportsdataverse.nba.nba_loaders.load_nba_stats_schedules`), to add unplayed games.
            Only a game that is both teams' next one is projected.
        as_of: The first day of unplayed games to project. Needed with ``schedule``.

    Returns:
        :data:`PROJECTED_BOX_SCHEMA`, one row per player and game. ``play_prob`` is the chance of
        playing; ``proj_*`` are what to expect if the player plays, null for a player listed Out.
        ``proj_team_pts`` is the team's sum of ``play_prob * proj_pts``. ``report_datetime`` is the
        report used (US Eastern) and ``report_submitted`` is false while the team's own report was
        still missing from it. ``tip_off`` is the start time printed on that report (US Eastern).
        ``injury_status`` is null for a player not on the report.
        ``avg_*`` and ``last5_min`` are the player's averages before the game.

    Raises:
        ValueError: If ``schedule`` is given without ``as_of``.

    Example:
        From the release files::

            import datetime as dt
            from sportsdataverse.nba import load_nba_stats_injury_report, load_nba_stats_player_game_logs
            from sportsdataverse.nba.nba_projected_box import project_box

            # these loaders name a season by its first year: 2026 is 2026-27
            logs, last = (load_nba_stats_player_game_logs([y]) for y in (2026, 2025))
            report, last_report = (load_nba_stats_injury_report([y]) for y in (2026, 2025))
            project_box(logs, last, report, last_report, season=2027).head()
    """
    if schedule is not None and as_of is None:
        raise ValueError("project_box needs as_of with a schedule")
    empty = pl.DataFrame(schema=PROJECTED_BOX_SCHEMA)
    cur, prev = _regular_season(logs), _regular_season(prior_logs)
    upcoming = _upcoming(schedule, cur, as_of) if schedule is not None and as_of is not None else []
    rows = _player_games(cur, _totals(prev), _final_reports(injury_report), upcoming)
    last = _player_games(prev, {}, _final_reports(prior_injury_report), [])
    if rows.height == 0 or last.height == 0:
        return empty
    d = _rotation(rows)
    if d.height == 0:
        return empty
    _, first, g = np.unique(d.get_column("team_game").to_numpy(), return_index=True, return_inverse=True)
    unfiled = _col(d, "unfiled_prob")
    p = _floats(np.where(np.isnan(unfiled), _play_prob(_play_inputs(d)), unfiled))
    minutes = _minutes(d, p, g)
    line: dict[str, _Array] = {}
    for s, (h, k_prior, k_league) in _RATES.items():
        league = float(last.get_column(f"actual_{s}").sum()) / float(last.get_column("actual_min").sum())
        before = (_col(d, f"prior_{s}") + k_league * league) / (_col(d, "prior_min") + k_league)
        line[s] = (_col(d, f"{s}_{h}") + k_prior * before) / (_col(d, f"M{h}") + k_prior) * minutes
    line["pts"] = line["pts"] * np.sqrt(_team_points(d, first) / np.bincount(g, p * line["pts"]))[g]
    team = np.bincount(g, p * line["pts"])
    projected = d.with_columns(
        pl.Series("play_prob", p),
        pl.Series("proj_min", minutes),
        *[pl.Series(f"proj_{s}", v) for s, v in line.items()],
        pl.Series("proj_team_pts", team[g]),
    )
    out = rows.filter(pl.col("injury_status") == "Out").with_columns(pl.lit(0.0).alias("play_prob"))
    return (
        pl.concat([projected, out], how="diagonal")
        .with_columns(
            pl.lit(season).alias("season"),
            pl.col("proj_team_pts").max().over("game_id", "team_id"),
        )
        .select(list(PROJECTED_BOX_SCHEMA))
        .cast(PROJECTED_BOX_SCHEMA)
        .sort("game_date", "game_id", "team_id", "player_id")
    )


@overload
def nba_projected_box(
    season: int, *, as_of: dt.date | None = None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def nba_projected_box(
    season: int, *, as_of: dt.date | None = None, return_as_pandas: Literal[True]
) -> pd.DataFrame: ...


def nba_projected_box(
    season: int, *, as_of: dt.date | None = None, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Projected minutes, chance of playing and box line for an NBA regular season, next games included.

    Loads the season's and last season's game logs and injury reports and the schedule from the
    SportsDataverse releases, then runs :func:`project_box`. See the module docstring for the method and
    how it measured.

    Args:
        season: The season, named by the year it ends (``2027`` is 2026-27). The chance of playing was
            fitted on 2022 to 2024, so projections of those seasons look better than they are.
        as_of: The first day of unplayed games to project. Defaults to today, US Eastern.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        :data:`PROJECTED_BOX_SCHEMA`, one row per player and game: ids and names, the injury report used,
        ``play_prob``, ``proj_min``, ``proj_pts``, ``proj_reb``, ``proj_ast``, ``proj_fg3m``,
        ``proj_stl``, ``proj_tov`` (each if the player plays), ``proj_team_pts`` and the player's
        averages before the game. See :func:`project_box`.

    Example:
        Tonight's games::

            import polars as pl
            from sportsdataverse.nba import nba_projected_box

            box = nba_projected_box(2027)
            box.filter(pl.col("game_date") == pl.col("game_date").max()).sort("proj_pts", descending=True).head()

    See Also:
        * :func:`grade_projected_box` -- the error of past projections.
        * :func:`~sportsdataverse.nba.nba_pregame_projection.nba_pregame_projections` -- the game itself.
    """
    out = project_box(
        load_nba_stats_player_game_logs([season - 1]),  # these loaders name a season by its first year
        load_nba_stats_player_game_logs([season - 2]),
        load_nba_stats_injury_report([season - 1]),
        load_nba_stats_injury_report([season - 2]),
        season=season,
        schedule=load_nba_stats_schedules([season - 1]),
        as_of=as_of or dt.datetime.now(ZoneInfo("America/New_York")).date(),
    )
    return out.to_pandas() if return_as_pandas else out


def grade_projected_box(projections: pl.DataFrame, logs: pl.DataFrame) -> pl.DataFrame:
    """How far past projections were from what happened, by day and stat.

    Args:
        projections: :func:`project_box` rows, best as they were stored before tip-off.
        logs: Player game logs of the same season.

    Returns:
        :data:`PROJECTED_BOX_GRADE_SCHEMA`, one row per game date and ``stat`` (``min``, the six box
        stats and ``play``). For the box, over players who played: ``error`` is the mean absolute
        error, ``avg_error`` that of the player's season average, ``bias`` projected minus actual.
        For each stat, ``n`` counts rows with a finite actual, projection and average.
        For ``play``, over players not listed Out with a finite probability: ``error`` is the Brier score of ``play_prob``,
        ``avg_error`` is null, ``bias`` the mean chance minus the share who played.

    Example:
        Grade a season::

            from sportsdataverse.nba import grade_projected_box, load_nba_stats_player_game_logs, nba_projected_box

            # the loader names 2026-27 by its first year
            grade = grade_projected_box(nba_projected_box(2027), load_nba_stats_player_game_logs([2026]))
    """
    actual = _regular_season(logs)
    done = projections.filter(
        pl.col("proj_min").is_not_null() & pl.col("game_id").is_in(actual.get_column("game_id").unique().to_list())
    )
    box = actual.filter(pl.col("min").is_finite() & (pl.col("min") > 0)).select(
        "game_id", "team_id", "player_id", "min", *_STATS
    )
    assert done.schema["player_id"] == box.schema["player_id"], "player_id dtypes differ"
    j = done.join(box, on=["game_id", "team_id", "player_id"], how="left", validate="1:1")
    played = pl.col("min").is_not_null()
    key = ["season", "game_date"]
    frames = []
    for s in ("min", *_STATS):
        # Use one denominator for the forecast and its baseline. Missing box stats are not zeros.
        actual_stat, projected, average = pl.col(s), pl.col(f"proj_{s}"), pl.col(f"avg_{s}")
        valid = played & actual_stat.is_finite() & projected.is_finite() & average.is_finite()
        delta = (projected - actual_stat).filter(valid)
        frames.append(
            j.group_by(key).agg(
                pl.lit(s).alias("stat"),
                delta.len().alias("n"),
                delta.abs().mean().alias("error"),
                (average - actual_stat).filter(valid).abs().mean().alias("avg_error"),
                delta.mean().alias("bias"),
            )
        )
    miss = (pl.col("play_prob") - played.cast(pl.Float64)).filter(pl.col("play_prob").is_finite())
    frames.append(
        j.group_by(key).agg(
            pl.lit("play").alias("stat"),
            miss.len().alias("n"),
            (miss**2).mean().alias("error"),
            pl.lit(None, dtype=pl.Float64).alias("avg_error"),
            miss.mean().alias("bias"),
        )
    )
    schema = PROJECTED_BOX_GRADE_SCHEMA
    graded = pl.concat([f.select(list(schema)).cast(schema) for f in frames])
    return graded.sort("game_date", "stat")
