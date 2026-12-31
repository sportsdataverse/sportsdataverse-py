"""Chain maps: how a possession, drive, stretch, half-inning or at-bat moves from step to step.

One table layout for every sport. A league function turns released play-by-play into STEPS, one row per state
visited (:func:`nba_chain_steps`, :func:`ncaa_basketball_chain_steps`, :func:`football_chain_steps`,
:func:`nhl_chain_steps`, :func:`mlb_inning_chain_steps`, :func:`mlb_count_chain_steps`). Everything after that is shared:

* :func:`chain_transitions` -- from each node, what happens, where it goes, how often, and what it is worth;
* :func:`chain_starts` -- where units start and what a unit is worth, the first draw of a simulator;
* :func:`chain_game_check` -- game by game, do the steps add up to the final score.

``analytics.chain_adjust`` takes the two teams out of football's splits.

Units by sport:

* **basketball**: a possession, as ``nba_possessions`` and the NCAA parser's ``poss_num`` define it;
* **football**: a drive;
* **hockey**: the stretch between whistles, seen from the team that won the faceoff. The feed has no passes or zone
  entries, so a true possession cannot be built from it;
* **baseball**: a half-inning (24 base-out states), or a plate appearance (the count), whose points are run values.

Two values sit side by side on every row. ``value_from_node`` is observed: the mean points from this visit to the end
of the unit. ``value_chain`` is what the shares imply when each step forgets the ones before it. Where they differ,
a simulator that knows only the node is wrong by that much. In the 2025 season football on down and distance alone
misses by 0.7 points a snap in the NFL and 0.6 in college; with field zone it misses by about 0.2, and with ten-yard
bands (``nodes="yards_to_endzone"``) by less than 0.1.

Do not pool seasons whose feed or rules differ: the labels on :func:`chain_transitions` are required for that reason.

Example:
    Quick start::

        import polars as pl
        from sportsdataverse.cfb import load_cfb_pbp
        from sportsdataverse.analytics.chain_maps import FOOTBALL_COLUMNS, chain_transitions, football_chain_steps

        pbp = load_cfb_pbp([2024]).select(FOOTBALL_COLUMNS["cfb"])
        steps = football_chain_steps(pbp, "cfb")
        table = chain_transitions(steps, league="CFB", season="2024", provider="ESPN", producer="sdv-py")
        table.filter(pl.col("node") == "4th down, red zone").select("edge", "next_node", "share", "value_from_node")
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterator
from itertools import groupby, pairwise
from typing import Any, Literal

import numpy as np
import polars as pl

from sportsdataverse._common.shot_rim import is_unlocated as _is_unlocated

__all__ = [
    "END",
    "FOOTBALL_COLUMNS",
    "RIM_DISTANCE_FT",
    "STEP_SCHEMA",
    "TRANSITION_SCHEMA",
    "chain_game_check",
    "chain_starts",
    "chain_transitions",
    "football_chain_steps",
    "mlb_count_chain_steps",
    "mlb_inning_chain_steps",
    "nba_chain_steps",
    "ncaa_basketball_chain_steps",
    "nhl_chain_steps",
]

#: ``next_node`` starts with this when the unit is over; the rest is the ending
END = "END:"

#: the columns every steps frame has; a league's splits follow them. ``unit`` is null on points scored off the chain
STEP_SCHEMA: dict[str, Any] = {
    "game_id": pl.String,
    "unit": pl.Int64,
    "step": pl.Int64,
    "node": pl.String,
    "edge": pl.String,
    "next_node": pl.String,
    "points": pl.Float64,
    "points_against": pl.Float64,
}

TRANSITION_SCHEMA: dict[str, Any] = {
    "league": pl.String,
    "season": pl.String,
    "provider": pl.String,
    "producer": pl.String,
    "split": pl.String,
    "split_value": pl.String,
    "node": pl.String,
    "edge": pl.String,
    "next_node": pl.String,
    "n": pl.Int64,
    "share": pl.Float64,
    "points_on_edge": pl.Float64,
    "points_against_on_edge": pl.Float64,
    "node_visits": pl.Int64,
    "value_from_node": pl.Float64,
    "against_from_node": pl.Float64,
    "value_chain": pl.Float64,
}


class _Steps:
    """Collects one league's units, then hands back the steps frame."""

    def __init__(self, splits: dict[str, Any]) -> None:
        self.splits, self.unit = splits, 0
        self.rows: list[tuple] = []

    def add(self, game: str, steps: list[tuple], end: str, splits: dict[str, Any]) -> None:
        """steps: ``(node, edge, points, points_against, *step-level split values)``."""
        for i, (node, edge, pts, opp, *own) in enumerate(steps):
            nxt = steps[i + 1][0] if i + 1 < len(steps) else END + end
            self.rows.append((game, self.unit, i, node, edge, nxt, float(pts), float(opp), *splits.values(), *own))
        self.unit += 1

    def off(self, game: str, why: str, points: float) -> None:
        """Points the final score has and no unit does."""
        if points:
            self.rows.append((game, None, None, None, why, None, float(points), 0.0, *[None] * len(self.splits)))

    def frame(self) -> pl.DataFrame:
        return pl.DataFrame(self.rows, schema=STEP_SCHEMA | self.splits, orient="row")


def _groups(df: pl.DataFrame, keys: list[str]) -> Iterator[tuple[tuple, list[dict]]]:
    """Consecutive groups of an already ordered frame, as lists of dicts."""
    for k, rows in groupby(df.iter_rows(named=True), key=lambda r: tuple(r[c] for c in keys)):
        yield k, list(rows)


def _margin(d: float, k: int) -> str:
    return f"Trailing by {k}+" if d <= -k else f"Leading by {k}+" if d >= k else f"Within {k - 1}"


# ---------------------------------------------------------------- basketball
#: a two at or inside this many feet is a rim shot
RIM_DISTANCE_FT = 4.0
_NEW, _AGAIN, _LOOSE = "New possession", "Second chance", "Miss, ball loose"
_BB_START = {
    "Basket": "After a make",
    "Free throw": "After a make",
    "Defensive rebound": "After a defensive rebound",
    "Live-ball turnover": "After a live turnover",
}
_BB_SPLITS = {"how_started": pl.String, "score_state": pl.String, "late_and_close": pl.String}
_LINE = {1: "Last free throw", 2: "Two free throws left"}


def _in_order(rows: list[dict]) -> list[dict]:
    """Drop rows the chain does not use and put each trip's free throws in shot order (some feeds shuffle them)."""
    rows = [r for r in rows if r["kind"] != "x"]
    late = [b["kind"] == "ft" and b["num"] > 1 and a["secs"] == b["secs"] for a, b in pairwise(rows)] + [False]
    rows = [
        r for r, x in zip(rows, late, strict=False) if not (x and r["kind"] == "dead")
    ]  # deadball rebounds inside a trip
    i = 0
    while i < len(rows):
        j = i
        while (
            j < len(rows) and rows[j]["kind"] == "ft" and all(rows[j][c] == rows[i][c] for c in ("team", "of", "secs"))
        ):
            j += 1
        run = rows[i:j]
        trip = [sum(q["num"] == r["num"] for q in run[:k]) for k, r in enumerate(run)]  # two trips can share a clock
        rows[i:j] = [
            r for _, _, _, r in sorted((n, r["num"], k, r) for k, (n, r) in enumerate(zip(trip, run, strict=True)))
        ]
        i = max(j, i + 1)
    for i, b in enumerate(rows[1:]):  # a rebound logged just before its own miss
        a, before = rows[i], rows[i - 1] if i else None
        miss = b["kind"] in ("shot", "ft") and not b["made"] and (b["kind"] == "shot" or b["num"] == b["of"])
        own = (a["kind"], a["team"] == b["team"]) in (("oreb", True), ("dreb", False))
        # the ball is loose after a missed shot, and for the defense only after the last free throw of a trip
        loose = before is not None and before["kind"] in ("shot", "ft") and not before["made"]
        if before is not None and before["kind"] == "ft" and a["kind"] == "dreb":
            loose = loose and before["num"] == before["of"]
        if own and miss and not loose and a["secs"] == b["secs"]:
            rows[i], rows[i + 1] = b, a
    return rows


class _Possession:
    """One possession read event by event. ``loose``: a miss is up for grabs. ``alive``: the offense holds the ball."""

    def __init__(self) -> None:
        self.steps: list[tuple] = []
        self.live, self.loose, self.alive = _NEW, False, True
        self.end: str | None = None

    def add(self, node: str, edge: str, points: float = 0) -> None:
        self.steps.append((node, edge, points, 0))

    def read(self, kind: str, *what: Any) -> None:
        if kind == "dead":  # an NCAA deadball rebound changes the state only when a miss is loose
            kind = "oreb" if what[0] else "dreb"
        if kind in ("oreb", "dreb"):
            if self.loose:
                self.add(_LOOSE, "offensive rebound" if kind == "oreb" else "defensive rebound")
                self.live, self.loose, self.alive, self.end = _AGAIN, False, kind == "oreb", "Defensive rebound"
            return
        self.settle(same_trip=kind == "ft" and (what[0] > 1 or what[3] == "and1"))
        if kind == "shot":
            self.shot(*what)
        elif kind == "ft":
            self.free_throw(*what)
        else:
            self.turnover(*what)

    def settle(self, same_trip: bool) -> None:
        """The offense acts again, so it kept the ball: after a miss, or after a finished trip or basket."""
        if self.loose:
            self.add(_LOOSE, "offense keeps it, no rebound logged")
            self.live, self.loose, self.alive = _AGAIN, False, True
        if not self.alive and not same_trip:  # a lane violation or a flagrant
            self.live, self.alive = _AGAIN, True

    def shot(self, zone: str, made: int, value: int, and1: bool) -> None:
        self.add(self.live, f"{zone.lower()} attempt")
        self.alive, self.loose = False, not made
        if made:
            self.add(zone, "made and fouled" if and1 else "made", value)
            self.end = "Basket"
        else:
            self.add(zone, "missed")

    def free_throw(self, num: int, of: int, made: int, kind: str) -> None:
        left = max(of - num + 1, 1)
        node = "One-and-one" if kind == "1and1" and num == 1 else _LINE.get(left, "Three free throws left")
        if self.alive and kind != "and1":
            self.add(self.live, "fouled, to the line")
        self.add(node, "made" if made else "missed", made)
        self.alive = False
        if left == 1 or (node == "One-and-one" and not made):
            self.loose, self.end = not made, "Free throw"

    def technicals(self, shots: list[tuple]) -> None:
        """Technical or flagrant free throws in a row: one step, and the offense keeps the ball."""
        self.settle(same_trip=shots[0][1] > 1)
        self.add(self.live, "technical or flagrant free throws", sum(e[3] for e in shots))
        self.alive = True

    def turnover(self, steal: bool) -> None:
        self.add(self.live, "turnover, live ball" if steal else "turnover, dead ball")
        self.alive, self.end = False, "Live-ball turnover" if steal else "Dead-ball turnover"

    def close(self) -> tuple[list[tuple], str]:
        if self.loose:
            self.add(_LOOSE, "no rebound logged")
        elif self.alive or self.end is None:
            self.add(self.live, "clock runs out or nothing logged")
        else:
            return self.steps, self.end
        return self.steps, "Clock runs out"


def _basketball_unit(ev: list[tuple]) -> tuple[list[tuple], str]:
    """The offense's events in order -> (steps, ending)."""
    unit = _Possession()
    for technical, run in groupby(ev, key=lambda e: e[0] == "ft" and e[4] == "tech"):
        if technical:
            unit.technicals(list(run))
        else:
            for e in run:
                unit.read(*e)
    return unit.close()


def _ft_kind(r: dict, before: tuple | None, one_and_one: bool) -> str:
    if r["of"] == 1 and before and before[0] == "shot" and before[2] and before[4]:
        return "and1"
    if r["of"] == 1 and one_and_one and not r["made"]:
        return "1and1"  # a missed front end is logged as one shot of one
    return r["ftkind"] or "trip"


def _offense_events(rows: list[dict], team: int, one_and_one: bool) -> tuple[list[tuple], list[tuple[int, int]]]:
    """Rows in order -> (the offense's events, (team, points) for what the team without the ball did)."""
    ev: list[tuple] = []
    others = []
    for j, r in enumerate(rows):
        k = r["kind"]
        # a shot-clock or five-second turnover is charged to no team: it is the offense's
        if k in ("shot", "ft", "to") and r["team"] != team and (r["team"] or k != "to"):
            others.append((r["team"], 0 if k == "to" else r["made"] * (1 if k == "ft" else r["val"] or 0)))
        elif k == "shot":
            and1 = r["and1"]
            if and1 is None:  # NCAA: a one-shot free throw by the same team is the next thing after the make
                nx = next((x for x in rows[j + 1 :] if x["team"] == team and x["kind"] != "dead"), None)
                and1 = bool(r["made"] and nx and nx["kind"] == "ft" and nx["of"] == 1)
            ev.append(("shot", r["zone"], r["made"], r["val"] or 0, and1))
        elif k == "ft":
            ev.append(("ft", r["num"], r["of"], r["made"], _ft_kind(r, ev[-1] if ev else None, one_and_one)))
        elif k == "to":
            ev.append(("to", r["live"]))
        else:
            ev.append((k, r["team"] == team) if k == "dead" else (k,))
    return ev, others


def _basketball(frame: pl.DataFrame, one_and_one: str = "never") -> pl.DataFrame:
    """frame: game, poss, period, secs, off_team, team, kind, zone, made, val, and1, num, of, ftkind, live, in order."""
    # a clock often above 12 minutes (one bad reading is not enough) means halves: the WNBA through 2005, women's
    # college through 2014-15, men's college
    frame = frame.with_columns(
        pl.col("secs").fill_null(1200),
        final=pl.when((pl.col("secs") > 720).mean().over("game") > 0.1).then(2).otherwise(4),
    )
    out, game = _Steps(_BB_SPLITS), None
    score: Counter = Counter()
    prev_end = prev_period = None
    for (g, _poss), raw in _groups(frame, ["game", "poss"]):
        if g != game:
            game, score, prev_end, prev_period = g, Counter(), None, None
        period, team, secs = raw[0]["period"], raw[0]["off_team"], raw[0]["secs"]
        lead = score[team] - sum(v for t, v in score.items() if t != team)
        bonus = one_and_one == "always" or (one_and_one == "in halves" and raw[0]["final"] == 2)
        ev, others = _offense_events(_in_order(raw), team, bonus)
        for other, pts in others:
            out.off(g, "team without the ball scores", pts)
            score[other] += pts
        steps, end = _basketball_unit(ev)
        late = period >= raw[0]["final"] and secs <= 300 and abs(lead) <= 5
        out.add(
            g,
            steps,
            end,
            {
                "how_started": _BB_START.get(prev_end or "", "After a dead ball")
                if prev_period == period
                else "After a dead ball",
                "score_state": _margin(lead, 10),
                "late_and_close": "Last 5 minutes, within 5" if late else "Rest of the game",
            },
        )
        score[team] += sum(s[2] for s in steps)
        prev_end, prev_period = end, period
    return out.frame()


def _join_nba_possessions(pbp: pl.DataFrame, possessions: pl.DataFrame) -> pl.DataFrame:
    """Attach the one offense responsible for each counted NBA or WNBA possession."""
    p = pbp.with_columns(pl.col("game_id").cast(pl.String))
    q = possessions.with_columns(pl.col("game_id").cast(pl.String))
    if "possession_number" not in p.columns:  # the WNBA release: place each row in the possession that started last
        order = pl.col("order_index").cast(pl.Int64)
        span = q.select("game_id", "possession_number", order_index=pl.col("start_order_index").cast(pl.Int64))
        p = (
            p.with_columns(order)
            .sort("order_index")
            .join_asof(span.sort("order_index"), on="order_index", by="game_id", check_sortedness=False)
        )
    if p.height and q.height and p.join(q, on="game_id", how="semi").is_empty():
        raise ValueError(
            "pbp and possessions share no game_id: check that both are written the same way (leading zeros)"
        )
    # Overlapping pages may repeat a possession. Never multiply a shot by the
    # number of copies, or silently credit two different offenses for it.
    q = (
        q.filter(pl.col("count_as_possession") == True)
        .select("game_id", "possession_number", "offense_team_id")
        .unique(maintain_order=True)
    )
    return p.join(q, on=["game_id", "possession_number"], how="inner", validate="m:1")


def nba_chain_steps(pbp: pl.DataFrame, possessions: pl.DataFrame) -> pl.DataFrame:
    """Possession steps for the NBA or WNBA from the stats.nba.com / stats.wnba.com releases.

    Possessions are the ones ``nba_possessions`` counts (``count_as_possession``). Technical free throws shot by the
    team without the ball come back as rows with a null ``unit``.

    Args:
        pbp: ``load_nba_stats_pbp`` or ``load_wnba_stats_pbp`` rows. Keep one season type: playoff and preseason
            possessions are different games.
        possessions: the same games' ``load_nba_stats_possessions`` or ``load_wnba_stats_possessions`` rows.

    Returns:
        polars.DataFrame: ``STEP_SCHEMA`` plus ``how_started``, ``score_state`` and ``late_and_close``.

    Raises:
        ValueError: if the two frames share no ``game_id``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.analytics.chain_maps import nba_chain_steps
            from sportsdataverse.nba import load_nba_stats_pbp, load_nba_stats_possessions
            regular = pl.col("game_id").str.starts_with("002")
            pbp, poss = load_nba_stats_pbp([2026]), load_nba_stats_possessions([2026])
            steps = nba_chain_steps(pbp.filter(regular), poss.filter(regular))

        See Also:
            * `hoopR`_ -- men's basketball in R
            * `wehoop`_ -- women's basketball in R

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    e, ft, trip = pl.col("event_type"), pl.col("event_type") == "free_throw", pl.col("ft_trip_kind")
    f = (
        _join_nba_possessions(pbp, possessions)
        .select(
            pl.col("game_id").alias("game"),
            pl.col("possession_number").alias("poss"),
            "period",
            pl.col("seconds_remaining").alias("secs"),
            pl.col("offense_team_id").cast(pl.Int64).alias("off_team"),
            pl.col("team_id").cast(pl.Int64).alias("team"),
            pl.when(e.is_in(["made_shot", "missed_shot"]))
            .then(pl.lit("shot"))
            .when(ft)
            .then(pl.lit("ft"))
            .when(e == "turnover")
            .then(pl.lit("to"))
            .when((e == "rebound") & (pl.col("is_offensive_rebound") == True))
            .then(pl.lit("oreb"))
            .when(e == "rebound")
            .then(pl.lit("dreb"))
            .otherwise(pl.lit("x"))
            .alias("kind"),
            pl.when(pl.col("shot_value") == 3)
            .then(pl.lit("Three"))
            .when((pl.col("shot_distance") <= RIM_DISTANCE_FT) & _is_unlocated(pbp.columns).not_())
            .then(pl.lit("Rim shot"))
            .otherwise(pl.lit("Midrange"))
            .alias("zone"),
            pl.when(ft)
            .then(pl.col("description").str.starts_with("MISS") == False)
            .otherwise(e == "made_shot")
            .fill_null(False)
            .cast(pl.Int64)
            .alias("made"),
            pl.col("shot_value").alias("val"),
            pl.col("is_and_one").alias("and1"),
            pl.col("ft_number").fill_null(1).alias("num"),
            pl.col("ft_attempts").fill_null(1).alias("of"),
            pl.when(trip.is_in(["technical", "flagrant"]))
            .then(pl.lit("tech"))
            .when(trip == "and_one")
            .then(pl.lit("and1"))
            .otherwise(pl.lit("trip"))
            .alias("ftkind"),
            pl.col("is_live_ball_turnover").fill_null(False).alias("live"),
            "order_index",
        )
        .sort("game", "poss", "order_index")
    )
    return _basketball(f)


def ncaa_basketball_chain_steps(pbp: pl.DataFrame, league: str) -> pl.DataFrame:
    """Possession steps for men's or women's college basketball from the stats.ncaa.org releases.

    The feed does not mark technical free throws, so those shot by the team with the ball look like ordinary trips.
    Most seasons before 2019-20 do not number free throws, so shots by one team at one clock reading are counted as one
    trip. The 2009-10 file has no usable event types.

    Args:
        pbp: ``load_ncaa_mbb_pbp`` or ``load_ncaa_wbb_pbp`` rows, in file order.
        league: ``"mbb"`` or ``"wbb"``. Women shot one-and-ones only while they played halves, through 2014-15.

    Returns:
        polars.DataFrame: ``STEP_SCHEMA`` plus ``how_started``, ``score_state`` and ``late_and_close``.

    Raises:
        ValueError: if ``league`` is not one of the two.

    Example:
        Quick start::

            from sportsdataverse.analytics.chain_maps import ncaa_basketball_chain_steps
            from sportsdataverse.mbb import load_ncaa_mbb_pbp
            steps = ncaa_basketball_chain_steps(load_ncaa_mbb_pbp([2026]), "mbb")

        See Also:
            * `hoopR`_ -- men's basketball in R
            * `wehoop`_ -- women's basketball in R

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    if league not in ("mbb", "wbb"):
        raise ValueError(f"league must be 'mbb' or 'wbb', not {league!r}")
    e = pl.col("event_type")
    rim = ["Layup", "Dunk", "Hook", "Tip In"]
    kinds = {
        "Free Throw": "ft",
        "Turnover": "to",
        "Offensive Rebound": "oreb",
        "Defensive Rebound": "dreb",
        "Deadball Rebound": "dead",
        **dict.fromkeys([*rim, "Two Point Jumper", "Three Point Jumper"], "shot"),
    }
    clock = pl.col("clock").str.split(":")
    # most seasons before 2019-20 number no free throws: count the run by one team at one clock reading
    bare, trip = (
        (e == "Free Throw") & pl.col("ft_number").is_null(),
        ["contest_id", "poss_num", "event_team", "game_seconds"],
    )
    nth, many = bare.cast(pl.Int64).cum_sum().over(trip), bare.sum().cast(pl.Int64).over(trip)
    two = many > 3  # two trips at once
    f = (
        pbp.with_columns(
            ft_number=pl.when(bare).then(pl.when(two).then((nth - 1) % 2 + 1).otherwise(nth)).otherwise("ft_number"),
            ft_attempts=pl.when(bare).then(pl.when(two).then(2).otherwise(many)).otherwise("ft_attempts"),
        )
        .with_row_index("ord")
        .filter(e.is_in(["Enters Game", "Leaves Game"]) == False)
        .with_columns(
            live=(e == "Steal").any().over("contest_id", "poss_num", "game_seconds"),
            oao=((e == "Commits Foul") & (pl.col("is_one_and_one") == True)).any().over("contest_id", "game_seconds"),
        )
        .select(
            pl.col("contest_id").cast(pl.String).alias("game"),
            pl.col("poss_num").alias("poss"),
            "period",
            (
                clock.list.get(0).cast(pl.Float64, strict=False) * 60 + clock.list.get(1).cast(pl.Float64, strict=False)
            ).alias("secs"),
            pl.col("poss_team").alias("off_team"),
            pl.col("event_team").alias("team"),
            e.replace_strict(kinds, default="x", return_dtype=pl.String).alias("kind"),
            pl.when(e == "Three Point Jumper")
            .then(pl.lit("Three"))
            .when(e.is_in(rim))
            .then(pl.lit("Rim shot"))
            .otherwise(pl.lit("Midrange"))
            .alias("zone"),
            (pl.col("event_result") == "made").fill_null(False).cast(pl.Int64).alias("made"),
            pl.col("shot_value").cast(pl.Int64).alias("val"),
            pl.lit(None, dtype=pl.Boolean).alias("and1"),
            pl.col("ft_number").fill_null(1).cast(pl.Int64).alias("num"),
            pl.col("ft_attempts").fill_null(1).cast(pl.Int64).alias("of"),
            pl.when("oao").then(pl.lit("1and1")).otherwise(None).alias("ftkind"),
            "live",
            "ord",
        )
        .sort("game", "ord")
    )
    return _basketball(f, one_and_one="always" if league == "mbb" else "in halves")


# ---------------------------------------------------------------- football
_FB_COMMON = (
    "game_id",
    "game_play_number",
    "drive.id",
    "drive.result",
    "drive_start_transition",
    "type.text",
    "start.down",
    "start.distance",
    "start.yardsToEndzone",
    "start.pos_team.id",
    "period.number",
    "pos_score_pts",
    "start.pos_score_diff",
    "rush",
    "pass",
    "int",
    "completion",
    "fumble_lost",
    "two_point_conv_result",
    "is_turnover",
)
#: the released ESPN pbp columns :func:`football_chain_steps` reads (project to these)
FOOTBALL_COLUMNS: dict[str, tuple[str, ...]] = {"nfl": (*_FB_COMMON, "sack_vec"), "cfb": (*_FB_COMMON, "sack")}
_FB_SPLITS = {
    "how_started": pl.String,
    "where_started": pl.String,
    "score_state": pl.String,
    "distance_at_snap": pl.String,
}
_DOWN = {1: "1st", 2: "2nd", 3: "3rd", 4: "4th"}
_TO_GO = {"short": "1 to 3 to go", "medium": "4 to 7 to go", "long": "8 or more to go"}
_DRIVE_START = {
    "KICKOFF": "After a kickoff",
    "PUNT": "After a punt",
    "INTERCEPTION": "After a takeaway",
    "FUMBLE": "After a takeaway",
    "MUFFED_PUNT": "After a takeaway",
}
_GIVEN_UP = ("punt", "interception", "fumble lost")


def _snap(r: dict, last: bool) -> str:
    ty = r["type.text"]
    if "Punt" in ty and "Penalty" not in ty:
        return "punt"
    if ty.startswith("Penalty"):
        return "penalty"
    if r["int"]:
        return "interception"
    returned = ty.startswith("Fumble Recovery (Opponent)") or ty == "Fumble Return Touchdown"
    if returned or (last and r["fumble_lost"] and r["is_turnover"]):
        return "fumble lost"
    if r["sacked"]:
        return "sack"
    if r["rush"]:
        return "run"
    if r["completion"]:
        return "completed pass"
    return "incomplete pass" if r["pass"] else "other"


def _ends_drive(r: dict) -> str | None:
    """The play that can end a drive, by what the row says happened."""
    ty, pts = r["type.text"], r["pos_score_pts"] or 0
    if "Field Goal" in ty:
        return "FG"
    if "Punt" in ty and "Penalty" not in ty:
        return "PUNT"
    if r["int"]:
        return "INT"
    if ty.startswith("Fumble Recovery (Opponent)") or ty == "Fumble Return Touchdown":
        return "FUMBLE"
    return "SAFETY" if "Safety" in ty else "TD" if pts >= 6 else None


def _close_drive(rows: list[dict]) -> tuple[list[dict], float]:
    """Put the play that ended the drive last -> (rows, points on the rows left out).

    A score ends a drive, and so does the last play of the kind ``drive.result`` names. Plays logged after it go before
    it (nearly always late entries; a second series under one ``drive.id`` looks the same and is joined to the first).
    A two-point try logged as its own row joins its touchdown. Other tries, penalties and repeats of the same play are
    left out. When the result names something else, the offense got the ball back (a muffed punt) and nothing moves.
    """
    kinds, res = [_ends_drive(r) for r in rows], rows[0]["drive.result"] or ""
    named = "FG" if "FG" in res else next((k for k in ("PUNT", "INT", "FUMBLE") if k in res), None)
    scored = [
        k in ("TD", "SAFETY") or (k == "FG" and r["pos_score_pts"] == 3) for k, r in zip(kinds, rows, strict=True)
    ]
    ends = [i for i, k in enumerate(kinds) if scored[i] or (k and k == named)]
    if not ends:
        return rows, 0.0
    e = ends[-1]
    first = e
    while first and kinds[first - 1] == kinds[e]:  # one play logged twice: keep the copy with the points
        first -= 1
    end = max(reversed(rows[first : e + 1]), key=lambda r: abs(r["pos_score_pts"] or 0))
    off = sum(abs(r["pos_score_pts"] or 0) for r in rows[first : e + 1]) - abs(end["pos_score_pts"] or 0)
    before, late = rows[:first], []
    for r, kind in zip(rows[e + 1 :], kinds[e + 1 :], strict=True):
        ty, pts = r["type.text"], r["pos_score_pts"] or 0
        two, spot = ty.startswith(("Two Point", "Two-Point", "2pt")), r["start.yardsToEndzone"] or 0
        # a try can also look like a snap: 1st and 10 from the 3
        snap = kinds[e] == "TD" and 0 < spot < (r["start.distance"] or 0)
        if kinds[e] == "TD" and end["pos_score_pts"] == 6 and (pts in (1, 2) or (two and pts == 0)):
            end = end | {"pos_score_pts": 6 + pts, "two_point_conv_result": "success" if pts else "failure"}
        elif kind or two or snap or ty.startswith(("Penalty", "Extra Point")):
            off += abs(pts)
        else:
            late.append(r)
    return [*before, *late, end], off


def _try(points: float, result: str | None) -> str:
    if points == 2:
        return "two-point try good"
    if points == 1:
        return "kick good"
    return "two-point try failed" if result == "failure" else "kick missed or no try"


def _football_rows(pbp: pl.DataFrame, league: str) -> pl.DataFrame:
    """The columns the chain reads, in log order, with ``why`` set on rows that are not on it."""
    p = (
        pbp.with_columns(
            pl.lit(None, dtype=pl.String).alias(c) for c in ["two_point_conv_result"] if c not in pbp.columns
        )
        .select(FOOTBALL_COLUMNS[league])
        .rename({"sack_vec" if league == "nfl" else "sack": "sacked"})
        .with_columns(pl.col("game_id").cast(pl.String), pl.col("type.text").fill_null("Unknown"))
        .sort("game_id", "game_play_number")
    )
    t = pl.col("type.text")
    overtime = pl.col("period.number") > 4 if league == "cfb" else pl.lit(False)
    dead = t.str.contains("Kickoff") | t.is_in(["Timeout", "Official Timeout", "Two-minute warning", "Unknown"])
    return p.with_columns(
        why=pl.when(overtime)
        .then(pl.lit("overtime"))
        .when(dead)
        .then(pl.lit("kickoff or dead row"))
        .when(pl.col("start.down").is_between(1, 4).fill_null(False) == False)
        .then(pl.lit("no down logged"))
        .when(pl.col("start.distance").is_null() | pl.col("start.yardsToEndzone").is_null())
        .then(pl.lit("no distance or spot logged"))
    )


def _drive_end(how: str, r: dict) -> str:
    """How the drive ended, if this play was its last."""
    res = r["drive.result"] or ""
    if how in _GIVEN_UP:
        return how.capitalize()
    if r["pos_score_pts"] == -2 or "Safety" in r["type.text"]:
        return "Safety"
    if "END OF" in res or res == "KICKOFF":
        return "Half or game ends"
    if res.startswith("FUMBLE"):
        return "Fumble lost"
    return "Turned over on downs" if r["start.down"] == 4 or res.startswith("DOWNS") else "Next play not logged"


_FB_NODES = ("zone", "distance", "distance_zone", "yards_to_endzone", "distance_yards_to_endzone")


def _football_node(r: dict, size: str, nodes: str) -> str:
    """The state a snap is taken from: the down, with distance, field zone or a ten-yard band as ``nodes`` asks."""
    down, yards = _DOWN[r["start.down"]], r["start.yardsToEndzone"]
    if nodes.endswith("yards_to_endzone"):
        band = min(max(int(yards) - 1, 0) // 10, 9)
        where = f"{band * 10 + 1} to {min(band * 10 + 10, 99)} yards out"
    else:
        where = "red zone" if yards <= 20 else "midfield" if yards <= 60 else "own end"
    state = f"{down} and {size}" if nodes.startswith("distance") else f"{down} down"
    return state if nodes == "distance" else f"{state}, {where}"


def _drive_steps(rows: list[dict], nodes: str) -> tuple[list[tuple], str]:
    """One drive's snaps in order -> (steps, ending)."""
    steps: list[tuple] = []
    end = ""
    for i, r in enumerate(rows):
        pts = r["pos_score_pts"] or 0
        size = "short" if r["start.distance"] <= 3 else "medium" if r["start.distance"] <= 7 else "long"
        node = _football_node(r, size, nodes)
        us, them, go = max(pts, 0), max(-pts, 0), _TO_GO[size]
        how = _snap(r, i == len(rows) - 1)
        if "Field Goal" in r["type.text"]:
            kick = "good" if pts == 3 else "missed or blocked"
            steps += [(node, "field goal try", 0, 0, go), ("Field goal try", kick, us, them, go)]
            end = "Field goal" if pts == 3 else "Missed field goal"
        elif pts >= 6 and how not in _GIVEN_UP:
            tried = _try(pts - 6, r["two_point_conv_result"])
            steps += [(node, how, 6, 0, go), ("Try after touchdown", tried, pts - 6, 0, go)]
            end = "Touchdown"
        else:
            steps.append((node, how, us, them, go))
            end = _drive_end(how, r)
    return steps, end


def football_chain_steps(pbp: pl.DataFrame, league: str, nodes: str = "zone", *, teams: bool = False) -> pl.DataFrame:
    """Drive steps for the NFL or college football from the ESPN releases.

    Kickoffs, snaps with no down, distance or spot and (in college) overtime drives are not on the chain; their points
    come back as rows with a null ``unit``. A play logged out of order goes back to its own
    drive, before the play that ended it; penalties and repeats logged after the end are left out.

    Args:
        pbp: rows of the ``espn_nfl_pbp`` or ``espn_cfb_pbp`` release with ``FOOTBALL_COLUMNS[league]``. ``load_cfb_pbp``
            reads the college one. ``load_nfl_pbp`` does not read the NFL one: its rows are nflverse's. Early college
            files have no ``two_point_conv_result``; leave it out for those.
        league: ``"nfl"`` or ``"cfb"``.
        nodes: what a state knows. ``"zone"`` is down and field zone (red zone, midfield, own end); ``"distance"`` is
            down and distance (short 1-3, medium 4-7, long 8+), too coarse to simulate from; ``"distance_zone"`` is
            down, distance and zone. ``"yards_to_endzone"`` is down and ten-yard band to the end zone (42 states);
            ``"distance_yards_to_endzone"`` adds distance (about 115 states).
        teams: add ``offense`` and ``defense`` (ESPN team ids), which ``chain_adjusted_splits`` needs. ``defense``
            is the game's other offense, and null in a game without exactly two.

    Returns:
        polars.DataFrame: ``STEP_SCHEMA`` plus ``how_started``, ``where_started``, ``score_state`` and
        ``distance_at_snap`` (which changes from step to step), then the two teams if asked for.

    Note:
        The bands cost little and gain a lot. With the states' values taken from one season and tried on the next
        (2023 to 2024 and 2024 to 2025), the error against what a down, distance and five-yard spot was really worth
        fell from 0.66 points (zone) to 0.29 (ten-yard bands) and 0.18 (with distance) in the NFL, and from 0.61 to
        0.32 and 0.14 in college. In one NFL season 70 of the 113 states with distance have under 300 snaps, so pool
        seasons for those.

    Raises:
        ValueError: if ``league`` or ``nodes`` is not one of those listed.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.analytics.chain_maps import FOOTBALL_COLUMNS, football_chain_steps
            url = (
                "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
                "espn_nfl_pbp/play_by_play_2025.parquet"
            )
            pbp = pl.read_parquet(url, columns=list(FOOTBALL_COLUMNS["nfl"]), use_pyarrow=True)
            steps = football_chain_steps(pbp, "nfl")

        See Also:
            * `cfbfastR`_ -- college football in R
            * `nflfastR`_ -- the NFL in R

        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
        .. _nflfastR: https://www.nflfastr.com
    """
    if league not in FOOTBALL_COLUMNS:
        raise ValueError(f"league must be 'nfl' or 'cfb', not {league!r}")
    if nodes not in _FB_NODES:
        raise ValueError(f"nodes must be one of {', '.join(map(repr, _FB_NODES))}, not {nodes!r}")
    out = _Steps({"offense": pl.Int64} | _FB_SPLITS)
    p = _football_rows(pbp, league)
    gone = p.filter(pl.col("why").is_not_null()).group_by("game_id", "why", maintain_order=True)
    for g, why, pts in gone.agg(pl.col("pos_score_pts").abs().sum()).rows():
        out.off(g, why, pts)
    # some plays are logged out of order: keep each drive whole, in the order of first plays
    nth, by = pl.col("game_play_number"), ["game_id", "drive.id"]
    first = pl.when(pl.col("drive.id").is_null()).then(nth).otherwise(nth.min().over(by))
    p = p.filter(pl.col("why").is_null()).with_columns(first=first)
    for (g, _drive), rows in _groups(p.sort("game_id", "first", "drive.id", "game_play_number"), by):
        team = Counter(r["start.pos_team.id"] for r in rows).most_common(1)[0][0]  # a stray row can come first
        keep = [r for r in rows if r["start.pos_team.id"] == team]
        stray = sum(abs(r["pos_score_pts"] or 0) for r in rows if r["start.pos_team.id"] != team)
        out.off(g, "another offense inside the drive", stray)
        keep, extra = _close_drive(keep)
        out.off(g, "after the drive ended", extra)
        steps, end = _drive_steps(keep, nodes)
        far, lead = keep[0]["start.yardsToEndzone"], _margin(keep[0]["start.pos_score_diff"] or 0, 9)
        out.add(
            g,
            steps,
            end,
            {
                "offense": int(team) if teams and team is not None else None,
                "how_started": _DRIVE_START.get(keep[0]["drive_start_transition"], "Other"),
                "where_started": "Own 1 to 20" if far >= 80 else "Own 21 to 40" if far >= 60 else "Past the own 40",
                "score_state": "One-score game" if lead.startswith("Within") else lead,
            },
        )
    f, team = out.frame(), pl.col("offense")
    if not teams:
        return f.drop("offense")
    low, high, two = (
        team.min().over("game_id"),
        team.max().over("game_id"),
        team.drop_nulls().n_unique().over("game_id"),
    )
    defense = pl.when(two == 2).then(pl.when(team == low).then(high).when(team == high).then(low))
    return f.select(pl.exclude("offense"), "offense", defense=defense)


# ---------------------------------------------------------------- hockey
_NHL_KIND = {
    "FACEOFF": "faceoff",
    "SHOT": "shot on goal",
    "MISSED_SHOT": "shot missed or blocked",
    "BLOCKED_SHOT": "shot missed or blocked",
    "GOAL": "goal",
    "PENALTY": "penalty",
    "STOP": "stop",
    "GIVEAWAY": "win the puck",
    "TAKEAWAY": "win the puck",
    "HIT": "take a hit",
    "PERIOD_END": "period",
}
#: logged to the blocker, to the team that loses the puck, and to the hitter: the row belongs to the other team.
#: A corrected feed can instead credit a teammate block to the shooting team.
_NHL_FLIP = {"BLOCKED_SHOT", "GIVEAWAY", "HIT"}


def _stretch(out: _Steps, game: str, seg: list[dict], period_end: bool) -> None:
    us, node, end, penalty, goal = seg[0]["home"], f"Draw won, {seg[0]['zone']}", None, None, None
    steps: list[tuple] = []
    for e in seg[1:]:
        k, ours = e["kind"], e["home"] == us
        if k == "goal":
            goal = ours
            break
        if k == "penalty":
            penalty = penalty or f"Penalty on {'us' if ours else 'them'}"
        elif k == "stop":
            end = end or e["whistle"]
        elif not (end or penalty):  # nothing after the whistle belongs to the stretch
            whose = (
                ("We " if ours else "They ") if k in ("win the puck", "take a hit") else "Our " if ours else "Their "
            )
            steps.append((node, (whose + k)[0].lower() + (whose + k)[1:], 0, 0))
            node = whose + k
    if goal is not None:
        end = "We score" if goal else "They score"
        steps.append((node, end.lower(), int(goal), int(not goal)))
    else:
        end = penalty or end or ("Period ends" if period_end else "Whistle")
        steps.append((node, end.lower(), 0, 0))
    out.add(game, steps, end, seg[0]["splits"])


def _nhl_events(rows: list[dict], teammate_blocks: Literal["legacy", "shooter"]) -> Iterator[tuple[dict, str, bool]]:
    """Yield recognized events in feed order with chain ownership, flushing any open draw."""
    for r in rows:
        kind = _NHL_KIND.get(r["event_type"])
        if kind is None:
            continue
        shooter_credit = (
            teammate_blocks == "shooter" and r["event_type"] == "BLOCKED_SHOT" and r["reason"] == "teammate-blocked"
        )
        flip = r["event_type"] in _NHL_FLIP and not shooter_credit
        yield r, kind, (r["event_team_type"] == "home") != flip
    # A file can end without a final PERIOD_END record.
    yield {"event_type": "PERIOD_END", "event_team_type": None}, "period", False


def _nhl_draw(r: dict[str, Any], home: bool, goals: Counter[bool]) -> dict[str, Any]:
    x = (r["x_fixed"] or 0) * (1 if home else -1)
    own, opp = (r["home_skaters"] or 0, r["away_skaters"] or 0)[:: 1 if home else -1]
    lead = goals[home] - goals[not home]
    return {
        "home": home,
        "zone": "offensive zone" if x > 25 else "defensive zone" if x < -25 else "neutral zone",
        "splits": {
            "skaters": "5 on 5"
            if own == opp == 5
            else "Our power play"
            if opp < own <= 5
            else "Their power play"
            if own < opp <= 5
            else "Even, short sides or empty net",
            "score_state": "Trailing" if lead < 0 else "Leading" if lead > 0 else "Tied",
        },
    }


def _nhl_whistle(r: dict[str, Any]) -> str:
    why = r.get("reason") or ""
    frozen = "goalie" in why or why == "puck-frozen"
    return (
        "Icing"
        if "icing" in why
        else "Offside"
        if "offside" in why
        else "Goalie freezes it"
        if frozen
        else "Other whistle"
    )


def nhl_chain_steps(pbp: pl.DataFrame, *, teammate_blocks: Literal["legacy", "shooter"] = "shooter") -> pl.DataFrame:
    """Steps between whistles for the NHL, seen from the team that won the faceoff.

    Not a true possession: the feed has shots, hits, giveaways, takeaways and faceoffs, but no passes or zone entries.
    A giveaway or takeaway counts as the other team winning the puck; a hit means the team taking it had the puck.
    Shootouts are left out (a shootout win adds one goal to a final score and none here).

    Args:
        pbp: ``load_nhl_pbp_full`` rows, in file order. Keep one season type and one attribution convention.
        teammate_blocks: ``"shooter"`` (the default) reads files that credit a teammate block to the shooter's team,
            as the NHL and the release files published from 2026-12-24 on do. Pass ``"legacy"`` for an older copy,
            which credits it to the opposing team. Both use ``reason="teammate-blocked"``, so the reason alone
            cannot identify the convention.

    Returns:
        polars.DataFrame: ``STEP_SCHEMA`` plus ``skaters`` and ``score_state`` at the draw. ``points`` are goals.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.analytics.chain_maps import nhl_chain_steps
            from sportsdataverse.nhl import load_nhl_pbp_full
            pbp = load_nhl_pbp_full([2026])
            steps = nhl_chain_steps(pbp.filter(pl.col("season_type") == "R"))

        See Also:
            * `fastRhockey`_ -- hockey in R

        .. _fastRhockey: https://fastRhockey.sportsdataverse.org
    """
    if teammate_blocks not in ("legacy", "shooter"):
        raise ValueError("teammate_blocks must be 'legacy' or 'shooter'")
    out = _Steps({"skaters": pl.String, "score_state": pl.String})
    p = pbp.filter(
        pl.col("game_id").is_not_null() & (pl.col("event_type") != "CHANGE") & (pl.col("period_type") != "SHOOTOUT")
    ).select("game_id", "event_type", "event_team_type", "reason", "x_fixed", "home_skaters", "away_skaters")
    for (gid,), rows in _groups(p, ["game_id"]):
        game, seg = str(gid), None
        goals: Counter[bool] = Counter()
        for r, kind, home in _nhl_events(rows, teammate_blocks):
            if kind in ("faceoff", "period"):
                if seg:
                    _stretch(out, game, seg, kind == "period")
                seg = None
            if kind == "faceoff":
                seg = [_nhl_draw(r, home, goals)]
                continue
            if kind == "goal":
                goals[home] += 1
            whistle = _nhl_whistle(r)
            if seg:
                seg.append({"kind": kind, "home": home, "whistle": whistle})
            elif kind == "goal":
                out.off(game, "goal with no faceoff before it", 1)
    return out.frame()


# ---------------------------------------------------------------- baseball
_BASES = {
    "___": "Bases empty",
    "1__": "Runner on 1st",
    "_2_": "Runner on 2nd",
    "__3": "Runner on 3rd",
    "12_": "1st and 2nd",
    "1_3": "1st and 3rd",
    "_23": "2nd and 3rd",
    "123": "Bases loaded",
}
_MLB_EVENT = {
    "strikeout": "strikeout",
    "strikeout_double_play": "strikeout",
    "walk": "walk",
    "intent_walk": "walk",
    "hit_by_pitch": "hit by pitch",
    "single": "single",
    "double": "double",
    "triple": "triple",
    "home_run": "home run",
    "grounded_into_double_play": "double play",
    "double_play": "double play",
    "sac_fly_double_play": "double play",
    "triple_play": "double play",
    "field_error": "error or fielder's choice",
    "fielders_choice": "error or fielder's choice",
    "catcher_interf": "error or fielder's choice",
    "sac_fly": "sacrifice",
    "sac_bunt": "sacrifice",
    "field_out": "out in play",
    "force_out": "out in play",
    "fielders_choice_out": "out in play",
}
_ON_BASE = {"single": "Single", "double": "Double", "triple": "Triple", "home run": "Home run"}
#: MLB pitch call codes that are not already B, C, S, F, H or X
_CALL = {"*B": "B", "I": "B", "P": "B", "V": "B", "L": "F", "R": "F", "D": "X", "E": "X", **dict.fromkeys("WTMQO", "S")}


def _mlb_halves(pbp: pl.DataFrame) -> Iterator[tuple[str, int, bool, list[dict]]]:
    """(game, inning, reaches three outs under sdv-py's rule, plate appearances) for each half-inning."""
    from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states

    raw = pbp.with_columns(pl.col("game_pk").cast(pl.String).alias("game_id"))
    raw = raw.unique(["game_id", "at_bat_index"], keep="last", maintain_order=True)
    names = {
        "inning": "about_inning",
        "half_inning": "about_half_inning",
        "at_bat_index": "about_at_bat_index",
        "outs": "count_outs",
        "home_score": "result_home_score",
        "away_score": "result_away_score",
        "batter_id": "matchup_batter_id",
        **{f"post_on_{b}_id": f"matchup_post_on_{b}_id" for b in ("first", "second", "third")},
    }
    states = (
        pbp_base_out_states(raw.rename(names))
        .join(
            raw.select("game_id", "at_bat_index", "event_type", "outs"),
            on=["game_id", "at_bat_index"],
        )
        .sort("game_id", "at_bat_index")
    )
    for (game, inning, half), rows in _groups(states, ["game_id", "inning", "half"]):
        for r, after in zip(rows, [*rows[1:], None], strict=True):
            r["what"] = _MLB_EVENT.get(r["event_type"], "runner play")
            r["bases_after"] = after["base_state"] if after else None  # nothing follows the last out or a walk-off
        # mlb_base_out_transitions' rule: no bottom of the 9th or later, and only halves that reach three outs
        whole = rows[-1]["outs"] == 3 and all(r["outs_start"] < 3 for r in rows)
        yield game, inning, whole and not (half == "bottom" and inning >= 9), rows


def mlb_inning_chain_steps(pbp: pl.DataFrame) -> pl.DataFrame:
    """Half-inning steps for MLB: 24 base-out states, one step per plate appearance, points are runs.

    The bottom of the 9th and later, and halves that never reach three outs, are not on the chain (they can end
    early); their runs come back as rows with a null ``unit``. ``value_chain`` on the result is the same run
    expectancy as :func:`sportsdataverse.mlb.mlb_markov_run_expectancy`.

    Args:
        pbp: ``load_mlb_pbp`` rows. Keep regular-season games (``game_type == "R"``).

    Returns:
        polars.DataFrame: ``STEP_SCHEMA`` plus ``innings``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.analytics.chain_maps import mlb_inning_chain_steps
            from sportsdataverse.mlb import load_mlb_pbp
            steps = mlb_inning_chain_steps(load_mlb_pbp([2026]).filter(pl.col("game_type") == "R"))

        See Also:
            * `baseballr`_ -- baseball in R

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    out = _Steps({"innings": pl.String})
    for game, inning, whole, rows in _mlb_halves(pbp):
        if not whole:
            out.off(game, "half-inning that can end early", sum(r["runs_on_play"] for r in rows))
            continue
        when = "Innings 1 to 3" if inning <= 3 else "Innings 4 to 6" if inning <= 6 else "Inning 7 on"
        steps = [(f"{_BASES[r['base_state']]}, {r['outs_start']} out", r["what"], r["runs_on_play"], 0) for r in rows]
        out.add(game, steps, "Three outs", {"innings": when})
    return out.frame()


def mlb_count_chain_steps(pbp: pl.DataFrame, pitches: pl.DataFrame) -> pl.DataFrame:
    """Plate-appearance steps for MLB: the count, pitch by pitch, then the ball in play.

    Points are run values: the runs that score plus the change in run expectancy, with run expectancy taken from the
    half-innings in ``pbp`` itself. Pass at least a season, or those expectancies are noise. A plate appearance with no
    pitches, or whose pitches do not reach the logged result, is left out, and so is one whose pitches
    ``is_placeholder`` marks: some 1988-1999 games have pitches that look made up in MLB's own feed. The run
    expectancies still use every plate appearance.

    Args:
        pbp: ``load_mlb_pbp`` rows. Keep regular-season games (``game_type == "R"``).
        pitches: the same games' ``load_mlb_pitches`` rows. ``is_placeholder`` is read when the frame has it.

    Returns:
        polars.DataFrame: ``STEP_SCHEMA`` plus ``outs`` and ``runners``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.analytics.chain_maps import mlb_count_chain_steps
            from sportsdataverse.mlb import load_mlb_pbp, load_mlb_pitches
            pbp = load_mlb_pbp([2026]).filter(pl.col("game_type") == "R")
            steps = mlb_count_chain_steps(pbp, load_mlb_pitches([2026]))

        See Also:
            * `baseballr`_ -- baseball in R

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    halves = list(_mlb_halves(pbp))
    total: defaultdict[tuple[str, int], float] = defaultdict(float)
    seen: Counter[tuple[str, int]] = Counter()
    for *_, whole, rows in halves:
        rest = sum(r["runs_on_play"] for r in rows)
        for r in rows if whole else []:
            total[r["base_state"], r["outs_start"]] += rest
            seen[r["base_state"], r["outs_start"]] += 1
            rest -= r["runs_on_play"]
    worth = {k: total[k] / n for k, n in seen.items()}
    calls = defaultdict(list)
    cols = [pl.col("game_pk").cast(pl.String), "at_bat_index", "call_code", "strikes"]
    key = ["game_pk", "at_bat_index", "pitch_number"]
    if "is_placeholder" in pitches.columns:
        made_up = pl.col("is_placeholder").fill_null(False).any().over("game_pk", "at_bat_index")
        pitches = pitches.filter(made_up == False)
    for g, a, c, strikes in pitches.unique(key, keep="last").sort(key).select(cols).iter_rows():
        calls[g, a].append("S" if c == "L" and strikes == 3 else _CALL.get(c, c))  # a two-strike foul bunt is an out
    out = _Steps({"outs": pl.String, "runners": pl.String})
    for game, _inning, _whole, rows in halves:
        for r in rows:
            state, seq = (r["base_state"], r["outs_start"]), calls.get((game, r["at_bat_index"]))
            if not seq or state not in worth:
                continue
            # after the third out, or a walk-off, no state follows and nothing is still to come
            after = worth.get((r["bases_after"], r["outs"]), 0.0)
            steps, end = _count_steps(seq, r["what"], r["runs_on_play"] + after - worth[state])
            by_pitch = {"strikeout": "Strikeout", "walk": "Walk", "hit by pitch": "Hit by pitch"}
            if (
                end is None
                or r["what"] == "runner play"
                or by_pitch.get(r["what"]) != (end if end in by_pitch.values() else None)
            ):
                continue
            runners = {"___": "Bases empty", "1__": "Runner on 1st only"}.get(
                r["base_state"], "Runner in scoring position"
            )
            out.add(game, steps, end, {"outs": f"{r['outs_start']} out", "runners": runners})
    return out.frame()


def _count_steps(calls: list[str], what: str, value: float) -> tuple[list[tuple], str | None]:
    """One plate appearance's pitches -> (steps, ending), with the run value on the last step."""
    steps: list[tuple] = []
    balls = strikes = 0
    for c in calls:
        node, end = f"{balls}-{strikes}", None
        if c == "B":
            balls += 1
            end, edge = "Walk" if balls == 4 else None, "ball"
        elif c in ("C", "S"):
            strikes += 1
            end, edge = "Strikeout" if strikes == 3 else None, "called strike" if c == "C" else "swinging strike"
        elif c == "F":
            strikes, edge = min(strikes + 1, 2), "foul"
        elif c == "H":
            end = edge = "Hit by pitch"
        elif c != "X":
            return steps, None  # a call code nobody mapped
        else:
            steps += [(node, "ball in play", 0, 0), ("Ball in play", what, value, 0)]
            return steps, _ON_BASE.get(
                what, "Reached on error" if what.startswith("error") else "Out on a ball in play"
            )
        steps.append((node, edge.lower(), value if end else 0, 0))
        if end:
            return steps, end
    return steps, None


# ---------------------------------------------------------------- the shared tables
def _on_chain(steps: pl.DataFrame) -> pl.DataFrame:
    """The rows on the chain, in order, with points still to come; raises if a unit is broken."""
    s = steps.filter(pl.col("unit").is_not_null()).sort("unit", "step")
    follows = pl.col("node").shift(-1).over("unit")
    ended = pl.col("next_node").str.starts_with(END)
    broken = s.filter(
        pl.when(follows.is_null()).then(ended == False).otherwise(pl.col("next_node") != follows)
        | (pl.col("step") != pl.int_range(pl.len()).over("unit"))
    )
    if broken.height:
        r = broken.row(0, named=True)
        raise ValueError(f"unit {r['unit']} (game {r['game_id']}) breaks at step {r['step']}: every unit must end once")
    return s.with_columns(
        tail=pl.col("points").cum_sum(reverse=True).over("unit"),
        tail_against=pl.col("points_against").cum_sum(reverse=True).over("unit"),
    )


def _split(s: pl.DataFrame, by: str | None) -> pl.DataFrame:
    if by is not None and (by in STEP_SCHEMA or by not in s.columns):
        raise ValueError(f"by must be a split column of the steps frame, not {by!r}")
    return s.with_columns(split=pl.lit(by or "All"), split_value=pl.lit("All") if by is None else pl.col(by))


def _solve(rows: list[tuple]) -> dict[str, float]:
    """rows: (node, next_node, mean points, n) -> each node's value when steps are independent."""
    at = {k: i for i, k in enumerate(sorted({r[0] for r in rows}))}
    moves, gain, visits = np.zeros((len(at), len(at))), np.zeros(len(at)), np.zeros(len(at))
    for node, nxt, pts, n in rows:
        i = at[node]
        visits[i] += n
        gain[i] += pts * n
        if not nxt.startswith(END):
            moves[i, at[nxt]] += n
    values = np.linalg.solve(np.eye(len(at)) - moves / visits[:, None], gain / visits)
    return {k: float(values[i]) for k, i in at.items()}


def chain_transitions(
    steps: pl.DataFrame,
    *,
    league: str,
    season: str,
    provider: str,
    producer: str,
    by: str | None = None,
) -> pl.DataFrame:
    """From each node: what happens, where it goes, how often, and what it is worth.

    Args:
        steps: a steps frame from one of this module's league functions.
        league: label for the table, such as ``"NBA"``.
        season: label for the season. One season per table: feeds and rules change.
        provider: whose play-by-play it is, such as ``"ESPN"``.
        producer: the code or release that parsed it.
        by: a split column of ``steps`` (such as ``"how_started"``), or None for every unit together.

    Returns:
        polars.DataFrame: ``TRANSITION_SCHEMA``, one row per split value, node, edge and next node. ``share`` sums to 1
        over a node. ``value_chain`` is null for a split that changes inside a unit, which has no closed chain.

    Raises:
        ValueError: if a unit does not end exactly once, or ``by`` is not a split of ``steps``.

    Example:
        Quick start::

            from sportsdataverse.analytics.chain_maps import chain_transitions, ncaa_basketball_chain_steps
            from sportsdataverse.mbb import load_ncaa_mbb_pbp
            steps = ncaa_basketball_chain_steps(load_ncaa_mbb_pbp([2026]), "mbb")
            labels = {"league": "MBB", "season": "2025-26", "provider": "NCAA", "producer": "sdv-py"}
            chain_transitions(steps, by="how_started", **labels)
    """
    s = _split(_on_chain(steps), by)
    at = ["split", "split_value", "node"]
    visits = s.group_by(at).agg(
        pl.len().cast(pl.Int64).alias("node_visits"),
        pl.col("tail").mean().alias("value_from_node"),
        pl.col("tail_against").mean().alias("against_from_node"),
    )
    out = (
        s.group_by(*at, "edge", "next_node")
        .agg(
            pl.len().cast(pl.Int64).alias("n"),
            pl.col("points").mean().alias("points_on_edge"),
            pl.col("points_against").mean().alias("points_against_on_edge"),
        )
        .join(visits, on=at)
        .with_columns(
            share=pl.col("n") / pl.col("node_visits"),
            league=pl.lit(league),
            season=pl.lit(season),
            provider=pl.lit(provider),
            producer=pl.lit(producer),
        )
    )
    values = []
    if s.group_by("unit").agg(pl.col("split_value").n_unique())["split_value"].max() == 1:
        for (value,), part in out.group_by("split_value"):
            solved = _solve(part.select("node", "next_node", "points_on_edge", "n").rows())
            values += [(value, node, v) for node, v in solved.items()]
    schema = {"split_value": pl.String, "node": pl.String, "value_chain": pl.Float64}
    return (
        out.join(pl.DataFrame(values, schema=schema, orient="row"), on=["split_value", "node"], how="left")
        .select([pl.col(c).cast(t) for c, t in TRANSITION_SCHEMA.items()])
        .sort("split_value", "node", "n", "edge", "next_node", descending=[False, False, True, False, False])
    )


def chain_starts(steps: pl.DataFrame, by: str | None = None) -> pl.DataFrame:
    """Where units start and what one is worth: the first draw of a simulator.

    Args:
        steps: a steps frame from one of this module's league functions.
        by: a split column of ``steps``, or None for every unit together.

    Returns:
        polars.DataFrame: ``split``, ``split_value``, ``node``, ``n``, ``share`` (of the split's units), ``units``,
        ``points_per_unit`` and ``against_per_unit``.

    Raises:
        ValueError: if a unit does not end exactly once, or ``by`` is not a split of ``steps``.

    Example:
        Quick start::

            from sportsdataverse.analytics.chain_maps import chain_starts, ncaa_basketball_chain_steps
            from sportsdataverse.mbb import load_ncaa_mbb_pbp
            steps = ncaa_basketball_chain_steps(load_ncaa_mbb_pbp([2026]), "mbb")
            chain_starts(steps, by="how_started")
    """
    first = _split(_on_chain(steps), by).filter(pl.col("step") == 0)
    return (
        first.with_columns(
            units=pl.len().over("split_value").cast(pl.Int64),
            points_per_unit=pl.col("tail").mean().over("split_value"),
            against_per_unit=pl.col("tail_against").mean().over("split_value"),
        )
        .group_by("split", "split_value", "node", "units", "points_per_unit", "against_per_unit")
        .agg(pl.len().cast(pl.Int64).alias("n"))
        .with_columns(share=pl.col("n") / pl.col("units"))
        .select("split", "split_value", "node", "n", "share", "units", "points_per_unit", "against_per_unit")
        .sort("split_value", "n", "node", descending=[False, True, False])
    )


def chain_game_check(steps: pl.DataFrame, finals: pl.DataFrame) -> pl.DataFrame:
    """Game by game: points on the chain, points known to be off it, and the final score.

    Points that match do not prove the units are right: ESPN college basketball before 2013-14 rebuilds its scores with
    about 16% too many possessions. Compare ``units`` with another source too.

    Args:
        steps: a steps frame whose points are points, runs or goals (not run values).
        finals: ``game_id`` and ``final_points`` (both teams' final scores added together, less one for each NHL
            shootout). Take it from a box score or schedule, not from the play-by-play being checked.

    Returns:
        polars.DataFrame: ``game_id``, ``units``, ``on_chain``, ``off_chain``, ``final_points`` and ``gap`` (final less
        both), one row per game in either frame.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.analytics.chain_maps import chain_game_check, mlb_inning_chain_steps
            from sportsdataverse.mlb import load_mlb_pbp, load_mlb_schedule
            games = load_mlb_schedule([2026]).filter(pl.col("game_type") == "R").unique("game_pk")
            finals = games.select(
                pl.col("game_pk").cast(pl.String).alias("game_id"),
                final_points=pl.col("home_score") + pl.col("away_score"),
            )
            steps = mlb_inning_chain_steps(load_mlb_pbp([2026]).join(games, on="game_pk", how="semi"))
            check = chain_game_check(steps, finals)
            check.filter(pl.col("gap") != 0)  # points that do not match
            check.filter(pl.col("gap").is_null())  # games in only one of the two frames: not checked
    """
    total, on = pl.col("points") + pl.col("points_against"), pl.col("unit").is_not_null()
    got = steps.group_by("game_id").agg(
        pl.col("unit").drop_nulls().n_unique().cast(pl.Int64).alias("units"),
        total.filter(on == True).sum().alias("on_chain"),
        total.filter(on == False).sum().alias("off_chain"),
    )
    want = finals.select(pl.col("game_id").cast(pl.String), pl.col("final_points").cast(pl.Float64))
    return (
        got.join(want, on="game_id", how="full", coalesce=True)
        .with_columns(gap=pl.col("final_points") - pl.col("on_chain") - pl.col("off_chain"))
        .sort("game_id")
    )
