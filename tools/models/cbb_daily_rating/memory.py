"""What a player does in each box stat, remembered over his whole career.

Every stat is one running estimate per player. A game adds its evidence, measured against what the league and the
opponent allow on that day (earlier games only), and old evidence fades: a little every day, more between seasons and
more again at a new school. A new player starts where players of his height, class and school strength start, and the
average change from one class to the next is added every fall. How fast a stat fades is fitted stat by stat
(:mod:`memory_fit`), so a three-point percentage remembers years and a usage rate mostly this season.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np
import polars as pl

from tools.models.cbb_rating_remodel.inputs import Array

#: Each stat as its total and what it is counted over. Minutes are per game played.
STATS = {
    "rima": ("fga_rim", "o_poss"),
    "mida": ("fga_mid", "o_poss"),
    "tpa": ("fga_three", "o_poss"),
    "fta": ("free_throws_attempted", "o_poss"),
    "tov": ("turnovers", "o_poss"),
    "orb": ("offensive_rebounds", "o_poss"),
    "drb": ("defensive_rebounds", "o_poss"),
    "ast": ("assists", "o_poss"),
    "blk": ("blocks", "o_poss"),
    "stl": ("steals", "o_poss"),
    "pf": ("fouls", "o_poss"),
    "rim_pct": ("rim_made", "fga_rim"),
    "mid_pct": ("mid_made", "fga_mid"),
    "tp_pct": ("three_point_field_goals_made", "fga_three"),
    "ft_pct": ("free_throws_made", "free_throws_attempted"),
    "mpg": ("minutes", "games"),
}
#: Where a career starts (five terms), the step into a sophomore, junior and senior season, and a change of school per
#: ten points a game of difference in strength.
ENTRY = ("entry", "height", "height_sq", "freshman", "strength")
STEPS = ("sophomore", "junior", "senior", "move")
#: The opponent's effect is held at zero with this many games of a typical size.
OPPONENT_GAMES = 5.0
STRENGTH_RIDGE, MARGIN_CAP = 5.0, 30.0
#: No estimate falls below this share of the league's rate.
FLOOR = 0.02


@dataclass(frozen=True)
class Memory:
    """One stat: evidence a newcomer's start is worth, and what fades it per day, per season and per change of school."""

    pad: float
    day: float
    season: float
    school: float
    adjusted: bool  #: games are measured against the opponent as well as the league
    means: dict[str, float]  #: :data:`ENTRY` and :data:`STEPS`


@dataclass(frozen=True)
class Memories:
    stats: dict[str, Memory]
    league: dict[str, float]  #: the league's rate in the fitted seasons, added back at the end
    minutes_per_possession: float
    height: tuple[float, float]  #: mean and spread in inches

    @classmethod
    def read(cls, saved: dict[str, Any]) -> Memories:
        low, high = saved["height"]
        stats = {name: Memory(**v) for name, v in saved["stats"].items()}
        return cls(stats, saved["league"], saved["minutes_per_possession"], (low, high))


def player_games(boxes: dict[int, pl.DataFrame], people: pl.DataFrame) -> pl.DataFrame:
    """One row per player and game, by player and date, with each stat's league rate and opponent effect that day.

    Args:
        boxes: ``Season.box`` by season.
        people: ``season, person_id, class, ht_inches, gp, ncaa_org_id``.
    """
    totals = sorted({c for pair in STATS.values() for c in pair} - {"games"} | {"points"})
    keys = ["season", "contest_id", "game_date", "team", "person_id"]
    box = (
        pl.concat([b.with_columns(pl.lit(y, dtype=pl.Int64).alias("season")) for y, b in boxes.items()])
        .with_columns(pl.col(totals).cast(pl.Float64).fill_null(0.0))
        .filter(pl.col("o_poss") > 0)
        .group_by(keys)
        .agg(pl.col(totals).sum())
        .with_columns(pl.lit(1.0).alias("games"))
        .sort(keys)
    )
    who = one_row_each(people).select(
        pl.col("season").cast(pl.Int64),
        "person_id",
        pl.col("ht_inches").cast(pl.Float64),
        pl.col("class").str.to_uppercase().str.slice(0, 2).fill_null("").alias("class"),
        pl.col("ncaa_org_id").cast(pl.Int64),
    )
    games = (
        box.join(opponents(box), on=["season", "contest_id", "team"], how="inner")
        .join(who, on=["person_id", "season"], how="left")
        .with_columns(pl.coalesce("ncaa_org_id", -pl.col("team").rank("dense").cast(pl.Int64)).alias("school"))
    )
    return (
        games.join(school_strength(games), on=["season", "school"], how="left")
        .with_columns(pl.col("strength").fill_null(0.0), pl.col("class").fill_null(""))
        .sort("person_id", "game_date", "contest_id")
    )


def one_row_each(people: pl.DataFrame) -> pl.DataFrame:
    """One row per person and season: the roster row with the most games."""
    rows = people.sort("gp", "player_id", descending=[True, False], nulls_last=True)
    return rows.unique(["person_id", "season"], keep="first", maintain_order=True)


def opponents(box: pl.DataFrame) -> pl.DataFrame:
    """``{stat}_league`` through the day and ``{stat}_opponent`` from the days before it, per team and game."""
    columns = sorted({c for pair in STATS.values() for c in pair})
    keys = ["season", "game_date", "contest_id", "team"]
    teams = box.group_by(keys).agg(pl.col(columns).sum())
    other = teams.select("contest_id", pl.col("team").alias("other")).unique()
    both = teams.join(other, on="contest_id").filter(pl.col("other") != pl.col("team")).sort(keys)
    return pl.concat([_season_opponents(g) for g in both.partition_by("season", maintain_order=True)])


def _season_opponents(g: pl.DataFrame) -> pl.DataFrame:
    at = {t: i for i, t in enumerate(g["team"].unique().sort())}
    mine = np.array([at[t] for t in g["team"]])
    other = np.array([at[t] for t in g["other"]])
    day = g["game_date"].to_numpy()
    cuts = np.flatnonzero(np.r_[True, day[1:] != day[:-1], True])
    out: dict[str, Array] = {}
    for stat, (top, bottom) in STATS.items():
        x, n = g[top].to_numpy(), g[bottom].to_numpy()
        made, allowed = np.zeros(len(at)), np.zeros(len(at))
        made_x, made_n, allowed_x, allowed_n = (np.zeros(len(at)) for _ in range(4))
        level, effect = np.zeros(len(x)), np.zeros(len(x))
        seen_x = seen_n = 0.0
        for i, j in zip(cuts[:-1], cuts[1:]):
            q = slice(i, j)
            seen_x, seen_n = seen_x + x[q].sum(), seen_n + n[q].sum()
            some = n[:j][n[:j] > 0]
            pad = OPPONENT_GAMES * float(np.median(some)) if len(some) else 1.0
            rate = seen_x / max(seen_n, 1e-9)
            level[q], effect[q] = rate, allowed[other[q]]
            np.add.at(made_x, mine[q], x[q] - n[q] * (rate + allowed[other[q]]))
            np.add.at(made_n, mine[q], n[q])
            np.add.at(allowed_x, other[q], x[q] - n[q] * (rate + made[mine[q]]))
            np.add.at(allowed_n, other[q], n[q])
            #: Only who played today moves, so that a team's effect stands still until its next game.
            today = mine[q]
            made[today] = made_x[today] / (made_n[today] + pad)
            allowed[today] = allowed_x[today] / (allowed_n[today] + pad)
        out[f"{stat}_league"], out[f"{stat}_opponent"] = level, effect
    return g.select("season", "contest_id", "team").with_columns(**{k: pl.Series(v) for k, v in out.items()})


def school_strength(games: pl.DataFrame) -> pl.DataFrame:
    """``season, school, strength``: last season's margin a game against an average schedule, in tens of points."""
    teams = games.group_by("season", "contest_id", "team", "school").agg(pl.col("points").sum())
    pairs = teams.join(teams, on=["season", "contest_id"], suffix="_b").filter(pl.col("team") < pl.col("team_b"))
    out = []
    for g in pairs.sort("season", "contest_id", "team").partition_by("season", maintain_order=True):
        ids = np.unique(np.r_[g["school"].to_numpy(), g["school_b"].to_numpy()])
        a, b = np.searchsorted(ids, g["school"].to_numpy()), np.searchsorted(ids, g["school_b"].to_numpy())
        margin = np.clip((g["points"] - g["points_b"]).to_numpy(), -MARGIN_CAP, MARGIN_CAP)
        lhs, rhs = np.eye(len(ids)) * STRENGTH_RIDGE, np.zeros(len(ids))
        for i, j, v in ((a, a, 1), (b, b, 1), (a, b, -1), (b, a, -1)):
            np.add.at(lhs, (i, j), v)
        np.add.at(rhs, a, margin)
        np.add.at(rhs, b, -margin)
        strength = np.linalg.solve(lhs, rhs) / 10.0
        out.append(pl.DataFrame({"season": g["season"][0] + 1, "school": ids, "strength": strength}))
    return pl.concat(out).with_columns(pl.col("season").cast(pl.Int64))


class Careers:
    """The rows of :func:`player_games` laid out so that every player's n-th game is worked at once."""

    def __init__(self, games: pl.DataFrame, height: tuple[float, float]) -> None:
        self.games, size = games, games.height
        person = games["person_id"].rank("dense").to_numpy().astype(np.int64) - 1
        self.person, self.season = person, games["season"].to_numpy()
        self.day = games["game_date"].cast(pl.Int32).to_numpy().astype(np.int64)
        school, kind, strength = (games[c].to_numpy() for c in ("school", "class", "strength"))
        self.first = np.r_[True, person[1:] != person[:-1]]
        before = np.maximum(np.arange(size) - 1, 0)
        fall = ~self.first & (self.season != self.season[before])
        moved = ~self.first & (school != school[before])
        begin = np.maximum.accumulate(np.where(self.first, np.arange(size), 0))
        self.number = np.arange(size) - begin
        #: Longest careers first within each step, so that every step is a front part of the one before.
        self.order = np.lexsort((person, -np.bincount(person)[person], self.number))
        self.cuts = np.r_[0, np.cumsum(np.bincount(self.number))]
        gap = np.where(self.first, 0, self.day - self.day[before])
        self.gap, self.fall, self.moved = gap.astype(np.float64), fall.astype(np.float64), moved.astype(np.float64)
        tall = np.nan_to_num((games["ht_inches"].to_numpy() - height[0]) / height[1])
        self.entry = np.stack([np.ones(size), tall, tall**2, kind == "FR", strength], 1).astype(np.float64)
        sophomore, junior = fall & (kind == "SO"), fall & (kind == "JR")
        senior = fall & ~sophomore & ~junior
        move = np.where(moved, strength - strength[before], 0.0)
        self.steps = np.stack([sophomore, junior, senior, move], 1).astype(np.float64)
        self.begin, self.before = begin, before

    def evidence(self, stat: str, adjusted: bool) -> tuple[Array, Array]:
        """Each game's total beyond what was expected, and what it is counted over."""
        top, bottom = STATS[stat]
        n = self.games[bottom].to_numpy()
        expected = self.games[f"{stat}_league"].to_numpy()
        if adjusted:
            expected = expected + self.games[f"{stat}_opponent"].to_numpy()
        return self.games[top].to_numpy() - n * expected, n

    def run(self, x: Array, n: Array, pad: float, day: float, season: float, school: float) -> Array:
        """The estimate after every game, linear in the means: the data's part, then one column per mean term."""
        o, width = self.order, 1 + len(ENTRY) + len(STEPS)
        x, n, entry, steps = x[o], n[o], self.entry[o], self.steps[o]
        fade = (day * self.gap + season * self.fall + school * self.moved)[o]
        out = np.zeros((len(o), width))
        size = int(self.cuts[1])
        mean, weight = np.zeros((size, width)), np.full(size, pad)
        mean[:, 1 : 1 + len(ENTRY)] = entry[:size]
        for step, (a, b) in enumerate(zip(self.cuts[:-1], self.cuts[1:])):
            mean, weight = mean[: b - a].copy(), weight[: b - a]
            if step:
                weight = weight / (1.0 + weight * fade[a:b])
                mean[:, 1 + len(ENTRY) :] += steps[a:b]
            total = weight + n[a:b]
            mean *= (weight / total)[:, None]
            mean[:, 0] += x[a:b] / total
            weight = total
            out[a:b] = mean
        back = np.empty_like(out)
        back[o] = out
        return back


def remembered(games: pl.DataFrame, k: Memories) -> pl.DataFrame:
    """Every stat's estimate after each game, and at the start of each season.

    The season's start is a row of its own, without a ``contest_id``, dated the day before the player's first game.
    """
    c = Careers(games, k.height)
    opening = c.first | np.r_[True, c.season[1:] != c.season[:-1]]
    at = np.flatnonzero(opening)
    after, start = {}, {}
    for stat in STATS:
        m = k.stats[stat]
        x, n = c.evidence(stat, m.adjusted)
        b = np.array([m.means[t] for t in (*ENTRY, *STEPS)])
        raw = c.run(x, n, m.pad, m.day, m.season, m.school)
        value = raw[:, 0] + raw[:, 1:] @ b
        carried = value[c.before[at]] + c.steps[at] @ b[len(ENTRY) :]
        new = np.where(c.first[at], c.entry[at] @ b[: len(ENTRY)], carried)
        level = k.league[stat]
        after[stat] = np.maximum(level + value, FLOOR * level)
        start[stat] = np.maximum(level + new, FLOOR * level)
    keys = ["season", "person_id", "team", "game_date", "contest_id"]
    played = games.select(keys).with_columns(**{s: pl.Series(v) for s, v in after.items()})
    opened = (
        games.select(keys)[at]
        .with_columns(
            pl.col("game_date").dt.offset_by("-1d"), pl.lit(None, dtype=games["contest_id"].dtype).alias("contest_id")
        )
        .with_columns(**{s: pl.Series(v) for s, v in start.items()})
    )
    return pl.concat([played, opened]).sort("season", "person_id", "game_date", "contest_id", nulls_last=False)


def as_of(states: pl.DataFrame, day: Any = None) -> pl.DataFrame:
    """One season's estimates as of the morning of ``day`` (``None``: after its last game), one row per player.

    Someone who has not played yet counts with his season's start, whatever its date.
    """
    rows = states if day is None else states.filter(pl.col("game_date") < day)
    known = rows.sort("game_date", maintain_order=True).unique("person_id", keep="last", maintain_order=True)
    if day is None:
        return known
    waiting = states.filter(pl.col("contest_id").is_null()).join(known, on="person_id", how="anti")
    return pl.concat([known, waiting.select(known.columns)])
