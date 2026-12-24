"""Skaters and nets at every play of a HockeyTech game that comes without a shift chart.

Outside the PWHL the feed says who was on the ice only at goals. The strength of every other play follows from the
penalties, the goals that end them and the goalie changes. :func:`game_strength` replays those and returns two things:
each play with the skaters and the goalie on both sides, and the same states as line changes of numbered stand-ins,
which the game tables in ``sportsdataverse.nhl`` read like a shift chart.

The checks behind the rules, on 2024-25 and 2025-26 (6,944 games of the AHL, OHL, QMJHL and ECHL):

* The plus and minus lists of a goal count the skaters. A ten-minute ``penalty_length`` costs a player, not a
  skater; fifteen is a match penalty, five of it a skater short.
* Regular-season overtime is three a side, and the team with a power play adds a fourth skater.
* One minor each at one second is played four a side, as at 444 of the 523 regulation goals that followed within two
  minutes in the other leagues. The QMJHL's lists name five a side at 81 of 143, and nothing in its feed tells which.
* An overtime longer than the league's regular-season one is a playoff overtime, played five a side.
* A goalie is out of the net for as long as the feed says so. All 387 goalies of 2025-26 then have the ice time of their
  league's season table, which counts seconds in the AHL and the QMJHL and whole minutes in the OHL and the ECHL.
"""

from __future__ import annotations

from typing import Any, NamedTuple

import polars as pl

from sportsdataverse.nhl.nhl_team_goalie_games import _Box, _step
from sportsdataverse.pwhl._impact_contract import _period_clock

#: Ids from here on are stand-ins for skaters nobody named; HockeyTech and NHL ids stay below.
STAND_IN = 9_000_000_000
_PERIOD = 1200
_REGULATION = 3600
_MINOR = 120
_PLUS, _MINUS = (
    [f"{sign}_player_{n}_id" for n in ("one", "two", "three", "four", "five")] for sign in ("plus", "minus")
)

_STATE = {
    "_row": pl.UInt32(),
    "skaters_home": pl.Int64(),
    "skaters_away": pl.Int64(),
    "_home_net": pl.Int64(),
    "_away_net": pl.Int64(),
}
_CHART = {
    "game_id": pl.Int64(),
    "game_seconds": pl.Int64(),
    "team_abbr": pl.Utf8(),
    "ids_on": pl.Utf8(),
    "ids_off": pl.Utf8(),
    "is_goalie": pl.Boolean(),
}


class _Change(NamedTuple):
    """Something that happens at second ``t``; at one second they run in ``order``, then in the feed's own order."""

    t: int
    order: int
    row: int  # the play that shows it, -1 for none
    kind: str  # "play", "goal", "net" or "penalties"
    what: Any = None


class _Ice:
    """Both sides' penalty boxes and nets as a game runs, home first."""

    def __init__(self, overtime: int) -> None:
        self.boxes = (_Box(), _Box())
        self.nets: list[int | None] = [None, None]
        self.overtime = overtime
        self.log: list[tuple[int, tuple[int, int], tuple[int | None, int | None]]] = []

    def skaters(self, t: int) -> tuple[int, int]:
        """The skaters of each side, an extra attacker included."""
        home, away = (len(box.serving) for box in self.boxes)
        if t > _REGULATION and self.overtime == 3:  # short-handed is a man more for the others, not a man less
            both = min(home, away)
            men = (3 + away - both, 3 + home - both)
        else:
            men = (max(5 - home, 3), max(5 - away, 3))
        return men[0] + (self.nets[0] is None), men[1] + (self.nets[1] is None)

    def _note(self, t: int) -> None:
        state = (self.skaters(t), (self.nets[0], self.nets[1]))
        if self.log and self.log[-1][0] == t:
            self.log[-1] = (t, *state)
        elif not self.log or self.log[-1][1:] != state:
            self.log.append((t, *state))

    def until(self, t: int) -> None:
        """Let every term that is over by ``t`` run out at its own second."""
        while over := [end for box in self.boxes for _, end, *_ in box.serving if end <= t]:
            for box in self.boxes:
                box.until(min(over))
            self._note(min(over))

    def apply(self, change: _Change) -> None:
        if change.kind == "net":
            side, goalie = change.what
            self.nets[side] = goalie
        elif change.kind == "penalties":
            _step(self.boxes, change.t, 2, change.what, False)
        elif change.kind == "goal":
            scored_on = self.boxes[1 if change.what else 0]
            if len(scored_on.serving) > len(self.boxes[0 if change.what else 1].serving):
                scored_on.scored_on(change.t)
        self._note(change.t)


def _taking_turns(nets: list[tuple[_Change, int | None]]) -> list[_Change]:
    """The goalie changes in order, without a call to the bench for a goalie whom another has already replaced.

    A swap can be two plays of one second, the new goalie's first.
    """
    out: list[_Change] = []
    now: list[int | None] = [None, None]
    for change, leaving in sorted(nets, key=lambda n: n[0][:3]):
        side, goalie = change.what
        if goalie is None and leaving is not None and now[side] is not None and now[side] != leaving:
            continue
        now[side] = goalie
        out.append(change)
    return out


def _changes(plays: list[tuple]) -> list[_Change]:
    """One game's plays as changes, in the order they take effect."""
    out: list[_Change] = []
    nets: list[tuple[_Change, int | None]] = []
    called: dict[int, tuple[list, list]] = {}
    for row, t, event, home, scored, minutes, player, goalie, leaving in plays:
        if event == "goalie_change" and home is not None:
            # a goalie who starts a period was in the net for its first play
            change = _Change(t, 0 if t % _PERIOD == 0 else 1, row, "net", (0 if home else 1, goalie))
            nets.append((change, leaving))
        elif scored:
            out.append(_Change(t, 1, row, "goal", home))
        else:
            out.append(_Change(t, 1, row, "play"))
            if event == "penalty" and home is not None and minutes and minutes <= 5:
                called.setdefault(t, ([], []))[0 if home else 1].append((int(60 * minutes), player))
    out += [_Change(t, 2, -1, "penalties", both) for t, both in called.items()]
    return sorted(out + _taking_turns(nets), key=lambda c: c[:3])


def _as_line_changes(game: int, ice: _Ice, teams: tuple[str, str]) -> list[tuple]:
    """The states of one game as rows of ``_CHART``."""
    on: list[set[int]] = [set(), set()]
    rows = []
    for t, skaters, nets in ice.log:
        for side in (0, 1):
            now = {STAND_IN + 100 * side + k for k in range(skaters[side])}
            goalie = nets[side]
            if goalie is not None:
                now.add(goalie)
            came, left = sorted(now - on[side]), sorted(on[side] - now)
            for goalies in (False, True):
                ids = [",".join(str(i) for i in who if (i < STAND_IN) == goalies) for who in (came, left)]
                if any(ids):
                    rows.append((game, t, teams[side], *ids, goalies))
            on[side] = now
    return rows


def _minutes(plays: pl.DataFrame) -> pl.Expr:
    """A penalty's length, a match penalty's being the five minutes its team is short."""
    if "penalty_length" not in plays.columns:
        return pl.lit(None, dtype=pl.Float64)
    minutes = pl.col("penalty_length").cast(pl.Float64, strict=False)
    return pl.when(minutes == 15).then(5.0).otherwise(minutes)


def _five_a_side(plays: pl.DataFrame, overtime_seconds: int) -> set[int]:
    """The games whose overtime was a playoff one: longer than the regular season's, or a goal at five a side.

    Five against three is a regular-season power play, and so is five against four once the first of the two overlapping
    minors behind it has run out: the player comes back on before the next whistle takes one off.
    """

    def named(lists: list[str]) -> pl.Expr:
        return pl.sum_horizontal([pl.col(c).is_not_null().cast(pl.Int64) for c in lists if c in plays.columns] or [0])

    side = ["game_id", "_home"]
    called = plays.filter((pl.col("event") == "penalty") & (_minutes(plays) <= 5)).select(*side, "_t")
    second = called.filter((pl.col("_t") - pl.col("_t").shift().over(side)).is_between(0, _MINOR - 1))
    late = (
        plays.filter(pl.col("_period") > 3)
        .with_columns(_in=pl.col("_t") - (pl.col("_period") - 1) * _PERIOD, _short=~pl.col("_home"))
        .sort("_t", maintain_order=True)
        .join_asof(
            second.select("game_id", _short="_home", _t="_t", _second="_t").sort("_t"),
            on="_t",
            by=["game_id", "_short"],
            tolerance=2 * _MINOR,
            check_sortedness=False,  # polars cannot check it within groups and warns
        )
    )
    against = named(_MINUS)
    full = (named(_PLUS) >= 5) & ((against >= 5) | ((against == 4) & pl.col("_second").is_null()))
    long = (pl.col("_period") > 4) | (pl.col("_in") > overtime_seconds) | full
    return set(late.filter(long)["game_id"].to_list())


def with_clock(pbp: pl.DataFrame) -> pl.DataFrame:
    """The plays with ``_row``, ``_period``, ``_t`` (game seconds) and ``_home`` (the play's side)."""
    period, elapsed = _period_clock()
    return (
        pbp.with_columns(pl.col("game_id").cast(pl.Int64), _period=period)
        .with_columns(
            _t=(pl.col("_period") - 1) * _PERIOD + elapsed,
            _home=pl.col("team_id").cast(pl.Int64) == pl.col("home_team_id").cast(pl.Int64),
        )
        .filter((pl.col("event") != "shootout") & pl.col("_t").is_not_null())
        .with_row_index("_row")
    )


def _one_id_per_goalie(plays: pl.DataFrame) -> pl.DataFrame:
    """The plays with a goalie's shots under the id of the goalie changes, which is the one the league's tables use.

    Two goalies of 2024-26 (OHL 9691, AHL 10498) have another, nameless id on the shots of 15 games. A shot moves when
    its goalie is in none of the game's changes and the goalie in the net faced none of its shots.
    """
    goalie = pl.col("goalie_id").cast(pl.Int64, strict=False)
    net = pl.when("_home").then("_away_net").otherwise("_home_net")
    shot = pl.col("event").is_in(["shot", "penaltyshot"])

    def among(rows: pl.Expr, who: pl.Expr) -> pl.Expr:
        ids = plays.filter(rows).select("game_id", _id=goalie).drop_nulls().unique().with_columns(_there=True)
        found = plays.select("game_id", _id=who).join(ids, on=["game_id", "_id"], how="left", maintain_order="left")
        return pl.lit(found["_there"].fill_null(False))

    stray = shot & goalie.is_not_null() & ~among(pl.col("event") == "goalie_change", goalie) & ~among(shot, net)
    return plays.with_columns(goalie_id=pl.when(stray).then(pl.coalesce(net, goalie)).otherwise(goalie))


def game_strength(plays: pl.DataFrame, overtime_seconds: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Replay the penalties and goalie changes of :func:`with_clock` plays.

    Args:
        plays: :func:`with_clock` output, one or more games in feed order.
        overtime_seconds: the length of the league's regular-season overtime.

    Returns:
        tuple[polars.DataFrame, polars.DataFrame]: ``plays`` with ``skaters_home`` / ``skaters_away`` (an extra
        attacker included) and ``_home_net`` / ``_away_net`` (goalie ids, null for an empty net), as they were when the
        play happened, each goalie's shots under one id; and the line changes of stand-ins.
    """
    five = _five_a_side(plays, overtime_seconds)
    wanted = plays.select(
        "game_id",
        "home_team",
        "away_team",
        "_row",
        "_t",
        "event",
        "_home",
        (pl.col("event").is_in(["shot", "penaltyshot"]) & (pl.col("goal") == True)).alias("_scored"),
        _minutes(plays).alias("_minutes"),
        pl.col("player_two_id").cast(pl.Int64, strict=False).alias("_who"),
        pl.col("goalie_id").cast(pl.Int64, strict=False).alias("_goalie"),
        pl.col("goalie_out_id").cast(pl.Int64, strict=False).alias("_leaving"),
    )
    states: list[tuple] = []
    chart: list[tuple] = []
    for (game,), rows in wanted.group_by(["game_id"], maintain_order=True):
        ice = _Ice(5 if game in five else 3)
        for change in _changes([r[3:] for r in rows.rows()]):
            ice.until(change.t)
            if change.kind == "net":  # the play that shows a new goalie already has the goalie in the net
                ice.apply(change)
            if change.row >= 0:
                states.append((change.row, *ice.skaters(change.t), *ice.nets))
            if change.kind != "net":
                ice.apply(change)
        chart += _as_line_changes(int(str(game)), ice, (rows["home_team"][0], rows["away_team"][0]))
    found = pl.DataFrame(states, schema=_STATE, orient="row")
    plays = plays.join(found, on="_row", how="left", maintain_order="left")
    return _one_id_per_goalie(plays), pl.DataFrame(chart, schema=_CHART, orient="row")
