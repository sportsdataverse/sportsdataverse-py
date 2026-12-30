"""Stints on the floor from ESPN's play-by-play, during a college game or after it: the core behind ``{mbb,wbb}_live_stints``.

ESPN lists college substitutions one player at a time ("X subbing in for TEAM") in every game since 2025-26 and in most
from February 2025. The box marks each side's five starters with the first plays, so the starters plus every
substitution so far give the five on the floor. The figures here and in the public docstrings are from 600 finished games
a league of 2025-26 (``tools/live_stints_coverage.py``); the walk was also checked on games read while they were played.

* **Order.** Rows are taken in ESPN's own list order (``game_play_number``). That leaves out 0.8% of the clock, against
  about 2% when the rows are ordered by ``sequence_number``.
* **Redraw.** ESPN adds substitutions late and rewrites or drops rows while a game runs, so there is no state to carry:
  every call works the whole game out again.
* **Never a guess.** A stretch in which a side does not have exactly five on the floor is left out for that side.
* **Players without a name.** One or two games in a hundred have a player ESPN lists with neither name nor id, nearly
  always on a team outside Division I. He counts toward his side's five and has no rows; his four teammates keep theirs.
* **Points** follow the shared crediting rule (:mod:`sportsdataverse._common.game_stints`): a free throw counts for the
  five on the floor at its foul, everything else for the five at the play.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package.
"""

from __future__ import annotations

from typing import Any

import polars as pl

from sportsdataverse._common.game_impact import AWAY_SLOTS, HOME_SLOTS
from sportsdataverse._common.game_stints import credit_free_throws_to_foul_row, game_stints, stint_row_schema

__all__ = ["LIVE_STINTS_SCHEMA", "live_stints"]

_PLAYER = pl.Int64()
_ROWS = stint_row_schema(_PLAYER)
#: Every overtime is five minutes.
_OT_SECONDS = 300.0

#: :func:`live_stints` output, one row per player and stint.
LIVE_STINTS_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "game_id": pl.Int64(),
    "team_id": pl.Int64(),
    "opp_team_id": pl.Int64(),
    "athlete_id": pl.Int64(),
    "stint_number": pl.Int64(),
    "period": pl.Int64(),
    "clock_in": pl.Float64(),
    "clock_out": pl.Float64(),
    "seconds": pl.Float64(),
    "minutes": pl.Float64(),
    "pts": pl.Int64(),
    "opp_pts": pl.Int64(),
    "plus_minus": pl.Int64(),
    "on_floor": pl.Boolean(),
}

_PLAY_COLS: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "game_id": pl.Int64(),
    "game_play_number": pl.Int64(),
    "period_number": pl.Int64(),
    "clock_minutes": pl.Float64(),
    "clock_seconds": pl.Float64(),
    "type_text": pl.Utf8(),
    "text": pl.Utf8(),
    "team_id": pl.Int64(),
    "athlete_id_1": pl.Int64(),
    "scoring_play": pl.Boolean(),
    "score_value": pl.Int64(),
    "home_team_id": pl.Int64(),
    "away_team_id": pl.Int64(),
}
_BOX_COLS: dict[str, pl.DataType] = {
    "game_id": pl.Int64(),
    "team_id": pl.Int64(),
    "athlete_id": pl.Int64(),
    "starter": pl.Boolean(),
}


class _Side:
    """One team's five as the substitutions leave them."""

    def __init__(self, starters: set[int]) -> None:
        self.known = set(starters)
        self.nameless = 0  # how many of the five ESPN gives no id for
        self.lost = False  # a nameless player left without having come on: which of the five it was is unknown

    def substitute(self, text: str, player: int | None) -> None:
        """Apply one "X subbing in / out for TEAM" row; ``player`` is null for a player without an id."""
        if "subbing in" in text:
            if player is None:
                self.nameless += 1
            else:
                self.known.add(player)
        elif "subbing out" in text:
            if player is not None:
                self.known.discard(player)
            elif self.nameless:
                self.nameless -= 1
            else:
                self.lost = True

    def five(self) -> list[int | None]:
        """The players in id order, null for a nameless one, or five nulls when the side is not known to have five."""
        known = sorted(self.known) if not self.lost and len(self.known) + self.nameless == 5 else []
        return [*known, *[None] * (5 - len(known))]


class _Walk:
    """One game's stretches of clock and plays, each with the ten on the floor.

    The clock a row ran belongs to the five from before it, so a substitution's row closes the stretch it ended and the
    rows of a batch at one stoppage run no clock.
    """

    def __init__(self, first: dict[str, Any], sides: dict[int, _Side], regulation: int) -> None:
        self.first, self.sides, self.regulation = first, sides, regulation
        self.rows: list[dict[str, object]] = []
        self.period, self.clock = 0, 0.0

    def _add(self, ran: float, play: dict[str, Any] | None = None) -> None:
        """A row for ``ran`` seconds, with the points of ``play`` when it is one."""
        home, away = self.first["home_team_id"], self.first["away_team_id"]
        kind = (play and play["type_text"]) or ""
        points = (play["score_value"] or 0) if play and play["scoring_play"] else 0
        team = play["team_id"] if play else None
        self.rows.append(
            {
                "season": self.first["season"],
                "game_id": str(self.first["game_id"]),
                "home_team_id": home,
                "away_team_id": away,
                **dict(zip(HOME_SLOTS, self.sides[home].five(), strict=True)),
                **dict(zip(AWAY_SLOTS, self.sides[away].five(), strict=True)),
                "period": self.period,
                "clock": self.clock,
                "order": len(self.rows),
                "seconds": ran,
                "home_pts": points if team == home else 0,
                "away_pts": points if team == away else 0,
                "_free_throw": "FreeThrow" in kind,
                "_foul": "Foul" in kind,
            }
        )

    def _turn_period(self, period: int) -> None:
        if self.period and self.clock > 0:  # the period ended after its last play
            ran, self.clock = self.clock, 0.0
            self._add(ran)
        self.period = period
        self.clock = 2400.0 / self.regulation if period <= self.regulation else _OT_SECONDS

    def _run_to(self, play: dict[str, Any]) -> float:
        """Move the clock to a play and return the seconds that ran. A row typed in late carries an earlier clock: the
        game's clock never runs back up."""
        at = self.clock
        if play["period_number"] == self.period and None not in (play["clock_minutes"], play["clock_seconds"]):
            at = min(self.clock, play["clock_minutes"] * 60.0 + play["clock_seconds"])
        ran, self.clock = self.clock - at, at
        return ran

    def play(self, play: dict[str, Any]) -> None:
        """Take the next row of ESPN's list."""
        if play["period_number"] is None:
            return
        if play["period_number"] > self.period:
            self._turn_period(play["period_number"])
        ran = self._run_to(play)
        if play["type_text"] != "Substitution":
            self._add(ran, play)
            return
        if ran > 0:
            self._add(ran)
        if play["team_id"] in self.sides:
            self.sides[play["team_id"]].substitute(play["text"] or "", play["athlete_id_1"])

    def finish(self) -> list[dict[str, object]]:
        """The rows, closed by one for the ten the last substitutions leave on the floor."""
        if self.period:
            self._add(0.0)
        return self.rows


def _game_rows(plays: pl.DataFrame, starters: dict[int, set[int]], regulation: int) -> list[dict[str, object]]:
    """One game's stint rows in ESPN's order, or none when its starters or its substitutions are not there."""
    first = plays.row(0, named=True)
    sides = {first[side]: _Side(starters.get(first[side], set())) for side in ("home_team_id", "away_team_id")}
    if len(sides) != 2 or any(len(side.known) != 5 for side in sides.values()):
        return []
    # into the second half without one substitution: ESPN didn't list them, and the starters would show all game
    late = plays.filter(pl.col("period_number") > regulation // 2).height > 0
    if late and plays.filter(pl.col("type_text") == "Substitution").height == 0:
        return []
    walk = _Walk(first, sides, regulation)
    for play in plays.iter_rows(named=True):
        walk.play(play)
    return walk.finish()


def live_stints(plays: pl.DataFrame, player_box: pl.DataFrame, *, regulation_periods: int) -> pl.DataFrame:
    """Every player's stretches on the floor so far, from ESPN's plays and the box's starters.

    Args:
        plays: ESPN play-by-play rows of one or more games: the frame ``load_{mbb,wbb}_pbp`` returns, or a live game's
            through ``helper_{mbb,wbb}_play_by_play``.
        player_box: The same games' player box (``load_{mbb,wbb}_player_boxscore`` or
            ``helper_{mbb,wbb}_player_box``), for ``starter``.
        regulation_periods: Regulation periods: 2 halves or 4 quarters.

    Returns:
        :data:`LIVE_STINTS_SCHEMA` rows sorted by game, team, player and stint. ``clock_in`` and ``clock_out`` are
        seconds left in the period. ``on_floor`` marks the stint a player is in at the latest play of a game that has no
        "End Game" row yet. A game without five marked starters on both sides has no rows (before the tip), nor
        does one in its second half without a single substitution (a season without the data).

    Raises:
        polars.exceptions.ColumnNotFoundError: If either frame lacks a column the walk reads.
    """
    empty = pl.DataFrame(schema=LIVE_STINTS_SCHEMA)
    if plays.height == 0 or player_box.height == 0:
        return empty
    plays = plays.select(list(_PLAY_COLS)).cast(_PLAY_COLS).sort("game_id", "game_play_number", maintain_order=True)
    box = player_box.select(list(_BOX_COLS)).cast(_BOX_COLS).filter(pl.col("starter") == True).drop_nulls().unique()
    fives: dict[int, dict[int, set[int]]] = {}
    for game, team, athlete, _ in box.iter_rows():
        fives.setdefault(game, {}).setdefault(team, set()).add(athlete)
    rows = [
        row
        for (game,), sub in plays.group_by("game_id", maintain_order=True)
        for row in _game_rows(sub, fives.get(game, {}), regulation_periods)
    ]
    if not rows:
        return empty
    actions = pl.DataFrame(
        rows, schema={k: _ROWS[k] for k in rows[0] if k in _ROWS} | {"_free_throw": pl.Boolean(), "_foul": pl.Boolean()}
    )
    actions = credit_free_throws_to_foul_row(
        actions, is_free_throw=pl.col("_free_throw"), is_foul=pl.col("_foul"), period="period", clock="clock"
    ).with_columns(pl.lit(0, dtype=pl.Int64).alias(c) for c in ("home_poss", "away_poss"))
    stints = game_stints(actions, player_dtype=_PLAYER)
    over = plays.filter(pl.col("type_text") == "End Game").select(pl.col("game_id").cast(pl.Utf8)).unique()
    now = actions.group_by("game_id").agg(
        pl.col("period").last().alias("_period"),
        pl.col("clock").last().alias("_clock"),
        pl.concat_list(pl.col(*HOME_SLOTS, *AWAY_SLOTS).last()).alias("_floor"),
    )
    return (
        stints.join(now.join(over, on="game_id", how="anti"), on="game_id", how="left", validate="m:1")
        .with_columns(
            on_floor=(
                pl.col("player_id").is_in(pl.col("_floor"))
                & (pl.col("period") == pl.col("_period"))
                & (pl.col("clock_out") == pl.col("_clock"))
                # off and back on at one stoppage makes two stints that end there: he is in the later one
                & (pl.int_range(pl.len()).reverse().over("game_id", "team_id", "player_id") == 0)
            ).fill_null(False)
        )
        # in and out at one stoppage is no stint; a player who has just come on is on the floor with no time yet
        .filter((pl.col("seconds") > 0) | pl.col("on_floor"))
        .with_columns(stint_number=pl.int_range(1, pl.len() + 1).over("game_id", "team_id", "player_id"))
        .rename({"player_id": "athlete_id"})
        .select(list(LIVE_STINTS_SCHEMA))
        .cast(LIVE_STINTS_SCHEMA)
        .sort("game_id", "team_id", "athlete_id", "stint_number")
    )
