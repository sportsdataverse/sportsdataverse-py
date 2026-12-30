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


def _game_rows(plays: pl.DataFrame, starters: dict[int, set[int]], regulation: int) -> list[dict[str, object]]:
    """One game's stint rows: who was on for each stretch of clock and each play, in ESPN's order.

    The clock a row ran belongs to the five from before it, so a substitution's row closes the stretch it ended and the
    rows of a batch at one stoppage run no clock.
    """
    first = plays.row(0, named=True)
    home, away = first["home_team_id"], first["away_team_id"]
    on = {home: set(starters.get(home, ())), away: set(starters.get(away, ()))}
    if home == away or any(len(five) != 5 for five in on.values()):
        return []
    nameless = {home: 0, away: 0}  # how many of a side's five ESPN gives no id for
    lost: set[int] = set()  # sides a nameless player left without having come on: which of the five it was is unknown
    # into the second half without one substitution: ESPN didn't list them, and the starters would show all game
    late = plays.filter(pl.col("period_number") > regulation // 2).height > 0
    if late and plays.filter(pl.col("type_text") == "Substitution").height == 0:
        return []
    period_seconds = (40 // regulation) * 60.0
    rows: list[dict[str, object]] = []
    period, clock = 0, 0.0

    def add(ran: float, home_pts: int, away_pts: int, free_throw: bool, foul: bool) -> None:
        floor: dict[str, int | None] = {}
        for slots, team in ((HOME_SLOTS, home), (AWAY_SLOTS, away)):
            known = sorted(on[team]) if team not in lost and len(on[team]) + nameless[team] == 5 else []
            floor |= dict(zip(slots, [*known, *[None] * (5 - len(known))], strict=True))
        rows.append(
            {
                "season": first["season"],
                "game_id": str(first["game_id"]),
                "home_team_id": home,
                "away_team_id": away,
                **floor,
                "period": period,
                "clock": clock,
                "order": len(rows),
                "seconds": ran,
                "home_pts": home_pts,
                "away_pts": away_pts,
                "_free_throw": free_throw,
                "_foul": foul,
            }
        )

    for p in plays.iter_rows(named=True):
        if p["period_number"] is None:
            continue
        if p["period_number"] > period:
            if period and clock > 0:  # the period ended after its last play
                ran, clock = clock, 0.0
                add(ran, 0, 0, False, False)
            period = p["period_number"]
            clock = period_seconds if period <= regulation else _OT_SECONDS
        # a row typed in late carries an earlier clock: the game's clock never runs back up
        at = clock
        if p["period_number"] == period and p["clock_minutes"] is not None and p["clock_seconds"] is not None:
            at = min(clock, p["clock_minutes"] * 60.0 + p["clock_seconds"])
        ran, clock = clock - at, at
        kind, text, team, who = p["type_text"] or "", p["text"] or "", p["team_id"], p["athlete_id_1"]
        if kind == "Substitution":
            if ran > 0:
                add(ran, 0, 0, False, False)
            if team in on and "subbing in" in text:
                if who is None:
                    nameless[team] += 1
                else:
                    on[team].add(who)
            elif team in on and "subbing out" in text:
                if who is not None:
                    on[team].discard(who)
                elif nameless[team]:
                    nameless[team] -= 1
                else:
                    lost.add(team)
            continue
        points = (p["score_value"] or 0) if p["scoring_play"] else 0
        add(ran, points if team == home else 0, points if team == away else 0, "FreeThrow" in kind, "Foul" in kind)
    if period:  # substitutions can be the last rows: the five they leave are the ones on the floor
        add(0.0, 0, 0, False, False)
    return rows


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
