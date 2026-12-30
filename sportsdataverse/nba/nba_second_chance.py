"""Second-chance stats for basketball: NBA, WNBA, men's and women's college (ACC-2026-0080).

Counted from the ESPN play-by-play in the hoopR / wehoop ``load_<league>_pbp`` schema (or
:func:`~sportsdataverse.nba.nba_game_page.game_page_frames`' ``pbp``), one or many games, and on a game in
progress.

Possessions and offensive rebounds are :func:`~sportsdataverse.nba.nba_game_splits.team_game_splits`'
(BB-D31): a field-goal attempt, a free throw (not a technical), a turnover or a rebound names the offense,
and a possession runs until such a play is the other team's or the period ends. An **offensive rebound** is
a rebound by the team on offense, team rebounds included, but not the dead-ball one between two free throws
of a trip, one after a technical free throw or one with no time left.

A game played in halves whose plays list no turnover at all (ESPN's college feeds through 2007-08, and part of
2008-09) also ends a possession on the side's own basket when its next play comes on a later clock: the other team
had the ball and lost it, which the feed does not say.

* **Second-chance window** -- every play of a possession strictly after its first offensive rebound, to the
  end of the possession (the rebound row itself is not in it). ``is_second_chance_play`` marks the window;
  a defensive foul or substitution in it is marked but counts nothing. A technical's free throw after the side's
  own basket, on a later clock, is not in it: the basket ended the chance (``_after_basket``).
* **Counted** -- the window's plays by the offense: ``sc_fga`` / ``sc_fgm`` / ``sc_fg3a`` / ``sc_fg3m`` (a
  missed end-of-period heave is no attempt, as the box leaves it out), ``sc_fta`` / ``sc_ftm`` (a free throw
  by its play type, as some college feeds mark no free throw a shooting play; the window's technical free throws
  by the offense included), ``sc_fg_pts = 2 * sc_fgm + sc_fg3m``, ``sc_ft_pts = sc_ftm``, and
  ``sc_ast``: the made field goals whose text credits an assist and that name the passer (``athlete_id_2``).
  The shooter (``athlete_id_1``) gets the field goals and free throws, the passer the assist.
* **Points** -- a player's ``sc_pts`` is ``sc_fg_pts + sc_ft_pts``. A team's ``sc_pts`` reads the running
  score, as the basketball game story's ``second_chance_points`` (which takes it from here): the rise of the
  offense's kept score on each window play (its highest score so far, capped at the highest it reaches
  later; ``nba_game_splits._score_rise``), so a stale row that dips the score and the row that restores it
  add nothing, and a score the side never gets back to counts nowhere; a stretch the feed wrote with the
  sides swapped is put back first. ``sc_pts_unattributed = sc_pts - sc_fg_pts - sc_ft_pts`` is the gap, 0
  unless the feed's score and its plays disagree.
* **Several baskets on one row** -- a play's ``sc_play_pts`` counts each basket a free throw's row tells, while the
  made counts (and ``sc_fg_pts`` / ``sc_ft_pts``) count the row once: there the plays add up to the team's ``sc_pts``.

Rows without a ``game_id`` (null, NaN or blank) belong to no game: every function here drops them from each
input with a UserWarning counting them per input, as the game story does.

``team_game_splits``' ``second_chance_poss`` / ``second_chance_pts`` (every possession with an offensive
rebound and all of its points, before the rebound too) and the situational ``is_second_chance`` (the
possession's flag) keep their meaning; ``sc_poss`` equals ``second_chance_poss``.

**Known limits** (the pre-registered validation's held-out results, design section 8.2): every team-level gate
passes (``sc_pts`` against NBA / WNBA stats' second-chance points, and the game story identity). Three lines
missed their bands and are documented, not loosened: the NBA 2025-26 player comparison's largest difference is 23
points (band 15), one player absent from the NBA crosswalk whose points match NBA stats once mapped; the MBB
2025-26 player-sum residual is 0.110% of counted plays (band 0.1%), plays whose shooter is null or not in the
offense's box; and the possession-points check is off on 1 held-out WBB team-game (6 college team-games in the
pilot: MBB 5, WBB 1), where out-of-order score rows put ``sc_pts`` above ``team_game_splits``' whole-possession
``second_chance_pts``. Re-run on the same inputs after the 2026-11-30 possession and free-throw fix (#1430; the
design's 8.2 note), every gate comes out as before; the 2025-26 NBA team total moves from 36,949 to 36,943
(NBA stats 36,919).
"""

from __future__ import annotations

import polars as pl

from sportsdataverse._basketball_pbp_flags import _row_order
from sportsdataverse._common.game_story import drop_rows_without_game_id
from sportsdataverse.nba.nba_game_page import _CLOCK_COLUMNS, _ratio, _resolve_league, shot_coordinates
from sportsdataverse.nba.nba_game_splits import _SC_COUNTS, _SC_PLAYER_SCHEMA, _SC_TEAM_SCHEMA, _split_events

__all__ = [
    "SC_COUNTS",
    "player_second_chance_box",
    "player_second_chance_season",
    "second_chance_plays",
    "team_second_chance_box",
    "team_second_chance_season",
]

#: The second-chance counts of a player row, in column order (a team row adds ``sc_poss`` first and
#: ``sc_pts_unattributed`` last).
SC_COUNTS: tuple[str, ...] = _SC_COUNTS
#: the plays' columns the count reads, besides a period clock
_SC_COLUMNS = frozenset(
    (
        "game_id",
        "game_play_number",
        "period_number",
        "team_id",
        "type_text",
        "text",
        "shooting_play",
        "scoring_play",
        "home_score",
        "away_score",
        "home_team_id",
        "away_team_id",
    )
)
_PLAY_SCHEMA: dict[str, pl.DataType] = {
    "possession_number": pl.Int64,
    "offense_team_id": pl.Int32,
    "chance_number": pl.Int64,
    "is_second_chance_possession": pl.Boolean,
    "is_second_chance_play": pl.Boolean,
    "sc_play_pts": pl.Int64,
}
_TEAM_COUNTS: tuple[str, ...] = ("sc_poss", *SC_COUNTS, "sc_pts_unattributed")
_OPP_COUNTS: tuple[str, ...] = tuple(f"opp_{c}" for c in ("sc_poss", *SC_COUNTS))
_TEAM_BOX_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int32,
    "team_id": pl.Int32,
    "opp_team_id": pl.Int32,
    **_SC_TEAM_SCHEMA,
}
_PLAYER_BOX_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int32,
    "athlete_id": pl.Int32,
    "team_id": pl.Int32,
    **_SC_PLAYER_SCHEMA,
}
_TEAM_SEASON_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64,
    "season_type": pl.Int64,
    "team_id": pl.Int32,
    "games": pl.Int64,
    **_SC_TEAM_SCHEMA,
    "sc_pts_per_game": pl.Float64,
    "sc_pts_share": pl.Float64,
}
_PLAYER_SEASON_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64,
    "season_type": pl.Int64,
    "athlete_id": pl.Int32,
    "team_id": pl.Int32,
    "games": pl.Int64,
    **_SC_PLAYER_SCHEMA,
    "sc_pts_per_game": pl.Float64,
}


def _missing_columns(pbp: pl.DataFrame) -> list[str]:
    """The columns the count reads that ``pbp`` lacks (a period clock counts as one)."""
    missing = sorted(_SC_COLUMNS - set(pbp.columns))
    if not any(c in pbp.columns for c in _CLOCK_COLUMNS):
        missing.append(" or ".join(_CLOCK_COLUMNS))
    return missing


def _require(pbp: pl.DataFrame, extra: tuple[str, ...] = ()) -> None:
    """Raise when ``pbp`` lacks a column the count reads."""
    missing = _missing_columns(pbp) + [c for c in extra if c not in pbp.columns]
    if missing:
        raise pl.exceptions.ColumnNotFoundError(f"the second-chance count needs {', '.join(missing)}")


def _with_coordinates(pbp: pl.DataFrame) -> pl.DataFrame:
    """``x_legacy`` / ``y_legacy`` from ESPN's raw coordinates when absent, null without those.

    They tell a three from a two on a play without ``points_attempted``.
    """
    if not {"x_legacy", "y_legacy"} & set(pbp.columns) and {"coordinate_x_raw", "coordinate_y_raw"} <= set(pbp.columns):
        return shot_coordinates(pbp)
    return pbp.with_columns(
        pl.lit(None, dtype=pl.Float64).alias(c) for c in ("x_legacy", "y_legacy") if c not in pbp.columns
    )


def _assisted(rows: pl.DataFrame) -> pl.Expr:
    """A made field goal whose text credits an assist and that names the passer (when the plays carry one)."""
    credit = (
        (pl.col("_fga") == True) & (pl.col("_made") == True) & pl.col("text").fill_null("").str.contains("(?i)assist")
    )
    return credit & pl.col("athlete_id_2").is_not_null() if "athlete_id_2" in rows.columns else credit


def _told_points() -> pl.Expr:
    """The points a free throw's row tells: 1, and 3, 2 or 1 for each other basket on it.

    About 16 rows in 98 seasons hold several ("X made Layup.  X made Free Throw.", "X made 2 Free Throws."), and
    ESPN types most of them as one free throw. A text that names no free throw ("Maya Moore makes ") tells just 1.
    """
    text = pl.col("text").cast(pl.String).fill_null("")
    made, throw = r"(?i)\b(?:made|makes)\b", r"(?:\s+[\w-]+)*[\s-]+free[\s-]+throws?\b"
    n = {
        k: text.str.count_matches(made + v).cast(pl.Int64)
        for k, v in {
            "all": "",
            "ft": throw,
            "two": r"\s+(?:2|two)\b" + throw,  # "made 2 Free Throws", "makes 2 of 2 free throws"
            "three": r"\s+(?:3|three)\b" + throw,
            "fg3": r"[^.]*? three[- ]point",
        }.items()
    }
    told = 2 * n["all"] - n["ft"] + n["two"] + 2 * n["three"] + n["fg3"]
    return pl.when(text.str.contains(r"(?i)free[\s-]+throw")).then(told).otherwise(1)


def _after_basket() -> pl.Expr:
    """A technical's free throw by a side whose own basket, on an earlier clock, ended its second chance.

    The ball stays with the possession after a technical, so its free throws sit in the window of a side that has
    just scored; they are no second-chance points. A free throw that only shares a technical foul's clock counts as
    one too (``_at_tech``: college feeds through 2008-09 type every free throw alike), so a personal foul's own trip
    at that clock goes with it. At the basket's own clock it may be the and-one, and an offensive rebound since the
    basket opens a new chance: both stay in the window. stats.ncaa.org, which tags its plays, agrees more often than
    not: of technical free throws made after a second-chance basket in 2020-21 to 2025-26, men's and women's, it
    calls 13 of 36 second-chance points on a later clock and 49 of 51 at the basket's.
    """
    basket = (pl.col("_fga") == True) & (pl.col("_made") == True) & (pl.col("_team") == pl.col("_offense"))
    scored = (
        pl.when(basket)
        .then(pl.col("_clk").cast(pl.Float64))
        .when(pl.col("_oreb") == True)
        .then(-1.0)  # below every clock
        .forward_fill()
        .over("game_id", "_poss")
    )
    technical = (pl.col("_tech") == True) | (pl.col("_at_tech") == True)
    return (technical & (pl.col("_team") == pl.col("_offense")) & (scored > pl.col("_clk"))).fill_null(False)


def _window(rows: pl.DataFrame) -> pl.DataFrame:
    """:func:`_split_events` rows of one or many games (each in play order) with their second-chance tags.

    Adds ``_offense`` (the possession's team), ``_chance`` (1 + the possession's offensive rebounds before the
    row), ``_scp`` (the possession has one), ``_win`` (``_chance >= 2``, less :func:`_after_basket`), ``_cnt`` (a
    window play by the offense), ``_ftc`` (a free throw by its play type), ``_pts`` (its event points as a counted
    made shot: a free throw's row also counts the offense's other baskets on it) and ``_own_rise`` / ``_opp_rise`` (the rise of the
    offense's and of the other team's kept score: ``_split_events``' ``_dh`` / ``_da``, counted per game). Every
    tag but ``_pts`` is null where the row belongs to no possession.
    """
    poss = ["game_id", "_poss"]
    offense = rows.filter(pl.col("_new") == True).select(*poss, pl.col("_team").alias("_offense"))
    oreb = pl.col("_oreb").fill_null(False).cast(pl.Int64)
    in_poss = pl.col("_poss").is_not_null()
    tagged = rows.join(offense, on=poss, how="left", maintain_order="left", validate="m:1").with_columns(
        pl.when(in_poss).then(1 + oreb.cum_sum().over(poss) - oreb).alias("_chance"),
        pl.when(in_poss).then(pl.col("_oreb").any().over(poss)).alias("_scp"),
        pl.when(pl.col("_offense") == pl.col("_home")).then(pl.col("_dh")).otherwise(pl.col("_da")).alias("_own_rise"),
        pl.when(pl.col("_offense") == pl.col("_home")).then(pl.col("_da")).otherwise(pl.col("_dh")).alias("_opp_rise"),
    )
    shot = (pl.col("_fga") == True) & (pl.col("_heave_miss") == False)
    tagged = tagged.with_columns(
        ((pl.col("_chance") >= 2) & ~_after_basket()).alias("_win"),
        # a free throw by its play type (_split_events' _ft): some college feeds leave shooting_play false on every
        # free throw
        pl.col("_ft").alias("_ftc"),
    ).with_columns(((pl.col("_win") == True) & (pl.col("_team") == pl.col("_offense"))).alias("_cnt"))
    made = (pl.col("_cnt") == True) & (pl.col("_made") == True)
    return tagged.with_columns(
        pl.when(made & shot)
        .then(2 + pl.col("_three").cast(pl.Int64))
        # a free throw, and whatever else its row tells, less what the other team scored on it; never more than the
        # offense's own score rose, so a score that catches up there adds no point
        .when(made & (pl.col("_ftc") == True))
        .then(pl.min_horizontal(_told_points() - pl.col("_opp_rise"), "_own_rise").clip(lower_bound=1))
        .otherwise(0)
        .cast(pl.Int64)
        .alias("_pts")
    )


#: the input row index the tags are joined back on (a name no pbp carries)
_ROW = "__sc_row"
#: the plays' optional columns the count reads (what tells a three, and the shooter / passer)
_OPTIONAL = ("points_attempted", "score_value", "x_legacy", "y_legacy", "athlete_id_1", "athlete_id_2")


def _games(pbp: pl.DataFrame) -> pl.DataFrame:
    """The tagged rows (:func:`_window`; ``__sc_row`` the input row) of every game with a play that names an offense.

    Empty (no columns) when no game has one.
    """
    keep = [c for c in pbp.columns if c in _SC_COLUMNS or c in _CLOCK_COLUMNS or c in _OPTIONAL or c == "order_index"]
    keep += [c for c in ("x_legacy", "y_legacy") if c not in keep]
    pbp = _with_coordinates(pbp.with_row_index(_ROW)).select(_ROW, *keep)
    parts = []
    # the descriptors' play order: order_index (order_repairs / v3_placement) where usable, then the play
    # number by value (a string one would sort "10" before "2")
    pbp = pbp.with_columns(pl.col("game_play_number").cast(pl.Int64, strict=False))
    order = pbp.sort("game_id", *(_row_order(pbp) or []), maintain_order=True)
    for _, one in order.group_by("game_id", maintain_order=True):
        rows = _split_events(one)
        if rows["_new"].any():
            parts.append(rows)
    return _window(pl.concat(parts, how="diagonal_relaxed")) if parts else pl.DataFrame()


def _counts(cnt: pl.DataFrame, by: list[str]) -> pl.DataFrame:
    """The counted events' sums per ``by`` (no ``sc_pts``, ``sc_poss`` or ``sc_ast``)."""
    shot = (pl.col("_fga") == True) & (pl.col("_heave_miss") == False)
    made, three, ft = pl.col("_made") == True, pl.col("_three") == True, pl.col("_ftc") == True
    return cnt.group_by(by).agg(
        shot.sum().cast(pl.Int64).alias("sc_fga"),
        (shot & made).sum().cast(pl.Int64).alias("sc_fgm"),
        (shot & three).sum().cast(pl.Int64).alias("sc_fg3a"),
        (shot & three & made).sum().cast(pl.Int64).alias("sc_fg3m"),
        ft.sum().cast(pl.Int64).alias("sc_fta"),
        (ft & made).sum().cast(pl.Int64).alias("sc_ftm"),
    )


def _points(frame: pl.DataFrame) -> pl.DataFrame:
    """``sc_fg_pts`` and ``sc_ft_pts`` from the made counts."""
    return frame.with_columns(
        (2 * pl.col("sc_fgm") + pl.col("sc_fg3m")).alias("sc_fg_pts"), pl.col("sc_ftm").alias("sc_ft_pts")
    )


def _team_rates(prefix: str = "") -> list[pl.Expr]:
    """The team rates from the counts (``prefix`` ``"opp_"`` for the opponent's two)."""

    def c(name: str) -> pl.Expr:
        return pl.col(f"{prefix}{name}")

    rates = [
        _ratio(c("sc_fgm"), c("sc_fga")).alias(f"{prefix}sc_fg_pct"),
        _ratio(c("sc_pts"), c("sc_poss")).alias(f"{prefix}sc_ppp"),
    ]
    if not prefix:
        rates += [
            _ratio(c("sc_fg3m"), c("sc_fg3a")).alias("sc_fg3_pct"),
            _ratio(c("sc_ftm"), c("sc_fta")).alias("sc_ft_pct"),
        ]
    return rates


def _team_box(tagged: pl.DataFrame) -> pl.DataFrame:
    """Both sides' team row of every game in ``tagged`` (:func:`_window` rows), in :data:`_TEAM_BOX_SCHEMA`."""
    if tagged.height == 0:
        return pl.DataFrame(schema=_TEAM_BOX_SCHEMA)
    tagged = tagged.with_columns(pl.col("game_id").cast(pl.Int32))
    key = ["game_id", "team_id"]
    sides = (
        tagged.group_by("game_id", maintain_order=True)
        .agg(pl.col("_home").first(), pl.col("_away").first())
        .select(
            "game_id",
            pl.concat_list("_home", "_away").alias("team_id"),
            pl.concat_list("_away", "_home").alias("opp_team_id"),
        )
        .explode("team_id", "opp_team_id")
        .with_columns(pl.col("team_id", "opp_team_id").cast(pl.Int32))
    )
    cnt = tagged.filter(pl.col("_cnt") == True).with_columns(pl.col("_offense").cast(pl.Int32).alias("team_id"))
    poss = (
        tagged.filter(pl.col("_poss").is_not_null())
        .group_by("game_id", "_poss")
        .agg(pl.col("_offense").first().cast(pl.Int32).alias("team_id"), pl.col("_scp").first())
        .group_by(key)
        .agg((pl.col("_scp") == True).sum().cast(pl.Int64).alias("sc_poss"))
    )
    running = (
        tagged.filter(pl.col("_win") == True)
        .group_by("game_id", pl.col("_offense").cast(pl.Int32).alias("team_id"))
        .agg(pl.col("_own_rise").sum().cast(pl.Int64).alias("sc_pts"))
    )
    ast = cnt.filter(_assisted(cnt)).group_by(key).agg(pl.len().cast(pl.Int64).alias("sc_ast"))
    own = sides
    for part in (poss, _counts(cnt, key), running, ast):
        assert all(own.schema[k] == part.schema[k] for k in key)
        own = own.join(part, on=key, how="left", maintain_order="left")
    raw = ("sc_poss", "sc_fga", "sc_fgm", "sc_fg3a", "sc_fg3m", "sc_fta", "sc_ftm", "sc_pts", "sc_ast")
    own = (
        _points(own.with_columns(pl.col(raw).fill_null(0)))
        .with_columns((pl.col("sc_pts") - pl.col("sc_fg_pts") - pl.col("sc_ft_pts")).alias("sc_pts_unattributed"))
        .with_columns(_team_rates())
    )
    opp = own.select(
        "game_id",
        pl.col("team_id").alias("opp_team_id"),
        *[pl.col(c).alias(f"opp_{c}") for c in ("sc_poss", *SC_COUNTS)],
    )
    assert own.schema["game_id"] == opp.schema["game_id"] and own.schema["opp_team_id"] == opp.schema["opp_team_id"]
    return (
        own.join(opp, on=["game_id", "opp_team_id"], how="left", maintain_order="left")
        .with_columns(_team_rates("opp_"))
        .select([pl.col(c).cast(dt) for c, dt in _TEAM_BOX_SCHEMA.items()])
    )


def _player_box(tagged: pl.DataFrame, player_box: pl.DataFrame | None) -> pl.DataFrame:
    """Each player's row of every game in ``tagged``, in :data:`_PLAYER_BOX_SCHEMA`.

    With a box, its players only (a play crediting a player to the other team is left out); without one,
    every player on a counted play.
    """
    key = ["game_id", "team_id", "athlete_id"]
    empty = pl.DataFrame(schema=dict.fromkeys(key, pl.Int32))
    counted = empty
    if tagged.height:
        cnt = tagged.filter(pl.col("_cnt") == True).with_columns(
            pl.col("game_id").cast(pl.Int32), pl.col("_offense").cast(pl.Int32).alias("team_id")
        )
        shooter = _counts(
            cnt.filter(pl.col("athlete_id_1").is_not_null()).with_columns(
                pl.col("athlete_id_1").cast(pl.Int32).alias("athlete_id")
            ),
            key,
        )
        passer = (
            cnt.filter(_assisted(cnt))
            .group_by("game_id", "team_id", pl.col("athlete_id_2").cast(pl.Int32).alias("athlete_id"))
            .agg(pl.len().cast(pl.Int64).alias("sc_ast"))
        )
        assert all(shooter.schema[k] == passer.schema[k] for k in key)
        counted = shooter.join(passer, on=key, how="full", coalesce=True)
    if player_box is not None:  # a box with no rows is an empty roster, not a missing box
        boxed = player_box.select([pl.col(k).cast(pl.Int32) for k in key]).unique(maintain_order=True)
        if tagged.height:
            games = tagged.select(pl.col("game_id").cast(pl.Int32).unique())  # every counted game, events or none
            boxed = boxed.join(games, on="game_id", how="semi")
        else:
            boxed = boxed.clear()
        assert all(boxed.schema[k] == counted.schema[k] for k in key)
        counted = boxed.join(counted, on=key, how="left", maintain_order="left")
    raw = ("sc_fga", "sc_fgm", "sc_fg3a", "sc_fg3m", "sc_fta", "sc_ftm", "sc_ast")
    counted = counted.with_columns(
        [(pl.col(c) if c in counted.columns else pl.lit(None, dtype=pl.Int64)).fill_null(0).alias(c) for c in raw]
    )
    return (
        _points(counted)
        .with_columns(
            (pl.col("sc_fg_pts") + pl.col("sc_ft_pts")).alias("sc_pts"),
            _ratio(pl.col("sc_fgm"), pl.col("sc_fga")).alias("sc_fg_pct"),
        )
        .select([pl.col(c).cast(dt) for c, dt in _PLAYER_BOX_SCHEMA.items()])
        .sort("game_id", "team_id", "athlete_id", maintain_order=True)
    )


def second_chance_plays(pbp: pl.DataFrame, *, league: str | None = None) -> pl.DataFrame:
    """The plays with their possession, chance number and second-chance flags (works mid-game).

    As the module docstring defines them. One or many games; each game's plays are read in
    ``order_index`` order where the game's is complete and distinct (``order_repairs``), else
    ``game_play_number`` order, and the rows come back in their input order. Rows without a ``game_id`` are
    dropped with a UserWarning.

    Args:
        pbp: Plays in the hoopR / wehoop pbp schema (``load_<league>_pbp`` or ``game_page_frames(...)["pbp"]``):
            ``game_id``, ``game_play_number``, ``period_number``, a period clock
            (``start_quarter_seconds_remaining`` or ``start_period_seconds_remaining``), ``team_id``,
            ``type_text``, ``text``, ``shooting_play``, ``scoring_play``, ``home_score``, ``away_score``,
            ``home_team_id``, ``away_team_id``; ``score_value`` and ``points_attempted`` if present (a play without
            either is a three by its text and its ``coordinate_x_raw`` / ``coordinate_y_raw``).
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"`` (default NBA); every league counts alike.

    Returns:
        ``pbp`` (less its rows without a ``game_id``) plus these columns (null on a play before its period's
        first play that names an offense, as a possession ends with its period; ``sc_play_pts`` is 0 there):

        |col_name                    |type    |description                                                  |
        |:---------------------------|:-------|:------------------------------------------------------------|
        |possession_number           |Int64   |The play's possession, 1-based within the game.              |
        |offense_team_id             |Int32   |The possession's offense (ESPN team id).                     |
        |chance_number               |Int64   |1 + the possession's offensive rebounds before this play.    |
        |is_second_chance_possession |Boolean |The possession has an offensive rebound.                     |
        |is_second_chance_play       |Boolean |The play is after the possession's first offensive rebound (``chance_number >= 2``), and no technical's free throw after the side's own basket. |
        |sc_play_pts                 |Int64   |The offense's points on a counted second-chance make (2, 3 or 1; a free throw's row also counts the offense's other baskets on it: at least 1, less what the other team's score rose there, at most what its own rose), else 0. |

    Raises:
        ValueError: If the league is unknown.
        polars.exceptions.ColumnNotFoundError: If a column the count reads is missing.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba.nba_loaders import load_nba_pbp
            from sportsdataverse.nba.nba_second_chance import second_chance_plays
            pbp = load_nba_pbp([2025]).filter(pl.col("game_id") == 401705034)
            second_chance_plays(pbp).filter(pl.col("is_second_chance_play") == True).select("text")

        A live game::

            from sportsdataverse.nba.nba_game_page import game_page_frames
            from sportsdataverse.wnba.wnba_pbp import espn_wnba_pbp
            fr = game_page_frames(espn_wnba_pbp(401726992, return_parsed=False), league="wnba")
            second_chance_plays(fr["pbp"], league="wnba")

        See Also:
            * `hoopR`_ -- the R companion for NBA and men's college play-by-play
            * `wehoop`_ -- the R companion for WNBA and women's college play-by-play

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    _resolve_league(league, None)
    _require(pbp)
    (pbp,) = drop_rows_without_game_id("second_chance", pbp=pbp)
    tagged = _games(pbp)
    tags = (
        tagged.select(
            _ROW,
            pl.col("_poss").cast(pl.Int64).alias("possession_number"),
            pl.col("_offense").cast(pl.Int32).alias("offense_team_id"),
            pl.col("_chance").cast(pl.Int64).alias("chance_number"),
            pl.col("_scp").alias("is_second_chance_possession"),
            pl.col("_win").alias("is_second_chance_play"),
            pl.col("_pts").alias("sc_play_pts"),
        )
        if tagged.height
        else pl.DataFrame(schema={_ROW: pl.get_index_type(), **_PLAY_SCHEMA})
    )
    return (
        pbp.drop(list(_PLAY_SCHEMA), strict=False)  # a frame already flagged is flagged afresh
        .with_row_index(_ROW)
        .join(tags, on=_ROW, how="left", maintain_order="left")
        .with_columns(pl.col("sc_play_pts").fill_null(0))
        .with_columns([pl.col(c).cast(dt) for c, dt in _PLAY_SCHEMA.items()])
        .drop(_ROW)
    )


def team_second_chance_box(pbp: pl.DataFrame, *, league: str | None = None) -> pl.DataFrame:
    """Second-chance possessions, field goals, free throws, points and assists per team and game (works mid-game).

    As the module docstring defines them; ``sc_pts`` is the basketball game story's ``second_chance_points``.
    Join it to the team box on ``game_id`` and ``team_id`` (both Int32, as the releases carry them). Rows without
    a ``game_id`` are dropped with a UserWarning.

    Args:
        pbp: Plays in the hoopR / wehoop pbp schema, one or many games; see :func:`second_chance_plays`
            (plus ``athlete_id_2`` for ``sc_ast``'s passer test, read when present).
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"`` (default NBA).

    Returns:
        Two rows per game with a play that names an offense (an empty frame with these columns otherwise):

        |col_name            |type    |description                                                       |
        |:-------------------|:-------|:-----------------------------------------------------------------|
        |game_id             |Int32   |ESPN game id.                                                     |
        |team_id             |Int32   |ESPN team id.                                                     |
        |opp_team_id         |Int32   |The opponent's ESPN team id.                                      |
        |sc_poss             |Int64   |Possessions with an offensive rebound (``team_game_splits``' ``second_chance_poss``). |
        |sc_fga              |Int64   |Second-chance field-goal attempts (a missed end-of-period heave left out). |
        |sc_fgm              |Int64   |Second-chance field goals made.                                   |
        |sc_fg3a             |Int64   |Second-chance three-point attempts.                               |
        |sc_fg3m             |Int64   |Second-chance threes made.                                        |
        |sc_fta              |Int64   |Second-chance free-throw attempts (technical free throws included). |
        |sc_ftm              |Int64   |Second-chance free throws made.                                   |
        |sc_fg_pts           |Int64   |``2 * sc_fgm + sc_fg3m``.                                         |
        |sc_ft_pts           |Int64   |``sc_ftm``.                                                       |
        |sc_pts              |Int64   |Second-chance points from the running score (the game story's ``second_chance_points``). |
        |sc_ast              |Int64   |Assisted second-chance field goals.                               |
        |sc_pts_unattributed |Int64   |``sc_pts - sc_fg_pts - sc_ft_pts``: 0 unless the feed's score and its plays disagree. |
        |sc_fg_pct           |Float64 |``sc_fgm / sc_fga`` (null without an attempt).                    |
        |sc_fg3_pct          |Float64 |``sc_fg3m / sc_fg3a``.                                            |
        |sc_ft_pct           |Float64 |``sc_ftm / sc_fta``.                                              |
        |sc_ppp              |Float64 |``sc_pts / sc_poss``.                                             |
        |opp_sc_poss         |Int64   |The opponent's ``sc_poss`` (and ``opp_sc_fga`` ... ``opp_sc_ast`` likewise for every count above but ``sc_pts_unattributed``). |
        |opp_sc_fg_pct       |Float64 |The opponent's ``sc_fg_pct``.                                     |
        |opp_sc_ppp          |Float64 |The opponent's ``sc_ppp``.                                        |

    Note:
        Held-out validation (design section 8.2): team ``sc_pts`` is within 0.1% of NBA and WNBA stats'
        second-chance points; the possession-points check is off on 1 WBB team-game (6 college team-games in the
        pilot), where out-of-order score rows put ``sc_pts`` above ``second_chance_pts``. See the module's Known
        limits.

    Raises:
        ValueError: If the league is unknown.
        polars.exceptions.ColumnNotFoundError: If a column the count reads is missing.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_loaders import load_nba_pbp, load_nba_team_boxscore
            from sportsdataverse.nba.nba_second_chance import team_second_chance_box
            sc = team_second_chance_box(load_nba_pbp([2025]))
            load_nba_team_boxscore([2025]).join(sc, on=["game_id", "team_id"], how="left")

        Women's college, second-chance points allowed::

            from sportsdataverse.wbb.wbb_loaders import load_wbb_pbp
            team_second_chance_box(load_wbb_pbp([2025]), league="wbb").select("team_id", "opp_sc_pts")

        See Also:
            * `hoopR`_ -- the R companion for NBA and men's college play-by-play
            * `wehoop`_ -- the R companion for WNBA and women's college play-by-play

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    _resolve_league(league, None)
    _require(pbp)
    (pbp,) = drop_rows_without_game_id("second_chance", pbp=pbp)
    return _team_box(_games(pbp))


def player_second_chance_box(
    pbp: pl.DataFrame, player_box: pl.DataFrame | None = None, *, league: str | None = None
) -> pl.DataFrame:
    """Second-chance field goals, free throws and points per shooter, and assists per passer, per game.

    As the module docstring defines them: the shooter (``athlete_id_1``) gets the field goals and free throws,
    the passer (``athlete_id_2`` on an assisted make) ``sc_ast``; ``sc_pts`` is ``sc_fg_pts + sc_ft_pts``. The
    players' counts add up to :func:`team_second_chance_box`'s wherever the plays name a shooter and passer of
    the offense. Join it to the player box on ``game_id``, ``athlete_id`` and ``team_id``. Rows without a
    ``game_id`` (in ``pbp`` or ``player_box``) are dropped with a UserWarning.

    Args:
        pbp: Plays in the hoopR / wehoop pbp schema plus ``athlete_id_1`` / ``athlete_id_2``, one or many games;
            see :func:`second_chance_plays`.
        player_box: The games' player box (``game_id``, ``team_id``, ``athlete_id``). When given, every boxed
            player of a counted game gets a row (zeros without a second-chance play), as
            :func:`~sportsdataverse.nba.nba_game_splits.player_game_splits` does, and a play crediting a player
            to the other team is left out (a box with no rows gives no rows); without one, every player on a
            counted play gets a row.
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"`` (default NBA).

    Returns:
        One row per game, player and team (an empty frame with these columns when there is none):

        |col_name   |type    |description                                                              |
        |:----------|:-------|:------------------------------------------------------------------------|
        |game_id    |Int32   |ESPN game id.                                                            |
        |athlete_id |Int32   |ESPN athlete id.                                                         |
        |team_id    |Int32   |ESPN team id of the player's team.                                       |
        |sc_fga     |Int64   |Second-chance field-goal attempts the player took.                       |
        |sc_fgm     |Int64   |Second-chance field goals the player made.                               |
        |sc_fg3a    |Int64   |Second-chance three-point attempts the player took.                      |
        |sc_fg3m    |Int64   |Second-chance threes the player made.                                    |
        |sc_fta     |Int64   |Second-chance free-throw attempts the player took.                       |
        |sc_ftm     |Int64   |Second-chance free throws the player made.                               |
        |sc_fg_pts  |Int64   |``2 * sc_fgm + sc_fg3m``.                                                |
        |sc_ft_pts  |Int64   |``sc_ftm``.                                                              |
        |sc_pts     |Int64   |``sc_fg_pts + sc_ft_pts``.                                               |
        |sc_ast     |Int64   |Assists on second-chance field goals, credited to the passer.            |
        |sc_fg_pct  |Float64 |``sc_fgm / sc_fga`` (null without an attempt).                           |

    Note:
        Held-out validation (design section 8.2): the NBA 2025-26 player gate missed (largest difference 23
        points, band 15) on one player absent from the NBA crosswalk, whose points match NBA stats once mapped;
        the MBB 2025-26 player-sum residual is 0.110% of counted plays (band 0.1%). See the module's Known limits.

    Raises:
        ValueError: If the league is unknown.
        polars.exceptions.ColumnNotFoundError: If a column the count reads is missing (``athlete_id_1`` and
            ``athlete_id_2`` included), or a supplied ``player_box`` lacks ``game_id``, ``team_id`` or ``athlete_id``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba.nba_loaders import load_nba_pbp, load_nba_player_boxscore
            from sportsdataverse.nba.nba_second_chance import player_second_chance_box
            pbp = load_nba_pbp([2025]).filter(pl.col("game_id") == 401705034)
            box = load_nba_player_boxscore([2025]).filter(pl.col("game_id") == 401705034)
            player_second_chance_box(pbp, box).sort("sc_pts", descending=True)

        See Also:
            * `hoopR`_ -- the R companion for NBA and men's college play-by-play
            * `wehoop`_ -- the R companion for WNBA and women's college play-by-play

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    _resolve_league(league, None)
    _require(pbp, ("athlete_id_1", "athlete_id_2"))
    if player_box is None:
        (pbp,) = drop_rows_without_game_id("second_chance", pbp=pbp)
    else:
        pbp, player_box = drop_rows_without_game_id("second_chance", pbp=pbp, player_box=player_box)
    return _player_box(_games(pbp), player_box)


def _season_keys(frame: pl.DataFrame) -> pl.DataFrame:
    """``frame`` with ``season`` and ``season_type`` as Int64, raising on a value that is not a whole number.

    Polars' cast truncates a float (2.5 to 2), which would merge the rows into another season type. A string
    key is read by its number ("2025" and "2025.0" are 2025; a blank one is missing); NaN, infinity, a fraction
    and a string that is no number raise, as hoopR and wehoop stop.
    """
    keys = []
    for c in ("season", "season_type"):
        col = frame.get_column(c)
        if col.dtype == pl.String:
            txt = col.str.strip_chars()
            num = txt.cast(pl.Float64, strict=False)
            bad = txt.filter(num.is_null() & txt.is_not_null() & (txt != ""))
            if bad.len():
                raise ValueError(f"{c} must be a whole number; got {bad[0]!r}")
            col = num
        if col.dtype.is_float() or isinstance(col.dtype, pl.Decimal):
            v = col.cast(pl.Float64)
            bad = v.filter(v.is_not_null() & (~v.is_finite() | (v != v.floor())))
            if bad.len():
                raise ValueError(f"{c} must be a whole number; got {bad[0]}")
        keys.append(col.cast(pl.Int64).alias(c))
    return frame.with_columns(keys)


def team_second_chance_season(team_box: pl.DataFrame) -> pl.DataFrame:
    """Second-chance totals per team, season and season type, summed from :func:`team_second_chance_box`.

    The rates are recomputed from the sums, never averaged. Rows without a ``game_id`` are dropped with a
    UserWarning.

    Args:
        team_box: :func:`team_second_chance_box`'s rows with ``season`` and ``season_type`` (ESPN's: 2 regular,
            3 post; any other kept as its own rows) joined on, and ``points`` (the team's points) when
            ``sc_pts_share`` is wanted.

    Returns:
        One row per ``(season, season_type, team_id)`` (an empty frame with these columns when there is none):

        |col_name        |type    |description                                                          |
        |:---------------|:-------|:--------------------------------------------------------------------|
        |season          |Int64   |Season.                                                              |
        |season_type     |Int64   |ESPN season type (2 regular season, 3 postseason).                   |
        |team_id         |Int32   |ESPN team id.                                                        |
        |games           |Int64   |Games counted.                                                       |
        |sc_poss         |Int64   |The season's sum of :func:`team_second_chance_box`'s ``sc_poss`` (every count likewise, ``sc_fga`` ... ``sc_pts_unattributed`` and ``opp_sc_poss`` ... ``opp_sc_ast``). |
        |sc_fg_pct       |Float64 |``sc_fgm / sc_fga`` over the season (``sc_fg3_pct``, ``sc_ft_pct``, ``sc_ppp``, ``opp_sc_fg_pct`` and ``opp_sc_ppp`` likewise). |
        |sc_pts_per_game |Float64 |``sc_pts / games``.                                                  |
        |sc_pts_share    |Float64 |``sc_pts / points`` (null when the input carries no ``points`` or a game lacks it). |

    Raises:
        polars.exceptions.ColumnNotFoundError: If ``game_id``, ``team_id``, ``season``, ``season_type`` or a count
            is missing.
        ValueError: If ``season`` or ``season_type`` is not a whole number (2.5 or "2.5", NaN, infinity or a
            string that is no number).

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba.nba_loaders import load_nba_pbp, load_nba_team_boxscore
            from sportsdataverse.nba.nba_second_chance import team_second_chance_box, team_second_chance_season
            box = load_nba_team_boxscore([2025]).select("game_id", "team_id", "season", "season_type", pl.col("team_score").alias("points"))
            games = team_second_chance_box(load_nba_pbp([2025])).join(box, on=["game_id", "team_id"])
            team_second_chance_season(games).sort("sc_pts", descending=True)

        See Also:
            * `hoopR`_ -- the R companion for NBA and men's college play-by-play
            * `wehoop`_ -- the R companion for WNBA and women's college play-by-play

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    (team_box,) = drop_rows_without_game_id("second_chance", team_box=team_box)
    counts = (*_TEAM_COUNTS, *_OPP_COUNTS)
    # a game without its points leaves the share null rather than over the games that have them
    points = (
        pl.when(pl.col("points").null_count() == 0).then(pl.col("points").sum().cast(pl.Int64))
        if "points" in team_box.columns
        else pl.lit(None, dtype=pl.Int64)
    )
    return (
        _season_keys(team_box)
        .with_columns(pl.col("team_id").cast(pl.Int32))
        .group_by("season", "season_type", "team_id")
        .agg(
            pl.col("game_id").n_unique().cast(pl.Int64).alias("games"),
            *[pl.col(c).sum().cast(pl.Int64) for c in counts],
            points.alias("_points"),
        )
        .with_columns(
            *_team_rates(),
            *_team_rates("opp_"),
            _ratio(pl.col("sc_pts"), pl.col("games")).alias("sc_pts_per_game"),
            _ratio(pl.col("sc_pts"), pl.col("_points")).alias("sc_pts_share"),
        )
        .select([pl.col(c).cast(dt) for c, dt in _TEAM_SEASON_SCHEMA.items()])
        .sort("season", "season_type", "team_id", maintain_order=True)
    )


def player_second_chance_season(player_box: pl.DataFrame) -> pl.DataFrame:
    """Second-chance totals per player, team, season and season type, summed from :func:`player_second_chance_box`.

    A player traded within the season gets a row per team. Rows without a ``game_id`` are dropped with a
    UserWarning.

    Args:
        player_box: :func:`player_second_chance_box`'s rows with ``season`` and ``season_type`` joined on.

    Returns:
        One row per ``(season, season_type, athlete_id, team_id)`` (an empty frame with these columns when there
        is none):

        |col_name        |type    |description                                                              |
        |:---------------|:-------|:------------------------------------------------------------------------|
        |season          |Int64   |Season.                                                                  |
        |season_type     |Int64   |ESPN season type (2 regular season, 3 postseason).                       |
        |athlete_id      |Int32   |ESPN athlete id.                                                         |
        |team_id         |Int32   |ESPN team id.                                                            |
        |games           |Int64   |Games with a box row.                                                    |
        |sc_fga          |Int64   |The season's sum of :func:`player_second_chance_box`'s ``sc_fga`` (every count likewise, through ``sc_ast``). |
        |sc_fg_pct       |Float64 |``sc_fgm / sc_fga`` over the season.                                     |
        |sc_pts_per_game |Float64 |``sc_pts / games``.                                                      |

    Raises:
        polars.exceptions.ColumnNotFoundError: If ``game_id``, ``athlete_id``, ``team_id``, ``season``,
            ``season_type`` or a count is missing.
        ValueError: If ``season`` or ``season_type`` is not a whole number (2.5 or "2.5", NaN, infinity or a
            string that is no number).

    Example:
        Quick start::

            from sportsdataverse.nba.nba_loaders import load_nba_pbp, load_nba_player_boxscore
            from sportsdataverse.nba.nba_second_chance import player_second_chance_box, player_second_chance_season
            box = load_nba_player_boxscore([2025])
            games = player_second_chance_box(load_nba_pbp([2025]), box).join(
                box.select("game_id", "athlete_id", "team_id", "season", "season_type").unique(),
                on=["game_id", "athlete_id", "team_id"],
            )
            player_second_chance_season(games).sort("sc_pts", descending=True)

        See Also:
            * `hoopR`_ -- the R companion for NBA and men's college play-by-play
            * `wehoop`_ -- the R companion for WNBA and women's college play-by-play

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    (player_box,) = drop_rows_without_game_id("second_chance", player_box=player_box)
    return (
        _season_keys(player_box)
        .with_columns(pl.col("athlete_id", "team_id").cast(pl.Int32))
        .group_by("season", "season_type", "athlete_id", "team_id")
        .agg(
            pl.col("game_id").n_unique().cast(pl.Int64).alias("games"),
            *[pl.col(c).sum().cast(pl.Int64) for c in SC_COUNTS],
        )
        .with_columns(
            _ratio(pl.col("sc_fgm"), pl.col("sc_fga")).alias("sc_fg_pct"),
            _ratio(pl.col("sc_pts"), pl.col("games")).alias("sc_pts_per_game"),
        )
        .select([pl.col(c).cast(dt) for c, dt in _PLAYER_SEASON_SCHEMA.items()])
        .sort("season", "season_type", "athlete_id", "team_id", maintain_order=True)
    )
