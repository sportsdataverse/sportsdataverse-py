"""Canonical columns for the stats.nba.com play-by-play release (``nba_stats_pbp`` / ``wnba_stats_pbp``).

:func:`nba_pbp_canonical` adds the names the NCAA play-by-play release already uses
(:func:`~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_pbp_canonical` goes the other way), so one consumer
reads both leagues. It touches no other column; a name below that the input already carries is rebuilt (except the
nine shared event-detail columns, kept when all nine arrive, typed), so the output always holds these values:

* the running score as Int64, ``home_score`` / ``away_score``: the release's ``score_home`` / ``score_away``
  are strings, blank on the rows that do not score (through 2017 most post ``"0"``/``"0"`` instead), so the
  last posted score is carried forward in ``order_index`` order, 0-0 before the first. A period row restates
  the score and is read unless it lowers it: over 1997-2027 the final is the schedule's in all but 24 of
  39,684 games;
* ``home_team_id`` / ``away_team_id``, the team each ``location`` (``h`` / ``v``) most often marks;
* the event detail the NCAA release parses from its play text: ``ft_number`` / ``ft_attempts``
  (``Free Throw 1 of 2``), ``foul_class``, ``is_shooting_foul``, ``is_looseball_foul``, ``is_flagrant``,
  ``is_team_turnover``, ``timeout_type`` and ``challenge_outcome`` under the shared vocabulary of
  :func:`~sportsdataverse.nba.nba_v3_descriptors.add_v3_descriptors`, which the NCAA release's sdv-py columns
  use too (a release that already carries all nine keeps its own), and ``turnover_type`` from ``sub_type``
  under the NCAA's own words (``badpass``, ``lostball``, ``travel``, ...; ``other`` for a kind the NCAA has no
  word for). The NBA-only values are the ``official`` and ``challenge`` timeouts and the ``8sec`` turnover; a
  blank ``sub_type``, and a timeout kind not mapped (the WNBA's ``Reset``), give no class;
* the assister, ``assist_player_name`` (as the description writes it, ``"(Brunson 5 AST)"``) and
  ``assist_player_id``;
* ``is_paint``, a two-point attempt in the lane, the NCAA scorer's "points in the paint": 45-49% of NBA
  field-goal attempts in 2005-2026 against 49% for 2027 NCAA men;
* when the pbp has the NBA release's ``off_player_n`` / ``def_player_n`` slots (the WNBA release has none), the
  on-floor ten in both orientations under the NCAA names: ``off_player_n_id`` / ``def_player_n_id`` and
  ``home_n_player_id`` / ``away_n_player_id``. The offense's side is the team that the first of its five with rows
  of his own in the game acts for there, or the side opposite the first such defender. In 1997, 2001, 2010, 2020,
  2023 and 2026 every row with a lineup gets its sides, and none of the 37.6 million slots whose player has rows in
  the game holds the other team's player.

The assister id is the shooter's teammate in the same game whose name, accents, commas and case folded
(``Jovic`` for ``Jović``), the description's assist name is: his ``player_name``, his ``player_name_i``, or the
name his own rows' descriptions use (``Jay. Williams``, which tells him from ``Jal. Williams`` when both are
``J. Williams``). A name no teammate or two teammates carry leaves the id null: 89 of 73,919 assists in 2026,
328 of 62,988 in 2016 (2026: the release's ``Yang`` is ``Hansen`` in descriptions; 2016: ``Kanter`` is
``Freedom`` today; 2013: the Morris twins are both ``Morris``). Over 1997-2027 no id is off the shooter's team
or the shooter himself.

``is_field_goal`` stays the release's Int64 0/1: the NCAA's Boolean waits for the republish that may
change the released column. ``foul_tech_class``, ``ft_awarded`` and ``is_one_and_one`` have no NBA
counterpart and are not added.
"""

from __future__ import annotations

from collections.abc import Collection
from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._codegen_runtime import _pandas_ids
from sportsdataverse._common.shot_rim import is_unlocated as _is_unlocated
from sportsdataverse.nba.nba_enhanced_pbp import _classify_events
from sportsdataverse.nba.nba_v3_descriptors import add_v3_descriptors

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nba_pbp_canonical", "nba_pbp_possession_flags", "nba_possessions_canonical"]

#: The release columns the function reads.
_NEEDED = (
    "game_id",
    "order_index",
    "team_id",
    "person_id",
    "player_name",
    "player_name_i",
    "location",
    "description",
    "action_type",
    "sub_type",
    "score_home",
    "score_away",
    "shot_value",
    "x_legacy",
    "y_legacy",
)

_TURNOVER_TYPE = {
    "Bad Pass": "badpass",
    "Out of Bounds - Bad Pass Turnover": "badpass",
    "Lost Ball": "lostball",
    "Out of Bounds Lost Ball Turnover": "lostball",
    "Offensive Foul Turnover": "offensive",
    "Traveling": "travel",
    "Step Out of Bounds Turnover": "outofbounds",
    "Shot Clock Turnover": "shotclock",
    "Double Dribble": "dribbling",
    "Discontinue Dribble": "dribbling",
    "Palming Turnover": "dribbling",
    "3 Second Violation": "3sec",
    "5 Second Violation": "5sec",
    "8 Second Violation": "8sec",
    "10 Second Violaton": "10sec",
    "Lane Violation": "laneviolation",
    "Offensive Goaltending": "offensivegoaltending",
    # the names before about 2018
    "Foul": "offensive",
    "Illegal Screen Turnover": "offensive",
    "Illegal Pick": "offensive",
    "Poss Lost Ball Turnover": "lostball",
    "Stolen Pass Turnover": "badpass",
    "Out Of Bounds": "outofbounds",
    "Player Out of Bounds Violation Turnover": "outofbounds",
    "5 Second Inbound Turnover": "5sec",
}
#: The columns the function adds, in output order; a column of the same name in the input is replaced.
_ADDED = (
    "home_team_id",
    "away_team_id",
    "home_score",
    "away_score",
    "ft_number",
    "ft_attempts",
    "foul_class",
    "is_shooting_foul",
    "is_looseball_foul",
    "is_flagrant",
    "turnover_type",
    "is_team_turnover",
    "timeout_type",
    "challenge_outcome",
    "assist_player_name",
    "assist_player_id",
    "is_paint",
)
_OFF = tuple(f"off_player_{n}" for n in range(1, 6))
_DEF = tuple(f"def_player_{n}" for n in range(1, 6))
#: The on-floor columns :func:`nba_pbp_canonical` adds when the pbp has the NBA release's ``off_player_n`` /
#: ``def_player_n`` slots, in order, under the NCAA names (the canonical ``off_player_n_id`` and the release's
#: ``home_n_player_id``).
_LINEUP_ADDED = (
    *(f"off_player_{n}_id" for n in range(1, 6)),
    *(f"def_player_{n}_id" for n in range(1, 6)),
    *(f"home_{n}_player_id" for n in range(1, 6)),
    *(f"away_{n}_player_id" for n in range(1, 6)),
)


def _lineup_ids(out: pl.DataFrame) -> pl.DataFrame:
    """Both orientations of the on-floor ten.

    The offense's side is the team that the first of its five with rows of his own in the game acts for there;
    when none of the five has rows, it is the side opposite the first such defender.
    """
    # the slots as Int64 ids, read through Float64 so a pandas round trip ("203501.0", 203501.0) still joins; the
    # input's own slot columns stay as they are
    ids = [pl.col(c).cast(pl.Float64, strict=False).cast(pl.Int64).alias(c) for c in (*_OFF, *_DEF)]
    team_of = (
        out.filter((pl.col("team_id") != 0) & pl.col("person_id").is_not_null())
        .group_by("game_id", pl.col("person_id").cast(pl.Int64))
        .agg(pl.col("team_id").mode().min().alias("__team"))
    )
    narrow = out.select("game_id", "home_team_id", "away_team_id", *ids)
    for c in (*_OFF, *_DEF):
        narrow = narrow.join(
            team_of.rename({"person_id": c, "__team": f"__t_{c}"}), on=["game_id", c], how="left", maintain_order="left"
        )
    off_team = pl.coalesce(f"__t_{c}" for c in _OFF)
    def_team = pl.coalesce(f"__t_{c}" for c in _DEF)
    home, away = pl.col("home_team_id"), pl.col("away_team_id")
    # null where neither five acts for a known team, or the team is neither side
    home_ball = pl.when(off_team.is_not_null()).then(off_team == home).otherwise(def_team == away)
    away_ball = pl.when(off_team.is_not_null()).then(off_team == away).otherwise(def_team == home)
    slots = narrow.select(
        *(pl.col(o).alias(f"off_player_{n}_id") for n, o in enumerate(_OFF, 1)),
        *(pl.col(d).alias(f"def_player_{n}_id") for n, d in enumerate(_DEF, 1)),
        *(
            pl.when(home_ball == True)
            .then(pl.col(own))
            .when(away_ball == True)
            .then(pl.col(other))
            .alias(f"{side}_{n}_player_id")
            for side, mine, theirs in (("home", _OFF, _DEF), ("away", _DEF, _OFF))
            for n, (own, other) in enumerate(zip(mine, theirs, strict=True), 1)
        ),
    )
    return out.with_columns(slots.get_columns())


#: The event detail shared with the v3 descriptors (and the NCAA release built on sdv-py's NCAA columns), with
#: their dtypes: the shared vocabulary of :mod:`sportsdataverse._basketball_pbp_flags`.
_SHARED: dict[str, pl.DataType] = {
    "ft_number": pl.Int32(),
    "ft_attempts": pl.Int32(),
    "foul_class": pl.String(),
    "is_shooting_foul": pl.Boolean(),
    "is_looseball_foul": pl.Boolean(),
    "is_flagrant": pl.Boolean(),
    "is_team_turnover": pl.Boolean(),
    "timeout_type": pl.String(),
    "challenge_outcome": pl.String(),
}


def _fold(col: pl.Expr) -> pl.Expr:
    """Accents, commas and case folded (``Jović`` -> ``jovic``, ``Porter, Jr.`` -> ``porter jr.``)."""
    return col.str.normalize("NFKD").str.replace_all(r"\p{Mn}|,", "").str.to_lowercase()


def _own_name(through: pl.Expr) -> pl.Expr:
    """The description's leading text through ``through`` ("Jay. Williams 1' Layup" -> "Jay. Williams")."""
    desc = pl.col("description").str.strip_prefix("MISS ")
    at = desc.str.find(through, literal=True)
    return pl.when(at <= 8).then(desc.str.slice(0, at + through.str.len_chars()))


def _name_keys(people: pl.DataFrame, cols: tuple[str, ...]) -> pl.DataFrame:
    """(game_id, team_id, folded name) -> the one person the name points to; a name two teammates share drops."""
    return (
        pl.concat([people.select("game_id", "team_id", "person_id", pl.col(c).alias("_key")) for c in cols])
        .filter(pl.col("_key").is_not_null())
        .unique()
        .with_columns(_fold(pl.col("_key")))
        .group_by("game_id", "team_id", "_key")
        .agg(pl.col("person_id").unique())
        .filter(pl.col("person_id").list.len() == 1)
        .select("game_id", "team_id", "_key", pl.col("person_id").list.first())
    )


def _assister_ids(pbp: pl.DataFrame, name: pl.Series) -> pl.Series:
    """Each row's assister id: the one teammate in its game the description's assist name points to.

    Exact keys first: ``player_name`` and ``player_name_i``. Only where those find nobody, the own-row name:
    how the player's own descriptions write him, through his whole ``player_name`` or else its first word. That
    tells apart teammates sharing a ``player_name_i`` ("Jay. Williams 1' Running Layup" vs "Jal. Williams", both
    "J. Williams"), and finds a player the release names today ("Butler III") where older descriptions use the
    name of the day ("Butler"). An exact key another teammate's own rows also write points to nobody: the
    release's "Morris Sr." is "Morris" in 2013's descriptions, as is his twin's, so "(Morris 2 AST)" stays null.
    """
    family = pl.col("player_name").str.split(" ").list.first()
    people = pbp.filter(pl.col("player_name").is_not_null() & (pl.col("player_name") != "")).select(
        "game_id",
        "team_id",
        pl.col("person_id").cast(pl.Int64),
        "player_name",
        "player_name_i",
        pl.coalesce(_own_name(pl.col("player_name")), _own_name(family)).alias("own_name"),
    )
    rows = pbp.select("game_id", "team_id").with_columns(
        _fold(pl.lit(name)).alias("_key"), pl.int_range(pl.len()).alias("_i")
    )
    on = ["game_id", "team_id", "_key"]
    exact = _name_keys(people, ("player_name", "player_name_i"))
    others = people.select(
        "game_id", "team_id", pl.col("person_id").alias("_other"), _fold(pl.col("own_name")).alias("_key")
    )
    shared = others.drop_nulls().join(exact, on=on).filter(pl.col("_other") != pl.col("person_id")).select(on).unique()
    exact = exact.join(shared, on=on, how="anti")
    own = _name_keys(people, ("own_name",))  # after the line above, a key in both points to one person
    assert rows.schema["team_id"] == exact.schema["team_id"]
    return (
        rows.join(exact, on=on, how="left")
        .join(own, on=on, how="left", suffix="_own")
        .sort("_i")
        .select(pl.coalesce("person_id", "person_id_own"))
        .to_series()
    )


def _home_away(pbp: pl.DataFrame) -> pl.DataFrame:
    """(game_id, home_team_id, away_team_id): the team each ``location`` most often marks, the smaller id on a tie."""
    home_of = (
        pbp.filter(pl.col("location").is_in(["h", "v"]) & pl.col("team_id").is_not_null() & (pl.col("team_id") != 0))
        .group_by("game_id", "location")
        # mode() returns tied modes in no fixed order: the smallest id keeps a tie the same from run to run
        .agg(pl.col("team_id").mode().min().cast(pl.Int64))
        .pivot("location", index="game_id", values="team_id")
    )
    for side in ("h", "v"):
        if side not in home_of.columns:
            home_of = home_of.with_columns(pl.lit(None, pl.Int64).alias(side))
    home_of = home_of.select("game_id", pl.col("h").alias("home_team_id"), pl.col("v").alias("away_team_id"))
    return home_of


def _running_score(at: pl.Expr) -> tuple[pl.Expr, pl.Expr]:
    """``home_score`` / ``away_score``: the posted score carried forward in ``order_index`` order."""

    # Through 2017 the release posts "0"/"0" on most non-scoring rows, so 0-0 is not read; a real 0-0 is the
    # leading fill anyway. A period row restates the score: it is read unless it lowers the score the plays carry
    # (eight period rows in four 2026 games restate it wrong, 60-55 after a 112-123 final), and where plays are
    # missing it holds the true score. A play that lowers the score stays: an overturned basket (Instant Replay).
    def posted(col: str) -> pl.Expr:
        return pl.col(col).cast(pl.Utf8).str.strip_chars().replace("", None).cast(pl.Float64).cast(pl.Int64)

    def carry(kept: pl.Expr) -> pl.Expr:
        return kept.forward_fill().over("game_id", order_by="order_index").fill_null(0)

    zero = ((posted("score_home") == 0) & (posted("score_away") == 0)).fill_null(False)
    is_period = at == "period"

    def plays(col: str) -> pl.Expr:
        return carry(pl.when(zero | is_period).then(None).otherwise(posted(col)))

    lowers = (posted("score_home") < plays("score_home")) | (posted("score_away") < plays("score_away"))
    skip = zero | (is_period & lowers.fill_null(True))

    def score(col: str) -> pl.Expr:
        return carry(pl.when(skip).then(None).otherwise(posted(col)))

    return score("score_home"), score("score_away")


def _paint(columns: Collection[str]) -> pl.Expr:
    """A two-point attempt in the lane: 16 ft wide (``|x_legacy| <= 80``), out to the free-throw line
    (``y_legacy <= 137``, tenths of a foot from the hoop). That is what the NCAA scorer's "points in the paint"
    tag marks; ``add_shot_zones``' ``in_the_paint_non_ra`` (pbpstats) stops at 8 ft and is a different zone.
    The release writes rim shots at (0, 0): 22-36% of field goals in 1997-2010, 2.6-2.9% (tips and putbacks)
    in 2021-2027. The hooks and jumpers there have no recorded location (509 of 70,412 twos in 1997) and do not
    count; nor do the threes at (0, 0) (457 in 1997).
    """
    shot = pl.col("action_type").str.strip_chars().is_in(["Made Shot", "Missed Shot"]) & (pl.col("shot_value") == 2)
    lane = (pl.col("x_legacy").abs() <= 80) & (pl.col("y_legacy") <= 137)
    return (shot & lane & ~_is_unlocated(columns)).fill_null(False)


def nba_pbp_canonical(pbp: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Add the canonical cross-league columns to ``nba_stats_pbp`` / ``wnba_stats_pbp`` rows.

    The returns table describes each column; the module docstring
    (:mod:`sportsdataverse.nba.nba_pbp_canonical`) gives the rules and the mapping from ``sub_type`` to the
    NCAA values. Existing columns are kept and rows keep their order; a column of the same name is replaced,
    so the function can run twice (the nine shared event-detail columns are kept when all nine arrive, typed).

    Args:
        pbp: ``load_nba_stats_pbp`` / ``load_wnba_stats_pbp`` rows, whole games; ``order_index`` orders the score
            carry-forward within each ``game_id``.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        ``pbp`` with the canonical columns appended. Empty input gives zero rows with them. When ``pbp`` has the NBA
        release's ``off_player_n`` / ``def_player_n`` slots, the on-floor ten follow in both orientations under the NCAA
        names: ``off_player_n_id`` / ``def_player_n_id`` and ``home_n_player_id`` / ``away_n_player_id``.

    Raises:
        ValueError: If a column the function reads is missing, or ``team_id`` is not an integer column.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba import load_nba_stats_pbp, nba_pbp_canonical
            pbp = nba_pbp_canonical(load_nba_stats_pbp(2025))
            pbp.filter(pl.col("turnover_type") == "badpass").group_by("team_id").len()

    See Also:
        * `hoopR`_ -- the R loaders for the NBA release
        * `wehoop`_ -- the R loaders for the WNBA release

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    missing = [c for c in _NEEDED if c not in pbp.columns]
    if missing:
        raise ValueError(f"nba_pbp_canonical: missing column(s) {missing}")
    if not pbp.schema["team_id"].is_integer():
        raise ValueError(f"nba_pbp_canonical: team_id must be an integer column, got {pbp.schema['team_id']}")
    pbp = pbp.rechunk()  # polars 2.0 panics on a many-chunk frame (a season concat is one chunk per game)
    # 11 games of 2001 pad action_type with trailing spaces ("Foul" + 36 blanks); a WNBA 2026 timeout pads
    # its sub_type ("Coach Challenge   "), and 2011/2013 turnovers carry a sub_type of " ".
    at, st = pl.col("action_type").str.strip_chars(), pl.col("sub_type").str.strip_chars()
    named = st.fill_null("") != ""  # a blank sub_type gives no class rather than the default
    is_to = at == "Turnover"
    ast_name = pbp.select(pl.col("description").str.extract(r"\(([^()]+?) \d+ AST\)", 1))["description"]
    home_of = _home_away(pbp)

    home_score, away_score = _running_score(at)
    lineups = all(c in pbp.columns for c in (*_OFF, *_DEF))
    # the event detail the NCAA release shares with the v3 descriptors: a release built with them keeps its own,
    # an older one gets them from add_v3_descriptors (same rules, same vocabulary)
    if all(c in pbp.columns for c in _SHARED):
        shared = pbp.select(pl.col(c).cast(t) for c, t in _SHARED.items())
    else:
        # the release's flags are partial (is_field_goal an Int64 0/1): classify action_type as the v3 build does
        padded = pl.col("action_type", "sub_type").str.strip_chars()  # 2001 pads them
        # the team-row rule compares person_id as a number; a pandas or CSV round trip leaves it Float64 or text
        ids = pl.col("person_id").cast(pl.Float64, strict=False).cast(pl.Int64)
        flagged = _classify_events(pbp.drop(list(_SHARED), strict=False).with_columns(padded, ids)).with_columns(
            (pl.col("is_made_shot") | pl.col("is_missed_shot")).alias("is_field_goal")
        )
        shared = add_v3_descriptors(flagged).select(pl.col(c).cast(t) for c, t in _SHARED.items())

    out = (
        pbp.drop([c for c in (*_ADDED, *(_LINEUP_ADDED if lineups else ())) if c in pbp.columns])
        .with_row_index("__row")
        .join(home_of, on="game_id", how="left")
        .sort("__row")
        .drop("__row")
        .with_columns(
            home_score.alias("home_score"),
            away_score.alias("away_score"),
            *shared.get_columns(),
            pl.when(is_to & named).then(st.replace_strict(_TURNOVER_TYPE, default="other")).alias("turnover_type"),
            ast_name.alias("assist_player_name"),
            _assister_ids(pbp, ast_name).alias("assist_player_id"),
            _paint(pbp.columns).alias("is_paint"),
        )
    )
    if lineups:
        out = _lineup_ids(out)
    added = (*_ADDED, *(_LINEUP_ADDED if lineups else ()))
    out = out.select(*[c for c in pbp.columns if c not in added], *added)
    return _pandas_ids(out) if return_as_pandas else out


#: The possession columns :func:`nba_pbp_possession_flags` adds, in order.
_POSS_ADDED = (
    "offense_team_id",
    "defense_team_id",
    "is_transition",
    "is_garbage_time",
    "is_second_chance",
    "is_from_turnover",
)
#: The possessions columns the function reads.
_POSS_NEEDED = ("offense_team_id", "defense_team_id", "is_transition", "is_garbage_time", "period", "tov")


def _possession_cover(possessions: pl.DataFrame, number: bool) -> pl.DataFrame:
    """One row per (game_id, order_index) a possession covers, with its offense, defense and flags."""
    start, end = pl.col("start_order_index").cast(pl.Int64), pl.col("end_order_index").cast(pl.Int64)
    offense, prev = pl.col("offense_team_id").cast(pl.Int64), ["game_id", pl.col("period").cast(pl.Int64)]
    width = possessions.select((end - start).min().alias("lo"), (end - start).max().alias("hi")).row(0)
    # ponytail: real possessions cover at most 141 rows (2001); a corrupt range would expand to millions of rows
    if width[0] is not None and (width[0] < 0 or width[1] > 2000):
        raise ValueError(f"nba_pbp_possession_flags: a possession's order range is invalid (widths {width})")
    # a possession without a start has no place in its period: dropped first, so it is no other possession's previous
    # one (polars sorts a null first); one without an end keeps its place and covers no row (its null order_index)
    cover = (
        possessions.filter(start.is_not_null())
        .select(
            "game_id",
            pl.int_ranges(start, end + 1).alias("order_index"),
            pl.col("offense_team_id").cast(pl.Int64),
            pl.col("defense_team_id").cast(pl.Int64),
            pl.col("is_transition").cast(pl.Boolean),
            pl.col("is_garbage_time").cast(pl.Boolean),
            start.alias("__poss"),
            # a possession right after one that ended on the other side's turnover, in the same period, is a "from
            # turnover" one (a team does not gain the ball from its own turnover)
            # (a null period is no period: its possessions are not grouped as one, as in hoopR)
            pl.when(pl.col("period").is_not_null())
            .then(
                (pl.col("tov").cast(pl.Int64).fill_null(0) > 0).shift(1).over(prev, order_by=start)
                & (pl.col("offense_team_id").cast(pl.Int64).shift(1).over(prev, order_by=start) != offense)
            )
            .fill_null(False)
            .alias("__after_tov"),
            *([pl.col("possession_number").cast(pl.Int64).alias("__number")] if number else []),
        )
        .explode("order_index", empty_as_null=False)
        .filter(pl.col("order_index").is_not_null())
    )
    if not cover.select("game_id", "order_index").is_unique().all():
        raise ValueError("nba_pbp_possession_flags: two possessions of a game cover the same order_index")
    return cover


def _scoring_tags(out: pl.DataFrame) -> pl.DataFrame:
    """``is_second_chance`` / ``is_from_turnover`` on the offense's shots and free throws, per possession.

    An offensive rebound is a rebound by the offense, a team rebound included: the release writes those with
    ``team_id`` 0 and the side in ``location``. A rebound after a free throw that leaves the ball dead (one that is
    not the last of its trip, or is technical or flagrant) is a placeholder, not one.
    """
    sides = _home_away(out).rename({"home_team_id": "__home", "away_team_id": "__away"})
    out = out.join(sides, on="game_id", how="left", maintain_order="left")
    at = pl.col("action_type").str.strip_chars()
    covered = pl.col("offense_team_id").is_not_null()
    scoring = (
        covered
        & at.is_in(["Made Shot", "Missed Shot", "Free Throw"])
        & (pl.col("team_id") == pl.col("offense_team_id"))
    )
    sub = pl.col("sub_type").fill_null("")
    trip = sub.str.extract_groups(r"(\d+)\s+of\s+(\d+)")
    # the possession engine's rule (nba_possession_rules): a free throw leaves the ball dead unless it is the last of
    # its trip ("n of n", or a G League "Free Throw nPT") and not a flagrant one, so a technical, a clear-path one
    # with no "n of m" and a non-final one all do; a rebound after one is a placeholder, not a live rebound
    last = (trip.struct.field("1") == trip.struct.field("2")).fill_null(False) | sub.str.contains(
        r"Free Throw \d+\s*PT\b"
    )
    # a technical free throw leaves the ball with the side that had it even as the last of a numbered trip ("Free Throw
    # Technical 2 of 2", where the engine reads the rebound as live: one rebound in 1997-2026)
    dead_after = (at == "Free Throw") & (~last | sub.str.contains("(?i)flagrant|technical"))
    # judged on the last shot or free throw before the row (substitutions and fouls in between do not count)
    after_dead = (
        pl.when(at.is_in(["Made Shot", "Missed Shot", "Free Throw"]))
        .then(dead_after)
        .forward_fill()
        .over("game_id", order_by="__order")
    )
    # a team rebound carries team_id 0; its side is its location (its person_id is not always the team's id: 1997-2002
    # Charlotte team rows carry the New Orleans id), as the engine's resolve_event_team reads it
    rebounder = (
        pl.when(pl.col("team_id") != 0)
        .then(pl.col("team_id"))
        .when(pl.col("location") == "h")
        .then(pl.col("__home"))
        .when(pl.col("location") == "v")
        .then(pl.col("__away"))
    )
    oreb = ((at == "Rebound") & (rebounder == pl.col("offense_team_id")) & ~after_dead.fill_null(False)).fill_null(
        False
    )
    # materialized first: inside the per-possession window below, the game-wide look-back would run per possession
    out = out.with_columns(oreb.alias("__oreb"))
    # a rebound row is never a scoring row, so counting the row itself changes nothing
    before = pl.col("__oreb").cast(pl.Int64).cum_sum().over(["game_id", "__poss"], order_by="__order") > 0
    return out.with_columns(
        pl.when(covered).then((scoring & before).fill_null(False)).alias("is_second_chance"),
        pl.when(covered).then((scoring & (pl.col("__after_tov") == True)).fill_null(False)).alias("is_from_turnover"),
    )


def nba_pbp_possession_flags(
    pbp: pl.DataFrame, possessions: pl.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Add each row's possession offense, defense and flags from the stats.nba.com possessions release.

    The NCAA play-by-play carries its possession team, ``is_transition`` and ``is_garbage_time`` on every row;
    the NBA and WNBA releases keep them on ``{nba,wnba}_stats_possessions``. This gives each play-by-play row the
    possession whose ``start_order_index``..``end_order_index`` holds its ``order_index``. The WNBA release has no
    ``possession_number`` column, so the order range is the join for both leagues; on the NBA it agrees with
    ``possession_number`` on every row.

    The two leagues' rules differ. The NBA ``is_transition`` is a possession that starts off a made shot, a missed
    shot or a live-ball turnover, is not its period's first, and gets its first field-goal attempt within 8
    seconds; the NCAA one is a possession whose first event (a shot, a steal, the offense's drawn foul or the
    defense's foul) comes within 10 seconds of the previous one, after a possession that ended on a terminal
    event. A row no possession covers (period rows, and a few replay, substitution, timeout and foul rows) gets
    nulls.

    Args:
        pbp: ``load_nba_stats_pbp`` / ``load_wnba_stats_pbp`` rows, every row of each game: the scoring tags read the
            rebounds and free throws before each shot, so a frame of shots alone tags nothing second-chance.
        possessions: ``load_nba_stats_possessions`` / ``load_wnba_stats_possessions`` rows of the same games, from
            the same build: a pbp from one rebuild and possessions from another assign rows to the wrong possessions
            (the NBA's ``possession_number`` catches it; the WNBA has none to check).
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        ``pbp`` in its own row order with ``offense_team_id`` / ``defense_team_id`` (Int64),
        ``is_transition`` / ``is_garbage_time`` (Boolean) and the NCAA's event-level scoring tags appended:
        ``is_second_chance`` (an offense shot or free throw after a rebound by the offense earlier in the
        possession) and ``is_from_turnover`` (one in a possession that follows the other side's turnover in the same
        period).
        The possessions release's own ``is_second_chance`` is possession-level and is not the one added. A column of
        the same name is replaced, so the function can run twice.

    Raises:
        ValueError: If a column the function reads is missing, the ``game_id`` dtypes differ between the two
            frames, a possession's order range is invalid or overlaps another, or (NBA) rows fall in another
            possession's range than their own ``possession_number``, which means the frames come from different
            builds.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba import load_nba_stats_pbp, load_nba_stats_possessions, nba_pbp_possession_flags
            pbp = nba_pbp_possession_flags(load_nba_stats_pbp(2025), load_nba_stats_possessions(2025))
            pbp.filter(pl.col("is_transition") == True).group_by("offense_team_id").len()

    See Also:
        * `hoopR`_ -- the R loaders for the NBA release
        * `wehoop`_ -- the R loaders for the WNBA release

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    span = ("start_order_index", "end_order_index")
    for frame, needed, label in (
        (pbp, ("game_id", "order_index", "action_type", "team_id", "location", "sub_type"), "pbp"),
        (possessions, ("game_id", *span, *_POSS_NEEDED), "possessions"),
    ):
        missing = [c for c in needed if c not in frame.columns]
        if missing:
            raise ValueError(f"nba_pbp_possession_flags: {label} is missing column(s) {missing}")
    if pbp.schema["game_id"] != possessions.schema["game_id"]:
        raise ValueError(
            "nba_pbp_possession_flags: game_id dtypes differ, "
            f"pbp {pbp.schema['game_id']} vs possessions {possessions.schema['game_id']}"
        )
    number = "possession_number" in pbp.columns and "possession_number" in possessions.columns
    cover = _possession_cover(possessions, number)
    base = pbp.drop([c for c in _POSS_ADDED if c in pbp.columns])
    out = base.with_columns(pl.col("order_index").cast(pl.Int64).alias("__order")).join(
        cover.rename({"order_index": "__order"}), on=["game_id", "__order"], how="left", maintain_order="left"
    )
    if number:
        # NBA: both builds number their possessions, so a pbp from one rebuild and possessions from another show up
        # as rows whose range names another possession than their own possession_number
        crossed = out.filter(pl.col("__number").is_not_null() & (pl.col("__number") != pl.col("possession_number")))
        if crossed.height:
            raise ValueError(
                f"nba_pbp_possession_flags: {crossed.height} rows fall in another possession's order range than "
                "their possession_number; pbp and possessions look like different builds"
            )
    out = _scoring_tags(out).drop(
        "__order", "__number", "__poss", "__after_tov", "__home", "__away", "__oreb", strict=False
    )
    return _pandas_ids(out) if return_as_pandas else out


#: The possessions columns :func:`nba_possessions_canonical` reads.
_PC_NEEDED = (
    "game_id",
    "period",
    "start_order_index",
    "end_order_index",
    "start_seconds_remaining",
    "end_seconds_remaining",
)
#: Columns the NBA possessions release has and an older WNBA one lacks: added as typed nulls where missing.
_PC_FILL = {"seconds_to_first_shot": pl.Float64(), "is_transition": pl.Boolean(), "is_garbage_time": pl.Boolean()}
_PC_OFF = tuple(f"off_player_{n}" for n in range(1, 6))
_PC_DEF = tuple(f"def_player_{n}" for n in range(1, 6))
#: The columns it adds, in order, under the names :func:`~sportsdataverse.mbb.ncaa_possessions_canonical` gives the
#: NCAA release (the off/def ids only when the possessions carry the release's slots).
_PC_ADDED = (
    "home_team_id",
    "away_team_id",
    "is_home_offense",
    "start_score_off",
    "start_score_def",
    "duration_seconds",
    "is_assisted",
    "first_shot_type",
)
_PC_LINEUP = (
    *(f"off_player_{n}_id" for n in range(1, 6)),
    *(f"def_player_{n}_id" for n in range(1, 6)),
)


def _shot_class() -> pl.Expr:
    """A field-goal attempt's ``sub_type`` in the classes the current NCAA release gives ``first_shot_type``.

    As its page format does from 2025 (``_V2_EVENT_MAP`` in :mod:`~sportsdataverse.mbb.mbb_ncaa_game_pbp`): every
    alley-oop and tip dunk is a ``Dunk``, a tip layup (``Tip Shot`` to 2016) a ``Layup``, so its older ``Tip In``
    class never occurs. Null on other rows, a ``Heave`` (the team attempt from 2025-26, outside the release's
    ``fg3a``) among them.
    """
    kind = pl.col("sub_type").str.to_lowercase()
    attempt = pl.col("action_type").str.strip_chars().is_in(["Made Shot", "Missed Shot"]).fill_null(False)
    value = pl.col("shot_value").cast(pl.Float64, strict=False)
    return (
        pl.when(attempt == False)
        .then(None)
        .when(kind.str.contains("dunk|alley oop"))
        .then(pl.lit("Dunk"))
        .when(kind.str.contains("hook"))
        .then(pl.lit("Hook"))
        .when(kind.str.contains("layup|finger roll|tip"))  # a "Tip Shot" (to 2016) is the NCAA's tip-in layup
        .then(pl.lit("Layup"))
        .when(value == 3)
        .then(pl.lit("Three Point Jumper"))
        .when(value == 2)
        .then(pl.lit("Two Point Jumper"))
    )


def _possession_context(
    possessions: pl.DataFrame, pbp: pl.DataFrame
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Per possession start, the score before its first row and whether a basket was assisted; per game, its teams;
    per period, its opening clock."""
    # only the columns nba_pbp_canonical reads: the lineup ids and the rest of the pbp are not needed here
    rows = nba_pbp_canonical(pbp.select(_NEEDED)).select(
        "game_id",
        pl.col("order_index").cast(pl.Int64),
        "team_id",
        "home_team_id",
        "away_team_id",
        # the score after the row before: the score before this one
        *(
            pl.col(c)
            .shift(1)
            .over("game_id", order_by=pl.col("order_index").cast(pl.Int64))
            .fill_null(0)
            .alias(f"__{c}")
            for c in ("home_score", "away_score")
        ),
        ((pl.col("action_type").str.strip_chars() == "Made Shot") & pl.col("assist_player_name").is_not_null()).alias(
            "__assisted"
        ),
        _shot_class().alias("__shot"),
    )
    start, end = pl.col("start_order_index").cast(pl.Int64), pl.col("end_order_index").cast(pl.Int64)
    cover = (
        possessions.filter(start.is_not_null() & end.is_not_null())
        .select(
            "game_id",
            start.alias("__poss"),
            pl.col("offense_team_id").cast(pl.Int64).alias("__offense"),
            pl.int_ranges(start, end + 1).alias("order_index"),
        )
        .explode("order_index", empty_as_null=False)
    )
    if not cover.select("game_id", "order_index").is_unique().all():
        raise ValueError("nba_possessions_canonical: two possessions of a game cover the same order_index")
    joined = cover.join(rows, on=["game_id", "order_index"], how="inner")
    return (
        joined.group_by("game_id", "__poss").agg(
            pl.col("__home_score").sort_by("order_index").first().alias("__h0"),
            pl.col("__away_score").sort_by("order_index").first().alias("__a0"),
            (pl.col("__assisted") & (pl.col("team_id") == pl.col("__offense"))).any().alias("is_assisted"),
            # the offense's first field-goal attempt, in the NCAA release's classes. The offense's only (the NCAA
            # counts any attempt in its possession, which is the offense's): an NBA range can run one row onto the
            # defense's next shot (1 possession of NBA 2026, 0022500944)
            pl.when(pl.col("team_id") == pl.col("__offense"))
            .then(pl.col("__shot"))
            .sort_by("order_index")
            .drop_nulls()
            .first()
            .alias("first_shot_type"),
        ),
        rows.group_by("game_id").agg(pl.col("home_team_id", "away_team_id").drop_nulls().first()),
        (
            # each period's opening clock, from its rows (12:00 on the period row): a period's first possession runs
            # from it, though its first row can come later
            pbp.group_by("game_id", pl.col("period").cast(pl.Int64).alias("__period")).agg(
                pl.col("seconds_remaining").cast(pl.Float64).max().alias("__open")
            )
        ),
    )


def _possession_view(lineups: bool) -> list[pl.Expr]:
    """The canonical columns read from a (prefixed) possessions row joined to its pbp context."""
    offense = pl.col("__in_offense_team_id").cast(pl.Int64)
    # the side either team id decides; null only when neither does
    home_off = pl.when(offense == pl.col("home_team_id")).then(True).when(offense == pl.col("away_team_id")).then(False)
    period = [pl.col("__in_game_id"), pl.col("__in_period").cast(pl.Int64)]
    return [
        home_off.alias("is_home_offense"),
        # null where the side is unknown, never the other side's score
        pl.when(home_off == True)
        .then(pl.col("__h0"))
        .when(home_off == False)
        .then(pl.col("__a0"))
        .alias("start_score_off"),
        pl.when(home_off == True)
        .then(pl.col("__a0"))
        .when(home_off == False)
        .then(pl.col("__h0"))
        .alias("start_score_def"),
        # from the change of possession, the previous possession's end (the period's start for its first), as
        # the NCAA's last_event_time: start_seconds_remaining is the first row's clock, which can come later
        # a possession without a start has none, and is no possession's previous one (polars sorts it first)
        pl.when(pl.col("__poss").is_not_null())
        .then(
            pl.coalesce(
                pl.when(pl.col("__poss").is_not_null())
                .then(pl.col("__in_end_seconds_remaining"))
                .shift(1)
                .over(period, order_by="__poss"),
                pl.col("__open"),
            )
            - pl.col("__in_end_seconds_remaining")
        )
        .alias("duration_seconds"),
        *([pl.col(f"__in_{c}").cast(pl.Int64).alias(f"{c}_id") for c in (*_PC_OFF, *_PC_DEF)] if lineups else []),
    ]


def nba_possessions_canonical(
    possessions: pl.DataFrame, pbp: pl.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Add the NCAA possessions view's remaining columns to ``{nba,wnba}_stats_possessions`` rows.

    The NBA and WNBA possessions releases already carry most of the canonical possession columns (offense and
    defense ids, the order range and clock, the offense's box, ``is_second_chance``, ``number_in_period``).
    :func:`~sportsdataverse.mbb.ncaa_possessions_canonical` gives the NCAA release the same names; this adds the
    rest, so one consumer reads all four leagues under one set of names: ``home_team_id`` / ``away_team_id`` and
    ``is_home_offense``; ``start_score_off`` / ``start_score_def``, each side's score before the possession's first
    row (the release's running score, carried forward by :func:`nba_pbp_canonical`); ``duration_seconds``, the clock
    from the change of possession (the previous possession's end, or the period's start for its first) to its end,
    as the NCAA's ``last_event_time`` (``start_seconds_remaining`` is the first row's clock, which can come later);
    ``is_assisted``, a basket by the offense with an assister; ``first_shot_type``, the offense's first field-goal
    attempt in the classes the current NCAA release uses (``Three Point Jumper``, ``Two Point Jumper``, ``Layup``,
    ``Dunk``, ``Hook``: an alley-oop is a ``Dunk``, a tip-in a ``Layup``; a ``Heave``, as in the release's ``fg3a``,
    and a jumper without a ``shot_value`` are not counted; null without one); and, when the
    possessions carry the release's ``off_player_n`` / ``def_player_n`` slots, ``off_player_n_id`` /
    ``def_player_n_id`` under the NCAA names. Possessions without ``seconds_to_first_shot``, ``is_transition`` or
    ``is_garbage_time`` (a WNBA release before its pace flags) get them as typed nulls.

    What differs between the leagues: the player ids keep each league's dtype (Int64 stats ids here, String
    stats.ncaa.org ids in the NCAA view), so a cross-league concat casts them first. ``is_second_chance`` is the
    release's own flag, which also requires the offensive rebound to extend the possession: it is False on a few
    possessions with ``oreb > 0`` (777 in NBA 2026, 4% in WNBA 1997), where the NCAA view's ``oreb > 0`` is True.
    The WNBA 1997-2002 releases count some missed free throws in ``ftm``, so ``points`` (the release's, the right
    one) is below ``2 * fg2m + 3 * fg3m + ftm`` on about 7% of those possessions.

    Args:
        possessions: ``load_nba_stats_possessions`` / ``load_wnba_stats_possessions`` rows.
        pbp: ``load_nba_stats_pbp`` / ``load_wnba_stats_pbp`` rows of the same games and build, every row of each
            game: the order range joins the two, as in :func:`nba_pbp_possession_flags`.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        ``possessions`` in its own row order with the columns appended; a column of the same name is replaced. A
        possession whose range holds no pbp row has null scores, ``is_assisted`` and ``first_shot_type``; one whose
        side the game's ``location`` cannot decide has null ``is_home_offense`` and scores.

    Raises:
        ValueError: If a column either function reads is missing, the ``game_id`` dtypes differ, or two possessions of
            a game cover the same pbp row.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba import load_nba_stats_pbp, load_nba_stats_possessions, nba_possessions_canonical
            poss = nba_possessions_canonical(load_nba_stats_possessions(2025), load_nba_stats_pbp(2025))
            poss.group_by("is_home_offense").agg(pl.col("points").mean())

    See Also:
        * `hoopR`_ -- the R loaders for the NBA release
        * `wehoop`_ -- the R loaders for the WNBA release

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    missing = [c for c in (*_PC_NEEDED, "offense_team_id") if c not in possessions.columns]
    if missing:
        raise ValueError(f"nba_possessions_canonical: possessions is missing column(s) {missing}")
    pbp_missing = [c for c in (*_NEEDED, "period", "seconds_remaining") if c not in pbp.columns]
    if pbp_missing:
        raise ValueError(f"nba_possessions_canonical: pbp is missing column(s) {pbp_missing}")
    if possessions.schema["game_id"] != pbp.schema["game_id"]:
        raise ValueError(
            "nba_possessions_canonical: game_id dtypes differ, "
            f"possessions {possessions.schema['game_id']} vs pbp {pbp.schema['game_id']}"
        )
    possessions, pbp = possessions.rechunk(), pbp.rechunk()  # polars 2.0 panics on many-chunk frames
    lineups = all(c in possessions.columns for c in (*_PC_OFF, *_PC_DEF))
    added = (*_PC_ADDED, *(_PC_LINEUP if lineups else ()))
    ctx, teams, opens = _possession_context(possessions, pbp)
    out = (
        possessions.drop([c for c in added if c in possessions.columns])
        .select(pl.all().name.prefix("__in_"))  # an input column named like a helper one cannot collide
        .with_columns(
            pl.col("__in_start_order_index").cast(pl.Int64).alias("__poss"), pl.col("__in_game_id").alias("game_id")
        )
        .join(ctx, on=["game_id", "__poss"], how="left", maintain_order="left")
        .join(teams, on="game_id", how="left", maintain_order="left")
        .with_columns(pl.col("__in_period").cast(pl.Int64).alias("__period"))
        .join(opens, on=["game_id", "__period"], how="left", maintain_order="left")
        .with_columns(_possession_view(lineups))
    )
    fill = [pl.lit(None, dtype).alias(c) for c, dtype in _PC_FILL.items() if c not in possessions.columns]
    out = out.select(*[pl.col(f"__in_{c}").alias(c) for c in possessions.columns if c not in added], *fill, *added)
    return _pandas_ids(out) if return_as_pandas else out
