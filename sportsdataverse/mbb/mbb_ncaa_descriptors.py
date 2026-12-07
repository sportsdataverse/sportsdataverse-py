"""The shared play descriptor columns, read from stats.ncaa.org pbp (MBB and WBB).

Applied by :func:`~sportsdataverse.mbb.mbb_ncaa_game_pbp.parse_ncaa_bb_game_pbp` after the LiveStats
qualifiers. The columns, names, dtypes and values are the ESPN ones
(:data:`sportsdataverse._basketball_pbp_flags.DESCRIPTOR_SCHEMA`), so one vocabulary spans every
basketball pbp release; :data:`NCAA_EXTRA_SCHEMA` adds the two NCAA-only foul details.

The event flags come from bigballR's ``event_type``, so they hold on both page formats. The rest
come from the V2 (LiveStats) tokens, e.g. ``Jo Doe, 2pt drivinglayup blocked;  missed`` or
``Jo Doe, foul personal shooting;2freethrow;``, and are null on a V1 row (``DOE,JO made Layup``),
which carries none: there a token-read detail is null where the ESPN college adapter, which reads
free text, says False. A game whose page bigballR cannot split (most 2009-10 pages read
``First Last made Layup``, leaving the name inside ``event_type``) gets every descriptor null.

The steal and the block are their own rows, each paired with at most one turnover or shot, in the
same period and at most 24 s apart. A V2 shot names its block (``blocked``); a V1 block is the next
shot-or-block row, the other team's. A turnover is live when the next steal-or-turnover row is the
other team's steal, or when the previous one is the other team's steal at most 3 s earlier that no
earlier turnover took (a V1 page sometimes logs the steal 1-2 s before its turnover). The links read the row order within
each game.

NCAA-only values: ``turnover_type_std`` ``dribbling`` (the vendor does not split double dribble,
discontinued dribble and palming) and ``foul_class`` ``intentional`` (WBB; not counted as flagrant).
``violation_type`` is always null: stats.ncaa.org logs violations as turnovers.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse._basketball_pbp_flags import DESCRIPTOR_SCHEMA
from sportsdataverse._basketball_possession_context import NCAA_CONTEXT_SCHEMA, ncaa_possession_context
from sportsdataverse.mbb.mbb_ncaa_qualifiers import _QUALIFIER_SCHEMA, _add_qualifiers

__all__ = [
    "NCAA_DESCRIPTOR_SCHEMA",
    "NCAA_EXTRA_SCHEMA",
    "NCAA_PBP_ADDED_SCHEMA",
    "add_ncaa_descriptors",
    "add_ncaa_pbp_columns",
]

#: NCAA-only: a one-and-one foul, and the technical's class, lower-cased: the word after the technical
#: (``classa``, ``classb``, ``administrative``, ``contactdeadball``, ``benchclassb``, ``coachclassb``, and in
#: WBB ``direct``, ``coachindirect``, ``delaycourt...``, ``toomanyplayers``).
NCAA_EXTRA_SCHEMA: dict[str, pl.DataType] = {"is_one_and_one": pl.Boolean(), "foul_tech_class": pl.String()}
#: Every column :func:`add_ncaa_descriptors` appends, in order.
NCAA_DESCRIPTOR_SCHEMA: dict[str, pl.DataType] = {**DESCRIPTOR_SCHEMA, **NCAA_EXTRA_SCHEMA}
#: every column ``parse_ncaa_bb_game_pbp`` adds after the qualifiers: the descriptors, then the possession context
NCAA_PBP_ADDED_SCHEMA: dict[str, pl.DataType] = {**NCAA_DESCRIPTOR_SCHEMA, **NCAA_CONTEXT_SCHEMA}

_FG_TYPES = ("Two Point Jumper", "Three Point Jumper", "Layup", "Dunk", "Hook", "Tip In")
_FAMILY = {"Layup": "layup", "Dunk": "dunk", "Hook": "hook", "Tip In": "tip"}
#: shot modifier -> its LiveStats shot token; the modifiers with no token are False on a V2 row
_MODIFIER_TOKENS = {
    "is_driving": "driving",
    "is_pullup": "pullup",
    "is_step_back": "stepback",
    "is_floater": "floating",
    "is_turnaround": "turnaround",
    "is_alley_oop": "alleyoop",
    "is_tip": "tipin",
}
#: foul class, first match wins, over the tokens after ``foul``
_FOUL_CLASS = (
    (r"\bflagrant2\b", "flagrant_2"),
    (r"\bflagrant1\b", "flagrant_1"),
    (r"(?i)technical\b|\bunsportsmanlike\b", "technical"),  # WBB "foul unsportsmanlike"
    (r"\bshooting\b", "shooting"),
    (r"\blooseball\b", "loose_ball"),
    (r"\bdouble\b", "double_personal"),
    (r"\bintentional\b", "intentional"),  # WBB
    (r"^foul offensive\b", "offensive"),
    (r"^foul personal\b", "personal"),
)
_TURNOVER_TYPE = {
    "badpass": "bad_pass",
    "lostball": "lost_ball",
    "offensive": "offensive_foul",
    "travel": "traveling",
    "outofbounds": "out_of_bounds",
    "shotclock": "shot_clock",
    "dribbling": "dribbling",
    "10sec": "ten_seconds",
    "5sec": "five_seconds",
    "3sec": "three_seconds",
    "offensivegoaltending": "offensive_goaltending",
    "laneviolation": "lane_violation",
    "other": "unspecified",
}


#: bigballR's unsplit 2009-10 layout leaves the name in ``event_type`` ("Rick Jackson made Layup",
#: "Tim Ambrose Turnover"); one such row marks the game, whatever bare team rows it also carries
_UNSPLIT = (
    r"^.+ (?:made|missed) "
    r"|^.+ (?:Turnover|Steal|Blocked Shot|Commits Foul|Enters Game|Leaves Game|Assist|Defensive Rebound|Offensive Rebound)$"
)
_NEEDED = ("game_id", "period", "game_seconds", "event_team", "event_type", "event_result", "event_description")
_LINK_GAP = 24
#: Boolean shot descriptors stats.ncaa.org has no token for
_NO_TOKEN = ("is_fadeaway", "is_running", "is_cutting", "is_putback_type", "is_bank", "is_reverse", "is_finger_roll")
_CLOCK = ["game_id", "game_seconds"]


def _tokens(desc: pl.Expr) -> pl.Expr:
    """The LiveStats tokens: what follows the last ", " once the " - Name, assist" tail is cut.

    A name may hold a comma, in front ("Curtis Williams Jr., 3pt ...") or in the assist tail
    ("- Curtis Williams Jr., assist").
    """
    return desc.str.replace(r" - .*, assist;?\s*$", "").str.replace(r"^.*, ", "")


def _first_match(col: pl.Expr, table: tuple[tuple[str, str], ...]) -> pl.Expr:
    """The label of the first pattern in ``table`` that ``col`` contains, else null."""
    out = pl.lit(None, dtype=pl.String)
    for pattern, label in reversed(table):
        out = pl.when(col.str.contains(pattern)).then(pl.lit(label)).otherwise(out)
    return out


def _on(kind: str, expr: pl.Expr) -> pl.Expr:
    """``expr`` on a V2 row of play ``kind``; null on a V1 row of that kind (no tokens); False off it."""
    return pl.when(pl.col(kind)).then(pl.when(pl.col("_v2")).then(expr)).otherwise(False)


def _event_flags(et: pl.Expr) -> list[pl.Expr]:
    """The event Booleans, from bigballR's ``event_type`` (both page formats)."""
    fga = et.is_in(_FG_TYPES)
    res = pl.col("event_result")
    return [
        fga.alias("is_field_goal"),
        (fga & (res == "made")).alias("is_made_shot"),
        (fga & (res == "missed")).alias("is_missed_shot"),
        (et == "Free Throw").alias("is_free_throw"),
        et.str.ends_with("Rebound").alias("is_rebound"),
        (et == "Turnover").alias("is_turnover"),
        # a head coach's challenge of a foul call is typed "Commits Foul" but is no foul
        ((et == "Commits Foul") & ~pl.col("_b").str.contains("headcoachchallenge")).alias("is_foul"),
        et.is_in(("Enters Game", "Leaves Game")).alias("is_substitution"),
        # a block that ends in a held ball ("Team, jumpball blocktieup") is typed "Blocked Shot"
        (et.str.contains("(?i)jumpball") | pl.col("_b").str.contains("blocktieup")).alias("is_jump_ball"),
        et.str.ends_with("Timeout").alias("is_timeout"),  # V1: "30 Second", "Media", "media", "Team" Timeout
        (et == "Steal").alias("is_steal"),
        ((et == "Blocked Shot") & ~pl.col("_b").str.contains("blocktieup")).alias("is_block"),
    ]


def _shot_foul_flags(b: pl.Expr, et: pl.Expr) -> list[pl.Expr]:
    """Shot family and modifiers, ``is_assisted``, ``foul_class`` and the NCAA foul extras."""
    fga, foul = pl.col("is_field_goal"), pl.col("is_foul")
    family = (
        pl.when(et.str.contains("Jumper"))
        .then(pl.lit("jump_shot"))
        .when(b.str.contains("tipinlayup"))  # a tip-in dunk stays a dunk, with is_tip
        .then(pl.lit("tip"))
        .otherwise(et.replace_strict(_FAMILY, default=None, return_dtype=pl.String))
    )
    tech_class = b.str.extract(r"(?i)\bfoul [a-z]*technical ([a-z]+)", 1).str.to_lowercase()
    return [
        pl.when(fga).then(family).alias("shot_family"),
        *(_on("is_field_goal", b.str.contains(tok, literal=True)).alias(c) for c, tok in _MODIFIER_TOKENS.items()),
        *(_on("is_field_goal", pl.lit(False)).alias(c) for c in _NO_TOKEN),
        (pl.col("is_made_shot") & pl.col("player_2").is_not_null()).alias("is_assisted"),
        pl.when(foul & pl.col("_v2"))
        .then(_first_match(b.str.replace(r"^.*?\bfoul ", "foul "), _FOUL_CLASS))
        .alias("foul_class"),
        _on("is_foul", b.str.contains("oneandone", literal=True)).alias("is_one_and_one"),
        pl.when(foul & ~tech_class.str.starts_with("flagrant")).then(tech_class).alias("foul_tech_class"),
    ]


def _other_flags(b: pl.Expr, et: pl.Expr) -> list[pl.Expr]:
    """Free throws, turnovers, timeouts, challenges, rebounds and team plays."""
    ftr, tov, reb = pl.col("is_free_throw"), pl.col("is_turnover"), pl.col("is_rebound")
    chall = b.str.contains("headcoachchallenge")
    team = pl.col("player_1").fill_null("").str.strip_chars().str.starts_with("TEAM") | b.str.contains(r"\bteam\b")
    tov_type = b.str.extract(r"\bturnover ([a-z0-9]+)", 1).replace_strict(_TURNOVER_TYPE, default=None)
    return [
        pl.when(ftr).then(b.str.extract(r"\b(\d)of\d\b", 1).cast(pl.Int32)).alias("ft_number"),
        pl.when(ftr).then(b.str.extract(r"\b\dof(\d)\b", 1).cast(pl.Int32)).alias("ft_attempts"),
        # null on a V1 turnover, which names no type; "unspecified" where the vendor says "other"
        pl.when(tov & pl.col("_v2")).then(pl.coalesce(tov_type, pl.lit("unspecified"))).alias("turnover_type_std"),
        (tov & team).alias("is_team_turnover"),
        pl.lit(None, dtype=pl.String).alias("violation_type"),
        pl.when(pl.col("is_timeout") == True)
        .then(
            pl.coalesce(
                b.str.extract(r"\btimeout (short|full)\b", 1),
                pl.when(et.str.contains("(?i)^media")).then(pl.lit("official")),
                pl.when(b.str.contains(r"\d+ Second Timeout")).then(pl.lit("short")),
            )
        )
        .alias("timeout_type"),
        pl.when(chall)
        .then(
            pl.when(b.str.contains(r"\baccepted\b"))
            .then(pl.lit("overturned"))
            .when(b.str.contains(r"\brejected\b"))
            .then(pl.lit("stands"))
        )
        .alias("challenge_outcome"),
        pl.lit(False).alias("is_ref_review"),
        pl.when(~chall).then(False).alias("challenge_timeout_retained"),
        # a deadball rebound names its side only in a V2 token
        pl.when(et == "Deadball Rebound")
        .then(pl.when(pl.col("_v2")).then(b.str.contains("offensivedeadball")))
        .otherwise(et == "Offensive Rebound")
        .alias("is_offensive_rebound"),
        (et == "Deadball Rebound").alias("is_deadball_rebound"),
        ((reb | tov | pl.col("is_field_goal") | ftr) & team).alias("is_team_play"),
    ]


def _class_flags() -> list[pl.Expr]:
    """The foul-class Booleans: null on a foul whose class is unknown (V1), False off fouls."""
    cls = pl.col("foul_class")

    def flag(*classes: str) -> pl.Expr:
        return pl.when(pl.col("is_foul")).then(pl.when(cls.is_not_null()).then(cls.is_in(classes))).otherwise(False)

    return [
        flag("shooting").alias("is_shooting_foul"),
        flag("offensive").alias("is_offensive_foul"),
        flag("flagrant_1", "flagrant_2").alias("is_flagrant"),
        flag("technical").alias("is_technical"),
        flag("take").alias("is_take_foul"),  # stats.ncaa.org has no take foul
        flag("loose_ball").alias("is_looseball_foul"),
    ]


def _pair(kind: str, among: str, step: int) -> dict[str, pl.Expr]:
    """The game's previous (``step`` 1) or next (``step`` -1) ``kind``-or-``among`` row, column by column."""
    mask = pl.col(kind) | pl.col(among)

    def near(col: str) -> pl.Expr:
        shifted = pl.when(mask).then(pl.col(col)).shift(step)
        return (shifted.backward_fill() if step < 0 else shifted.forward_fill()).over("game_id")

    return {c: near(c) for c in (kind, among, "event_team", "period", "game_seconds")}


def _linked(kind: str, among: str, step: int, max_gap: int = _LINK_GAP) -> pl.Expr:
    """True where that neighbouring row is the other team's ``kind``, in the period, at most 24 s away."""
    n = _pair(kind, among, step)
    gap = (n["game_seconds"] - pl.col("game_seconds")) * -step
    ok = n[kind] & (n["event_team"] != pl.col("event_team")) & (n["period"] == pl.col("period"))
    return (ok & gap.is_between(0, max_gap)).fill_null(False)


def _steal_taken() -> pl.Expr:
    """True where the previous steal-or-turnover row is a steal an earlier turnover already links to."""
    taken = pl.col("is_steal") & _linked("is_turnover", "is_steal", 1)
    mask = pl.col("is_steal") | pl.col("is_turnover")
    return pl.when(mask).then(taken).shift(1).forward_fill().over("game_id").fill_null(False)


def _linked_flags() -> list[pl.Expr]:
    """``ft_kind`` (the foul sharing the free throw's clock), ``is_blocked`` and ``is_live_ball_turnover``."""
    cls = pl.col("foul_class")
    return [
        pl.when(pl.col("is_free_throw"))
        .then(
            pl.when(cls.is_in(("flagrant_1", "flagrant_2")).any().over(_CLOCK))
            .then(pl.lit("flagrant"))
            .when((cls == "technical").any().over(_CLOCK))
            .then(pl.lit("technical"))
            .when(pl.col("_v2"))
            .then(pl.lit("regular"))
        )
        .alias("ft_kind"),
        # V2 names the block on the shot itself; V1 logs the block row just after the shot
        (
            pl.col("is_missed_shot")
            & pl.when(pl.col("_v2"))
            .then(pl.col("_b").str.contains(r"\bblocked\b"))
            .otherwise(_linked("is_block", "is_field_goal", -1))
        ).alias("is_blocked"),
        (
            pl.col("is_turnover")
            & (
                _linked("is_steal", "is_turnover", -1)
                | (_linked("is_steal", "is_turnover", 1, max_gap=3) & ~_steal_taken())
            )
        ).alias("is_live_ball_turnover"),
    ]


def add_ncaa_descriptors(pbp: pl.DataFrame) -> pl.DataFrame:
    """Append the :data:`NCAA_DESCRIPTOR_SCHEMA` columns to stats.ncaa.org pbp (one game or a season).

    Args:
        pbp: ``parse_ncaa_bb_game_pbp`` rows, one game or several, each game's rows in play order:
            ``game_id``, ``period``, ``game_seconds``, ``event_team``, ``event_type``, ``event_result``
            and ``event_description``; ``player_1`` / ``player_2`` (bigballR's assister) when present.
            Descriptor columns already on ``pbp`` are replaced.

    Returns:
        ``pbp`` with the columns appended in :data:`NCAA_DESCRIPTOR_SCHEMA` order and dtypes; an empty
        frame gets them typed and empty. A Boolean is False where it does not apply and null where the
        row cannot say: the token-read details on a V1 row. ``ft_kind`` is ``technical`` / ``flagrant``
        for a free throw sharing its clock reading with such a foul (the parser's ``fix_technicals``
        rule), so a shooting foul's free throws at that reading read the same.

    Raises:
        ValueError: When a non-empty ``pbp`` lacks one of the needed columns.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_descriptors import add_ncaa_descriptors
            df = add_ncaa_descriptors(pbp)  # parse_ncaa_bb_game_pbp already applies it
            print(df.filter(pl.col("is_live_ball_turnover") == True).height)

        See Also:
            * `hoopR`_ -- men's college basketball companion (R)
            * `wehoop`_ -- women's college basketball companion (R)

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    pbp = pbp.drop(list(NCAA_DESCRIPTOR_SCHEMA), strict=False)
    if pbp.is_empty():
        return pbp.with_columns(pl.lit(None, dtype=t).alias(c) for c, t in NCAA_DESCRIPTOR_SCHEMA.items())
    missing = [c for c in _NEEDED if c not in pbp.columns]
    if missing:
        raise ValueError(f"add_ncaa_descriptors: missing column(s) {missing}")
    pbp_in = pbp.columns
    pbp = pbp.with_columns(pl.lit(None, dtype=pl.String).alias(c) for c in ("player_1", "player_2") if c not in pbp_in)
    desc = pl.col("event_description").fill_null("")
    et = pl.col("event_type").fill_null("")
    out = (
        pbp.with_columns(
            desc.str.contains(r", [a-z0-9]").alias("_v2"),
            _tokens(desc).alias("_b"),
        )
        .with_columns(_event_flags(et))
        .with_columns(_shot_foul_flags(pl.col("_b"), et) + _other_flags(pl.col("_b"), et))
        .with_columns(_class_flags() + _linked_flags())
    )
    split = ~et.str.contains(_UNSPLIT).any().over("game_id")  # False on an unsplit 2009-10 page
    return out.with_columns(pl.when(split).then(pl.col(c)).cast(t) for c, t in NCAA_DESCRIPTOR_SCHEMA.items()).select(
        [*pbp_in, *NCAA_DESCRIPTOR_SCHEMA]
    )


def add_ncaa_pbp_columns(pbp: pl.DataFrame, *, shot_clock: float | None = None) -> pl.DataFrame:
    """:data:`NCAA_PBP_ADDED_SCHEMA` on ``parse_ncaa_bb_game_pbp`` rows: the descriptors, then the context.

    :func:`add_ncaa_descriptors`, then
    :func:`~sportsdataverse._basketball_possession_context.ncaa_possession_context` (possession start type,
    ATO, seconds into the possession, putback, and-one, free-throw trips, end-of-period heave, clutch, team fouls,
    foul to give, intentional foul), and the ``in_penalty`` qualifier filled in place.

    Args:
        pbp: One or more games of ``parse_ncaa_bb_game_pbp`` rows, in play order. Rows parsed before the
            LiveStats qualifier columns existed (no ``points_in_paint``, ``foul_subtype``, ...) get those
            first, read from ``event_description``, so a data build can run this on any season's parsed rows.
        shot_clock: The shot clock in seconds, for ``is_foul_to_give``. A men's build passes
            ``mens_college_shot_clock(season)`` (35 through 2014-15), from
            :mod:`~sportsdataverse._basketball_game_state`; ``None`` reads 30.

    Returns:
        ``pbp`` with the columns appended (replaced when already there).

    Raises:
        ValueError: When ``pbp`` lacks a column the context rules read.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp
            from sportsdataverse.mbb.mbb_ncaa_descriptors import add_ncaa_pbp_columns
            pbp = add_ncaa_pbp_columns(parse_ncaa_bb_game_pbp(html, "6616256"))
            print(pbp["possession_start_type"].value_counts())

        Free-throw trips::

            pbp.filter(pl.col("ft_trip_id").is_not_null()).group_by("ft_trip_kind").len()

        See Also:
            * `hoopR`_ -- men's basketball in R
            * `wehoop`_ -- women's basketball in R

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    # rows parsed before the qualifier columns existed (a data build's older parsed JSON) get them first
    if any(c not in pbp.columns for c in _QUALIFIER_SCHEMA):
        pbp = _add_qualifiers(pbp)
    return ncaa_possession_context(add_ncaa_descriptors(pbp), shot_clock=shot_clock)
