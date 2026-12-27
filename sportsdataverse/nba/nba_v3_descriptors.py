"""The shared play descriptor columns, read from stats.nba.com ``playbyplayv3`` (NBA, WNBA, G League).

Applied by :func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload` after the event order.
The names and dtypes are the ESPN ones
(:data:`sportsdataverse._basketball_pbp_flags.DESCRIPTOR_SCHEMA`), and the shot, foul and turnover
labels come from the same pattern tables, so one vocabulary spans every basketball pbp release. v3 adds
values ESPN does not send: ``timeout_type`` ``challenge``, ``violation_type`` ``jump_ball`` and
``double_lane``, and a coach's challenge leaves ``challenge_timeout_retained`` null (v3 does not say).
The v3 frame already carries ten of those columns
(``is_made_shot`` ... ``is_timeout`` and ``is_field_goal``, which v3 ships as a 0/1 Int64), so only the
others are appended, plus :data:`V3_EXTRA_SCHEMA`: the counters the v3 description carries.

The detail comes from ``sub_type`` (``Driving Floating Bank Jump Shot``, ``Personal Take``, ``Out of
Bounds - Bad Pass Turnover``, ``Free Throw Flagrant 1 of 2``, ``Coach Challenge Overturn Ruling``) and
``description`` (``Fears P.FOUL (P1.T4) (B.Taylor)``, ``Fall REBOUND (Off:2 Def:0)``, ``Clippers Timeout:
Regular (Reg.5 Short 0)``). A steal and a block are their own rows (an empty ``action_type``, ``X STEAL
(3 STL)``), each right after its turnover or missed shot in the event order. A rebound is offensive when
it goes to the team of the last missed shot or free throw, and dead-ball when that miss is a free throw
that is not the trip's last. The two are independent, as in the NCAA's ``offensivedeadball`` /
``defensivedeadball``: the dead-ball board after a shooter's non-final miss is his team's, so offensive too
(ESPN's ``Deadball Team Rebound`` text never says offensive, so its flag is False there). A block of a heave
is not linked: v3 types a heave ``Heave``, not a missed shot.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse._basketball_pbp_flags import (
    _FOUL_CLASS,
    _MODIFIERS,
    _SHOT_FAMILY,
    _TURNOVER_TYPE,
    DESCRIPTOR_SCHEMA,
    _first_match,
)

__all__ = ["V3_DESCRIPTOR_SCHEMA", "V3_EXTRA_SCHEMA", "add_v3_descriptors"]

#: The descriptor columns the v3 frame already carries (``enhanced_pbp_from_payload``'s event flags).
_IN_V3 = (
    "is_field_goal",
    "is_made_shot",
    "is_missed_shot",
    "is_free_throw",
    "is_rebound",
    "is_turnover",
    "is_foul",
    "is_substitution",
    "is_jump_ball",
    "is_timeout",
)
#: The counters a v3 description carries: a foul's ``(P4.T3)`` / ``(P2.PN)``, a foul's or violation's
#: official, a make's
#: ``(Miller 3 AST)``, a timeout's ``(Full 6 Short 0)`` / ``(Reg.5 Short 0)``, a jump ball's ``Tip to X``.
V3_EXTRA_SCHEMA: dict[str, pl.DataType] = {
    "player_fouls": pl.Int32(),
    "team_fouls_period": pl.Int32(),
    "in_penalty": pl.Boolean(),
    "official_name": pl.String(),
    "assist_player_name": pl.String(),
    "timeouts_remaining_full": pl.Int32(),
    "timeouts_remaining_short": pl.Int32(),
    "jump_ball_recoverer_name": pl.String(),
}
#: Every column :func:`add_v3_descriptors` appends, in order.
V3_DESCRIPTOR_SCHEMA: dict[str, pl.DataType] = {
    **{c: t for c, t in DESCRIPTOR_SCHEMA.items() if c not in _IN_V3},
    **V3_EXTRA_SCHEMA,
}
_NEEDED = ("game_id", "order_index", "action_type", "person_id", "team_id")
#: read when present; a payload without them (no ``subType``) reads as empty text
_OPTIONAL = ("sub_type", "description")
# Exact v3 subtypes beyond the shared patterns. "Stolen Pass" names the turnover only.
# Live-ball credit still requires the separate steal row. Blank "No Turnover" entries stay unspecified.
_V3_TURNOVERS = {
    "foul": "offensive_foul",
    "double personal turnover": "double_personal",
    "opposite basket turnover": "opposite_basket",
    "post up turnover": "post_up",
    "punched ball turnover": "punched_ball",
    "stolen pass turnover": "stolen_pass",
    "swinging elbows turnover": "swinging_elbows",
}
_VIOLATIONS = {
    "kicked ball": "kicked_ball",
    "delay of game": "delay_of_game",
    "defensive goaltending": "defensive_goaltending",
    "lane": "lane",
    "double lane": "double_lane",
    "jump ball": "jump_ball",
}
#: matched by contains (``Official TV`` is official); the WNBA's ``Reset`` stays unclassed, as on ESPN
_TIMEOUTS = (
    (r"coach challenge", "challenge"),
    (r"official", "official"),
    (r"short", "short"),
    (r"full|regular", "full"),
)
#: ``Challenge Changed`` (G League) is a call changed on review
_RULING = ((r"overturn|changed", "overturned"), (r"stands", "stands"), (r"support", "supported"))


def _ahead(col: str) -> pl.Expr:
    return pl.col(col).shift(-1).over("game_id", order_by="order_index")


def _event_flags(desc: pl.Expr) -> list[pl.Expr]:
    """``is_steal`` / ``is_block`` (their own rows) and the shot descriptors."""
    st = pl.col("_st")
    fga = pl.col("is_field_goal") == 1
    return [
        ((pl.col("_at") == "") & desc.str.contains(r" STEAL \(")).alias("is_steal"),
        ((pl.col("_at") == "") & desc.str.contains(r" BLOCK \(")).alias("is_block"),
        pl.when(fga).then(_first_match(st, _SHOT_FAMILY).fill_null("jump_shot")).alias("shot_family"),
        *((fga & st.str.contains(p)).alias(name) for name, p in _MODIFIERS.items()),
        (pl.col("is_made_shot") & desc.str.contains(r" AST\)$")).alias("is_assisted"),
    ]


def _detail_flags(desc: pl.Expr) -> list[pl.Expr]:
    """Free throws, fouls, turnovers, violations, timeouts, replays and team plays."""
    st = pl.col("_st")
    ftr, foul, tov = pl.col("is_free_throw"), pl.col("is_foul"), pl.col("is_turnover")
    replay = pl.col("_at") == "Instant Replay"
    team = pl.col("_team_row")
    one_shot = st.str.contains(r"free throw \dpt")
    cls = pl.when(foul).then(_first_match(st, _FOUL_CLASS))
    return [
        # the G League's single free throw ("Free Throw 2PT") is a trip of one
        pl.when(ftr)
        .then(pl.when(one_shot).then(pl.lit("1")).otherwise(st.str.extract(r"(\d) of \d", 1)))
        .cast(pl.Int32)
        .alias("ft_number"),
        pl.when(ftr)
        .then(pl.when(one_shot).then(pl.lit("1")).otherwise(st.str.extract(r"\d of (\d)", 1)))
        .cast(pl.Int32)
        .alias("ft_attempts"),
        pl.when(ftr & (st != ""))
        .then(
            pl.when(st.str.contains("technical"))
            .then(pl.lit("technical"))
            .when(st.str.contains("flagrant"))
            .then(pl.lit("flagrant"))
            .otherwise(pl.lit("regular"))
        )
        .alias("ft_kind"),
        cls.alias("foul_class"),
        pl.when(tov)
        .then(
            pl.coalesce(
                _first_match(st, _TURNOVER_TYPE),
                st.replace_strict(_V3_TURNOVERS, default="unspecified", return_dtype=pl.String),
            )
        )
        .alias("turnover_type_std"),
        (tov & team).alias("is_team_turnover"),
        pl.when(pl.col("_at") == "Violation")
        .then(st.replace_strict(_VIOLATIONS, default=None, return_dtype=pl.String))
        .alias("violation_type"),
        pl.when(pl.col("is_timeout") == True).then(_first_match(st, _TIMEOUTS)).alias("timeout_type"),
        pl.when(replay).then(_first_match(st, _RULING)).alias("challenge_outcome"),
        (replay & ~st.str.contains("coach challenge")).alias("is_ref_review"),
        # v3 does not say whether a challenger kept its timeout
        pl.when(~(replay & st.str.contains("coach challenge"))).then(False).alias("challenge_timeout_retained"),
        ((pl.col("is_rebound") | tov | (pl.col("is_field_goal") == 1) | ftr) & team).alias("is_team_play"),
    ]


def _class_flags() -> list[pl.Expr]:
    """The foul-class Booleans: False off fouls and on a foul with no class (no ``sub_type``)."""
    cls = pl.col("foul_class")

    def flag(*classes: str) -> pl.Expr:
        return (pl.col("is_foul") & cls.is_in(classes)).fill_null(False)

    return [
        flag("shooting", "shooting_block").alias("is_shooting_foul"),
        flag("offensive", "charge").alias("is_offensive_foul"),
        flag("flagrant_1", "flagrant_2").alias("is_flagrant"),
        flag("technical", "double_technical", "defensive_three_seconds").alias("is_technical"),
        flag("take", "transition_take").alias("is_take_foul"),
        flag("loose_ball").alias("is_looseball_foul"),
    ]


def _linked_flags(desc: pl.Expr) -> list[pl.Expr]:
    """The block / steal links and the rebound's side, all within the game in event order."""
    missed_ft = pl.col("is_free_throw") & desc.str.starts_with("MISS ")
    miss = pl.col("is_missed_shot") | missed_ft
    by_order = {"order_by": "order_index"}
    last_team = pl.when(miss).then(pl.col("_team")).forward_fill().over("game_id", **by_order)
    # no "n of m" (a technical, a bare "Free Throw Clear Path", no sub_type): treated as a trip of one
    nonfinal_ft = missed_ft & (pl.col("ft_number") < pl.col("ft_attempts")).fill_null(False)
    last_nonfinal = pl.when(miss).then(nonfinal_ft).forward_fill().over("game_id", **by_order)
    reb = pl.col("is_rebound")
    # The feed can list a rebound before its miss. The player's own "(Off:1 Def:4)" count settles the side when only
    # one of the two went up. Rows of one instant can repeat the later count, so it is read against the last
    # different one.
    mine = {"partition_by": ["game_id", "person_id", "is_rebound"], "order_by": "order_index"}
    went_up = []
    for side in ("Off", "Def"):
        count = desc.str.extract(side + r":(\d+)").cast(pl.Int32)
        before = count.shift(1).over(**mine)
        both = desc.str.extract(r"(\(Off:\d+ Def:\d+\))")
        changed = both != both.shift(1).over(**mine)
        base = pl.when(before.is_null()).then(0).when(changed).then(before).forward_fill().over(**mine)
        went_up.append((count > base).fill_null(False))
    own = pl.when(went_up[0] & ~went_up[1]).then(True).when(went_up[1] & ~went_up[0]).then(False)
    return [
        (pl.col("is_missed_shot") & _ahead("is_block").fill_null(False)).alias("is_blocked"),
        (pl.col("is_turnover") & _ahead("is_steal").fill_null(False)).alias("is_live_ball_turnover"),
        (reb & pl.coalesce(own, pl.col("_team") == last_team)).fill_null(False).alias("is_offensive_rebound"),
        (reb & last_nonfinal).fill_null(False).alias("is_deadball_rebound"),
    ]


def _counters(desc: pl.Expr) -> list[pl.Expr]:
    """The :data:`V3_EXTRA_SCHEMA` counters, null where the row does not carry them."""
    foul = pl.col("is_foul")
    counts = desc.str.extract(r"\((P\d+(?:\.(?:T\d+|PN))?)\)", 1)
    timeouts = desc.str.extract_groups(r"\((?:Full|Reg\.) ?(\d+) Short (\d+)\)")
    return [
        pl.when(foul).then(counts.str.extract(r"P(\d+)", 1).cast(pl.Int32)).alias("player_fouls"),
        pl.when(foul).then(counts.str.extract(r"\.T(\d+)", 1).cast(pl.Int32)).alias("team_fouls_period"),
        pl.when(foul & counts.str.contains(r"\.")).then(counts.str.ends_with(".PN")).alias("in_penalty"),
        pl.when(foul | (pl.col("_at") == "Violation"))
        .then(desc.str.extract(r"\(([A-Z]\.[^()]+)\)$", 1))
        .alias("official_name"),
        pl.when(pl.col("is_made_shot"))
        .then(desc.str.extract(r"\(([^()]+?) \d+ AST\)$", 1))
        .alias("assist_player_name"),
        pl.when(pl.col("is_timeout") == True)
        .then(timeouts.struct.field("1").cast(pl.Int32))
        .alias("timeouts_remaining_full"),
        pl.when(pl.col("is_timeout") == True)
        .then(timeouts.struct.field("2").cast(pl.Int32))
        .alias("timeouts_remaining_short"),
        pl.when(pl.col("is_jump_ball")).then(desc.str.extract(r"Tip to (.+)$", 1)).alias("jump_ball_recoverer_name"),
    ]


def add_v3_descriptors(pbp: pl.DataFrame) -> pl.DataFrame:
    """Append the :data:`V3_DESCRIPTOR_SCHEMA` columns to ``enhanced_pbp_from_payload`` rows.

    Args:
        pbp: v3 rows, one game or several: ``game_id``, ``order_index`` (the event order the links
            read), ``action_type``, ``person_id``, ``team_id`` and the v3 event flags
            (``is_field_goal`` ... ``is_timeout``); ``sub_type`` and ``description`` when present.
            Descriptor columns already on ``pbp`` are replaced.

    Returns:
        ``pbp`` with the columns appended in :data:`V3_DESCRIPTOR_SCHEMA` order and dtypes; an empty
        frame gets them typed and empty. A Boolean is False where it does not apply; a label or
        counter is null off its play kind and where the row does not carry it (``ft_kind`` on a free
        throw with no ``sub_type``, ``challenge_timeout_retained`` on a coach's challenge, the team
        fouls of a foul that ships ``(P2)`` only).

    Raises:
        ValueError: When a non-empty ``pbp`` lacks one of the needed columns.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba.nba_enhanced_pbp import nba_enhanced_pbp
            pbp = nba_enhanced_pbp("0022400718")  # already carries the descriptors
            print(pbp.filter(pl.col("is_live_ball_turnover") == True).height)

        Re-reading a frame (the columns are replaced)::

            from sportsdataverse.nba.nba_v3_descriptors import add_v3_descriptors
            df = add_v3_descriptors(pbp)

        See Also:
            * `hoopR`_ -- men's basketball companion (R)
            * `nba_api`_ -- reference Python client for stats.nba.com

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    pbp = pbp.drop(list(V3_DESCRIPTOR_SCHEMA), strict=False)
    if pbp.is_empty():
        return pbp.with_columns(pl.lit(None, dtype=t).alias(c) for c, t in V3_DESCRIPTOR_SCHEMA.items())
    missing = [c for c in (*_NEEDED, *_IN_V3) if c not in pbp.columns]
    if missing:
        raise ValueError(f"add_v3_descriptors: missing column(s) {missing}")
    desc = pl.col("description").fill_null("")
    pbp_in = pbp.columns
    out = (
        pbp.with_columns(pl.lit(None, dtype=pl.String).alias(c) for c in _OPTIONAL if c not in pbp_in)
        .with_columns(
            pl.col("sub_type").fill_null("").str.to_lowercase().alias("_st"),
            pl.col("action_type").fill_null("").alias("_at"),
            # a team row (team rebound, shot-clock turnover, timeout) carries the team's id in person_id
            # and team_id 0
            pl.when(pl.col("team_id") > 0).then(pl.col("team_id")).otherwise(pl.col("person_id")).alias("_team"),
            ((pl.col("person_id") > 0) & ((pl.col("team_id") == 0) | (pl.col("person_id") == pl.col("team_id"))))
            .fill_null(False)
            .alias("_team_row"),
        )
        .with_columns(_event_flags(desc))
        .with_columns(_detail_flags(desc))
        .with_columns(_class_flags() + _linked_flags(desc) + _counters(desc))
    )
    return out.with_columns(pl.col(c).cast(t) for c, t in V3_DESCRIPTOR_SCHEMA.items()).select(
        [*pbp_in, *V3_DESCRIPTOR_SCHEMA]
    )
