"""ESPN participant roles -> football player slots, shared by the leagues' play-by-play views.

``_role_lists`` turns a participants frame (or a processor's own ``*_player_id`` columns) into one row per play
of ``_r_<role>`` ESPN athlete-id lists; ``_player_slots`` turns those lists and the play's flags into one ESPN
athlete id per nflverse player slot. A league changes a slot by passing ``rules``, a ``slot -> expr`` dict merged
over the defaults; ``_role_id`` / ``_role_count`` / ``_flag`` are the pieces those expressions are built from.
"""

from __future__ import annotations

from typing import Optional

import polars as pl

# ponytail: the id errors name espn_nfl_pbp_nflverse, the only caller (its tests match the text); take the
# caller's name as an argument once a second league calls these.


def _int_id(expr: pl.Expr, dtype: pl.DataType, name: str) -> pl.Expr:
    """An integer id column as Int64; a float id is refused (it may already have lost digits)."""
    if dtype.is_float():
        raise ValueError(f"espn_nfl_pbp_nflverse: {name} is {dtype}; pass integer or string ids")
    return expr.cast(pl.Utf8).cast(pl.Int64)


#: ESPN participant role -> the processor's own athlete-id columns for it (used without a participants frame).
_PROCESSOR_ROLE_IDS = {
    "passer": ("passer_player_id",),
    "rusher": ("rusher_player_id",),
    "receiver": ("receiver_player_id",),
    "interceptor": ("interception_player_id",),
    "sacked_by": ("sack_player_id", "sack_player_id2"),
    "pass_defender": ("pass_breakup_player_id",),
    "forced_by": ("fumble_forced_player_id",),
    "recoverer": ("fumble_recovered_player_id",),
    "fumbler": ("fumble_player_id",),
    "punter": ("punter_player_id",),
    "returner": ("punt_return_player_id", "kickoff_return_player_id"),
    "blocker": ("punt_block_player_id", "fg_block_player_id"),
    "kicker": ("kickoff_player_id", "fg_kicker_player_id", "xp_kicker_player_id"),
}
#: Roles whose processor columns name one athlete each (a list); the others are alternatives (first non-null).
_PROCESSOR_LIST_ROLES = {"sacked_by"}
#: ESPN participant roles the player slots read (``espn_nfl_play_participants`` ``{role}_player_ids``).
_PARTICIPANT_ROLES = (
    "passer",
    "rusher",
    "receiver",
    "tackler",
    "assisted_by",
    "sacked_by",
    "forced_by",
    "fumbler",
    "recoverer",
    "pass_defender",
    "kicker",
    "punter",
    "returner",
    "penalized",
    "blocker",
    "scorer",
    "pat_passer",
    "pat_rusher",
    "pat_scorer",
    "holder",
    "snapper",
    "other",  # NFL 2025 on: the QB hitter in the text's brackets, among others
)
_ROLES = tuple(dict.fromkeys((*_PARTICIPANT_ROLES, *_PROCESSOR_ROLE_IDS)))


def _str_id(expr: pl.Expr, dtype: pl.DataType, name: str) -> pl.Expr:
    """An athlete id as a string; a float id is refused (``"123.0"`` would never match)."""
    if dtype in (pl.Float32, pl.Float64):
        raise ValueError(f"espn_nfl_pbp_nflverse: {name} is {dtype}; pass integer or string athlete ids")
    return expr.cast(pl.Utf8)


def _id_list(expr: pl.Expr, dtype: pl.DataType, name: str) -> pl.Expr:
    """A participants ``{role}_player_ids`` column as a list of id strings, whatever form it comes in."""
    if isinstance(dtype, pl.List):
        _str_id(expr, dtype.inner, name)  # refuses a list of floats
        return expr.cast(pl.List(pl.Utf8))
    # the release's text: '["4039007","4568624"]' or '3121003'; split on commas, never inside a number
    text = _str_id(expr, dtype, name).str.replace_all(r'[\[\]"\s]', "")
    empty = pl.lit([], dtype=pl.List(pl.Utf8))
    return pl.when(text == "").then(empty).otherwise(text.str.split(","))  # "[]": no athlete


def _role_lists(source: pl.DataFrame, key: str, participants: bool) -> pl.DataFrame:
    """One row per ESPN play: ``_key`` (the ESPN play id) and ``_r_<role>``, the role's ESPN athlete ids in order.

    From an :func:`~sportsdataverse.nfl.espn_nfl_play_participants` frame (``{role}_player_ids``: a list column as
    the function returns it, or the release's JSON text / single id) or, without one, from the processor's own
    ``*_player_id`` columns.
    """
    lists = {}
    for r in _ROLES:
        if participants:
            many, one = f"{r}_player_ids", f"{r}_player_id"
            if many in source.columns:
                lists[r] = _id_list(pl.col(many), source.schema[many], many)
            elif one in source.columns:
                lists[r] = pl.concat_list(_str_id(pl.col(one), source.schema[one], one)).list.drop_nulls()
        else:
            cols = [c for c in _PROCESSOR_ROLE_IDS.get(r, ()) if c in source.columns]
            ids = [_str_id(pl.col(c), source.schema[c], c) for c in cols]
            if ids:
                lists[r] = pl.concat_list(ids) if r in _PROCESSOR_LIST_ROLES else pl.concat_list(pl.coalesce(ids))
                lists[r] = lists[r].list.drop_nulls()
    out = source.select(
        _int_id(pl.col(key), source.schema[key], key).alias("_key"),
        *[e.alias(f"_r_{r}") for r, e in lists.items()],
    )
    out = out.drop_nulls("_key").unique("_key", keep="first", maintain_order=True)
    empty = pl.lit([], dtype=pl.List(pl.Utf8))
    return out.with_columns(empty.alias(f"_r_{r}") for r in _ROLES if f"_r_{r}" not in out.columns)


def _role_id(role: str, i: int = 0) -> pl.Expr:
    """The ``i``-th ESPN athlete id ESPN lists for ``role`` on the play (null past the end)."""
    return pl.col(f"_r_{role}").list.get(i, null_on_oob=True)


def _role_count(role: str) -> pl.Expr:
    """How many athletes ESPN lists for ``role`` on the play."""
    return pl.col(f"_r_{role}").list.len().fill_null(0)


def _flag(c: str) -> pl.Expr:
    """A 0/1 play flag as a boolean (null is False)."""
    return (pl.col(c) == 1).fill_null(False)


def _player_slots(view: pl.DataFrame, rules: Optional[dict[str, pl.Expr]] = None) -> dict[str, pl.Expr]:
    """nflverse's player slot -> its ESPN athlete id, from the ``_r_<role>`` lists and the play's flags.

    Measured on whole seasons: a tackle with an ESPN ``assisted_by`` is nflverse's ``tackle_with_assist_1`` (the
    assisters ``assist_tackle_1/2``), else ``solo_tackle_1``; one sacker is ``sack``, two are ``half_sack_1/2``;
    the interceptor is ESPN's first ``pass_defender`` on an interception; a no-play keeps only the penalized
    player; a split try reads its touchdown row's PAT kicker / passer / rusher / scorer and the touchdown row
    loses them.

    ``rules`` (slot -> expr) replaces or adds slots before the split-try and no-play handling, which apply to
    every slot alike.
    """
    r, n, f = _role_id, _role_count, _flag

    pt = pl.col("play_type")
    pat = pl.col("pat_of_id").is_not_null() if "pat_of_id" in view.columns else pl.lit(False)
    two = f("two_point_attempt")
    kick_play = pt.is_in(["kickoff", "field_goal", "extra_point"]).fill_null(False)
    lone_sack = f("sack") & (n("sacked_by") == 1)
    tackler_alone = (n("assisted_by") == 0) & (n("tackler") > 0)
    slots = {
        "passer": r("passer"),
        "receiver": r("receiver"),
        "rusher": r("rusher"),
        "interception": pl.when(f("interception")).then(pl.coalesce(r("interceptor"), r("pass_defender"))),
        "punt_returner": pl.when(pt == "punt").then(r("returner")),
        "kickoff_returner": pl.when(pt == "kickoff").then(r("returner")),
        "punter": r("punter"),
        "kicker": pl.when(kick_play).then(r("kicker")),
        "blocked": r("blocker"),
        # nflverse credits a lone sacker with the tackle for loss too (its tackled_for_loss flag stays 0)
        "tackle_for_loss_1": pl.when(f("tackled_for_loss"))
        .then(pl.coalesce(r("tackler"), r("assisted_by")))
        .when(lone_sack & (pl.col("yards_gained") < 0).fill_null(False))
        .then(r("sacked_by")),
        "forced_fumble_player_1": r("forced_by"),
        "solo_tackle_1": pl.when(tackler_alone)
        .then(r("tackler"))
        .when(lone_sack & (n("tackler") == 0))
        .then(r("sacked_by")),
        "tackle_with_assist_1": pl.when(n("assisted_by") > 0).then(r("tackler")),
        "assist_tackle_1": pl.coalesce(r("assisted_by"), pl.when(n("sacked_by") == 2).then(r("sacked_by"))),
        "assist_tackle_2": pl.coalesce(r("assisted_by", 1), pl.when(n("sacked_by") == 2).then(r("sacked_by", 1))),
        "pass_defense_1": r("pass_defender"),
        "fumbled_1": r("fumbler"),
        "fumble_recovery_1": r("recoverer"),
        "sack": pl.when(lone_sack).then(r("sacked_by")),
        "half_sack_1": pl.when(f("sack") & (n("sacked_by") == 2)).then(r("sacked_by")),
        "half_sack_2": pl.when(f("sack") & (n("sacked_by") == 2)).then(r("sacked_by", 1)),
        "penalty": r("penalized"),
        "td": pl.when(f("touchdown")).then(r("scorer")),
    }
    slots.update(rules or {})
    # a split try: its touchdown row's PAT participants, nothing else
    on_pat = {
        "passer": r("pat_passer"),
        "rusher": r("pat_rusher"),
        "receiver": pl.when(pt == "pass").then(r("pat_scorer")),
        "kicker": pl.when(~two).then(r("kicker")),
    }
    no_play = (pt == "no_play").fill_null(False)
    out = {}
    for s, e in slots.items():
        e = pl.when(pat).then(on_pat.get(s, pl.lit(None, dtype=pl.Utf8))).otherwise(e)
        out[s] = e if s == "penalty" else pl.when(no_play).then(None).otherwise(e)
    return out
