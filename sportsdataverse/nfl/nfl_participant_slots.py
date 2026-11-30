"""ESPN participant roles -> nflverse-named player slots on the ``NFLPlayProcess`` frame.

The nflverse view (:func:`~sportsdataverse.nfl.espn_nfl_pbp_nflverse`) maps ESPN's participants to nflverse's
player slots in GSIS id space. :func:`add_participant_slots` puts the slots the native frame lacks on the native
frame itself, in ESPN athlete-id space, through the same shared rules
(:func:`sportsdataverse.football.player_slots._player_slots`): tacklers, tackles for loss, the penalized player, the
touchdown scorer, the blocker, plus two SDV extensions nflverse has no column for, the holder and the long snapper.
It also fills ``fumble_player_*`` from ESPN's ``fumbler``, which the shared participants coalesce does not read.
"""

from __future__ import annotations

from typing import Optional

import polars as pl

from sportsdataverse.football.player_slots import _id_list, _int_id, _player_slots, _role_id, _role_lists

#: The slots added to the native frame (``{slot}_player_id`` Int64, ``{slot}_player_name`` String).
NATIVE_SLOTS = (
    "solo_tackle_1",
    "tackle_with_assist_1",
    "assist_tackle_1",
    "assist_tackle_2",
    "tackle_for_loss_1",
    "tackle_for_loss_2",
    "penalty",
    "td",
    "blocked",
    "holder",
    "long_snapper",
)
#: ESPN roles read only here (the shared role lists do not carry them): slot -> ESPN participant type.
_EXTRA_ROLES = {"holder": "holder", "long_snapper": "snapper"}


def _rules() -> dict[str, pl.Expr]:
    # nflverse writes one tackle-for-loss credit per play: 0 of 79,831 2025-26 plays fill tackle_for_loss_2, a
    # shared tackle for loss credits the tackler alone and a split sack none. The column is kept for nflverse's
    # schema and stays null until the feed credits a second player.
    rules = {"tackle_for_loss_2": pl.lit(None, dtype=pl.Utf8)}
    return rules | {slot: _role_id(role) for slot, role in _EXTRA_ROLES.items()}


def _flags(df: pl.DataFrame) -> pl.DataFrame:
    """The play columns the slot rules read, in the view's terms, from the processor's own columns."""
    from sportsdataverse.nfl.espn_nflverse_view import _penalized_kick
    from sportsdataverse.nfl.nfl_pbp import _espn_play_type_nfl

    def b(c: str) -> pl.Expr:
        return (pl.col(c) == True).fill_null(False) if c in df.columns else pl.lit(False)

    sack = b("sack")
    # a free kick ESPN files as a penalty is a kickoff to nflverse, not a no-play
    no_play = _espn_play_type_nfl().is_in(["PENALTY", "TIMEOUT"]).fill_null(False) & ~_penalized_kick()
    yards = pl.col("statYardage") if "statYardage" in df.columns else pl.lit(None, dtype=pl.Float64)
    if "yds_sacked" in df.columns:
        yards = pl.when(sack).then(pl.coalesce(pl.col("yds_sacked"), yards)).otherwise(yards)
    return df.select(
        pl.col("id").cast(pl.Int64).alias("_key"),
        pl.when(no_play).then(pl.lit("no_play")).otherwise(pl.lit("play")).alias("play_type"),
        sack.cast(pl.Int64).alias("sack"),
        b("TFL_rush").cast(pl.Int64).alias("tackled_for_loss"),
        b("touchdown").cast(pl.Int64).alias("touchdown"),
        yards.cast(pl.Float64).alias("yards_gained"),
    )


def _name_list(expr: pl.Expr, dtype: pl.DataType) -> pl.Expr:
    """A participants ``{role}_player_names`` column as a list: a list column, or the release's JSON text / one name."""
    if isinstance(dtype, pl.List):
        return expr.cast(pl.List(pl.Utf8))
    text = expr.cast(pl.Utf8)
    # one bare name ("Jalen Hurts") becomes a one-name JSON list, so every row decodes alike
    as_json = pl.when(text.str.starts_with("[")).then(text).otherwise(pl.format('["{}"]', text))
    return as_json.str.json_decode(pl.List(pl.Utf8))


def _athlete_names(parts: pl.DataFrame) -> dict[str, str]:
    """ESPN athlete id -> the participants' display name, over every role ESPN lists."""
    pairs = []
    for c in parts.columns:
        names = c.removesuffix("_ids") + "_names"
        if not c.endswith("_player_ids") or names not in parts.columns:
            continue
        pairs.append(
            parts.select(
                _id_list(pl.col(c), parts.schema[c], c).alias("i"),
                _name_list(pl.col(names), parts.schema[names]).alias("n"),
            )
            .filter(pl.col("i").list.len() == pl.col("n").list.len())
            .explode("i", "n", empty_as_null=False)
        )
    if not pairs:
        return {}
    t = pl.concat(pairs).drop_nulls().unique("i", keep="first", maintain_order=True)
    return dict(t.iter_rows())


def _empty(df: pl.DataFrame) -> pl.DataFrame:
    """Every slot column, null, in the order the filled path writes them."""
    return df.with_columns(
        e
        for s in NATIVE_SLOTS
        for e in (
            pl.lit(None, dtype=pl.Int64).alias(f"{s}_player_id"),
            pl.lit(None, dtype=pl.Utf8).alias(f"{s}_player_name"),
        )
    )


def add_participant_slots(play_df: pl.DataFrame, parts: Optional[pl.DataFrame]) -> pl.DataFrame:
    """Add the :data:`NATIVE_SLOTS` columns and fill ``fumble_player_*`` from ESPN's participants.

    Args:
        play_df: The ``NFLPlayProcess`` frame (``id`` is the ESPN play id).
        parts: :func:`~sportsdataverse.nfl.espn_nfl_play_participants` output (list ids, or the release's
            JSON-text ids), or None. Without it every slot column is null and ``fumble_player_*`` is unchanged.

    Returns:
        ``play_df`` with ``{slot}_player_id`` (ESPN athlete id, Int64) and ``{slot}_player_name`` for every slot.
        A no-play keeps only ``penalty_player_*``. ``holder`` / ``long_snapper`` are a kick's holder and snapper;
        on a touchdown row that folds its try they are the try's.
    """
    if parts is None or parts.height == 0 or "play_id" not in parts.columns or "id" not in play_df.columns:
        return _empty(play_df)
    roles = _role_lists(parts, "play_id", participants=True)
    extra = {
        f"_r_{role}": _id_list(pl.col(f"{role}_player_ids"), parts.schema[f"{role}_player_ids"], role)
        for role in _EXTRA_ROLES.values()
        if f"{role}_player_ids" in parts.columns
    }
    if extra:
        key = _int_id(pl.col("play_id"), parts.schema["play_id"], "play_id").alias("_key")
        keyed = parts.select(key, **extra).drop_nulls("_key").unique("_key", keep="first", maintain_order=True)
        roles = roles.join(keyed, on="_key", how="left")
    empty = pl.lit([], dtype=pl.List(pl.Utf8))
    roles = roles.with_columns(
        empty.alias(f"_r_{r}") for r in _EXTRA_ROLES.values() if f"_r_{r}" not in roles.columns
    ).with_columns(pl.col(f"_r_{r}").fill_null([]) for r in _EXTRA_ROLES.values())
    flags = _flags(play_df)
    assert flags.schema["_key"] == roles.schema["_key"] == pl.Int64
    v = flags.join(roles, on="_key", how="left")  # one row per play_df row, in its order
    slots = _player_slots(v, _rules())
    names = _athlete_names(parts)

    def named(e: pl.Expr, s: str) -> tuple[pl.Expr, pl.Expr]:
        name = e.replace_strict(names, default=None, return_dtype=pl.Utf8)
        return e.cast(pl.Int64).alias(f"{s}_player_id"), name.alias(f"{s}_player_name")

    out = v.select(
        *[c for s in NATIVE_SLOTS for c in named(slots[s], s)],
        *named(pl.col("_r_fumbler").list.get(0, null_on_oob=True), "_fumbler"),
    )
    res = pl.concat([play_df.drop([c for c in out.columns if c in play_df.columns]), out], how="horizontal")
    # ESPN's fumbler (id and name together) wins over the text: "FUMBLES (X)" names the forcer, which the text match
    # took for the fumbler. The processor matches ids to names after this step, so fumble_player_id may not exist
    # yet; an id set here is kept.
    fumbler = pl.col("_fumbler_player_id").is_not_null()
    filled = []
    for field, dtype in (("id", pl.Int64), ("name", pl.Utf8)):
        c = f"fumble_player_{field}"
        old = pl.col(c).cast(dtype) if c in res.columns else pl.lit(None, dtype)
        filled.append(pl.when(fumbler).then(pl.col(f"_fumbler_player_{field}")).otherwise(old).alias(c))
    return res.with_columns(filled).drop("_fumbler_player_id", "_fumbler_player_name")
