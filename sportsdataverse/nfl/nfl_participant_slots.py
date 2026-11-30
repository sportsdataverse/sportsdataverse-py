"""ESPN participant roles -> nflverse-named player slots on the ``NFLPlayProcess`` frame.

The nflverse view (:func:`~sportsdataverse.nfl.espn_nfl_pbp_nflverse`) maps ESPN's participants to nflverse's
player slots in GSIS id space. :func:`add_participant_slots` puts the slots the native frame lacks on the native
frame itself, in ESPN athlete-id space: tacklers, tackles for loss, the penalized player, the touchdown scorer, the
blocker, plus two SDV extensions nflverse has no column for, the holder and the long snapper. Both outputs run the
shared slot layer (:func:`sportsdataverse.football.player_slots._player_slots`) under NFL's own rules
(:func:`_nfl_slot_rules`), so the native slot is the view's on every play. It also fills ``fumble_player_*`` from
ESPN's ``fumbler``, which the shared participants coalesce does not read.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Optional

import polars as pl

from sportsdataverse.football.player_slots import _flag, _id_list, _player_slots, _role_count, _role_id, _role_lists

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
#: The SDV slots nflverse has no column for: slot -> ESPN participant type.
_CREW = {"holder": "holder", "long_snapper": "snapper"}


#: The Gamebook's "(A, B)" tackle names the tackler first and the assister second (nflverse's
#: ``tackle_with_assist_1`` / ``assist_tackle_1``); "(A; B)" is two assisters. Group 1 is A.
_TACKLE_LEAD = r"\((?:\d+-)?([A-Z][\w'.\-]*\.[\w'.\- ]*?[\w']), (?:\d+-)?[A-Z][\w'\-]*\."


def _nfl_slot_rules() -> dict[str, pl.Expr]:
    """NFL's own slot rules over the shared defaults, for the nflverse view and the native frame alike.

    Measured on 48 2025-26 games against nflverse:

    - A tackle with an assist: ESPN lists the assister (``assisted_by``) and no ``tackler``, and names the tackler only
      as an ``other`` participant. The text's "(A, B)" picks A (``_r_tackle_lead``, from :func:`_named_role`).
    - A tackle for loss: nflverse credits every run or completed pass that loses yards (1,597 of 1,610 in 2025), not
      only the runs its ``tackled_for_loss`` flag marks, and no fumble; on an assisted tackle it credits the tackler.
      The frame needs ``play_type``, ``complete_pass``, ``yards_gained``, ``fumble`` and ``sack``.
    - ``tackle_for_loss_2``: nflverse fills it on 0 of 79,831 2025-26 plays; kept null for its schema.
    - ``holder`` / ``long_snapper`` (SDV's): ESPN's ``holder`` / ``snapper``.
    """
    r, n, f = _role_id, _role_count, _flag
    lead = pl.when((n("tackler") == 0) & (n("assisted_by") == 1)).then(r("tackle_lead"))
    run_or_catch = (pl.col("play_type") == "run").fill_null(False) | f("complete_pass")
    lost = (pl.col("yards_gained") < 0).fill_null(False)
    loss = run_or_catch & lost & ~f("sack") & ~f("fumble")
    lone_sack = f("sack") & (n("sacked_by") == 1)
    return {
        "tackle_with_assist_1": pl.when(n("assisted_by") > 0).then(pl.coalesce(r("tackler"), lead)),
        "tackle_for_loss_1": pl.when(loss)
        .then(pl.coalesce(r("tackler"), lead))
        .when(lone_sack & lost)
        .then(r("sacked_by")),
        "tackle_for_loss_2": pl.lit(None, dtype=pl.Utf8),
        **{slot: r(role) for slot, role in _CREW.items()},
    }


def _named_role(v: pl.DataFrame, e2n: dict[str, str], abbr: pl.Expr, roles: Sequence[str], out: str) -> pl.DataFrame:
    """Add ``_r_<out>``: the play's ESPN athlete among ``roles`` whose name the text's abbreviation names.

    The Gamebook writes ``Ja.Reed`` for Jalen Reed: the initials start the first name and the surname follows,
    dropping a suffix ("Will Anderson Jr." is W.Anderson) and a hyphen's tail ("Joseph-Day" is Joseph), in any case. ``abbr`` is the
    abbreviation per play (null for none), ``e2n`` ESPN athlete id -> display name, ``roles`` the ``_r_<role>`` lists
    searched in order; the first athlete that matches wins.
    """
    parts = abbr.str.strip_chars().str.splitn(".", 2)
    cand = pl.concat_list([pl.col(f"_r_{r}") for r in roles])
    t = (
        v.select(pl.int_range(pl.len(), dtype=pl.UInt32).alias("_i"), parts.alias("_b"), cand.alias("_e"))
        .filter(pl.col("_b").struct[1].is_not_null())
        .explode("_e", empty_as_null=False)
        .drop_nulls("_e")
    )
    # case-folded: the text can capitalize a surname ESPN does not ("D.PAYNE" is Daron Payne)
    full = pl.col("_e").replace_strict(e2n, default=None, return_dtype=pl.Utf8).str.to_lowercase().str.splitn(" ", 2)
    rest = full.struct[1].str.replace(r"\s+(?:jr\.?|sr\.?|ii|iii|iv|v)$", "")
    sur = pl.col("_b").struct[1].str.to_lowercase()
    same = full.struct[0].str.starts_with(pl.col("_b").struct[0].str.to_lowercase()) & (
        (rest == sur) | rest.str.starts_with(pl.format("{}-", sur))
    )
    hit = t.filter(same.fill_null(False)).group_by("_i").agg(pl.col("_e").first().alias("_h"))
    v = v.with_row_index("_i").join(hit, on="_i", how="left", maintain_order="left")
    return v.with_columns(pl.concat_list("_h").list.drop_nulls().alias(f"_r_{out}")).drop("_i", "_h")


def _flags(df: pl.DataFrame) -> pl.DataFrame:
    """The play columns the slot rules read, in the view's (nflverse's) terms, from the processor's own columns."""
    from sportsdataverse.nfl.espn_nflverse_view import _penalized_kick
    from sportsdataverse.nfl.nfl_pbp import _espn_play_type_nfl

    def b(c: str) -> pl.Expr:
        return (pl.col(c) == True).fill_null(False) if c in df.columns else pl.lit(False)

    def num(c: str) -> pl.Expr:
        return pl.col(c).cast(pl.Float64, strict=False) if c in df.columns else pl.lit(None, dtype=pl.Float64)

    sack, rush, complete = b("sack"), b("rush"), b("completion")
    # a free kick ESPN files as a penalty is a kickoff to nflverse, not a no-play
    no_play = _espn_play_type_nfl().is_in(["PENALTY", "TIMEOUT"]).fill_null(False) & ~_penalized_kick()
    play_type = (
        pl.when(no_play)
        .then(pl.lit("no_play"))
        .when(rush)
        .then(pl.lit("run"))
        .when(b("pass_attempt") | sack)
        .then(pl.lit("pass"))
        .otherwise(pl.lit("other"))
    )
    # the play's own yards: statYardage also counts an accepted penalty's yards after the play
    yards = (
        pl.when(rush)
        .then(num("yds_rushed"))
        .when(sack)
        .then(pl.coalesce(num("yds_sacked"), num("statYardage")))
        .when(complete)
        .then(num("yds_receiving"))
        .otherwise(num("statYardage"))
    )
    text = pl.col("text").fill_null("") if "text" in df.columns else pl.lit("")
    return df.select(
        pl.col("id").cast(pl.Int64).alias("_key"),
        play_type.alias("play_type"),
        sack.cast(pl.Int64).alias("sack"),
        complete.cast(pl.Int64).alias("complete_pass"),
        b("fumble_vec").cast(pl.Int64).alias("fumble"),
        b("touchdown").cast(pl.Int64).alias("touchdown"),
        yards.alias("yards_gained"),
        text.alias("_text"),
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


def _frame_names(df: pl.DataFrame) -> dict[str, str]:
    """ESPN athlete id -> name from the frame's own ``*_player_id`` / ``*_player_name`` pairs (the text's form)."""
    pairs = [
        df.select(pl.col(c).cast(pl.Utf8).alias("i"), pl.col(c.removesuffix("_id") + "_name").cast(pl.Utf8).alias("n"))
        for c in df.columns
        if c.endswith("_player_id") and c.removesuffix("_id") + "_name" in df.columns
    ]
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
    from sportsdataverse.nfl.espn_nflverse_view import _merged_roles

    # the view's roles: ESPN's participants win, the processor's own id fills a role they leave empty
    roles = _merged_roles(play_df, parts)
    feed = _role_lists(parts, "play_id", participants=True).select(
        "_key", pl.col("_r_fumbler").alias("_r_feed_fumbler")
    )
    flags = _flags(play_df)
    assert flags.schema["_key"] == roles.schema["_key"] == feed.schema["_key"] == pl.Int64
    # one row per play_df row, in its order
    v = flags.join(roles, on="_key", how="left").join(feed, on="_key", how="left")
    e2n = {**_frame_names(play_df), **_athlete_names(parts)}  # ESPN's display name wins over the text's
    v = _named_role(v, e2n, pl.col("_text").str.extract(_TACKLE_LEAD, 1), ("other",), "tackle_lead")
    slots = _player_slots(v, _nfl_slot_rules())

    def named(e: pl.Expr, s: str) -> tuple[pl.Expr, pl.Expr]:
        name = e.replace_strict(e2n, default=None, return_dtype=pl.Utf8)
        return e.cast(pl.Int64).alias(f"{s}_player_id"), name.alias(f"{s}_player_name")

    out = v.select(
        *[c for s in NATIVE_SLOTS for c in named(slots[s], s)],
        *named(pl.col("_r_feed_fumbler").list.get(0, null_on_oob=True), "_fumbler"),
    )
    res = pl.concat([play_df.drop([c for c in out.columns if c in play_df.columns]), out], how="horizontal")
    # ESPN's fumbler (id and name together) wins over the text: "FUMBLES (X)" names the forcer, which the text match
    # took for the fumbler.
    fumbler = pl.col("_fumbler_player_id").is_not_null()
    filled = []
    for field, dtype in (("id", pl.Int64), ("name", pl.Utf8)):
        c = f"fumble_player_{field}"
        old = pl.col(c).cast(dtype) if c in res.columns else pl.lit(None, dtype)
        filled.append(pl.when(fumbler).then(pl.col(f"_fumbler_player_{field}")).otherwise(old).alias(c))
    return res.with_columns(filled).drop("_fumbler_player_id", "_fumbler_player_name")
