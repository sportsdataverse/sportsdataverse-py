"""Play-description regex layer (ported from nflfastR helper_add_nflscrapr_mutations.R).

Adds the text-derived columns the models / nflverse schema expect — chiefly
``pass_location`` (CP feature) plus ``pass_length``, ``run_location``,
``run_gap``, and the qb_kneel / qb_spike / qb_scramble / shotgun / no_huddle
indicators — and refines ``play_type`` to ``qb_kneel`` / ``qb_spike``.

:func:`add_pass_rush` (separate from :func:`add_description_features` because
it must run AFTER :func:`sportsdataverse.nfl.shield_pbp.repairs.fix_scrambles` has backfilled
``qb_scramble``) ports nflfastR ``clean_pbp``'s ``pass``/``rush`` 0/1
classification (reference §6), including the §3 ``fix_weird_pass_plays``
override applied at nflfastR's exact position — between the ``pass`` and
``rush`` derivations, so ``rush`` is computed from the *fixed* ``pass``.

``air_yards`` is NOT parsed here — it comes from the stats feed (statType
111/112) in :mod:`sportsdataverse.nfl.shield_pbp.stat_ids`.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.nfl.model_vars import NFLVERSE_REWORDED_KNEEL_FIRST_SEASON
from sportsdataverse.nfl.shield_pbp.repairs import fix_weird_pass_plays


# How scorers of 2002-2005 (and one play of 2011) wrote a kneel or a spike: "Warner takes a knee on the final play of
# the half.", "Garcia dropped to one knee.", "pass incomplete. Spiked", "Kitna spikes ball to stop clock."
_REWORDED_KNEEL = r"takes a knee|dropped to one knee"
_REWORDED_SPIKE = r"(?i) spiked| spikes (?:the )?ball"


def add_description_features(df: pl.DataFrame) -> pl.DataFrame:
    """Add description-derived columns + refine play_type. Expects a ``desc`` column.

    Args:
        df: A base play frame from :func:`sportsdataverse.nfl.shield_pbp.parse.parse_game`.

    Returns:
        The frame with ``pass_length``, ``pass_location``, ``run_location``,
        ``run_gap``, ``qb_kneel``, ``qb_spike``, ``qb_scramble``, ``shotgun``,
        ``no_huddle``, ``aborted_play`` (nflfastR ``clean_pbp``: ``desc`` contains the fixed,
        case-sensitive string ``"Aborted"``), ``touchback``, ``out_of_bounds``,
        ``replay_or_challenge``, ``replay_or_challenge_result`` and ``penalty_type`` added, and
        ``play_type`` refined for kneels/spikes.
    """
    if df.height == 0:
        return df
    d = pl.col("desc").fill_null("")
    # nflverse reads the reworded forms as a kneel or a spike from 2002; its 1999-2001 rows do not
    reworded = (
        (pl.col("season") >= NFLVERSE_REWORDED_KNEEL_FIRST_SEASON).fill_null(False)
        if "season" in df.columns
        else pl.lit(False)
    )
    df = df.with_columns(
        pass_length=d.str.extract(r"pass (?:incomplete )?(short|deep)", 1),
        pass_location=d.str.extract(r"(?:short|deep) (left|middle|right)", 1),
        run_location_raw=d.str.extract(r" (left|middle|right)[ .]", 1),
        run_gap_raw=d.str.extract(r" (guard|tackle|end)\b", 1),
        qb_kneel=(d.str.contains(" kneels") | (reworded & d.str.contains(_REWORDED_KNEEL))).cast(pl.Int64),
        qb_spike=(d.str.contains(" spiked") | (reworded & d.str.contains(_REWORDED_SPIKE))).cast(pl.Int64),
        qb_scramble=d.str.contains(" scrambles").cast(pl.Int64),
        shotgun=d.str.contains("Shotgun").cast(pl.Int64),
        no_huddle=d.str.contains("No Huddle").cast(pl.Int64),
        aborted_play=d.str.contains("Aborted", literal=True).cast(pl.Int64),
    )
    # run_location / run_gap only meaningful on runs.
    df = df.with_columns(
        run_location=pl.when(pl.col("play_type") == "run").then(pl.col("run_location_raw")).otherwise(None),
        run_gap=pl.when(pl.col("play_type") == "run").then(pl.col("run_gap_raw")).otherwise(None),
    ).drop("run_location_raw", "run_gap_raw")
    # Refine play_type: kneels/spikes override the rush/pass base class only (nflfastR
    # translate_play_type_nfl), so a spike wiped out by a penalty stays no_play.
    scrimmage = pl.col("play_type").is_in(["pass", "run"])
    df = df.with_columns(
        play_type=pl.when(scrimmage & (pl.col("qb_kneel") == 1))
        .then(pl.lit("qb_kneel"))
        .when(scrimmage & (pl.col("qb_spike") == 1))
        .then(pl.lit("qb_spike"))
        .otherwise(pl.col("play_type"))
    )
    return _add_desc_flags(df)


# nflfastR's penalty-type pattern, ``(?<=PENALTY on .{1,50}, ).{1,50}(?=, [0-9]{1,2} yard)``, without the
# lookaround Rust's regex lacks: the lazy player part takes the first ", " (the lookbehind's leftmost start),
# the greedy group the longest type that still ends in ", <yards> yard".
_PENALTY_TYPE = r"PENALTY on .{1,50}?, (.{1,50}), [0-9]{1,2} yard"


def _add_desc_flags(df: pl.DataFrame) -> pl.DataFrame:
    """nflfastR's description flags: touchback, out of bounds, replay or challenge (and result), penalty type.

    Ports of ``add_nflscrapr_mutations`` (touchback, replay, penalty type) and ``clean_pbp`` (out of bounds).
    ``replay_or_challenge_result`` is ``upheld`` / ``reversed`` / ``confirmed`` from the text, else ``denied``,
    on a reviewed play only. ``penalty_type`` is set on penalty plays: the type named after the penalized
    player, a face mask's ``(15 Yards)`` dropped, with the two dynamic-kickoff types (2024+) winning.
    """
    d = pl.col("desc").fill_null("")
    lower = d.str.to_lowercase()
    penalized = ((pl.col("penalty") == 1) if "penalty" in df.columns else pl.lit(False)).fill_null(False)
    reviewed = d.str.contains(r"(?:Replay Official reviewed)|(?: challenged? )|(?:Challenged)")
    penalty_type = (
        d.str.extract(_PENALTY_TYPE, 1)
        .str.replace(r"\([0-9]{2} Yards\)", "")
        .str.replace_all(r"\s+", " ")
        .str.strip_chars()
    )
    return df.with_columns(
        touchback=lower.str.contains("touchback", literal=True).cast(pl.Int64),
        out_of_bounds=d.str.contains(r"(?:ran ob)|(?:pushed ob)|(?:sacked ob)").cast(pl.Int64),
        replay_or_challenge=reviewed.cast(pl.Int64),
        replay_or_challenge_result=pl.when(reviewed)
        .then(lower.str.extract(r" (upheld|reversed|confirmed)", 1).fill_null("denied"))
        .otherwise(None),
        penalty_type=pl.when(penalized == False)  # noqa: E712
        .then(None)
        .when(lower.str.contains("kickoff out of bounds", literal=True))
        .then(pl.lit("Kickoff Out of Bounds"))
        .when(lower.str.contains("kickoff short of landing zone", literal=True))
        .then(pl.lit("Kickoff Short of Landing Zone"))
        .otherwise(penalty_type),
    )


def add_pass_rush(df: pl.DataFrame) -> pl.DataFrame:
    """Derive the nflverse ``pass`` / ``rush`` 0/1 classification columns.

    Faithful port of nflfastR ``clean_pbp``'s derivation (reference §6, the
    block around ``helper_additional_functions.R`` lines 162-191), in its
    exact mutate order:

    1. ``pass = 1`` when ``desc`` matches ``( pass )|(sacked)|(scramble)``
       (case-sensitive, as in the R source) OR ``qb_scramble == 1``, else 0.
    2. ...unless a lowercase ``desc`` contains ``backward pass`` /
       ``backwards pass`` / ``lateral pass`` AND there is a rusher — then 0.
    3. ...and never on a kickoff (``kickoff_attempt == 1`` forces 0).
    4. :func:`sportsdataverse.nfl.shield_pbp.repairs.fix_weird_pass_plays` — the hardcoded 15-row
       false-positive override (reference §3) — applied HERE, before ``rush``,
       exactly where nflfastR applies it, so step 5 sees the fixed value.
    5. ``rush = 1`` when there is a rusher, ``qb_kneel == 0`` and the (fixed)
       ``pass == 0``, else 0.

    nflfastR's "is there a rusher" input is ``clean_pbp``'s regex-extracted
    ``rusher`` name; the native frame's equivalent is the structured-stats
    ``rusher_player_name`` (statIds 10-13 etc.). The two converge for this
    purpose: clean_pbp itself backfills/overwrites ``rusher`` from
    ``rusher_player_name`` on aborted/abnormal plays, and the one branch where
    they differ — 1999-2005 charting-fixed scrambles, where clean_pbp nulls
    ``rusher`` after promoting it to ``passer`` — is neutralized here because
    those rows have ``pass == 1`` (via ``qb_scramble``), which already forces
    ``rush = 0`` regardless of the rusher column.

    Must run AFTER :func:`sportsdataverse.nfl.shield_pbp.repairs.fix_scrambles`: the 1999-2005
    scramble backfill feeds step 1's ``qb_scramble == 1`` condition (in
    nflfastR, ``clean_pbp`` likewise runs long after ``fix_scrambles``).

    Args:
        df: A play frame carrying ``desc``, ``qb_scramble``, ``qb_kneel``,
            ``kickoff_attempt``, ``rusher_player_name`` (plus ``game_id`` /
            ``play_id`` for the step-4 override).

    Returns:
        ``df`` with ``pass`` and ``rush`` (Int64 0/1) added. Unchanged if
        empty or if any required input column is absent.

    Note:
        The sdv-py sibling port (``sportsdataverse/nfl/nfl_clean.py``) derives
        ``pass``/``rush`` from the CLEANED ``rusher`` column, while this module
        uses the raw ``rusher_player_name``; the two can theoretically diverge
        on lateral/direct-snap plays, where the abnormal-play overwrite can null
        the cleaned ``rusher`` without ``pass`` being forced to 1.

        Null-``desc`` divergence: step 1's ``d = pl.col("desc").fill_null("")``
        makes a null ``desc`` match none of the base regexes, so ``pass`` comes
        out ``0``, whereas nflfastR's R regex propagates ``NA`` through to
        ``pass`` on the same row.
    """
    if df.height == 0:
        return df
    required = {"desc", "qb_scramble", "qb_kneel", "kickoff_attempt", "rusher_player_name"}
    if not required <= set(df.columns):
        return df

    d = pl.col("desc").fill_null("")
    has_rusher = pl.col("rusher_player_name").is_not_null()

    # Steps 1-3: base detection, backward/lateral exclusion, kickoff exclusion.
    df = df.with_columns(
        **{
            "pass": pl.when(d.str.contains(r"( pass )|(sacked)|(scramble)") | (pl.col("qb_scramble") == 1))
            .then(1)
            .otherwise(0)
            .cast(pl.Int64)
        }
    )
    df = df.with_columns(
        **{
            "pass": pl.when(
                d.str.to_lowercase().str.contains(r"(backward pass)|(backwards pass)|(lateral pass)") & has_rusher
            )
            .then(0)
            .when(pl.col("kickoff_attempt") == 1)
            .then(0)
            .otherwise(pl.col("pass"))
        }
    )
    # Step 4: hardcoded false-positive override — BEFORE rush, per nflfastR.
    df = fix_weird_pass_plays(df)
    # Step 5: rush from the fixed pass.
    df = df.with_columns(
        rush=pl.when(has_rusher & (pl.col("qb_kneel") == 0) & (pl.col("pass") == 0)).then(1).otherwise(0).cast(pl.Int64)
    )
    return df


def add_qb_dropback(df: pl.DataFrame) -> pl.DataFrame:
    """Add ``qb_dropback`` (reference §14, ``helper_add_nflscrapr_mutations.R``
    lines 438-445): ``play_type == "pass" | (play_type == "run" & qb_scramble == 1)``.

    Read from ``play_type``, not ``pass``: a pass a penalty nullified keeps ``pass == 1`` but is a ``no_play``,
    and nflfastR does not count it (~1,270 such rows a season were dropbacks here before).

    Runs BEFORE :func:`sportsdataverse.nfl.shield_pbp.repairs.fix_scrambles`, as in nflfastR: a scramble the
    1999-2005 charting backfill adds is not a dropback.

    Args:
        df: A play frame carrying ``play_type`` and ``qb_scramble``.

    Returns:
        ``df`` with ``qb_dropback`` (Int32 0/1, null where ``play_type`` is) added. Unchanged if empty or
        if either required column is absent.
    """
    if df.height == 0:
        return df
    if not {"play_type", "qb_scramble"} <= set(df.columns):
        return df
    dropback = (pl.col("play_type") == "pass") | ((pl.col("play_type") == "run") & (pl.col("qb_scramble") == 1))
    # R's if_else passes NA through: no play_type (a GAME_START / END marker, or a row the parser could not type)
    # is a null dropback, not a 0
    df = df.with_columns(
        qb_dropback=pl.when(pl.col("play_type").is_null()).then(None).when(dropback).then(1).otherwise(0).cast(pl.Int32)
    )
    return df
