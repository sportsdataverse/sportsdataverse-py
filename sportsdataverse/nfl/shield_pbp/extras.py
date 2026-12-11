"""SDV extension columns on the Shield (``model_pbp``) play-by-play: what the play text says that nflverse drops.

Appended after the nflverse columns, which stay untouched. Each is read from ``desc`` (null where it is null):

- ``penalty_declined`` (0/1: a foul was declined; a declined "10-second runoff" is not one) and the first declined
  foul's ``penalty_declined_type`` / ``_team`` / ``_player``:
  nflverse leaves a play whose only foul was declined at ``penalty`` 0 with no ``penalty_type``.
- ``holder_player_name`` / ``_id`` and ``long_snapper_player_name`` / ``_id`` ("Holder-X", "Center-X"); an id is
  the one the same game's other ``*_player_name`` columns give that name, null when they give none or two
  (2026: 98% of holders, mostly punters, but 13% of long snappers, who seldom appear in another column). The
  match is within the game, not the team, so a namesake on the other side could lend his id (0-4 plays a season).
  A no-play's crew is null (nflverse's ``play_type`` "no_play"), as the ESPN processor leaves it.
- ``replay_assist`` (0/1) and ``replay_assist_kind`` ("ball spot", "penalty", "first down", ...): the 2026 rule's
  "The ball spot was assisted by replay".
- ``injury_mention`` (0/1): "X was injured during the play" or an "Injury Update" ("... has returned").
- ``eligible_report`` (0/1): "X reported in as eligible".
- ``fg_miss_direction``: a missed field goal or extra point's ``wide_left``, ``wide_right``, ``left_upright``,
  ``right_upright``, ``crossbar`` or ``short``.
- ``direct_snap`` (0/1): "Direct snap to X".
- ``st_formation``: ``punt`` / ``field_goal`` / ``kick`` (a try) / ``onside_kick`` for the text's "(Punt formation)",
  "(Field Goal formation)", "(Kick formation)" and "(Onside Kick formation)"; the offensive "(Run formation)" /
  "(Pass formation)" packages are not special-teams units and stay null.
- ``rz_play``, ``scoring_opp``, ``under_2``, ``middle_8`` (0/1): CFB's definitions on nflverse columns
  (``yardline_100`` within 20 / 40, ``half_seconds_remaining`` within 120, ``game_seconds_remaining`` 1,560-2,040).
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.nfl.nfl_text_flags import crew_from_text
from sportsdataverse.nfl.shield_pbp.game_id import _RELOCATED

#: GSIS desc club codes that differ from nflverse's (2026: LAR, AZ; older: JAC, BLT, CLV, the relocations).
_DESC_TEAM = {
    **_RELOCATED,
    "JAC": "JAX",
    "LAR": "LA",
    "BLT": "BAL",
    "CLV": "CLE",
    "HST": "HOU",
    "AZ": "ARI",
    "ARZ": "ARI",
    "LARC": "LAC",  # the Chargers' GSIS code in 2020-22 text
}
#: "Penalty on KC-C.Humphrey, Offensive Holding, declined." / "Penalty on NYJ-B.Winters, Face Mask (15 Yards), declined."
_DECLINED_RE = r"(?i)penalty on ([A-Z]{2,4})(?:-(?:\d+-)?([^,]+))?(?:, ([^,]+?))?(?: \(\d+ yards?\))?, declined"
_REPLAY_ASSIST_RE = r"(?i)the ([a-z ]+?) was assisted by replay"
_FG_MISS_RE = r"(?i)(?:field goal|extra point) is no good, ([a-z ]+?)(?:,|\.|$)"
_FG_MISS = {
    "wide left": "wide_left",
    "wide right": "wide_right",
    "hit left upright": "left_upright",
    "hit right upright": "right_upright",
    "hit crossbar": "crossbar",
    "short": "short",
}
_OUTPUTS = (
    "penalty_declined",
    "penalty_declined_type",
    "penalty_declined_team",
    "penalty_declined_player",
    "holder_player_name",
    "holder_player_id",
    "long_snapper_player_name",
    "long_snapper_player_id",
    "replay_assist",
    "replay_assist_kind",
    "injury_mention",
    "eligible_report",
    "fg_miss_direction",
    "direct_snap",
    "st_formation",
    "rz_play",
    "scoring_opp",
    "under_2",
    "middle_8",
)


def _flag(text: pl.Expr, pattern: str) -> pl.Expr:
    return text.str.contains(pattern).cast(pl.Int8)


def _within(col: str, df: pl.DataFrame, lo: float, hi: float) -> pl.Expr:
    if col not in df.columns:
        return pl.lit(None, pl.Int8)
    return pl.col(col).cast(pl.Float64, strict=False).is_between(lo, hi).cast(pl.Int8)


def _crew_ids(df: pl.DataFrame) -> pl.DataFrame:
    """``holder_player_id`` / ``long_snapper_player_id`` from the names the game's other actor columns pair with one id."""
    pairs = [
        (c, c.removesuffix("_name") + "_id")
        for c in df.columns
        if c.endswith("_player_name")
        and c.removesuffix("_name") + "_id" in df.columns
        and not c.startswith(("holder", "long_snapper"))
    ]
    if not pairs or "game_id" not in df.columns:
        return df.with_columns(
            pl.lit(None, pl.String).alias("holder_player_id"), pl.lit(None, pl.String).alias("long_snapper_player_id")
        )
    names = pl.concat(
        [
            df.select("game_id", pl.col(n).cast(pl.String).alias("_name"), pl.col(i).cast(pl.String).alias("_id"))
            for n, i in pairs
        ]
    ).drop_nulls()
    # a name the game pairs with exactly one id
    lookup = (
        names.unique()
        .group_by("game_id", "_name")
        .agg(pl.col("_id").first(), pl.len().alias("_n"))
        .filter(pl.col("_n") == 1)
    )
    for role in ("holder", "long_snapper"):
        df = df.join(
            lookup.select(
                "game_id", pl.col("_name").alias(f"{role}_player_name"), pl.col("_id").alias(f"{role}_player_id")
            ),
            on=["game_id", f"{role}_player_name"],
            how="left",
        )
    return df


def add_sdv_extras(df: pl.DataFrame) -> pl.DataFrame:
    """Append the SDV extension columns (module docstring) to a Shield nflverse-shape frame.

    Args:
        df: The Shield build frame: ``desc`` and ``game_id``, and (read when present) ``yardline_100``,
            ``half_seconds_remaining``, ``game_seconds_remaining`` and the ``*_player_name`` / ``*_player_id``
            actor columns. A recompute replaces earlier extras.

    Returns:
        ``df`` with the extension columns appended in their documented order and dtypes, rows unchanged.

    Example:
        On a season's published Shield pbp (``build_pbp`` already appends them to a fresh build)::

            from sportsdataverse.nfl import load_nfl_model_pbp
            from sportsdataverse.nfl.shield_pbp.extras import add_sdv_extras
            plays = add_sdv_extras(load_nfl_model_pbp([2026]))

    See Also:
        * `nflfastR`_ -- the nflverse columns these extend

    .. _nflfastR: https://www.nflfastr.com
    """
    df = df.drop(*_OUTPUTS, strict=False)
    # cast: an all-null desc arrives as pl.Null under polars 2, which `.str` rejects
    text = pl.col("desc").cast(pl.String) if "desc" in df.columns else pl.lit(None, pl.String)
    declined = text.str.extract_groups(_DECLINED_RE)
    # older text puts a jersey number first or a space after the initial ("Holder-4-B.Barker", 2002; "Holder-S. Lechler",
    # 2001-03): both normalized to "Holder-S.Lechler" before the shared reader
    crew = crew_from_text(
        text.str.replace_all(r"\b(Holder|Center)-(?:\d+-)?([A-Z][\w']*)\. ", "${1}-${2}.").str.replace_all(
            r"\b(Holder|Center)-\d+-", "${1}-"
        )
    )
    # a no-play's crew stays null, as the ESPN processor leaves it (nfl_text_flags.fill_crew_from_text)
    live = pl.col("play_type").fill_null("") != "no_play" if "play_type" in df.columns else pl.lit(True)
    miss = text.str.extract(_FG_MISS_RE, 1).str.to_lowercase()
    out = df.with_columns(
        penalty_declined=_flag(text, _DECLINED_RE),
        penalty_declined_type=declined.struct.field("3").str.strip_chars(),
        penalty_declined_team=declined.struct.field("1").str.to_uppercase().replace(_DESC_TEAM),
        penalty_declined_player=declined.struct.field("2").str.strip_chars(),
        holder_player_name=pl.when(live).then(crew["holder_player_name"]),
        long_snapper_player_name=pl.when(live).then(crew["long_snapper_player_name"]),
        replay_assist=_flag(text, _REPLAY_ASSIST_RE),
        replay_assist_kind=text.str.extract(_REPLAY_ASSIST_RE, 1).str.to_lowercase(),
        injury_mention=_flag(text, r"(?i)was injured during the play|injury update"),
        eligible_report=_flag(text, r"(?i)reported in as eligible"),
        fg_miss_direction=miss.replace_strict(_FG_MISS, default=None, return_dtype=pl.String),
        direct_snap=_flag(text, r"(?i)\bdirect snap to\b"),
        st_formation=pl.when(text.str.contains(r"(?i)\(punt formation\)"))
        .then(pl.lit("punt"))
        .when(text.str.contains(r"(?i)\(field goal formation\)"))
        .then(pl.lit("field_goal"))
        .when(text.str.contains(r"(?i)\(onside kick formation\)"))
        .then(pl.lit("onside_kick"))
        .when(text.str.contains(r"(?i)\(kick formation\)"))
        .then(pl.lit("kick")),
        rz_play=_within("yardline_100", df, 0, 20),
        scoring_opp=_within("yardline_100", df, 0, 40),
        under_2=_within("half_seconds_remaining", df, 0, 120),
        middle_8=_within("game_seconds_remaining", df, 1560, 2040),
    )
    out = _crew_ids(out)
    return out.select(*[c for c in out.columns if c not in _OUTPUTS], *_OUTPUTS)
