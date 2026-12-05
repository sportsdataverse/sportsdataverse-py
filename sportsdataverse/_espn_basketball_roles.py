"""Labeled actor roles and ``shot_distance`` for the ESPN basketball pbp (nba / wnba / mbb / wbb).

ESPN names a play's players only by position (``athlete_id_{1,2,3}``). Which role a slot holds
follows from the play type and the slot:

- a field goal or free throw: slot 1 shoots. On a made field goal slot 2 assisted; on a missed
  one (NBA / WNBA) slot 2 blocked it.
- a turnover: slot 1 lost the ball, slot 2 (NBA / WNBA) stole it.
- a foul, a rebound: slot 1.
- a substitution: NBA / WNBA slot 1 enters and slot 2 leaves. College ships one row per player,
  and its text (``subbing in`` / ``subbing out``) says which.
- a jump ball: NBA / WNBA slots 1 and 2 are the two jumpers and slot 3 the player who gains
  possession. The winner is the jumper on slot 3's team (box score), the loser the other one;
  with no slot 3 ("Detroit gains possession") neither is labeled. Recent games list the winner
  first, older ones (2005-17 checked) do not, so the slot order alone is not used. College ships
  one player; its text (``Jump Ball won by`` / ``lost by``) says which.
- college ships the steal and the block as their own rows (``Steal``, ``Block Shot``): slot 1.

The play text fills a role only where its slot is empty, and only with a player in the game's
box score (a text name that matches no box-score player, such as a team rebound's team, fills
nothing). Every regex reads both text families, NBA / WNBA (``(X assists)``, ``X blocks Y's``,
``(X steals)``) and college (``Assisted by X.``, ``X Block.``, ``X Steal.``, ``Foul on X.``,
``X Defensive Rebound.``, ``X subbing out for TEAM``); 2025-26 WBB mixes the two.

Three corrections read the text where a slot is filled:

- Some older NBA / WNBA turnovers put the stealer in slot 1 ("A bad pass (B steals)", "A Bad Pass.
  Stolen by B." with slot 1 = B). When the text's stealer is slot 1's player, or its turnover is
  slot 2's, slot 1 is the steal and slot 2 the turnover.
- Older WBB types a steal row "Lost Ball Turnover"; its text ("B Steal.") makes it a steal row.
- A college make credited to no shooter ("team makes 23-foot three point jumper (X assists)") ships
  the assister alone in slot 1: when the text's assister is slot 1's player and slot 2 is empty,
  slot 1 is the assister and the shooter is null.
"""

from __future__ import annotations

import re
import unicodedata

import polars as pl

from sportsdataverse._espn_basketball_pbp import FREE_THROW

ROLES = (
    "shooter",
    "assist",
    "block",
    "steal",
    "turnover",
    "foul",
    "rebound",
    "sub_in",
    "sub_out",
    "jump_ball_winner",
    "jump_ball_loser",
    "jump_ball_recoverer",
)

# Text names per role, tried in order (NBA / WNBA and college forms). Polars regex has no
# lookaround: a lazy name stops at the first verb or lowercase word that follows it.
TEXT_NAMES: dict[str, tuple[str, ...]] = {
    "shooter": (r"^(.+?) (?:makes|misses|made|missed) ", r" blocks (.+?) ?'s "),
    "assist": (r"\(([^()]+?) assists?\)", r"(?i)assisted by (.+?)\.?\s*$"),
    "block": (r"^(.+?) blocks ", r"^(.+?) Block\.?\s*$"),
    "steal": (r"\(([^()]+?) steals?\)", r"^(.+?) Steal\.?\s*$", r"(?i)stolen by (.+?)\.?\s*$"),
    # older college offensive fouls ship as one "Foul Turnover" row reading "Foul on X"
    "turnover": (
        r"(?i)^foul on (.+?)\.?\s*$",
        r"^(.+?) (?:Bad Pass|Lost Ball|Traveling|Turnover|Offensive Foul|Out[ -]of[ -]Bounds|Shot Clock|Double Dribble|Back Court)\b",
        r"^([A-Z].*?)\s+[a-z0-9]",
    ),
    # older WNBA fouls are Title Case ("X Personal Foul. Her 1st Personal Foul."), so that form goes
    # before the lowercase one, which would read past it
    "foul": (
        r"(?i)foul on (.+?)\.?\s*$",
        r"^Double technical foul: (.+?) and ",
        r"^(.+?) (?:Personal|Shooting|Offensive|Loose Ball|Technical|Flagrant|Away From Play|Clear Path|Inbound)\b",
        r"^([A-Z].*?) [a-z0-9(]",
    ),
    "rebound": (r"(?i)^(.+?) (?:offensive|defensive) rebound",),
    "sub_in": (r"^(.+?) enters the game for ", r"^(.+?) subbing in\b"),
    "sub_out": (r" enters the game for (.+)$", r"^(.+?) subbing out\b"),
    "jump_ball_recoverer": (r"\(([^()]+?) gains possession\)",),
}

# The columns add_roles appends, in order, with their dtypes (the ids follow ``athlete_id_1``: Int32
# in all four releases). They are processor columns the published releases predate: a release
# reprocess carries them into ``load_<lg>_pbp``.
ROLE_COLUMNS: dict[str, pl.DataType] = {
    **{c: dt for r in ROLES for c, dt in ((f"{r}_player_id", pl.Int32()), (f"{r}_player_name", pl.String()))},
    "shot_distance": pl.Float64(),
}

# "23-foot three point jumper"; older WNBA "missed 8 ft Two Point Shot"
_FOOT = r"(\d+)(?:-foot| ft\b)"
# ESPN's "not located" sentinel is about -2.1e8; a real coordinate is a few dozen feet.
_COORD_FLOOR = -1000.0


# dots and apostrophes (straight, typographic U+2019, backtick) drop out of a name key
_PUNCT = "[.'\u2019`]"


def name_key(name: str) -> str:
    """Case-, accent- and punctuation-folded player name (``"Ja'naya Dugalić Jr."`` -> ``"janaya dugalic jr"``)."""
    plain = "".join(c for c in unicodedata.normalize("NFKD", name) if not unicodedata.combining(c))
    return re.sub(r"[-\s]+", " ", re.sub(_PUNCT, "", plain.lower())).strip()


def _key(expr: pl.Expr) -> pl.Expr:
    """:func:`name_key` as a polars expression."""
    return (
        expr.str.normalize("NFKD")
        .str.replace_all(r"\p{Mn}", "")
        .str.to_lowercase()
        .str.replace_all(_PUNCT, "")
        .str.replace_all(r"[-\s]+", " ")
        .str.strip_chars()
    )


def text_name(role: str) -> pl.Expr:
    """The ``role``'s player as the play text names them (String, null when no form matches)."""
    txt = pl.col("text").fill_null("")
    return pl.coalesce([txt.str.extract(p, 1).str.strip_chars() for p in TEXT_NAMES[role]])


def _flags(columns: list[str]) -> dict[str, pl.Expr]:
    """Boolean play-kind masks, from ``type_text`` and the ESPN play flags."""
    tt = pl.col("type_text").fill_null("") if "type_text" in columns else pl.lit("")
    txt = pl.col("text").fill_null("")

    def flag(c: str) -> pl.Expr:
        return (pl.col(c) == True).fill_null(False) if c in columns else pl.lit(False)

    ft = tt.str.contains(FREE_THROW)
    shot = flag("shooting_play")
    fga = shot & ~ft
    # older WBB types a steal row "Lost Ball Turnover"; its text ("X Steal.") says it is the steal
    steal_row = tt.str.contains(r"(?i)^steal$") | txt.str.contains(r"^\S.* Steal\.?\s*$")
    # through 2013 the college (and early WNBA) "Foul Turnover" types both: the foul reads "Foul on X"
    # (college) or "X Foul. Y gains possession." (WNBA 2011-12); the WNBA "X Foul" with no more is the
    # turnover half of an offensive foul, on the clock of its "Offensive Foul" row
    foul_tov = tt.str.contains(r"(?i)^foul turnover$")
    foul_text = txt.str.contains(r"(?i)^(?:team )?foul\b|\bfoul on\b|gains possession|draws")
    tov = tt.str.contains(r"(?i)turnover|^traveling$") & ~steal_row & ~(foul_tov & foul_text)
    # NBA/WNBA "PersonalBlock" is a blocking foul; WBB 2010-13 types the blocked-shot row so ("X Block.")
    block_row = tt.str.contains(r"(?i)^block") | (tt.str.contains(r"(?i)^personal ?block$") & ~foul_text)
    return {
        "ft": ft,
        "shot": shot,
        "fga": fga,
        "made": fga & flag("scoring_play"),
        "missed": fga & ~flag("scoring_play"),
        "tov": tov,
        # "Shooting Block" / "PersonalBlock" are blocking fouls and "PersonalTake" a take foul, not blocks
        "foul": tt.str.contains(r"(?i)foul|charge|technical|flagrant|take|personal ?block|shooting ?block")
        & ~ft
        & ~tov
        & ~block_row
        & ~(foul_tov & ~foul_text),
        "rebound": tt.str.contains(r"(?i)rebound"),
        "sub": tt.str.contains(r"(?i)substitution"),
        "jump": tt.str.contains(r"(?i)^jump ?ball$") & ~txt.str.contains(r"(?i)violation"),
        "steal_row": steal_row,
        "block_row": block_row,
        "in_text": txt.str.contains(r"(?i)subbing in|enters the game"),
        "out_text": txt.str.contains(r"(?i)subbing out|leaves the game"),
        "won_text": txt.str.contains(r"(?i)won by"),
        "lost_text": txt.str.contains(r"(?i)lost by"),
    }


def _slot_roles(f: dict[str, pl.Expr], a1: pl.Expr, a2: pl.Expr, a3: pl.Expr) -> dict[str, pl.Expr]:
    """Each role's id from the slots alone (null where the play has no such role).

    ``f["tov_swap"]`` marks a turnover whose slot 1 is the stealer, ``f["assist_first"]`` a make
    whose only slot is the assister (``"team makes ... (X assists)"``).
    """
    swap = f["tov_swap"]
    none = pl.lit(None, dtype=pl.Int32)
    pair = a2.is_not_null()

    def when(mask: pl.Expr, value: pl.Expr) -> pl.Expr:
        return pl.when(mask).then(value).otherwise(none)

    return {
        "shooter": when(f["shot"] & ~f["assist_first"], a1),
        "assist": pl.when(f["made"] & f["assist_first"]).then(a1).when(f["made"]).then(a2).otherwise(none),
        "block": pl.when(f["block_row"]).then(a1).when(f["missed"]).then(a2).otherwise(none),
        "steal": pl.when(f["steal_row"])
        .then(a1)
        .when(f["tov"] & swap)
        .then(a1)
        .when(f["tov"])
        .then(a2)
        .otherwise(none),
        "turnover": pl.when(f["tov"] & swap).then(a2).when(f["tov"]).then(a1).otherwise(none),
        "foul": when(f["foul"], a1),
        "rebound": when(f["rebound"], a1),
        "sub_in": when(f["sub"] & (pair | (f["in_text"] & ~f["out_text"])), a1),
        "sub_out": pl.when(f["sub"] & pair).then(a2).when(f["sub"] & f["out_text"]).then(a1).otherwise(none),
        "jump_ball_winner": pl.when(f["jump"] & pair & f["a1_wins"])
        .then(a1)
        .when(f["jump"] & pair & f["a2_wins"])
        .then(a2)
        .when(f["jump"] & ~pair & f["won_text"] & ~f["lost_text"])
        .then(a1)
        .otherwise(none),
        "jump_ball_loser": pl.when(f["jump"] & pair & f["a1_wins"])
        .then(a2)
        .when(f["jump"] & pair & f["a2_wins"])
        .then(a1)
        .when(f["jump"] & ~pair & f["lost_text"])
        .then(a1)
        .otherwise(none),
        "jump_ball_recoverer": when(f["jump"], a3),
    }


def _role_masks(f: dict[str, pl.Expr]) -> dict[str, pl.Expr]:
    """The plays on which a role's text name may fill an empty slot."""
    return {
        "shooter": f["shot"],
        "assist": f["made"],
        "block": f["block_row"] | f["missed"],
        "steal": f["steal_row"] | f["tov"],
        "turnover": f["tov"],
        "foul": f["foul"],
        "rebound": f["rebound"],
        "sub_in": f["sub"],
        "sub_out": f["sub"],
        "jump_ball_recoverer": f["jump"],
    }


def shot_distance(columns: list[str]) -> pl.Expr:
    """Field-goal distance in feet (Float64): the text's ``N-foot``, else ESPN's shot coordinates.

    The coordinate fallback is the distance from the hoop at ESPN's ``(25, 0)``, truncated to whole
    feet. ESPN's coordinates are whole feet, so it is good to about a foot: on the 3,871 field
    goals that carry both, it equals the text on 64% (NBA) to 75% (WNBA) and is within a foot on all.
    Free throws, non-shots and unlocated shots are null.
    """
    f = _flags(columns)
    from_text = pl.col("text").fill_null("").str.extract(_FOOT, 1).cast(pl.Float64, strict=False)
    if "coordinate_x_raw" in columns and "coordinate_y_raw" in columns:
        x, y = pl.col("coordinate_x_raw").cast(pl.Float64), pl.col("coordinate_y_raw").cast(pl.Float64)
        dist = ((x - 25.0) ** 2 + y**2).sqrt().floor()
        from_xy = pl.when((x > _COORD_FLOOR) & (y > _COORD_FLOOR)).then(dist)
    else:
        from_xy = pl.lit(None, dtype=pl.Float64)
    return pl.when(f["fga"]).then(pl.coalesce(from_text, from_xy)).cast(pl.Float64).alias("shot_distance")


def add_roles(pbp: pl.DataFrame, box_names: dict[int, str], box_teams: dict[int, int] | None = None) -> pl.DataFrame:
    """Append ``{role}_player_id`` / ``{role}_player_name`` for every role in :data:`ROLES`, and ``shot_distance``.

    Args:
        pbp: A release-shaped ESPN basketball pbp for one game, ``athlete_name_{1,2,3}`` included.
        box_names: The game's box-score ``{athlete_id: display name}``.
        box_teams: The game's box-score ``{athlete_id: team_id}``, which picks the jump-ball winner
            (the jumper on the recoverer's team). Without it NBA / WNBA jump balls get no winner or loser.

    Returns:
        ``pbp`` with the ids (the ``athlete_id_1`` dtype) and names (String) appended, role by role,
        then ``shot_distance`` (Float64), the :data:`ROLE_COLUMNS`. An empty ``pbp`` gets them as
        zero-row columns. A ``shot_distance`` the frame already carries (the live CDN path's
        ``shotDistance``) is kept, cast to Float64; this one fills only its nulls.
    """
    cols = pbp.columns
    id_dt = pbp.schema["athlete_id_1"] if "athlete_id_1" in cols else pl.Int32()
    if pbp.is_empty():
        return pbp.with_columns(
            pl.lit(None, dtype=id_dt if c.endswith("_player_id") else dt).alias(c) for c, dt in ROLE_COLUMNS.items()
        )
    a1, a2, a3 = (
        pl.col(f"athlete_id_{i}").cast(pl.Int32) if f"athlete_id_{i}" in cols else pl.lit(None, dtype=pl.Int32)
        for i in (1, 2, 3)
    )
    f = _flags(cols)
    name1 = pl.col("athlete_name_1") if "athlete_name_1" in cols else pl.lit(None, dtype=pl.String)
    name2 = pl.col("athlete_name_2") if "athlete_name_2" in cols else pl.lit(None, dtype=pl.String)
    stealer_first = (_key(name1) == _key(text_name("steal"))) | (_key(name2) == _key(text_name("turnover")))
    f["tov_swap"] = (f["tov"] & stealer_first).fill_null(False)
    f["assist_first"] = (f["made"] & a2.is_null() & (_key(name1) == _key(text_name("assist")))).fill_null(False)
    teams = {int(k): int(v) for k, v in (box_teams or {}).items()}

    def team(a: pl.Expr) -> pl.Expr:
        if not teams:
            return pl.lit(None, dtype=pl.Int64)
        return a.replace_strict(teams, default=None, return_dtype=pl.Int64)

    f["a1_wins"] = (team(a1) == team(a3)).fill_null(False)
    f["a2_wins"] = (team(a2) == team(a3)).fill_null(False) & ~f["a1_wins"]
    slots = _slot_roles(f, a1, a2, a3)
    masks = _role_masks(f)
    keys: dict[str, int | None] = {}
    for aid, nm in box_names.items():
        k = name_key(nm)
        keys[k] = None if k in keys and keys[k] != aid else aid
    by_key = {k: v for k, v in keys.items() if v is not None}
    names = {int(k): v for k, v in box_names.items()}
    out = []
    for role in ROLES:
        rid = slots[role]
        if role in TEXT_NAMES and by_key:
            from_text = _key(text_name(role)).replace_strict(by_key, default=None, return_dtype=pl.Int32)
            rid = pl.coalesce(rid, pl.when(masks[role]).then(from_text))
        out.append(rid.cast(id_dt).alias(f"{role}_player_id"))
        nm = rid.replace_strict(names, default=None, return_dtype=pl.String) if names else pl.lit(None, pl.String)
        out.append(nm.alias(f"{role}_player_name"))
    dist = shot_distance(cols)
    if "shot_distance" in cols:
        # the NBA / WNBA live CDN path ships its own two-decimal shotDistance: it wins, ours fills the gaps
        dist = pl.coalesce(pl.col("shot_distance").cast(pl.Float64, strict=False), dist).alias("shot_distance")
    return pbp.with_columns(*out, dist)
