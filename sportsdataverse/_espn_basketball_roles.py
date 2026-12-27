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

The text also corrects the fields where the two disagree:

- ``type_text`` is wrong on whole games: every foul and turnover of 41 WNBA games in September 2012 is
  a "JumpShot", 244 MBB 2018 games type every play "Not Available", and NBA 2013 types some shots
  "Offensive Rebound". When the text states the event (:data:`TEXT_KINDS`), it decides, and
  ``type_text`` decides the rest. The slots of such a row can belong to the event it is typed as, so
  there the text names the players and a slot counts only where its name does not disagree.
- ESPN sometimes leaves out a player its box score does not know, and the other player on the play
  moves up to slot 1 ("A enters the game for B" with slot 1 = B; also "A bad pass (B steals)" with
  slot 1 = B, and "team makes ... (B assists)"). When the text names slot 1's player second, slot 1
  holds the second role (assist, block, steal, sub_out, the fouled player) and slot 2, or the text,
  the first.
- WBB box scores through 2013 list only part of each team. A player the text names but the box does
  not gets a ``{role}_player_name``, when the name is clearly a person's (:func:`_people`); the id is
  ESPN's slot id, null when the slot is empty.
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
    "shooter": (r"^(.+?) (?:makes|misses|made|missed) ", r" blocks (.+?) ?'s? ", r"^(.+?)'s? .* blocked by "),
    "assist": (r"\(([^()]+?) assists? ?\)", r"(?i)assisted by (.+?)\.?\s*$"),
    "block": (r"^(.+?) blocks ", r"^(.+?) Block\.?\s*$", r"(?i)blocked by (.+?)\.?\s*$"),
    # NBA 2013-18 and WNBA 2012-18 also write "X possession lost ball turnoverY" (the name glued on)
    "steal": (
        r"\(([^()]+?) steals? ?\)",
        r"^(.+?) Steal\.?\s*$",
        r"(?i)stolen by (.+?)\.?\s*$",
        r" turnover ?([A-Z]\S* \S.*?)\s*$",
    ),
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
    # a long college name cuts the word off ("Danielle Hamilton-Carter Defensive Reboun.")
    "rebound": (r"(?i)^(.+?) (?:offensive|defensive) rebo",),
    "sub_in": (r"^(.+?) enters the game for ", r"^(.+?) subbing in\b"),
    "sub_out": (r"(?:^| )enters the game for (.+)$", r"^(.+?) subbing out\b"),
    "jump_ball_recoverer": (r"\(([^()]+?) gains possession ?\)",),
}

# The fouled player is no role: ESPN's second slot already holds the name. It only checks the slot order.
_FOULED = (r"\(([^()]+?) draws the foul ?\)",)

# The two players of one play, in slot order, by play kind (a block names the shooter second in the text).
_PAIRS = (
    ("made", "shooter", "assist"),
    ("missed", "shooter", "block"),
    ("tov", "turnover", "steal"),
    ("foul", "foul", "fouled"),
    ("sub", "sub_in", "sub_out"),
)

_VERB = r"\b(?:[Mm]akes|[Mm]isses|[Mm]ade|[Mm]issed)\b"
_SHOT_NOUN = r"(?i:shot|jumper|lay-?up|dunk|pointer|hook|tip)"
#: The event a play's text states, first match wins; a text that matches none leaves it to ``type_text``.
TEXT_KINDS: tuple[tuple[str, str], ...] = (
    ("foul", r"(?i)\bfoul on \S|\bdraws the foul\b"),
    ("ft", rf"{_VERB}.*(?i:free throw)"),
    ("fga", rf"{_VERB} .*{_SHOT_NOUN}| blocks .+'s? .*{_SHOT_NOUN}|{_SHOT_NOUN} blocked by "),
    ("rebound", r"(?i)\b(?:offensive|defensive|dead ?-?ball)(?: team)? reb"),
    ("tov", r"(?i)\bturnover\b|\bbad pass\b|\blost ball\b"),
    ("foul", r"(?i)\b(?:personal|shooting|loose ball) (?:foul|block|blocking foul|take)\b"),
    ("steal_row", r"^\S.* Steal\.?\s*$"),
    ("block_row", r"^\S.* Block\.?\s*$"),
    ("sub", r"(?i)\benters the game\b|\bsubbing (?:in|out)\b"),
)

#: Read only where ``type_text`` names a shot or a rebound: on a row typed as a foul or a turnover the same
#: words sit on both ("X offensive foul" is the foul row and its turnover half).
_MISTYPED_KINDS: tuple[tuple[str, str], ...] = (
    ("tov", r"(?i)\btravell?ing\b"),
    ("foul", r"(?i)\b(?:offensive|technical) foul\b"),
)
_SHOT_TYPE = r"(?i)shot|dunk|layup|free ?throw|rebound"  # college types "MadeFreeThrow"

# The columns add_roles appends, in order, with their dtypes (the ids follow ``athlete_id_1``: Int32
# in all four releases). ``load_<lg>_pbp`` has them too, in the release's own order.
ROLE_COLUMNS: dict[str, pl.DataType] = {
    **{c: dt for r in ROLES for c, dt in ((f"{r}_player_id", pl.Int32()), (f"{r}_player_name", pl.String()))},
    "shot_distance": pl.Float64(),
}

# "23-foot three point jumper", WNBA 2012 "9- foot jumper"; older WNBA "missed 8 ft Two Point Shot"
_FOOT = r"(\d+)(?:- ?foot| ft\b)"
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
    return pl.coalesce(
        [txt.str.extract(p, 1).str.strip_chars() for p in (_FOULED if role == "fouled" else TEXT_NAMES[role])]
    )


def text_kind(columns: list[str]) -> pl.Expr:
    """The event the play text states (:data:`TEXT_KINDS`, String), null where it states none.

    A coach's challenge or a review quotes the call it is about, so its text is not read as that call.
    """
    tt = pl.col("type_text").fill_null("") if "type_text" in columns else pl.lit("")
    txt = pl.col("text").fill_null("")
    review = tt.str.contains(r"(?i)challenge|review") | txt.str.contains(r"(?i)challenge|overturned|\breview")
    out = pl.lit(None, dtype=pl.String)
    for kind, pattern in _MISTYPED_KINDS:
        out = pl.when(tt.str.contains(_SHOT_TYPE) & txt.str.contains(pattern)).then(pl.lit(kind)).otherwise(out)
    for kind, pattern in reversed(TEXT_KINDS):
        out = pl.when(txt.str.contains(pattern)).then(pl.lit(kind)).otherwise(out)
    return pl.when(~review).then(out)


def _flags(columns: list[str], kind: pl.Expr | None = None) -> dict[str, pl.Expr]:
    """Boolean play-kind masks: the event the text states, else ``type_text`` and the ESPN play flags.

    ``kind`` is :func:`text_kind` already computed, as :func:`with_flags` passes it.
    """
    tt = pl.col("type_text").fill_null("") if "type_text" in columns else pl.lit("")
    txt = pl.col("text").fill_null("")
    kind = text_kind(columns) if kind is None else kind

    def flag(c: str) -> pl.Expr:
        return (pl.col(c) == True).fill_null(False) if c in columns else pl.lit(False)

    def pick(name: str, by_type: pl.Expr) -> pl.Expr:
        return pl.when(kind.is_null()).then(by_type).otherwise(kind == name)

    typed_ft = tt.str.contains(FREE_THROW)
    ft = pick("ft", typed_ft)
    shot = pl.when(kind.is_null()).then(flag("shooting_play")).otherwise(kind.is_in(["ft", "fga"]))
    fga = pick("fga", flag("shooting_play") & ~typed_ft)
    scored = pl.when(kind == "fga").then(txt.str.contains(r"\b[Mm]a(?:kes|de)\b")).otherwise(flag("scoring_play"))
    # older WBB types a steal row "Lost Ball Turnover"; its text ("X Steal.") says it is the steal
    typed_steal = tt.str.contains(r"(?i)^steal$")
    # through 2013 the college (and early WNBA) "Foul Turnover" types both: the foul reads "Foul on X"
    # (college) or "X Foul. Y gains possession." (WNBA 2011-12); the WNBA "X Foul" with no more is the
    # turnover half of an offensive foul, on the clock of its "Offensive Foul" row
    foul_tov = tt.str.contains(r"(?i)^foul turnover$")
    foul_text = txt.str.contains(r"(?i)^(?:team )?foul\b|\bfoul on\b|gains possession|draws")
    typed_tov = tt.str.contains(r"(?i)turnover|^traveling$") & ~(foul_tov & foul_text)
    # NBA/WNBA "PersonalBlock" is a blocking foul; WBB 2010-13 types the blocked-shot row so ("X Block.")
    typed_block = tt.str.contains(r"(?i)^block") | (tt.str.contains(r"(?i)^personal ?block$") & ~foul_text)
    typed_foul = (
        # "Shooting Block" / "PersonalBlock" are blocking fouls and "PersonalTake" a take foul, not blocks
        tt.str.contains(r"(?i)foul|charge|technical|flagrant|take|personal ?block|shooting ?block")
        & ~typed_ft
        & ~typed_tov
        & ~typed_block
        & ~(foul_tov & ~foul_text)
    )
    typed = {
        "ft": typed_ft,
        "fga": flag("shooting_play") & ~typed_ft,
        "tov": typed_tov,
        "foul": typed_foul,
        "rebound": tt.str.contains(r"(?i)rebound"),
        "sub": tt.str.contains(r"(?i)substitution"),
        "steal_row": typed_steal,
        "block_row": typed_block,
    }
    return {
        "ft": ft,
        "shot": shot,
        "fga": fga,
        "made": fga & scored,
        "missed": fga & ~scored,
        "tov": pick("tov", typed_tov),
        "foul": pick("foul", typed_foul),
        "rebound": pick("rebound", typed["rebound"]),
        "sub": pick("sub", typed["sub"]),
        "jump": kind.is_null() & tt.str.contains(r"(?i)^jump ?ball$") & ~txt.str.contains(r"(?i)violation"),
        "steal_row": pick("steal_row", typed_steal),
        "block_row": pick("block_row", typed_block),
        "in_text": txt.str.contains(r"(?i)subbing in|enters the game"),
        # "enters the game for X" (NBA and WNBA 2018-20) dropped the player coming in: the one slot is X
        "out_text": txt.str.contains(r"(?i)subbing out|leaves the game|^enters the game for "),
        "won_text": txt.str.contains(r"(?i)won by"),
        "lost_text": txt.str.contains(r"(?i)lost by"),
        # the text's event is not the one the row is typed as (a row typed as no event is not in conflict)
        "retyped": kind.is_not_null()
        & ~pl.coalesce([pl.when(kind == k).then(e) for k, e in typed.items()]).fill_null(True)
        & pl.any_horizontal(*typed.values()),
    }


def _text_on_challenge() -> pl.Expr:
    """A free throw typed "n of m" whose own text sits on a coach's challenge or review row beside it.

    NBA 401197813 types a row "Free Throw - 1 of 2" that reads "Team Lebron offensive team rebound", and its
    text, "Anthony Davis misses free throw 1 of 2", is on the challenge row before it. A challenge is no play, so the
    free throw would be lost: there the type decides (team, player and score are the free throw's too). Only
    this case: where ESPN swaps the texts of two plays (NBA 2013-15, WNBA 2012), the posted score moves with
    the text, and the text goes on deciding.
    """

    def trip(e: pl.Expr) -> pl.Expr:
        return pl.concat_str(e.str.extract_groups(r"(?i)free throw\D*(\d) of (\d)").struct.unnest(), separator="/")

    tt = pl.col("type_text")
    quoted = pl.when(tt.str.contains(r"(?i)challenge|review")).then(trip(pl.col("text")))
    beside = pl.any_horizontal(
        (pl.col("game_id") == pl.col("game_id").shift(i))
        & (pl.col("clock_display_value") == pl.col("clock_display_value").shift(i))
        & (quoted.shift(i) == trip(tt))
        for i in (-1, 1)
    )
    return (beside & (pl.col("_kind") != "ft")).fill_null(False)


def _shot_in_ft_words(order: list[pl.Expr] | None) -> pl.Expr:
    """A row typed as a shot whose text says "made Free Throw." but whose score rose by 2.

    College 2024-25 words some made jumpers so ("Jadis Jones made Free Throw.", typed JumpShot, 98 plays): the score
    and the box score both count a field goal, so there the type decides. A free throw typed as a shot (rise 1 or 0,
    or 3 where the row before had not yet posted its make) stays the text's. So do a numbered one ("makes free throw 1 of 1" on
    the row of the basket before it: NBA 400579430, where ESPN shifted the texts) and a row that tells more than one
    basket ("makes driving layup. Carroll makes free throw", "made 2 Free Throws."). ``order`` is the in-game play order (``_basketball_pbp_flags._row_order``), None for the
    frame's own.
    """
    tt, txt = pl.col("type_text").fill_null(""), pl.col("text").fill_null("")
    typed_shot = tt.str.contains(r"(?i)shot|dunk|layup|jumper") & ~tt.str.contains(FREE_THROW)
    told = (txt.str.count_matches(r"\b[Mm]a(?:kes|de)\b") == 1) & ~txt.str.contains(r"(?i)free throws|\d of \d")
    total = pl.col("home_score").cast(pl.Int64, strict=False) + pl.col("away_score").cast(pl.Int64, strict=False)
    rise = total - total.shift(1, fill_value=0).over("game_id", order_by=order)
    return ((pl.col("_kind") == "ft") & typed_shot & told & (rise == 2)).fill_null(False)


def with_flags(pbp: pl.DataFrame) -> tuple[pl.DataFrame, dict[str, pl.Expr]]:
    """``pbp`` with each :func:`_flags` mask as a column ``_is_{name}``, and the masks as references to them.

    The rules read a mask many times over; as nested expressions they were run again each time (60 times slower).
    """
    work = pbp.with_columns(text_kind(pbp.columns).alias("_kind"))
    if {"game_id", "type_text", "clock_display_value"} <= set(pbp.columns):
        work = work.with_columns(pl.when(~_text_on_challenge()).then(pl.col("_kind")).alias("_kind"))
    if {"game_id", "type_text", "home_score", "away_score"} <= set(pbp.columns):
        from sportsdataverse._basketball_pbp_flags import _row_order

        work = work.with_columns(_shot_in_ft_words(_row_order(pbp)).alias("_ft_worded"))
        work = work.with_columns(pl.when("_ft_worded").then(pl.lit("fga")).otherwise("_kind").alias("_kind"))
    else:
        work = work.with_columns(pl.lit(False).alias("_ft_worded"))
    masks = _flags(pbp.columns, pl.col("_kind"))
    work = work.with_columns(e.alias(f"_is_{k}") for k, e in masks.items())
    return work, {k: pl.col(f"_is_{k}") for k in masks}


def _slot_roles(f: dict[str, pl.Expr], a1: pl.Expr, a2: pl.Expr, a3: pl.Expr) -> dict[str, pl.Expr]:
    """Each role's id from the slots alone (null where the play has no such role)."""
    none = pl.lit(None, dtype=pl.Int32)
    pair = a2.is_not_null()

    def when(mask: pl.Expr, value: pl.Expr) -> pl.Expr:
        return pl.when(mask).then(value).otherwise(none)

    return {
        "shooter": when(f["shot"], a1),
        "assist": when(f["made"], a2),
        "block": pl.when(f["block_row"]).then(a1).when(f["missed"]).then(a2).otherwise(none),
        "steal": pl.when(f["steal_row"]).then(a1).when(f["tov"]).then(a2).otherwise(none),
        "turnover": when(f["tov"], a1),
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


def _first(e: pl.Expr) -> pl.Expr:
    """The first name of a name key, three letters or more."""
    return e.str.extract(r"^(\S{3,}) ", 1)


def _last(key: pl.Expr) -> pl.Expr:
    """A name key's surname: its last word before a Jr., Sr. or numeral."""
    return key.str.extract(r"(\S+)(?: (?:jr|sr|ii|iii|iv))?$", 1)


def _swapped(f: dict[str, pl.Expr], name1: pl.Expr, name2: pl.Expr) -> pl.Expr:
    """Whether slot 1 holds the player the text names second (:data:`_PAIRS`), or slot 2 the one it names first.

    Reads the ``_key_{role}`` columns of :func:`add_roles`. A slot name matches a text name when the two are
    equal, or share the first name while the text's two first names differ ("Hamchetou Maiga" is the box
    score's "Hamchetou Maiga-Ba"). A slot that equals its own text name is never swapped: in "Michael Doleac
    personal foul (Mike Sweetney draws the foul)" slot 2 is "Michael Sweetney". Nor is one with its text name's
    surname, when the text's two surnames differ and neither slot equals the other's text name: in "Kateryna Dike made
    Layup. Assisted by Katie Novik." the slots are "Katie Dike" and "Kate Novik".
    """

    def is_(slot: pl.Expr, this: pl.Expr, other: pl.Expr) -> pl.Expr:
        same_first = (_first(slot) == _first(this)) & (_first(this) != _first(other))
        return ((slot == this) | same_first).fill_null(False)

    none = pl.lit(None, dtype=pl.String)
    t1, t2 = none, none
    for kind, one, two in _PAIRS:
        # a college substitution row names one player, so there is no order to check
        mask = f["sub"] & ~f["out_text"] if kind == "sub" else f[kind]
        t1 = pl.when(mask).then(pl.col(f"_key_{one}")).otherwise(t1)
        t2 = pl.when(mask).then(pl.col(f"_key_{two}")).otherwise(t2)
    n1, n2 = _key(name1), _key(name2)
    surname = (_last(t1) != _last(t2)) & ((_last(n1) == _last(t1)) | (_last(n2) == _last(t2)))
    crossed = ((n1 == t2) | (n2 == t1)).fill_null(False)
    settled = ((n1 == t1) | (n2 == t2)).fill_null(False) | (surname.fill_null(False) & ~crossed)
    return ~settled & ((is_(n1, t2, t1) & ~is_(n1, t1, t2)) | (is_(n2, t1, t2) & ~is_(n2, t2, t1)))


#: the last season whose college box score leaves players out (WBB lists only the five starters)
_PARTIAL_BOX_THROUGH = 2013


def _people(pbp: pl.DataFrame, masks: dict[str, pl.Expr]) -> list[str]:
    """Keys of the names the game's text gives to a shooter, assister, blocker, stealer or substitute.

    Teams rebound, foul and turn the ball over in the text ("Southern Miss Turnover."), but they do none
    of these, so a two-word name found here, that is not one of the game's teams, is a person's. The
    college "Foul on X" names no team through 2013 (0 of 281,000 checked), while the box score is partial;
    from 2014 the box lists everyone and an unknown X is a team under another name ("Foul on CSU Northridge").
    """
    doers = ("shooter", "assist", "block", "steal", "sub_in", "sub_out")
    said = pbp.select(pl.when(masks[r]).then(pl.col(f"_key_{r}")).alias(r) for r in doers)
    if "season" in pbp.columns:
        partial_box = pl.col("season").cast(pl.Int64, strict=False) <= _PARTIAL_BOX_THROUGH
        foul_on = pl.col("text").str.contains(r"(?i)^foul on ")
        fouled = pbp.select(pl.when(partial_box & foul_on).then(pl.col("_key_foul")).alias("foul"))
        said = said.with_columns(fouled.get_columns())
    names = {
        n for c in said.columns for n in said[c].unique().to_list() if n and " " in n and not re.search(r"[()\d]", n)
    }
    team_cols = [
        c
        for c in pbp.columns
        if re.match(r"(?:home|away)_team_(?:name|location|mascot|abbrev|name_alt|display_name)$", c)
    ]
    teams = {name_key(t) for c in team_cols for t in pbp[c].unique().to_list() if t}
    for side in ("home", "away"):
        full = [f"{side}_team_{part}" for part in ("location", "mascot")]
        if set(full) <= set(pbp.columns):
            teams |= {name_key(f"{place} {mascot}") for place, mascot in pbp.select(full).unique().iter_rows()}
    # a one-word team matches only whole: Charlotte Smith-Taylor plays for Charlotte
    return sorted(
        n
        for n in names
        if "team" not in n.split()
        and not any(t.startswith(n) or (" " in t and n.startswith(t + " ")) for t in teams if t)
    )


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


def shot_distance(columns: list[str], fga: pl.Expr | None = None) -> pl.Expr:
    """Field-goal distance in feet (Float64): the text's ``N-foot``, else ESPN's shot coordinates.

    The coordinate fallback is the distance from the hoop at ESPN's ``(25, 0)``, truncated to whole
    feet. ESPN's coordinates are whole feet, so it is good to about a foot: on the 3,871 field
    goals that carry both, it equals the text on 64% (NBA) to 75% (WNBA) and is within a foot on all.
    Free throws, non-shots and unlocated shots are null. ``fga`` is the field-goal mask already computed, as
    :func:`add_roles` passes it.
    """
    fga = _flags(columns)["fga"] if fga is None else fga
    from_text = pl.col("text").fill_null("").str.extract(_FOOT, 1).cast(pl.Float64, strict=False)
    if "coordinate_x_raw" in columns and "coordinate_y_raw" in columns:
        x, y = pl.col("coordinate_x_raw").cast(pl.Float64), pl.col("coordinate_y_raw").cast(pl.Float64)
        dist = ((x - 25.0) ** 2 + y**2).sqrt().floor()
        from_xy = pl.when((x > _COORD_FLOOR) & (y > _COORD_FLOOR)).then(dist)
    else:
        from_xy = pl.lit(None, dtype=pl.Float64)
    return pl.when(fga).then(pl.coalesce(from_text, from_xy)).cast(pl.Float64).alias("shot_distance")


def add_roles(pbp: pl.DataFrame, box_names: dict[int, str], box_teams: dict[int, int] | None = None) -> pl.DataFrame:
    """Append ``{role}_player_id`` / ``{role}_player_name`` for every role in :data:`ROLES`, and ``shot_distance``.

    Args:
        pbp: A release-shaped ESPN basketball pbp for one game, ``athlete_name_{1,2,3}`` included.
        box_names: The game's box-score ``{athlete_id: display name}``. A player it leaves out gets a
            ``{role}_player_name`` from the text and a null id.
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
    slot1, slot2 = a1, a2
    # each mask, text name and key is computed once, as a column of ``work``: the expressions below use them many times
    work, f = with_flags(pbp)
    work = work.with_columns(text_name(r).alias(f"_said_{r}") for r in (*TEXT_NAMES, "fouled"))
    work = work.with_columns(_key(pl.col(f"_said_{r}")).alias(f"_key_{r}") for r in (*TEXT_NAMES, "fouled"))
    name1 = pl.col("athlete_name_1") if "athlete_name_1" in cols else pl.lit(None, dtype=pl.String)
    name2 = pl.col("athlete_name_2") if "athlete_name_2" in cols else pl.lit(None, dtype=pl.String)
    work = work.with_columns(_swapped(f, name1, name2).alias("_swap"))
    swap = pl.col("_swap")
    work = work.with_columns(
        pl.when(swap).then(a2).otherwise(a1).alias("_a1"), pl.when(swap).then(a1).otherwise(a2).alias("_a2")
    )
    a1, a2 = pl.col("_a1"), pl.col("_a2")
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
    people = _people(work, masks)
    out = []
    for role in ROLES:
        rid = slots[role]
        if role in TEXT_NAMES:
            key = pl.col(f"_key_{role}")
            from_text = pl.lit(None, dtype=pl.Int32)
            if by_key:
                from_text = pl.when(masks[role]).then(key.replace_strict(by_key, default=None, return_dtype=pl.Int32))
            # on a retyped row a slot needs the text's name, or its first or last name ("Hamchetou Maiga" /
            # "Maiga-Ba", "Moe" / "Maurice Harkless"), unless the box score does not know the slot's player at all
            slot_key = pl.when(rid == slot1).then(_key(name1)).when(rid == slot2).then(_key(name2))
            same = (_first(slot_key) == _first(key)) | (_last(slot_key) == _last(key)) | slot_key.is_null()
            # "Ockenden Leanne Steal.", the box score's "Leanne Ockenden"
            same |= (_first(slot_key) == _last(key)) & (_last(slot_key) == _first(key))
            agrees = key.is_not_null() & same.fill_null(False)
            rid = (
                pl.when(~f["retyped"])
                .then(pl.coalesce(rid, from_text))
                .otherwise(pl.coalesce(from_text, pl.when(agrees).then(rid)))
            )
        out.append(rid.cast(id_dt).alias(f"{role}_player_id"))
        nm = rid.replace_strict(names, default=None, return_dtype=pl.String) if names else pl.lit(None, pl.String)
        if role in TEXT_NAMES and people:
            said = pl.when(masks[role] & pl.col(f"_key_{role}").is_in(people)).then(pl.col(f"_said_{role}"))
            nm = pl.coalesce(nm, said)
        out.append(nm.alias(f"{role}_player_name"))
    dist = shot_distance(cols, f["fga"])
    if "shot_distance" in cols:
        # the NBA / WNBA live CDN path ships its own two-decimal shotDistance: it wins, ours fills the gaps
        dist = pl.coalesce(pl.col("shot_distance").cast(pl.Float64, strict=False), dist).alias("shot_distance")
    return pbp.with_columns(work.select(*out, dist).get_columns())
