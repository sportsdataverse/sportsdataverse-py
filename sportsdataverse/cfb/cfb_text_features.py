"""CFB play-text features: formation, out of bounds, penalty and interception spots, review, kick crew, tacklers.

ESPN's CFB text carries detail no structured field does. Since 2025 most of it is in the LiveStats vendor
format, the wording ``cfb_ncaa_pbp`` already parses for stats.ncaa.org, and the regexes here are ports of
that parser's ``_FORMATION_RE`` / ``_tacklers`` / ``_PENALTY_RE`` and of the NFL view's replay flags:

* ``shotgun`` / ``no_huddle``: the formation word that opens the play ("Shotgun", "No Huddle",
  "No Huddle-Shotgun", and the 2019-era codes "SH," / "SG," / "NHSG," / "NH,").
* ``out_of_bounds``: "out of bounds" in the text (", out of bounds at ARK50"), as nflfastR's "ran / pushed /
  sacked ob": the ball carrier, a returner included, never a kick that went out (``punt_oob`` / ``kickoff_oob``).
* ``penalty_from_yardline``: the "from" spot of "10 yards from UCF37 to UCF27". The "to" spot is the
  existing ``penalty_spot_*`` (it equals it on 99.8% of the 2026 vendor rows), so it is not repeated.
* ``int_spot_yardline``: the spot of "intercepted by #1 E.Ellis Jr. at MEM15" (and the 2005-13 "at the
  LaMon30").
* ``replay_or_challenge`` / ``replay_or_challenge_result``: "under automatic review", "CALL UPHELD",
  "CALL OVERTURNED. (Original Play: ...)"; a review whose text states no ruling is ``denied``, as nflfastR's is.
* ``holder_player_name`` / ``long_snapper_player_name``: "(H: #39 A.Ruggles, LS: #59 M.Allen)".
* ``text_tackler_1_player_name`` / ``text_tackler_2_player_name``: the play's last parenthesised names
  ("(#22 L.Overton; #17 L.Brooks)"), never a group after the penalty note or on a sack (those name the
  penalized player and the sacker, who have their own columns).
* ``text_penalty_player_name``: the first penalized player ("PENALTY UCF Holding (#73 H.Tabansi)",
  "LSU Penalty, Personal Foul (Whit Weeks)").
* ``qb_spike``: the vendor's "pass incomplete, Spike" (from 2023), or the "X spikes the ball." / "X spiked the
  ball" the Fox, CBS and Yahoo adapters write.
* ``xp_blocked`` / ``xp_block_player_name``: a blocked kicked try in any of its wordings: "kick attempt failed (
  blocked by #2 J.Mayo)", "kick attempt failed (blocked) (blocked by Wichmann)", "PAT kick attempt blocked,
  blocked by RILEY, Quincy", "(Kason Mullis PAT blocked)", "Extra point by Ben Jones (PU) is blocked", "Blocked
  PAT returned by ..."; never a blocked punt or field goal returned for the touchdown, nor a try a penalty wiped
  out (NO PLAY). The blocker is named only in the "blocked by" forms, and kept when it reads as a name (a bare
  "Wichmann" does not).

The spots are yards from the possession team's target end zone (0-100), the convention of
``penalty_spot_yardsToEndzone``, with the side code resolved by the same team-token scorer. Every name
regex reads the three forms the text uses: ``#N F.Last`` (vendor), ``First Last`` (ESPN plain) and
``Last,First``; a name is written without its jersey ("L.Overton"), as the QB hurrier is.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.cfb.cfb_pbp import _PENALTY_NEGATED_TEXT, _resolve_team_side, _squash_team, _team_candidates

#: The text the features read: the ruling, not the original call a reversed review reprints after it.
_RULING = (
    pl.col("text")
    .fill_null("")
    .str.replace(
        r"(?is)\s*\((?:Original|OVERTURNED) Play:(?:[^()]|\([^()]*\))*\)|\s*\((?:Original|OVERTURNED) Play:.*$", ""
    )
)

#: The text the out-of-bounds test reads: the ruling, without a review's reason ('under automatic review -
#: "Runner was out of bounds"') or a penalty named for out of bounds ("Kickoff Out of Bounds", "Blocking Out Of
#: Bounds", "Return From Out Of Bounds"), none of which says the ball carrier went out.
_OOB_TEXT = _RULING.str.replace_all(r'(?i)under (?:automatic )?review - "[^"]*"', "").str.replace_all(
    r"(?i)(?:onside )?kick(?:off)? out[- ]of[- ]bounds|blocking out[- ]of[- ]bounds|return from out[- ]of[- ]bounds", ""
)

#: The formation word, at the start of the text or after a clock ("Jai Patel 29 yd FG ... (03:46) Shotgun").
_FORMATION_RE = r"(?:^|\(\d{1,2}:\d{2}\)\s*)(No Huddle-Shotgun|No Huddle|Shotgun|SHOT,|SGUN,|NHSG,|SG,|SH,|NH,)"

#: The three name forms, each the whole of the string it is matched against. The piece is already cut at
#: its parentheses and ";", so the vendor form is all of it after the jersey ("L.St. Louis", "B.Tucker, Jr.",
#: "M.O'Connor" written with a curly apostrophe).
_VENDOR_NAME_RE = r"^#\d{1,2}\s+([A-Za-z][^#;()]*)$"
_CHARS = r"[A-Za-z.'\x{2019}\-]"  # \x{2019}: the curly apostrophe
_SUFFIX = r"(?:,?\s(?:Jr|Sr)\.?|\s(?:II|III|IV|V))?"
_LAST_FIRST_RE = rf"^([A-Z]{_CHARS}+(?:\s(?:Jr|Sr|II|III|IV|V)\.?)?,\s?[A-Z]{_CHARS}*)$"
_FIRST_LAST_RE = rf"^([A-Z]{_CHARS}*\s[A-Z]{_CHARS}*{_SUFFIX})$"

#: A parenthesised group that names no tackler: a clock "(15:00)", a count "(6)", the kick crew, or an
#: ESPN-plain PAT / two-point note "(Isaiah Hankins KICK)", "(... Pass to ... for Two-Point Conversion)".
_NOT_TACKLERS_RE = r"^\((?:H:|LS:|[\d:]+\))|(?i:\bkick\b|\bpass\b|\brun\b|conversion)"

#: "<yards> yard(s) from <SIDE><NN> to": the side code may start with digits ("49ers16").
_PENALTY_FROM_RE = r"\d+ yards? from (\d*[A-Za-z][A-Za-z.'&\-]*)\s?(\d{1,2}) to "
#: "intercepted by <name> at [the ]<SIDE><NN>"; the name may hold a comma ("Marshall,Andrew").
_INT_SPOT_RE = r"(?i:intercepted by)\s.{0,40}?\bat\s+(?:the\s+)?(\d*[A-Za-z][A-Za-z.'&\-]*)\s?(\d{1,2})\b"

#: A blocked kicked try, in the vendor's and the older ESPN wordings.
_XP_BLOCKED_RE = (
    r"(?i)kick attempt failed \(\s*blocked\b|\bPAT (?:kick attempt )?blocked|\bblocked PAT\b"
    r"|extra point\b[^.,;]{0,40}?\b(?:is |was )?blocked"
)
#: The bare "Kick Blocked" of 2012's "Alejandro Maldonado Kick Blocked, ... 1-Point Safety": a try only when the
#: ruling names no field goal (no lookaround in polars' regex, so it is a second condition).
_KICK_BLOCKED_RE = r"(?i)\bkick (?:attempt |is |was )?blocked"
#: The blocker of a blocked try: "( blocked by #9 Z.Saez)", "(blocked) (blocked by X)"; "blocked, blocked by L, F."
_XP_BLOCKER_PAREN_RE = r"(?i)kick attempt failed \(\s*(?:blocked\)\s*\()?blocked by ([^()]+?)\s*\)"
_XP_BLOCKER_PAT_RE = r"(?i)PAT kick attempt blocked,\s*blocked by ([^.(),]+,\s?[^.(),]+?)(?:[.,]|$)"
#: A review note, and its ruling.
_REVIEW_RE = (
    r"(?i)under (?:automatic )?review|after (?:official |replay )?review|replay review|reversed by replay"
    r"|play (?:reviewed|challenged) and|scoring play confirmed"
    r"|ruling on the field (?:is |was |has been )?(?:overturned|confirmed|stands|upheld)"
    # upper case only: "result of the play stands" after offsetting penalties is no review (401643784)
    r"|(?-i:\b(?:CALL|PLAY) (?:OVERTURNED|UPHELD|CONFIRMED|STANDS)\b)|\((?:Original|OVERTURNED) Play:"
)
#: The ruling a review states, in every form the text uses: "CALL OVERTURNED", "The ruling on the field stands.",
#: "The ruling on the field has been overturned", "PLAY CONFIRMED.", "(OVERTURNED PLAY: ...", "OVERTURNED AFTER
#: REVIEW", "(Play was confirmed after review)", "Play reviewed and overtuned" (sic), "Play challenged and
#: confirmed", "reversed after review", "overturned by replay review", "reversed by replay".
_RULING_WORD_RE = (
    r"(?i)(?:\bcall |ruling on the field (?:is |was |has been )?|\bplay (?:was |reviewed and |challenged and )?|\(|\band )"
    r"(overturned|overtuned|reversed|upheld|confirmed|stands)\b"
    r"|\b(overturned|reversed) (?:after|by) (?:replay |official )?(?:review|replay)"
)

#: The columns :func:`_add_text_features` adds, with their dtypes.
TEXT_FEATURE_SCHEMA: dict[str, type[pl.DataType]] = {
    "shotgun": pl.Int8,
    "no_huddle": pl.Int8,
    "out_of_bounds": pl.Int8,
    "penalty_from_yardline": pl.Int32,
    "int_spot_yardline": pl.Int32,
    "replay_or_challenge": pl.Int8,
    "replay_or_challenge_result": pl.String,
    "holder_player_name": pl.String,
    "long_snapper_player_name": pl.String,
    "text_tackler_1_player_name": pl.String,
    "text_tackler_2_player_name": pl.String,
    "text_penalty_player_name": pl.String,
    "qb_spike": pl.Int8,
    "xp_blocked": pl.Int8,
    "xp_block_player_name": pl.String,
}

#: The team fields the side-code scorer reads.
_TEAM_COLS = (
    "homeTeamAbbrev",
    "awayTeamAbbrev",
    "homeTeamName",
    "awayTeamName",
    "homeTeamNameAlt",
    "awayTeamNameAlt",
    "homeTeamMascot",
    "awayTeamMascot",
)


def _name(piece: pl.Expr) -> pl.Expr:
    """The player name ``piece`` is, in any of the three forms, else null; the vendor jersey is dropped."""
    p = piece.str.strip_chars()
    return pl.coalesce(
        p.str.extract(_VENDOR_NAME_RE, 1),
        p.str.extract(_LAST_FIRST_RE, 1),
        p.str.extract(_FIRST_LAST_RE, 1),
    )


def _formation_cols() -> list[pl.Expr]:
    """``shotgun`` / ``no_huddle`` 0/1 from the formation word, and ``out_of_bounds``."""
    form = _RULING.str.extract(_FORMATION_RE, 1)
    return [
        form.str.contains(r"Shotgun|SH|SG").fill_null(False).cast(pl.Int8).alias("shotgun"),
        form.str.contains(r"No Huddle|NH").fill_null(False).cast(pl.Int8).alias("no_huddle"),
        _OOB_TEXT.str.contains(r"(?i)out[- ]of[- ]bounds").cast(pl.Int8).alias("out_of_bounds"),
    ]


def _review_cols() -> list[pl.Expr]:
    """``replay_or_challenge`` 0/1 and the ruling: ``reversed`` / ``upheld`` / ``confirmed``, else ``denied`` (nflfastR)."""
    t = pl.col("text").fill_null("")
    reviewed = t.str.contains(_REVIEW_RE)
    ruling = pl.coalesce(t.str.extract(_RULING_WORD_RE, 1), t.str.extract(_RULING_WORD_RE, 2)).str.to_lowercase()
    result = (
        pl.when(ruling.is_in(["overturned", "overtuned", "reversed"]))
        .then(pl.lit("reversed"))
        .when(ruling.is_in(["upheld", "stands"]))
        .then(pl.lit("upheld"))
        .when(ruling == "confirmed")
        .then(pl.lit("confirmed"))
    )
    return [
        reviewed.cast(pl.Int8).alias("replay_or_challenge"),
        pl.when(reviewed).then(result.fill_null("denied")).otherwise(None).alias("replay_or_challenge_result"),
    ]


def _kick_crew_cols() -> list[pl.Expr]:
    """``holder_player_name`` / ``long_snapper_player_name`` from "(H: <name>, LS: <name>)"."""
    return [
        _name(_RULING.str.extract(r"\(H:\s*([^()]*?)\s*(?:,\s*LS:[^()]*)?\)", 1)).alias("holder_player_name"),
        _name(_RULING.str.extract(r"\(H:[^()]*?LS:\s*([^()]*?)\s*\)", 1)).alias("long_snapper_player_name"),
    ]


def _tackler_cols() -> list[pl.Expr]:
    """The play's two text tacklers: the names in its last tackler group before any penalty note.

    A sack's group names the sacker (``sack_player_name``), an incompletion's the pass defender ("pass
    incomplete to RUSH, Xavier (Breon Borders)", 2014) and a group after "PENALTY" the penalized player,
    so none is read. Two tacklers are split on ";" (and on ", #", the form a sack uses).
    """
    play = _RULING.str.replace(r"(?is)\bpenalty\b.*$", "")
    group = (
        play.str.extract_all(r"\([^()]+\)").list.filter(pl.element().str.contains(_NOT_TACKLERS_RE).not_()).list.last()
    )
    pieces = (
        pl.when(play.str.contains(r"(?i)\bsacked\b|\bincomplete\b"))
        .then(None)
        .otherwise(group.str.strip_chars("()").str.replace_all(r",\s*#", ";#").str.split(";"))
    )
    return [
        _name(pieces.list.get(0, null_on_oob=True)).alias("text_tackler_1_player_name"),
        _name(pieces.list.get(1, null_on_oob=True)).alias("text_tackler_2_player_name"),
    ]


def _penalty_player_col() -> pl.Expr:
    """``text_penalty_player_name``: the name in the first parentheses after "PENALTY" / "Penalty,"."""
    return _name(_RULING.str.extract(r"(?i:\bpenalty\b)[^()]*\(([^()]+)\)", 1)).alias("text_penalty_player_name")


def _yards_to_endzone(row: dict) -> int | None:
    """``row``'s spot (``_tok`` side code, ``_yd`` yard line) as yards from the possession team's target end zone.

    Null when the side code matches neither team (or both equally): a wrong side mirrors the field.
    """
    tok, yd, offense = row["_tok"], row["_yd"], row["start.pos_team.id"]
    if tok is None or yd is None or offense is None:
        return None
    if yd == 50:
        return 50
    home, away, home_alias, away_alias = _team_candidates(row)
    side = _resolve_team_side(_squash_team(tok), home, away, home_alias, away_alias)
    if side is None:
        return None
    offense_side = (side == "home") == (offense == row["homeTeamId"])
    return 100 - yd if offense_side else yd


def _spot_col(pattern: str, name: str) -> pl.Expr:
    """The ``pattern`` spot (groups 1 = side code, 2 = yard line) of every play, as :func:`_yards_to_endzone`."""
    return (
        pl.struct(
            _RULING.str.extract(pattern, 1).alias("_tok"),
            _RULING.str.extract(pattern, 2).cast(pl.Int32, strict=False).alias("_yd"),
            "start.pos_team.id",
            "homeTeamId",
            *_TEAM_COLS,
        )
        # ponytail: Python per row, but only a row with a spot reaches the team scorer
        .map_elements(_yards_to_endzone, return_dtype=pl.Int32)
        .alias(name)
    )


def _try_cols() -> list[pl.Expr]:
    """``qb_spike``, ``xp_blocked`` and ``xp_block_player_name`` (the blocker a "blocked by" form names).

    A try a penalty wiped out ("... blocked by RILEY, Quincy. PENALTY LOU Offsides on RILEY, Quincy ... NO PLAY")
    is not a blocked try: the down is replayed, so neither column is set on that row.
    """
    no_play = _RULING.str.contains(r"(?i)\bpenalty\b") & _RULING.str.contains(_PENALTY_NEGATED_TEXT)
    blocker = pl.coalesce(_RULING.str.extract(_XP_BLOCKER_PAREN_RE, 1), _RULING.str.extract(_XP_BLOCKER_PAT_RE, 1))
    return [
        _RULING.str.contains(r", Spike\b|\bspike[sd] the ball\b").alias("qb_spike"),
        (
            (
                _RULING.str.contains(_XP_BLOCKED_RE)
                | (_RULING.str.contains(_KICK_BLOCKED_RE) & ~_RULING.str.contains(r"(?i)field goal|\bFG\b"))
            )
            & ~no_play
        ).alias("xp_blocked"),
        pl.when(~no_play).then(_name(blocker)).alias("xp_block_player_name"),
    ]


def _add_text_features(play_df: pl.DataFrame) -> pl.DataFrame:
    """Add the :data:`TEXT_FEATURE_SCHEMA` columns, read from ``text``, to a processed CFB plays frame."""
    kick_out = [pl.col(c) == True for c in ("punt_oob", "kickoff_oob") if c in play_df.columns]
    return (
        play_df.with_columns(
            *_formation_cols(),
            *_review_cols(),
            *_kick_crew_cols(),
            *_tackler_cols(),
            _penalty_player_col(),
            *_try_cols(),
            _spot_col(_PENALTY_FROM_RE, "penalty_from_yardline"),
            _spot_col(_INT_SPOT_RE, "int_spot_yardline"),
        )
        .with_columns(
            # the kick that went out is punt_oob / kickoff_oob; nflfastR's out_of_bounds is the ball carrier's
            *(
                [
                    pl.when(pl.any_horizontal(kick_out).fill_null(False))
                    .then(0)
                    .otherwise(pl.col("out_of_bounds"))
                    .alias("out_of_bounds")
                ]
                if kick_out
                else []
            ),
        )
        .with_columns(pl.col(c).cast(t) for c, t in TEXT_FEATURE_SCHEMA.items())
    )
