"""Play-text flags on the stats.ncaa.org football pbp (``parse_cfb_ncaa_pbp``): what its text says beyond its columns.

The stats.ncaa.org text is the LiveStats vendor grammar ESPN's CFB text has used since 2025, so the text-only
readers of ``cfb_text_features`` serve both (the review ruling, names in any of their three forms). Each flag reads
the ruling: a review's reprinted "(Original Play: ...)" is never read as the play. The parser's own columns already
name the hurriers, pass breakup, fumble forcer, holder and long snapper (``hurrier_1``, ``broken_up_by``,
``forced_by``, ``holder``, ``long_snapper``); this module adds the 0/1 flags and the names nothing else reads.

- ``air_yards``: the catch / throw spot ("caught at HAN16", "thrown to SCSU45") against the line of scrimmage, in
  the offense's direction (a catch behind the line is negative). A spot resolves as the cfbfastR mapper resolves an
  end spot, the text's own side codes included ("HURST28" where the header says "MU"); a "00" spot is the goal line
  nearer the line of scrimmage, whatever code it carries. Null where the text wrote the spot in the wrong team's
  code: 20 or more yards behind the line, or on a clean completion more than 15 beyond the yards gained.
- ``pass_breakup`` (0/1): "broken up by X". ``qb_hurry`` (0/1): "QB hurried by X" ("QB hurry by X" in the older
  text).
- ``kickoff_onside`` (0/1): "onside kickoff" ("on-side kick" in the older text). ``touchback`` (0/1): "Touchback".
- ``muffed`` (0/1) / ``muffed_player_name``: "muffed by X". ``kick_blocked`` (0/1) / ``kick_block_player_name``:
  a punt, field goal or try "blocked by X".
- ``penalty_declined`` / ``penalty_offset`` (0/1): a foul "declined" / "offsetting" (the stats.ncaa.org text uses
  neither word for anything else; a team code may hold a period, "PENALTY Louis. Holding declined").
- ``replay_or_challenge`` (0/1) / ``replay_or_challenge_result``: ``cfb_text_features``' review reader.
- ``timeout_team``: the team "Timeout Ole Miss, clock 01:47" names, without a ranking ("#1 Indiana", "16 Murray
  St."); null on an official one ("Timeout Other").
- ``qb_spike`` (0/1): "pass incomplete, Spike". ``targeting`` (0/1): a "Targeting" foul, not a review or challenge
  of one. ``lateral`` (0/1).

Coverage follows the text's grammar, which stats.ncaa.org changed game by game from 2020 to 2024. The older text
writes no pass breakup and only rarely a spike or review ("quarterback spikes ball", about 15 in 2013-2020), so
``pass_breakup``, ``qb_spike`` and ``replay_or_challenge`` are null (unknown, not 0) on a game whose text never uses
the newer grammar ("End Of Play", "broken up by", "(H: ...)"): every game before 2020, 394 of 1,502 in 2021, 18 of
1,664 in 2024. The catch / throw spot is in a few hundred to a few thousand plays a season from 2021 to 2023, and in
nearly every pass from 2024; ``air_yards`` is null without it.
"""

from __future__ import annotations

import re

import polars as pl

from sportsdataverse.cfb.cfb_pbp import _KICK_OOB_PENALTY_NAMES_RE, _RETURNER_STEPPED_OUT_RE
from sportsdataverse.cfb.cfb_text_features import _RULING, _name, _review_cols

#: "Last,First" (a suffix may sit before the comma, "Foster, Jr.,Dan"), "#1 F.Last" or "First Last" up to the next
#: clause: a period that ends the sentence, a comma clause, or a keyword.
_ACTOR = (
    r"([A-Z][^,()]*?(?:,\s?(?:Jr|Sr|II|III|IV)\.?)?,\s?[A-Z][\w.'\-]*(?:\s(?:Jr|Sr|II|III|IV)\.?)?"
    r"|#\d{1,2}\s+[A-Z][\w.'\-]+(?:\s(?:Jr|Sr)\.)?"
    # "First Last" / "M. Last" (the older text, "blocked by Cody Brooks)")
    r"|[A-Z][\w.'\-]*\s[A-Z][\w'\-]+(?:\s(?:Jr|Sr)\.)?)"
)
#: The newer LiveStats grammar, by game: a game whose text has none of these never writes a breakup, spike or review.
_LIVESTATS = r"End Of Play|broken up by|\(H: "
#: A review's or challenge's quoted reason ('under automatic review - "Targeting"') names a foul the ruling may lack.
_REVIEW_REASON = r'(?i)(?:under (?:automatic )?review|challenging the ruling on the field)\s*-\s*"[^"]*"'
_MIN_AIR = -20
_MAX_YAC_LOSS = 15
_REPRINT_RE = re.compile(r"\((?:original|overturned) play:", re.IGNORECASE)
_SPOT_RE = re.compile(r"(?:caught at|thrown to)\s+(?:the\s+)?([A-Za-z&' ]{1,12}?\s?\d{1,2})\b")
_OUTPUTS = (
    "air_yards",
    "pass_breakup",
    "qb_hurry",
    "kickoff_onside",
    "touchback",
    "muffed",
    "muffed_player_name",
    "kick_blocked",
    "kick_block_player_name",
    "penalty_declined",
    "penalty_offset",
    "replay_or_challenge",
    "replay_or_challenge_result",
    "timeout_team",
    "qb_spike",
    "targeting",
    "lateral",
)


def _actor(trigger: str) -> pl.Expr:
    # a bare last name before the next clause ("blocked by Fede, QB hurry by ...", "Mbu, PENALTY ...") reads the
    # clause's first word as a first name
    piece = _RULING.str.extract(rf"(?i:{trigger})\s+{_ACTOR}", 1)
    # "Foster, Jr.,Dan" reads as the frame's "Foster Jr.,Dan"
    piece = piece.str.replace(r",\s?((?:Jr|Sr)\.?|II|III|IV),", " ${1},")
    name = _name(piece).str.replace(r",\s?(?:QB|PENALTY)$", "")
    # the sentence's period ("muffed by Rosemond Jr.,Garry."), unless the first name is initials ("Estes,D.J.",
    # "Ross, J.")
    return pl.when(name.str.contains(r",\s?(?:[A-Z]\.)+$")).then(name).otherwise(name.str.replace(r"\.$", ""))


def _flag(pattern: str) -> pl.Expr:
    return _RULING.str.contains(pattern).cast(pl.Int8)


def _air_yards(df: pl.DataFrame, rows: list[dict], codes: list[str], own: dict[str, str]) -> list[int | None]:
    """The catch / throw spot against the line of scrimmage, offense-relative, from the game's side codes.

    A spot resolves as the cfbfastR mapper resolves an end spot (``_split_end_yard_line``): the game's codes, then
    the codes the text spells its own way ("HURST28" where the header says "MU", ``_end_code_aliases``), then a
    prefix match, which can be confidently wrong ("TULANE30" starts with Tulsa's "TUL").
    """
    # deferred: the mapper imports the parser, which imports this module
    from sportsdataverse.cfb.cfb_ncaa_cfbfastr import _end_code_aliases, _split_end_yard_line

    aliases = _end_code_aliases(df, own) if own else {}

    def to_go(side: str | None, num: int, mine: str | None) -> int | None:
        if side is None:  # midfield
            return 50 if num == 50 else None
        if mine is None:
            return None
        return 100 - num if side == mine else num

    out: list[int | None] = []
    for r in rows:
        text = _REPRINT_RE.split(r.get("play_text") or "", maxsplit=1)[0]
        m = _SPOT_RE.search(text)
        mine = own.get(r.get("offense") or "")
        spot = _split_end_yard_line(m.group(1), codes, aliases) if m else None
        los_side, los_num = r.get("yard_line_side"), r.get("yard_line_number")
        los = to_go(los_side, los_num, mine) if los_num else None  # a header line of scrimmage at yard 0 is no line
        if spot is None or los is None:
            out.append(None)
            continue
        # a "00" spot is a goal line, and the text may spell it in either team's code ("caught at UNA00" by UNA at
        # the UWG4; "NEB00" by NEB at its own 1): the goal line nearer the line of scrimmage
        target = (0 if los < 50 else 100) if spot[1] == 0 else to_go(spot[0], spot[1], mine)
        air = los - target if target is not None else None
        # the text wrote the spot in the wrong team's code: no throw goes 20 yards backwards ("caught at RIC23" on a
        # drive at the DEL33; 15 of 100,556 spots in the 2024 season), and no clean catch loses 15 after it
        # ("ALA20 caught at MIZZOU13, for 26 yards to the BAMA46")
        clean_catch = (
            "pass complete" in text
            and not r.get("is_fumble")
            and not r.get("penalty_flag")
            and "lateral" not in text.lower()
            and r.get("yards_gained") is not None
        )
        if air is not None and (air <= _MIN_AIR or (clean_catch and air > r["yards_gained"] + _MAX_YAC_LOSS)):
            air = None
        out.append(air)
    return out


def add_ncaa_text_flags(
    df: pl.DataFrame,
    rows: list[dict] | None = None,
    codes: list[str] | None = None,
    own: dict[str, str] | None = None,
) -> pl.DataFrame:
    """Append the play-text flags (module docstring) to a ``parse_cfb_ncaa_pbp`` frame.

    Args:
        df (pl.DataFrame): Parsed plays with ``play_text`` (read when present). The newer-grammar test runs per
            ``contest_id`` when the frame has one, else over the whole frame (one game).
        rows (list[dict] | None): One game's plays as the parser's row dicts (``play_text``, ``offense``,
            ``yard_line_side``, ``yard_line_number``, ``yards_gained``, ``penalty_flag``, ``is_fumble``), for
            ``air_yards``; null without them.
        codes (list[str] | None): The game's two yard-line side codes.
        own (dict[str, str] | None): Each offense's own side code.

    Returns:
        pl.DataFrame: ``df`` with the flag columns appended (0/1 ``Int8``, names ``String``, ``air_yards``
        ``Int64``), rows unchanged; a recompute replaces them.

    Example:
        ``parse_cfb_ncaa_pbp`` already calls it::

            from sportsdataverse.cfb import parse_cfb_ncaa_pbp
            plays = parse_cfb_ncaa_pbp(open("contest_6386335_pbp.html").read(), contest_id=6386335)
            plays.select("air_yards", "pass_breakup", "qb_hurry", "kick_block_player_name").head()

    See Also:
        * `cfbfastR`_ -- the cfbfastR frame these feed (``to_cfbfastr``)

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    df = df.drop(*_OUTPUTS, strict=False)
    text = pl.col("play_text") if "play_text" in df.columns else pl.lit(None, pl.String)
    air = (
        pl.Series("air_yards", _air_yards(df, rows, codes or [], own or {}), dtype=pl.Int64)
        if rows is not None and len(rows) == df.height
        else pl.Series("air_yards", [None] * df.height, dtype=pl.Int64)
    )
    timeout = _RULING.str.extract(
        r"(?i)^\s*(?:\(\d{1,2}:\d{2}\)\s*)?timeout\s+(?:[#/]?\d{1,2}\s+)?([^,]+?)\s*,\s*clock", 1
    )
    newer = pl.col("text").str.contains(_LIVESTATS).fill_null(False).any()
    if "contest_id" in df.columns:
        newer = newer.over("contest_id")

    def known(e: pl.Expr) -> pl.Expr:
        return pl.when(newer).then(e).alias(e.meta.output_name())

    flags = (
        df.with_columns(text.alias("text"))
        .with_columns(
            air,
            known(_flag(r"(?i)\bbroken up by\b").alias("pass_breakup")),
            _flag(r"(?i)\bhurr(?:ied|y) by\b").alias("qb_hurry"),
            _flag(r"(?i)\bon-?side kick").alias("kickoff_onside"),
            _flag(r"(?i)\btouchback\b").alias("touchback"),
            _flag(r"(?i)\bmuffed by\b").alias("muffed"),
            _actor("muffed by").alias("muffed_player_name"),
            _flag(r"(?i)\bblocked by\b").alias("kick_blocked"),
            _actor("blocked by").alias("kick_block_player_name"),
            _flag(r"(?i)\bdeclined\b").alias("penalty_declined"),
            _flag(r"(?i)\boff-?setting\b").alias("penalty_offset"),
            *(known(e) for e in _review_cols()),
            pl.when(timeout.str.to_lowercase() != "other").then(timeout).alias("timeout_team"),
            known(_flag(r"(?i)\bpass incomplete,\s*spike\b").alias("qb_spike")),
            _RULING.str.replace_all(_REVIEW_REASON, "")
            .str.replace_all(r"(?i)\b(?:no|not|no (?:foul|penalty) for)\s+targeting\b", "")
            .str.contains(r"(?i)targeting\b")
            .cast(pl.Int8)
            .alias("targeting"),
            _flag(r"(?i)\blateral(?:ed)? to\b").alias("lateral"),
        )
        .drop("text")
    )
    return flags.select(*[c for c in flags.columns if c not in _OUTPUTS], *_OUTPUTS)


def _kick_went_out(text: str) -> bool:
    """The kick itself went out of bounds, by the ESPN processor's rule (``cfb_pbp._kick_went_out``).

    "out of bounds" after a return clause is the returner stepping out ("Brown,Barion return 23 yards to the LSU23
    (McKneely,Richard), out of bounds."), and "Blocking Out Of Bounds" / "Return From Out Of Bounds" are penalty
    names. A recovery counts as a return: on "punt BLOCKED, recovered by PSU Artuz Manning at SJ28 ..., Artuz Manning
    for 25 yards to the SJ3, out-of-bounds." the recoverer ran out. The parser's ``out_of_bounds`` is any of these.
    """
    text = re.sub(_KICK_OOB_PENALTY_NAMES_RE, "", text)
    carried_out = re.search(_RETURNER_STEPPED_OUT_RE, text) or re.search(r"(?i)recovered by.*out[- ]of[- ]bounds", text)
    return re.search(r"(?i)out[- ]of[- ]bounds", text) is not None and carried_out is None


def _kick_downed(text: str) -> bool | None:
    """Whether a kick's ruling says it was downed: True on "downed", False when it states another outcome, else null.

    Through 2021 the text says "downed" (about 22% of punts); from 2022 a downed punt is only "punt 38 yards to the
    YALE31.", the same words as a punt that rolled dead, so a kick with no stated outcome is unknown, not False.
    """
    play = re.split(r"(?i)\bpenalty\b", text, maxsplit=1)[0].lower()
    if "downed" in play:
        return True
    told = r"\breturn|fair catch|out[- ]of[- ]bounds|touchback|blocked|muff|fumble|recovered by"
    return False if re.search(told, play) else None
