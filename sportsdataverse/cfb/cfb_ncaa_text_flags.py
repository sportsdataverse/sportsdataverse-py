"""Play-text flags on the stats.ncaa.org football pbp (``parse_cfb_ncaa_pbp``): what its text says beyond its columns.

The stats.ncaa.org text is the LiveStats vendor grammar ESPN's CFB text has used since 2025, so the text-only
readers of ``cfb_text_features`` serve both (the kick crew, the review ruling, names in any of their three forms).
Each flag reads the ruling: a review's reprinted "(Original Play: ...)" is never read as the play.

- ``air_yards``: the catch / throw spot ("caught at HAN16", "thrown to SCSU45") against the line of scrimmage, in
  the offense's direction (a catch behind the line is negative; null 20 or more behind it, a mislabeled spot); a spot resolves as the cfbfastR mapper resolves an
  end spot, the text's own side codes included ("HURST28" where the header says "MU").
- ``pass_breakup`` (0/1) / ``pass_breakup_player_name``: "broken up by X".
- ``qb_hurry`` (0/1) / ``qb_hurry_player_name``: "QB hurried by X" (the first of "X and Y"; "QB hurry by X" before
  2021).
- ``fumble_forced_player_name``: "forced by X" on a fumble.
- ``kickoff_onside`` (0/1): "onside kickoff" ("on-side kick" before 2021). ``touchback`` (0/1): "Touchback".
- ``muffed`` (0/1) / ``muffed_player_name``: "muffed by X". ``kick_blocked`` (0/1) / ``kick_block_player_name``:
  a punt, field goal or try "blocked by X".
- ``penalty_declined`` / ``penalty_offset`` (0/1): a foul "declined" / "offsetting" (the stats.ncaa.org text uses
  neither word for anything else; a team code may hold a period, "PENALTY Louis. Holding declined").
- ``replay_or_challenge`` (0/1) / ``replay_or_challenge_result``: ``cfb_text_features``' review reader.
- ``timeout_team``: the team "Timeout Ole Miss, clock 01:47" names, without a ranking ("#1 Indiana"); null on an
  official one ("Timeout Other").
- ``qb_spike`` (0/1): "pass incomplete, Spike". ``targeting`` (0/1): a "Targeting" foul, not a review of one.
  ``lateral`` (0/1).
- ``holder_player_name`` / ``long_snapper_player_name``: "(H: Janish,Elliot, LS: Lucas,Konnor)".

Coverage follows the text's grammar, which stats.ncaa.org changed game by game from 2020 to 2024. The older text
writes no pass breakup, spike or review, so ``pass_breakup``, ``qb_spike`` and ``replay_or_challenge`` are null
(unknown, not 0) on a game whose text never uses the newer grammar ("End Of Play", "broken up by", "(H: ...)"):
every game before 2020, about 400 in 2021, 18 in 2024. ``air_yards`` needs the catch / throw spot (from 2024) and
the kick crew names start in 2021; both are null without them. Older names may read "MCCOY, Brandon" or "Davis
Tull"; newer ones keep the frame's "Last,First" form.
"""

from __future__ import annotations

import re

import polars as pl

from sportsdataverse.cfb.cfb_text_features import _RULING, _kick_crew_cols, _name, _review_cols

#: "Last,First", "#1 F.Last" or "First Last" up to the next clause: a period that ends the sentence, a comma clause, or a keyword.
_ACTOR = (
    r"([A-Z][^,()]*?,\s?[A-Z][\w.'\-]*(?:\s(?:Jr|Sr|II|III|IV)\.?)?|#\d{1,2}\s+[A-Z][\w.'\-]+(?:\s(?:Jr|Sr)\.)?"
    # "First Last" / "M. Last" (the older text, "blocked by Cody Brooks)")
    r"|[A-Z][\w.'\-]*\s[A-Z][\w'\-]+(?:\s(?:Jr|Sr)\.)?)"
)
#: The newer LiveStats grammar, by game: a game whose text has none of these never writes a breakup, spike or review.
_LIVESTATS = r"End Of Play|broken up by|\(H: "
#: A review's quoted reason ('under automatic review - "Targeting"') names a foul the ruling may not have.
_REVIEW_REASON = r'(?i)under (?:automatic )?review\s*-\s*"[^"]*"'
_MIN_AIR = -20
_REPRINT_RE = re.compile(r"\((?:original|overturned) play:", re.IGNORECASE)
_SPOT_RE = re.compile(r"(?:caught at|thrown to)\s+(?:the\s+)?([A-Za-z&' ]{1,12}?\s?\d{1,2})\b")
_OUTPUTS = (
    "air_yards",
    "pass_breakup",
    "pass_breakup_player_name",
    "qb_hurry",
    "qb_hurry_player_name",
    "fumble_forced_player_name",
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
    "holder_player_name",
    "long_snapper_player_name",
)


def _actor(trigger: str) -> pl.Expr:
    # a bare last name before the next clause ("forced by Fede, QB hurry by ...", "Mbu, PENALTY ...") reads the
    # clause's first word as a first name
    name = _name(_RULING.str.extract(rf"(?i:{trigger})\s+{_ACTOR}", 1)).str.replace(r",\s?(?:QB|PENALTY)$", "")
    # the sentence's period ("broken up by Rosemond Jr.,Garry."), unless the first name is initials ("Estes,D.J.")
    return pl.when(name.str.contains(r",(?:[A-Z]\.)+$")).then(name).otherwise(name.str.replace(r"\.$", ""))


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
        if num == 0:  # a goal line: a catch "at UNA00" is in the end zone the offense attacks, whatever code it carries
            return 0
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
        if spot is None or los_num is None:
            out.append(None)
            continue
        los, target = to_go(los_side, los_num, mine), to_go(spot[0], spot[1], mine)
        air = los - target if los is not None and target is not None else None
        # no throw goes 20 yards backwards: the text wrote the spot in the wrong team's code ("caught at RIC23" on a
        # drive at the DEL33), 15 of 100,808 spots in 2025
        out.append(air if air is None or air > _MIN_AIR else None)
    return out


def add_ncaa_text_flags(
    df: pl.DataFrame,
    rows: list[dict] | None = None,
    codes: list[str] | None = None,
    own: dict[str, str] | None = None,
) -> pl.DataFrame:
    """Append the play-text flags (module docstring) to a ``parse_cfb_ncaa_pbp`` frame.

    Args:
        df (pl.DataFrame): One game's parsed plays, with ``play_text`` (read when present).
        rows (list[dict] | None): The same plays as the parser's row dicts (``play_text``, ``offense``,
            ``yard_line_side``, ``yard_line_number``), for ``air_yards``; null without them.
        codes (list[str] | None): The game's two yard-line side codes.
        own (dict[str, str] | None): Each offense's own side code.

    Returns:
        pl.DataFrame: ``df`` with the flag columns appended (0/1 ``Int8``, names ``String``, ``air_yards``
        ``Int64``), rows unchanged; a recompute replaces them.

    Example:
        ``parse_cfb_ncaa_pbp`` already calls it::

            from sportsdataverse.cfb import parse_cfb_ncaa_pbp
            plays = parse_cfb_ncaa_pbp(open("contest_6386335_pbp.html").read(), contest_id=6386335)
            plays.select("air_yards", "pass_breakup_player_name", "qb_hurry_player_name").head()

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
    timeout = _RULING.str.extract(r"(?i)^\s*(?:\(\d{1,2}:\d{2}\)\s*)?timeout\s+(?:#\d+\s+)?([^,]+?)\s*,\s*clock", 1)
    newer = pl.col("text").str.contains(_LIVESTATS).fill_null(False).any()

    def known(e: pl.Expr) -> pl.Expr:
        return pl.when(newer).then(e).alias(e.meta.output_name())

    flags = (
        df.with_columns(text.alias("text"))
        .with_columns(
            air,
            known(_flag(r"(?i)\bbroken up by\b").alias("pass_breakup")),
            _actor("broken up by").alias("pass_breakup_player_name"),
            _flag(r"(?i)\bhurr(?:ied|y) by\b").alias("qb_hurry"),
            _actor("hurr(?:ied|y) by").alias("qb_hurry_player_name"),
            _actor("forced by").alias("fumble_forced_player_name"),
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
            .str.contains(r"(?i)targeting\b")
            .cast(pl.Int8)
            .alias("targeting"),
            _flag(r"(?i)\blateral(?:ed)? to\b").alias("lateral"),
            *_kick_crew_cols(),
        )
        .drop("text")
    )
    return flags.select(*[c for c in flags.columns if c not in _OUTPUTS], *_OUTPUTS)
