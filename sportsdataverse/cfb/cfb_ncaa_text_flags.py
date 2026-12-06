"""Play-text flags on the stats.ncaa.org football pbp (``parse_cfb_ncaa_pbp``): what its text says beyond its columns.

The stats.ncaa.org text is the LiveStats vendor grammar ESPN's CFB text has used since 2025, so the text-only
readers of ``cfb_text_features`` serve both (the kick crew, the review ruling, names in any of their three forms).
Each flag reads the ruling: a review's reprinted "(Original Play: ...)" is never read as the play.

- ``air_yards``: the catch / throw spot ("caught at HAN16", "thrown to SCSU45") against the line of scrimmage, in
  the offense's direction (a catch behind the line is negative); the spots resolve through the game's side codes.
- ``pass_breakup`` (0/1) / ``pass_breakup_player_name``: "broken up by X".
- ``qb_hurry`` (0/1) / ``qb_hurry_player_name``: "QB hurried by X" (the first of "X and Y").
- ``fumble_forced_player_name``: "forced by X" on a fumble.
- ``kickoff_onside`` (0/1): "onside kickoff". ``touchback`` (0/1): "Touchback".
- ``muffed`` (0/1) / ``muffed_player_name``: "muffed by X". ``kick_blocked`` (0/1) / ``kick_block_player_name``:
  a punt, field goal or try "blocked by X".
- ``penalty_declined`` / ``penalty_offset`` (0/1): a foul "declined" / "offsetting" (the stats.ncaa.org text uses
  neither word for anything else; a team code may hold a period, "PENALTY Louis. Holding declined").
- ``replay_or_challenge`` (0/1) / ``replay_or_challenge_result``: ``cfb_text_features``' review reader.
- ``timeout_team``: the team "Timeout Ole Miss, clock 01:47" names; null on an official one ("Timeout Other").
- ``qb_spike`` (0/1): "pass incomplete, Spike". ``targeting`` (0/1): a "Targeting" foul. ``lateral`` (0/1).
- ``holder_player_name`` / ``long_snapper_player_name``: "(H: Janish,Elliot, LS: Lucas,Konnor)".

Names keep the frame's "Last,First" form.
"""

from __future__ import annotations

import re
from itertools import pairwise

import polars as pl

from sportsdataverse.cfb.cfb_text_features import _RULING, _kick_crew_cols, _name, _review_cols

#: "Last,First" (or "#1 F.Last") up to the next clause: a period that ends the sentence, a comma clause, or a keyword.
_ACTOR = r"([A-Z][^,()]*?,\s?[A-Z][\w.'\-]*(?:\s(?:Jr|Sr|II|III|IV)\.?)?|#\d{1,2}\s+[A-Z][\w.'\-]+(?:\s(?:Jr|Sr)\.)?)"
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
    name = _name(_RULING.str.extract(rf"(?i:{trigger})\s+{_ACTOR}", 1))
    # the sentence's period ("broken up by Rosemond Jr.,Garry."), unless the first name is initials ("Estes,D.J.")
    return pl.when(name.str.contains(r",(?:[A-Z]\.)+$")).then(name).otherwise(name.str.replace(r"\.$", ""))


def _flag(pattern: str) -> pl.Expr:
    return _RULING.str.contains(pattern).cast(pl.Int8)


_TOKEN_RE = re.compile(r"^\s*([A-Za-z&' .]+?)\s?(\d{1,2})\s*$")


def _code_aliases(rows: list[dict]) -> dict[str, str]:
    """The text's side codes mapped to the down-and-distance header's: a play's end spot ("to the HURST28") is the
    next play's line of scrimmage ("MU28") when the yard numbers agree, and the codes pair by vote."""
    votes: dict[tuple[str, str], int] = {}
    for a, b in pairwise(rows):
        end, los = _TOKEN_RE.match(a.get("end_yard_line") or ""), _TOKEN_RE.match(b.get("yard_line") or "")
        if end and los and end.group(2) == los.group(2) and end.group(2) not in ("50", "0", "00"):
            key = (end.group(1).strip().upper(), los.group(1).strip())
            votes[key] = votes.get(key, 0) + 1
    best: dict[str, tuple[int, str]] = {}
    for (text_code, header_code), n in votes.items():
        if n > best.get(text_code, (0, ""))[0]:
            best[text_code] = (n, header_code)
    return {text_code: header_code for text_code, (_, header_code) in best.items()}


def _air_yards(rows: list[dict], codes: list[str], own: dict[str, str]) -> list[int | None]:
    """The catch / throw spot against the line of scrimmage, offense-relative, from the game's side codes."""
    from sportsdataverse.cfb.cfb_ncaa_pbp import _split_yard_line  # deferred: that module imports this one

    aliases = _code_aliases(rows)

    def split(token: str) -> tuple[str | None, int] | None:
        hit = _split_yard_line(token, codes)
        if hit is None and (m := _TOKEN_RE.match(token)) and m.group(1).strip().upper() in aliases:
            # the text spells the side its own way ("HURST28" where the header says "MU")
            hit = aliases[m.group(1).strip().upper()], int(m.group(2))
        return hit

    def to_go(side: str | None, num: int, mine: str | None) -> int | None:
        if side is None:  # midfield
            return 50 if num == 50 else None
        if mine is None:
            return None
        return 100 - num if side == mine else num

    out: list[int | None] = []
    for r in rows:
        text = (r.get("play_text") or "").split("(Original Play:", 1)[0]
        m = _SPOT_RE.search(text)
        mine = own.get(r.get("offense") or "")
        spot = split(m.group(1)) if m else None
        los_side, los_num = r.get("yard_line_side"), r.get("yard_line_number")
        if spot is None or los_num is None:
            out.append(None)
            continue
        los, target = to_go(los_side, los_num, mine), to_go(spot[0], spot[1], mine)
        out.append(los - target if los is not None and target is not None else None)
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
        pl.Series("air_yards", _air_yards(rows, codes or [], own or {}), dtype=pl.Int64)
        if rows is not None and len(rows) == df.height
        else pl.Series("air_yards", [None] * df.height, dtype=pl.Int64)
    )
    timeout = _RULING.str.extract(r"(?i)^\s*(?:\(\d{1,2}:\d{2}\)\s*)?timeout\s+([^,]+?)\s*,\s*clock", 1)
    flags = (
        df.with_columns(text.alias("text"))
        .with_columns(
            air,
            _flag(r"(?i)\bbroken up by\b").alias("pass_breakup"),
            _actor("broken up by").alias("pass_breakup_player_name"),
            _flag(r"(?i)\bhurried by\b").alias("qb_hurry"),
            _actor("hurried by").alias("qb_hurry_player_name"),
            _actor("forced by").alias("fumble_forced_player_name"),
            _flag(r"(?i)\bonside kick").alias("kickoff_onside"),
            _flag(r"(?i)\btouchback\b").alias("touchback"),
            _flag(r"(?i)\bmuffed by\b").alias("muffed"),
            _actor("muffed by").alias("muffed_player_name"),
            _flag(r"(?i)\bblocked by\b").alias("kick_blocked"),
            _actor("blocked by").alias("kick_block_player_name"),
            _flag(r"(?i)\bdeclined\b").alias("penalty_declined"),
            _flag(r"(?i)\boff-?setting\b").alias("penalty_offset"),
            *_review_cols(),
            pl.when(timeout.str.to_lowercase() != "other").then(timeout).alias("timeout_team"),
            _flag(r"(?i)\bpass incomplete,\s*spike\b").alias("qb_spike"),
            _flag(r"(?i)\btargeting\b").alias("targeting"),
            _flag(r"(?i)\blateral(?:ed)? to\b").alias("lateral"),
            *_kick_crew_cols(),
        )
        .drop("text")
    )
    return flags.select(*[c for c in flags.columns if c not in _OUTPUTS], *_OUTPUTS)
