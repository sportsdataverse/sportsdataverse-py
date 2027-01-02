"""Player-name and event split for ``parse_ncaa_bb_game_pbp``'s stats.ncaa.org rows.

Name normalization (all_functions.R:228-232 V2 / :262-276 V1) and the V1 row split (R :243-277).
R: gsub("[^[:alnum:] ]", "", x) under a UTF-8 locale keeps unicode letters; \\w (unicode) minus
underscore is the Python equivalent (same as mbb_ncaa_box_stats).
"""

from __future__ import annotations

import re

_NON_ALNUM_SPACE_RE = re.compile(r"[^\w ]|_")
_WS_RE = re.compile(r"\s+")
_SUFFIX_RE = re.compile(r"(\.JR\.|\.SR\.|\.J\.R\.|\.JR\.|JR\.|SR\.|\.SR|\.JR|\.SR|\.III|\.II|\.IV)$")

#: A name part that is a suffix and nothing else, as in ``SMITH,JR,IVY``.
_SUFFIX_PART_RE = re.compile(r"\s*(?:JR|SR|II|III|IV)\.?\s*", re.IGNORECASE)

#: A 2009-10 name whose first period was typed as a comma (``D,J. Cunnigham``, UNC Asheville): the comma
#: is not a ``LAST,FIRST`` one, and the box score's key for that player is ``DJ.CUNNIGHAM``.
_COMMA_INITIAL_RE = re.compile(r"^([A-Z]),([A-Z]\. ?[A-Z][a-z])")

#: Shot words a few 2009-10 and 2010-11 pages use, in the vocabulary of every other page. ``2PTR`` is a
#: two-pointer of no stated kind and ``PUTBACK`` a shot at the rim; both score two.
_V1_SHOT_ALIASES = {"2PTR": "Two Point Jumper", "PUTBACK": "Layup"}

#: The first word of every V1 event that names a player (the timeouts name none).
_V1_EVENT_STARTS = frozenset(
    {
        "made",
        "missed",
        "Assist",
        "Blocked",
        "Commits",
        "Deadball",
        "Defensive",
        "Enters",
        "Leaves",
        "Offensive",
        "Steal",
        "Turnover",
    }
)


#: all_functions.R:648-655 — Player_1 values excluded as team-event noise.
_TEAM_PLAYER_SENTINELS = frozenset({"TEAM.TEAM", "TEAM.TEAM 30", " TEAM.TEAM", "TEAM", "TEAM.TEAM ", "TEAM.TEAM 20"})


def _is_team_name(name: str | None) -> bool:
    """Whether a ``player_1`` names the team, or nobody, instead of a player.

    The 2009-10 pages write a team rebound with no name (``" Deadball Rebound"``), which the V1 split
    reads as ``"."``. Counted as a player who never subs, it held a lineup spot for the whole game.
    """
    return name is not None and (name in _TEAM_PLAYER_SENTINELS or not any(c.isalpha() for c in name))


def _normalize_v2_name(raw: str) -> str:
    """all_functions.R:228-232 — V2 name → ``FIRST.LAST`` uppercase."""
    name = _NON_ALNUM_SPACE_RE.sub("", raw)
    name = _WS_RE.sub(".", name.upper())
    name = _SUFFIX_RE.sub("", name)
    return name.strip()


def _normalize_v1_name(players: str) -> str:
    """all_functions.R:262-276 — V1 ``LAST,FIRST`` → ``FIRST.LAST``.

    Departs from bigballR on ``LAST,JR,FIRST``, where R takes the suffix for the first name
    (``SMITH,JR,IVY`` → ``JR.SMITH``) and the player no longer matches the roster's ``IVY.SMITH``.
    """
    parts = players.split(",")
    if len(parts) > 2 and _SUFFIX_PART_RE.fullmatch(parts[1]) and parts[2].strip():
        parts = [parts[0], parts[2].strip()]
    last = _NON_ALNUM_SPACE_RE.sub("", parts[0]) if parts else ""
    first = _NON_ALNUM_SPACE_RE.sub("", parts[1]) if len(parts) > 1 else ""
    name = f"{first}.{last}"
    if name[:2] == ".T":
        name = "TEAM"
    name = _WS_RE.sub(".", name)
    return _SUFFIX_RE.sub("", name)


def _split_v1(desc: str | None) -> tuple[str, str]:
    """A V1 row's ``(player_name, events)``.

    bigballR takes the all-uppercase words (or literal ``"Team,"``) as the player, the rest as the
    event: ``"BLACKMON,PRESTON made Layup"``. The 2009-10 pages stats.ncaa.org serves today write
    the name in mixed case with no comma (``"Preston Blackmon made Layup"``), so that rule finds no
    player and the whole text lands in the event. When the uppercase rule leaves no comma-name and an
    event that does not start with a V1 event word, the row is split at its first event word instead:
    a mixed-case name normalizes like a V2 name (``PRESTON.BLACKMON``, as the uppercase pages give).

    This deliberately departs from bigballR (all_functions.R:243-276), which fails on these rows. It
    also catches, in any season, an uppercase ``LAST,FIRST`` name with an accented letter
    (``"BUSSEY,TRé"``: ``é`` is not upper case, so bigballR leaves the whole row unsplit); that name
    normalizes as V1 and is upper-cased (``TRÉ.BUSSEY``). A 2009-10 name that itself contains an
    event word (a player named ``Steal``) would split early, at that word. A row whose name is the
    page's literal ``null``, or a V2-style text that ends in its result, keeps the bigballR split.

    Two more spellings (2009-10 and 2010-11) are read as what they mean: ``D,J. Cunnigham`` as ``D.J. Cunnigham``,
    and the shot words of ``_V1_SHOT_ALIASES`` (``"Al Nolen made 2PTR"``) as this vocabulary's.
    """
    toks = _COMMA_INITIAL_RE.sub(r"\1.\2", desc or "").split(" ")
    if len(toks) > 2 and toks[-2] in ("made", "missed"):
        toks[-1:] = _V1_SHOT_ALIASES.get(toks[-1], toks[-1]).split(" ")
    players = " ".join(t for t in toks if t == t.upper() or t == "Team,")
    events = " ".join(t for t in toks if not (t == t.upper() or t == "Team,"))
    if "," not in players and events.split(" ")[0] not in _V1_EVENT_STARTS:
        k = next((i for i, t in enumerate(toks) if t in _V1_EVENT_STARTS), 0)
        # not a page's literal "null" player, nor a V2 text ending in its result ("Jo Doe, freethrow 1of2 made")
        if k and toks[:k] != ["null"] and not (toks[k] in ("made", "missed") and k == len(toks) - 1):
            name = " ".join(toks[:k])
            full, _, suffix = name.rpartition(",")
            if " " in full and _SUFFIX_PART_RE.fullmatch(suffix):  # "Norm Nixon, Jr.": already first name first
                name = full
            return (_normalize_v1_name(name).upper() if "," in name else _normalize_v2_name(name)), " ".join(toks[k:])
    return _normalize_v1_name(players), events
