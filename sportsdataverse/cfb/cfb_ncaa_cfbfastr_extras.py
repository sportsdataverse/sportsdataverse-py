"""Row extras of the stats.ncaa.org cfbfastR frame (``to_cfbfastr``): player names and native flags.

Split out of :mod:`sportsdataverse.cfb.cfb_ncaa_cfbfastr`, which imports these back: NCAA "Last,First" names
become cfbfastR "First Last" (``_first_last``, ``_actor_names``), and the parser's native extras and play-text
flags come through cfbfastR-typed (``_native_extras``).
"""

from __future__ import annotations

import re
from typing import Any, Optional

from sportsdataverse.cfb.cfb_ncaa_pbp import _REVIEW_RE
from sportsdataverse.cfb.cfb_ncaa_text_flags import _kick_downed, _kick_went_out
from sportsdataverse.cfb.model_vars import CFB_KICKOFF_FAIR_CATCH_TOUCHBACK_FROM

__all__: list[str] = []


def _norm_team(name: "str | None") -> str:
    """Normalize a team label for cross-surface matching: the linescore and the
    drive titles can disagree on variant spellings ('Saint Anselm' vs
    'St. Anselm')."""
    s = (name or "").lower().strip()
    s = re.sub(r"\bsaint\b", "st.", s)
    return re.sub(r"[^a-z0-9&]+", " ", s).strip()


#: a name suffix, never a first name and never title-cased ("III" is not "Iii").
_SUFFIX_TOKENS = frozenset({"jr", "jr.", "sr", "sr.", "ii", "ii.", "iii", "iii.", "iv", "iv.", "v", "v."})

#: "Last, Suffix,First" (2025: "Didio, Jr.,Mark") and the 2019 pages' "LAST, Suffix"
#: with no first name at all ("GILLIAM, Jr."). "V" is a suffix only when a first name
#: follows it: alone after the comma it is an initial ("LEE,V" is V. Lee).
_LAST_SUFFIX_FIRST_RE = re.compile(
    r"^(?P<last>[^,]+),\s*(?P<suffix>J[Rr]\.?|S[Rr]\.?|II|III|IV|V(?=,))(?:,\s*(?P<first>.+))?$"
)


def _title_token(token: str) -> str:
    """Title-case a 2019-era shouted surname ("HARRIS" -> "Harris"); leave the rest alone.

    Deliberately conservative: only a token whose letters are ALL uppercase and at
    least three long is touched, so a two-letter token ("JR", "AJ"), a suffix, a
    mixed-case source ("McCord", "O'Brien") and the page's own "TEAM" survive. Each
    letter run is capitalized separately, so "ALEXANDER-STEVE" -> "Alexander-Steve"
    and "O'BRIEN" -> "O'Brien"; an all-caps "MCDONALD" cannot be told from a real
    "Mcdonald", so it is not guessed at.
    """
    letters = re.sub(r"[\W\d_]", "", token)
    if len(letters) < 3 or not letters.isupper() or token.lower() in _SUFFIX_TOKENS or letters.upper() == "TEAM":
        return token
    return re.sub(r"[^\W\d_]+", lambda m: m.group(0).capitalize(), token)


def _first_last(name: "str | None", *, teams: "Optional[list[str]]" = None) -> "str | None":
    """NCAA 'Last[ Suffix],First' -> cfbfastR 'First Last Suffix'.

    A 2019-era 'First Last' is already in that form (bar the shouted surname, see
    :func:`_title_token`), a 2025 jersey prefix ("#95 K.Kimble") is dropped, and a
    comma-separated suffix stays a suffix instead of becoming the first name
    ("Didio, Jr.,Mark" -> "Mark Didio Jr.", not "Jr. Didio"). ``teams``: the game's
    two team labels -- the 2025 pages print the team as the carrier on a team rush
    ("Shotgun Butler rush middle for 18 yards loss"), which cfbfastR writes as
    "TEAM" (16,008 published rows) and the 2019 pages already do.
    """
    if not name:
        return name
    name = re.sub(r"^#\d{1,2}\s", "", name)
    if teams and any(_norm_team(name) == _norm_team(t) for t in teams):
        return "TEAM"
    m = _LAST_SUFFIX_FIRST_RE.match(name)
    # "Pace, JR" is a man called JR; only a shouted surname's "KILLINS, JR." or "McNAIR, JR." is a suffix
    if m and not m.group("first") and m.group("suffix")[:2] in ("JR", "SR") and not m.group("last")[-2:].isupper():
        m = None
    if m:
        parts = [m.group("first"), m.group("last"), m.group("suffix")]
    elif "," in name:
        last, first = name.split(",", 1)
        # "King, Don III": the suffix still goes last
        words = first.split()
        tail = [words.pop()] if len(words) > 1 and words[-1].lower() in _SUFFIX_TOKENS - {"v."} else []
        parts = [" ".join(words), last, *tail]
    else:
        parts = [name]
    return " ".join(_title_token(tok) for part in parts if part for tok in part.split())


def _actor_names(r: dict[str, Any], is_sack: bool, teams: list[str] | None = None) -> dict[str, Any]:
    """The parser's tacklers, defenders, penalized player and try unit as cfbfastR "First Last" columns.

    Tacklers follow ESPN's CFB participant encoding: one name is a solo tackle, two are two
    assisted tackles (``assist_tackle_1/2``; NCAA never names a third, so the nflverse
    ``tackle_with_assist_1`` slot has nothing to hold here), and on a sack the bracketed names
    are the sackers, filed only under ``sack_player_*`` so the tackle columns never count a sack
    twice. ``formation`` stays the page's own label
    ("Shotgun", "No Huddle-Shotgun", ...). A team the page prints in a player's place ("... return
    0 yards (WestConn).") names no player, so it is dropped rather than written as "TEAM".
    """

    def player(name: str | None) -> str | None:
        out = _first_last(name, teams=teams)
        return None if out == "TEAM" else out

    t1, t2 = player(r.get("tackler_1")), player(r.get("tackler_2"))
    if t1 is None:
        t1, t2 = t2, None
    tackles = not is_sack and t1 is not None
    return {
        "solo_tackle_1_player_name": t1 if tackles and t2 is None else None,
        "assist_tackle_1_player_name": t1 if tackles and t2 is not None else None,
        "assist_tackle_2_player_name": t2 if tackles else None,
        "sack_player_name": t1 if is_sack else None,
        "sack_player_name2": t2 if is_sack else None,
        "qb_hurry_player_name": player(r.get("hurrier_1")),
        "qb_hurry_player_name2": player(r.get("hurrier_2")),
        "pass_breakup_player_name": player(r.get("broken_up_by")),
        "fumble_forced_player_name": player(r.get("forced_by")),
        "penalty_player_name": player(r.get("penalty_player")),
        "holder_player_name": player(r.get("holder")),
        "long_snapper_player_name": player(r.get("long_snapper")),
        "formation": r.get("formation"),
        "out_of_bounds": r.get("out_of_bounds"),
    }


#: "fair catch by Vanhorse,Solomon at IND09": the catch's yard line, on the receiving team's side.
_FAIR_CATCH_SPOT_RE = re.compile(r"(?i)fair catch by .+? at [^\d,]*?(\d{1,2})\b")
#: The parser's native extras and play-text flags the cfbfastR frame carries as they are: 0/1 flags become booleans
#: (null stays null: the older grammar cannot say, ``cfb_ncaa_text_flags``), names become "First Last".
_PASSED_THROUGH = (
    "qb_scramble",
    "run_direction",
    "pass_depth",
    "pass_direction",
    "air_yards",
    "replay_or_challenge_result",
    "timeout_team",
)
_FLAGS = (
    "pass_breakup",
    "qb_hurry",
    "kickoff_onside",
    "touchback",
    "muffed",
    "kick_blocked",
    "qb_spike",
    "targeting",
    "lateral",
)


def _native_extras(
    r: dict[str, Any], pt: str | None, season: int | None, teams: list[str] | None = None
) -> dict[str, Any]:
    """The parser's native extras and play-text flags, cfbfastR-typed (see ``_PASSED_THROUGH`` / ``_FLAGS``).

    ``replay_or_challenge`` stays a 0/1 integer, as the ESPN CFB release has it. The text's ``touchback`` also
    counts an end-zone interception or fumble; ``kickoff_tb`` / ``punt_tb`` are the ESPN processor's kick-only
    flags, with its 2018 rule that a kickoff fair-caught at or inside the 25 (or at no stated spot) is a
    touchback. ``kickoff_fair_catch`` / ``kickoff_oob`` / ``punt_oob`` are the kick's own (``_kick_went_out``); there
    are ``kickoff_downed`` / ``punt_downed``, null where the kick states no outcome (``_kick_downed``). A wiped-out
    run is no scramble (the no-play rule clears the touchbacks); ``qb_scramble`` stays null
    on a play that was never a run.
    """
    out: dict[str, Any] = {k: r.get(k) for k in _PASSED_THROUGH}
    out.update({k: None if r.get(k) is None else bool(r[k]) for k in _FLAGS})
    review = r.get("replay_or_challenge")
    out["replay_or_challenge"] = None if review is None else int(review)
    if r.get("no_play") and out["qb_scramble"] is not None:
        out["qb_scramble"] = False
    text = r.get("play_text") or ""
    spot = _FAIR_CATCH_SPOT_RE.search(text)
    fair_catch_tb = (
        pt == "kickoff"
        and bool(r.get("fair_catch"))
        and season is not None
        and season >= CFB_KICKOFF_FAIR_CATCH_TOUCHBACK_FROM
        and not (spot and int(spot.group(1)) > 25)
    )
    out["kickoff_tb"] = None if out["touchback"] is None else (out["touchback"] and pt == "kickoff") or fair_catch_tb
    out["punt_tb"] = None if out["touchback"] is None else out["touchback"] and pt == "punt"
    out["kickoff_fair_catch"] = pt == "kickoff" and bool(r.get("fair_catch"))
    ruled = _REVIEW_RE.split(text, 1)[0]
    kick_out = _kick_went_out(ruled)
    out["kickoff_oob"] = pt == "kickoff" and kick_out
    out["punt_oob"] = pt == "punt" and kick_out
    downed = _kick_downed(ruled) if pt in ("kickoff", "punt") else False
    out["kickoff_downed"] = downed if pt == "kickoff" else False
    out["punt_downed"] = downed if pt == "punt" else False
    for key in ("muffed_player_name", "kick_block_player_name"):
        name = _first_last(r.get(key), teams=teams)
        out[key] = None if name == "TEAM" else name  # a team in a player's place names no player
    return out
