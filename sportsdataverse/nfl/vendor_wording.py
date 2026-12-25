"""Stats Perform's NFL play sentences rewritten in the league's (GSIS) wording.

Fox serves this vendor's sentences, and so did CBS for weeks 1 to 5 of 2021, in an older form
(:func:`_current_form`). Fox writes "D.Swift rushed right guard for 4 yards. Tackled by H.Phillips at CHI 34." where the
league writes "D.Swift right guard to CHI 34 for 4 yards (H.Phillips).". ``NFLPlayProcess`` reads
the league's wording, so without this step no Fox runner, receiver, sacker or returner is read.

:func:`_nfl_wording` runs last, on the finished drive chart: Fox's own classification, end spots
and penalties are already decided from Fox's own sentence. A clause it does not know is left as
Fox wrote it, and a fact Fox does not state is not invented. Return yards are the one derived
number: Fox gives the spot a return started and the spot it ended.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from re import Match
from typing import Any

#: "D.Swift", "A.St. Brown", "K.Van Noy", "T.Etienne Jr."
_NAME = (
    # the end of one sentence and the start of the next are not a name: "Downed by TB. PENALTY on",
    # "Center-R.Lovato. T.Wallace returned", "to the SF End Zone. D.Samuel returns"
    r"(?<![\w'\u2019])(?<![A-Z]\.)(?!Zone\b)[A-Z][\w'\u2019-]*\.\s?(?!(?:PENALTY|TOUCHDOWN|SAFETY|FUMBLES|RECOVERED|TWO|Penalty|Tackled|Pushed|Fumble|Downed)\b)"
    r"(?:(?:St\.|[Vv]an|Vander|[Vv]on|[Dd]e|Del|[Dd]en|der|Di|[Ll]a|Le|Mac) )*[A-Z][\w.'\u2019-]*[\w'\u2019]"
    r"(?: (?:Jr|Sr)\b\.?| (?:II|III|IV|V)\b)?"
)
_SPOT = r"(?:[A-Z]{2,3} (?:-?\d+|End Zone)|50)"
_YARDS = r"for (?:(?P<y>-?\d+) )?yards?"
_GAP = r"(?:up the middle|(?:left|right) (?:end|tackle|guard))"
_LANE = r"(?:(?:short|deep) )?(?:left|middle|right)"
#: A tackler can be a surname alone: "Tackled by Finley; J.Ross at LAR 37."
_TACKLER = rf"(?:{_NAME}|[A-Z][a-z]+)"
#: How the play ended, as Fox's own second sentence. The tacklers may be missing.
_STOP = (
    rf"(?: (?P<how>Tackled by|Pushed out of bounds by) (?:(?P<by>{_TACKLER}(?:[;,] {_TACKLER}){{0,8}})|[A-Z]{{2,3}})? ?at (?P<spot>{_SPOT})\."
    rf"| {_NAME} (?P<ob>ran out of bounds)\.)?"
)
_SCORE = r"(?P<td> TOUCHDOWN\.)?"

_RUN_RE = re.compile(rf"(?P<p>{_NAME}) (?P<verb>rushed|scrambles)(?: (?P<gap>{_GAP}))? {_YARDS}\.{_STOP}{_SCORE}")
_CATCH_RE = re.compile(
    rf"(?P<p>{_NAME}) pass(?: (?P<lane>{_LANE}))? complete(?P<hit> \[[^\]]*\])?\. "
    rf"Catch made by (?P<r>{_NAME}) {_YARDS}\.{_STOP}{_SCORE}"
)
_TRY_CATCH_RE = re.compile(rf"(?P<p>{_NAME}) steps back to pass\. Catch made by (?P<r>{_NAME}) {_YARDS}\.{_STOP}")
_INCOMPLETE_RE = re.compile(
    rf"(?P<p>{_NAME}) steps back to pass\. Pass incomplete(?: (?P<lane>{_LANE}))? intended for"
    rf"(?: (?P<r>{_NAME})(?=[. ]|$)| [A-Z]{{2,3}}(?=[. ]|$))?(?P<def> \([^)]*\))?(?P<hit> \[[^\]]*\])?\.?"
)
_SACK_RE = re.compile(
    rf"(?P<p>{_NAME}) steps back to pass\. Sacked at (?P<spot>{_SPOT}) {_YARDS}(?P<by> \([^)]*\))?\.?"
)
_PICK_RE = re.compile(
    rf"(?P<p>{_NAME}) pass(?: (?P<lane>{_LANE}))? INTERCEPTED at (?P<at>{_SPOT})(?P<hit> \[[^\]]*\])?\. "
    rf"Intercepted by (?P<d>{_NAME}) at (?P<start>{_SPOT})\.{_STOP}{_SCORE}"
)
_LATERAL_RE = re.compile(rf"Lateral to (?P<r>{_NAME}) to (?P<to>{_SPOT}) {_YARDS}\.{_STOP}{_SCORE}")
_KNEEL_RE = re.compile(rf"(?P<p>{_NAME}) kneels at the (?P<spot>{_SPOT})\.")
_SPIKE_RE = re.compile(rf"(?P<p>{_NAME}) spikes the ball\.")
_FIELD_GOAL_RE = re.compile(r"(?P<n>\d+) yard field goal attempt is (?P<how>good|no good)\b")
_KICK_RE = re.compile(
    rf"(?P<head>kicks (?:onside )?-?\d+ (?:yards )?from (?P<own>[A-Z]{{2,3}}) \d+) to (?:the )?(?P<to>{_SPOT})\."
)
_KICK_RETURN_RE = re.compile(rf"(?P<r>{_NAME}) returns the kickoff\.{_STOP}{_SCORE}")
_PUNT_RETURN_RE = re.compile(rf"(?P<r>{_NAME}) returned punt from the (?P<start>{_SPOT})\.{_STOP}{_SCORE}")
_FAIR_CATCH_RE = re.compile(rf"\.? Fair catch by (?P<r>{_NAME})\.?")
_DOWNED_RE = re.compile(rf"\.? Downed by (?:(?P<r>{_NAME})|(?P<club>[A-Z]{{2,3}})\b)\.?")
_PUNT_OUT_RE = re.compile(r"\.? Out of bounds\.")
_FUMBLE_RE = re.compile(
    rf"(?P<p>{_NAME}) FUMBLES(?P<aborted> \(aborted\))?(?:,? forced by (?P<forced>{_NAME}))?\."
    rf"(?: Fumble RECOVERED by (?P<club>[A-Z]{{2,3}})-(?P<r>{_NAME}) at (?P<start>{_SPOT})\.{_STOP}{_SCORE})?"
)
_MUFF_RE = re.compile(
    rf"MUFFS catch\. Fumble RECOVERED by (?P<club>[A-Z]{{2,3}})-(?P<r>{_NAME}) at (?P<start>{_SPOT})\.{_STOP}{_SCORE}"
)
_TRY_RUN_RE = re.compile(rf"(?P<p>{_NAME}) rushed(?: (?P<gap>{_GAP}))?(?: to {_SPOT})? for yards\.")
_BLOCKED_RE = re.compile(
    rf"(?P<n>\d+) yard field goal attempt is blocked(?P<unit>[^.]*(?:\.[A-Z][^.]*)*)\. (?P<by>{_NAME}) blocked the kick\."
)
_TRY_RESULT_RE = re.compile(r"TWO-POINT ATTEMPT (SUCCEEDS|FAILS)\b")

#: CBS's 2021 form of the same clauses (see ``_current_form``).
_OLD_TD_RE = re.compile(rf"(?<=\.) {_NAME} for -?\d+ yards? TOUCHDOWN\.")
_OLD_RUN_RE = re.compile(
    rf"(?P<head>{_NAME} (?:rushed|scrambles)(?: {_GAP})?) to (?P<spot>{_SPOT}) for (?P<y>-?\d+ )?yards?\."
    rf"(?=(?P<next> Tackled by| Pushed out| TOUCHDOWN| {_NAME} ran out)?)"
)
_OLD_CATCH_RE = re.compile(
    rf"(?P<head>{_NAME} pass(?: {_LANE})? complete) to {_SPOT}\. "
    rf"Catch made by (?P<r>{_NAME}) at {_SPOT}\. Gain of (?P<y>-?\d+ )?yards?\."
)
_OLD_TRY_CATCH_RE = re.compile(rf"(?P<head>Catch made by {_NAME}) at {_SPOT}\. Gain of yards\.")
_OLD_THROW_RE = re.compile(rf"(?P<p>{_NAME}) steps back to pass\. (?P=p) (?P<what>pass incomplete|sacked at)\b")
_OLD_TACKLERS_RE = re.compile(
    rf"(?P<how>Tackled by |Pushed out of bounds by )(?P<by>{_NAME}(?:[;,]? {_NAME}){{1,8}}) at "
)
_OLD_NAMES_RE = re.compile(r"(?<![;,.]) (?=[A-Z][\w'\u2019-]*\.[A-Z])")


def _yards(value: str | None) -> str:
    """``"4"`` -> ``" for 4 yards"``; a sentence with its number missing states no yards."""
    if value is None:
        return ""
    return " for no gain" if int(value) == 0 else f" for {int(value)} yard{'' if int(value) == 1 else 's'}"


def _spot(spot: str) -> str:
    return "end zone" if spot.endswith("End Zone") else spot


def _stop(m: Match[str]) -> tuple[str, str]:
    """``(" to CHI 34", " (H.Phillips)")``: where the play ended and who ended it."""
    if m.group("ob"):
        return " ran ob", ""
    if not m.group("how"):
        return "", ""
    where = "pushed ob at" if m.group("how").startswith("Pushed") else "to"
    return f" {where} {_spot(m.group('spot'))}", f" ({m.group('by')})" if m.group("by") else ""


def _from_own_goal(spot: str, club: str) -> int:
    """Yards from ``club``'s own goal line to ``spot``."""
    side, _, line = spot.rpartition(" ") if not spot.endswith("End Zone") else (spot[: -len(" End Zone")], "", "0")
    return 50 if not side else (int(line) if side == club else 100 - int(line))


def _run_back(m: Match[str], start: str, club: str) -> str:
    """``" R to SEA 42 for 11 yards (S.Neal, A.Ingold)."`` for a return from ``start`` by ``club``."""
    name = m.groupdict().get("r") or m.groupdict().get("d")
    where, by = _stop(m)
    if m.group("td"):
        return f" {name} for {100 - _from_own_goal(start, club)} yards, TOUCHDOWN."
    if not m.group("how"):
        if m.re in (_KICK_RETURN_RE, _PUNT_RETURN_RE) and not where:
            return m.group(0)  # it ended in a fumble or a lateral, with no spot: keep the returner as Fox names him
        return f" {name}{where}." if where else ""
    if not by and m.group("spot") == start and m.re not in (_KICK_RETURN_RE, _PUNT_RETURN_RE):
        return ""  # "Tackled by at NO 23" beside "RECOVERED ... at NO 23": nobody ran and nobody tackled
    gained = _from_own_goal(m.group("spot"), club) - _from_own_goal(start, club)
    return f" {name}{where}{_yards(str(gained))}{by}."


def _nfl_wording(text: str, offense: str, defense: str, stat_yardage: Any = None) -> str:
    """One Fox play sentence in the league's wording.

    Args:
        text: Fox's sentence, club codes already in the header's spelling.
        offense: abbreviation of the club that snapped or kicked the ball.
        defense: the other club's abbreviation.
        stat_yardage: the play's yards, for a kneel, whose sentence states none.

    Returns:
        The sentence with every known clause rewritten; anything else as Fox wrote it.
    """

    def gain(m: Match[str], head: str) -> str:
        where, by = _stop(m)
        score = ", TOUCHDOWN" if m.group("td") else ""
        hit = (m.groupdict().get("hit") or "").strip()
        return f"{head}{where}{_yards(m.group('y'))}{score}{by}{' ' + hit if hit else ''}."

    def run(m: Match[str]) -> str:
        verb = " scrambles" if m.group("verb") == "scrambles" else ""
        return gain(m, f"{m.group('p')}{verb}{' ' + m.group('gap') if m.group('gap') else ''}")

    def catch(m: Match[str]) -> str:
        return gain(m, f"{m.group('p')} pass{' ' + m.group('lane') if m.group('lane') else ''} to {m.group('r')}")

    def incomplete(m: Match[str]) -> str:
        lane, target = m.group("lane"), m.group("r")
        return (
            f"{m.group('p')} pass incomplete{' ' + lane if lane else ''}{' to ' + target if target else ''}"
            f"{m.group('def') or ''}{m.group('hit') or ''}."
        )

    def sack(m: Match[str]) -> str:
        yards = f" for {m.group('y')} yards" if m.group("y") else ""
        return f"{m.group('p')} sacked at {_spot(m.group('spot'))}{yards}{m.group('by') or ''}."

    def pick(m: Match[str]) -> str:
        lane = f" {m.group('lane')}" if m.group("lane") else ""
        head = f"{m.group('p')} pass{lane} INTERCEPTED by {m.group('d')} at {_spot(m.group('start'))}{m.group('hit') or ''}."
        return head + _run_back(m, m.group("start"), defense)

    def fumble(m: Match[str]) -> str:
        head = f"{m.group('p')} FUMBLES"
        head += " (Aborted)" if m.group("aborted") else (f" ({m.group('forced')})" if m.group("forced") else "")
        if not m.group("club"):
            return f"{head}."
        verb = "recovered" if m.group("club") == offense else "RECOVERED"
        head += f", {verb} by {m.group('club')}-{m.group('r')} at {_spot(m.group('start'))}."
        return head + _run_back(m, m.group("start"), m.group("club"))

    def muff(m: Match[str]) -> str:
        verb = "recovered" if m.group("club") == defense else "RECOVERED"
        head = f"MUFFS catch, {verb} by {m.group('club')}-{m.group('r')} at {_spot(m.group('start'))}."
        return head + _run_back(m, m.group("start"), m.group("club"))

    kick = _KICK_RE.search(text)
    text = _RUN_RE.sub(run, text)
    text = _CATCH_RE.sub(catch, text)
    text = _TRY_CATCH_RE.sub(lambda m: f"{m.group('p')} pass to {m.group('r')} is complete.", text)
    text = _INCOMPLETE_RE.sub(incomplete, text)
    text = _SACK_RE.sub(sack, text)
    text = _PICK_RE.sub(pick, text)
    text = _LATERAL_RE.sub(
        lambda m: gain(m, f"Lateral to {m.group('r')}" + ("" if _stop(m)[0] else f" to {_spot(m.group('to'))}")), text
    )
    if stat_yardage is not None:
        kneel = f"for {int(stat_yardage)} yards"
        text = _KNEEL_RE.sub(lambda m: f"{m.group('p')} kneels to {m.group('spot')} {kneel}.", text)
    text = _SPIKE_RE.sub(lambda m: f"{m.group('p')} spiked the ball to stop the clock.", text)
    text = _TRY_RUN_RE.sub(lambda m: f"{m.group('p')} {m.group('gap') or 'rushes'}.", text)
    text = _BLOCKED_RE.sub(
        lambda m: f"{m.group('n')} yard field goal is BLOCKED ({m.group('by')}){m.group('unit')}.", text
    )
    text = _FIELD_GOAL_RE.sub(
        lambda m: f"{m.group('n')} yard field goal is {'GOOD' if m.group('how') == 'good' else 'No Good'}", text
    )
    if kick:
        # the kick's own spot names the kicking club: a kickoff row's possession can be either club's
        receiving = defense if kick.group("own") == offense else offense
        text = _KICK_RETURN_RE.sub(lambda m: _run_back(m, kick.group("to"), receiving).strip(), text)
        text = _KICK_RE.sub(lambda m: f"{m.group('head')} to {_spot(m.group('to'))}.", text)
        text = text.replace("to end zone. Touchback.", "to end zone, Touchback.")
    text = _PUNT_RETURN_RE.sub(lambda m: _run_back(m, m.group("start"), defense).strip(), text)
    text = _FAIR_CATCH_RE.sub(lambda m: f", fair catch by {m.group('r')}.", text)
    text = _DOWNED_RE.sub(lambda m: f", downed by {m.group('club') or offense + '-' + m.group('r')}.", text)
    if " punts " in text:
        text = _PUNT_OUT_RE.sub(", out of bounds.", text, count=1)
    text = _FUMBLE_RE.sub(fumble, text)
    text = _MUFF_RE.sub(muff, text)
    return _TRY_RESULT_RE.sub(r"ATTEMPT \1", text).replace("r..", "r.")  # "fair catch by M.Hardman Jr.."


def _current_form(text: str) -> str:
    """CBS's 2021 sentence as Fox writes it today; a clause it does not know is left alone.

    The older form states the spot before the yards and a touchdown as a second run: "D.Jones rushed up the
    middle to WSH End Zone for 6 yards. D.Jones for 6 yards TOUCHDOWN.", "D.Jones pass short left complete to
    WSH 33. Catch made by S.Shepard at WSH 33. Gain of 13 yards.".
    """
    text = _OLD_TD_RE.sub(" TOUCHDOWN.", text)
    text = _OLD_RUN_RE.sub(_old_run, text)
    text = _OLD_CATCH_RE.sub(r"\g<head>. Catch made by \g<r> for \g<y>yards.", text)
    text = _OLD_TRY_CATCH_RE.sub(r"\g<head> for yards.", text)
    text = _OLD_THROW_RE.sub(lambda m: f"{m.group('p')} steps back to pass. {m.group('what').capitalize()}", text)
    return _OLD_TACKLERS_RE.sub(lambda m: m.group("how") + _OLD_NAMES_RE.sub("; ", m.group("by")) + " at ", text)


def _old_run(m: Match[str]) -> str:
    """The run without its spot, which the tackle that follows states again; with no tackle it is kept there."""
    stop = "" if m.group("next") else f" Tackled by at {m.group('spot')}."
    return f"{m.group('head')} for {m.group('y') or ''}yards.{stop}"


def _reword_summary(summary: dict[str, Any], *, older: bool = False) -> None:
    """Rewrite every play sentence of an adapted NFL summary in place; ``older`` is CBS's 2021 form."""
    competitors = summary["header"]["competitions"][0]["competitors"]
    clubs: Mapping[str, str] = {str(c["team"]["id"]): str(c["team"].get("abbreviation") or "") for c in competitors}
    drives = summary["drives"]["previous"] + [d for d in (summary["drives"].get("current"),) if d]
    for play in (p for d in drives for p in d.get("plays") or []):
        offense = str(((play.get("start") or {}).get("team") or {}).get("id") or "")
        defense = next((abbr for team, abbr in clubs.items() if team != offense), "")
        text = play.get("text") or ""
        play["text"] = _nfl_wording(
            _current_form(text) if older else text, clubs.get(offense, ""), defense, play.get("statYardage")
        )


# --- ESPN's long wording -------------------------------------------------------------------------
# About two dozen of ESPN's held 2009-16 games, two Super Bowls and the Pro Bowls among them, spell
# everything out: "Eli Manning pass incomplete to Steve Smith, broken up by Cedric Griffin.",
# "Jeff Feagles punt for 48 yards, returned by Darius Reynaud for 7 yards to the MINNESOTA 30.".

_LONG_NAME = r"[A-Z][\w.'\-]*(?: (?:[A-Z][\w.'\-]*|de|la|van|von))+"
_LONG_GAIN = (
    r"for (?:(?P<{0}>\d+) (?:yards?|yds?)|a loss of (?P<{0}_lost>\d+|zero)(?: (?:yards?|yds?))?|(?P<{0}_none>no gain))"
)
_LONG_AT = r"(?P<{0}>[A-Z]{{2,}} ?-?\d+|50 yard line)"
_LONG_TACKLE = rf"(?:, tackled by (?P<by>{_LONG_NAME}(?: and {_LONG_NAME})?))?"
_LONG_PENALTY_RE = re.compile(
    rf",? (?P<team>[A-Z]{{3,}}) penalty (?:(?P<n>\d+) yards? )?(?P<foul>[A-Z][A-Za-z\- /()]*?)"
    rf"(?: on (?P<who>{_LONG_NAME}))? (?P<how>accepted|declined|offsetting)\b"
)
_LONG_FUMBLE_RE = re.compile(
    rf",? fumbled(?:, forced by (?P<forced>{_LONG_NAME}))?, recovered by (?P<team>[A-Z]{{3,}})(?: (?P<who>{_LONG_NAME}))?"
    rf" at the {_LONG_AT.format('at')}"
)
_LONG_FIRST_DOWN_RE = re.compile(r",? for a 1ST down\b")
_LONG_SCORE_RE = re.compile(r",? for a (?:TOUCHDOWN|TD)\b")
_LONG_KICK_AFTER_RE = re.compile(r"(?<=TD),? *\((?P<try>[^()]+)\) *$")
_LONG_SNAP = rf"(?P<p>{_LONG_NAME})"
_LONG_PASS_RE = re.compile(
    rf"{_LONG_SNAP} (?:middle )?pass complete to (?P<r>{_LONG_NAME})(?: {_LONG_GAIN.format('y')})?(?: to the {_LONG_AT.format('to')})?{_LONG_TACKLE}"
)
_LONG_INCOMPLETE_RE = re.compile(
    rf"{_LONG_SNAP} (?:middle )?pass incomplete(?: to (?P<r>{_LONG_NAME}))?(?:, broken up by (?P<d>{_LONG_NAME}))?"
)
_LONG_PICK_RE = re.compile(
    rf"{_LONG_SNAP} (?:middle )?pass intercepted by (?P<d>{_LONG_NAME}) at the {_LONG_AT.format('at')}, returned {_LONG_GAIN.format('y')}"
    rf"(?: to the {_LONG_AT.format('to')})?{_LONG_TACKLE}"
)
#: The Pro Bowls' "Matt Ryan pass intercepted Glover Quin return for 12 yds to the TIR 20".
_LONG_BARE_PICK_RE = re.compile(
    rf"{_LONG_SNAP} pass intercepted (?:for a )?(?P<d>{_LONG_NAME}) return {_LONG_GAIN.format('y')}(?: to the {_LONG_AT.format('to')})?"
)
_LONG_SACK_RE = re.compile(
    rf"{_LONG_SNAP} sacked by (?P<by>{_LONG_NAME}(?: and {_LONG_NAME})?)(?: {_LONG_GAIN.format('y')})?(?: to the {_LONG_AT.format('to')})?"
)
_LONG_RUN_RE = re.compile(
    rf"{_LONG_SNAP} (?:rush|run|scramble)(?: (?:over )?(?P<gap>{_GAP}))? {_LONG_GAIN.format('y')}(?: to the {_LONG_AT.format('to')})?{_LONG_TACKLE}"
)
_LONG_KICK_RE = re.compile(
    rf"{_LONG_SNAP} (?P<kick>punt|kickoff) for (?P<n>\d+) (?:yards?|yds?)"
    rf"(?:(?P<tb> for a touchback)|(?:, punt)? out-of-bounds(?P<oob>)(?: at the {_LONG_AT.format('out')})?|, downed at the {_LONG_AT.format('down')}"
    rf"|, fair catch by (?P<fair>{_LONG_NAME}) at the {_LONG_AT.format('caught')}"
    rf"|,? returned by (?P<r>{_LONG_NAME})(?:, tackled by {_LONG_NAME})?(?: {_LONG_GAIN.format('y')})?(?: to the {_LONG_AT.format('to')})?{_LONG_TACKLE})?"
)
_LONG_FIELD_GOAL_RE = re.compile(rf"{_LONG_SNAP} (?P<n>\d+) (?:yard field goal|yd FG) (?P<how>GOOD|MISSED|BLOCKED)\b")
_LONG_EXTRA_POINT_RE = re.compile(rf"{_LONG_SNAP} extra point (?P<how>GOOD|MISSED|BLOCKED)\b")
_LONG_KICKED = {"GOOD": "GOOD", "MISSED": "No Good", "BLOCKED": "BLOCKED"}
#: The towns ESPN spells out, as its own scoreboard shortens them. A Pro Bowl team keeps its word.
_LONG_TEAMS = {
    "ARIZONA": "ARI", "ATLANTA": "ATL", "BALTIMORE": "BAL", "BUFFALO": "BUF", "CAROLINA": "CAR", "CHICAGO": "CHI",
    "CINCINNATI": "CIN", "CLEVELAND": "CLE", "DALLAS": "DAL", "DENVER": "DEN", "DETROIT": "DET", "GREENBAY": "GB",
    "HOUSTON": "HOU", "INDIANAPLS": "IND", "JACKSONVLE": "JAX", "KANSASCITY": "KC", "MIAMI": "MIA", "MINNESOTA": "MIN",
    "NEWENGLAND": "NE", "NEWORLEANS": "NO", "NYGIANTS": "NYG", "NYJETS": "NYJ", "OAKLAND": "OAK", "PHILA": "PHI",
    "PITTSBURGH": "PIT", "SANDIEGO": "SD", "SEATTLE": "SEA", "SANFRNCSCO": "SF", "STLOUIS": "STL", "TAMPABAY": "TB",
    "TENNESSEE": "TEN", "WASHINGTON": "WSH",
}  # fmt: skip


#: "Jz. Rodgers", "Jo. Brown", "St. Johnson": the league's two and three letter first names, spaced. Every such
#: prefix in ESPN's 2009-26 texts was listed; the ones left out are words ("Jr.", "Def. Holding", "St. Louis").
_SPACED_NAME_RE = re.compile(
    r"(?<![\w.'\-])(?:(?!Jr|Sr|St|Ex|Def|Out|Lee|El)[A-Z][a-z]{1,2}\. (?=[A-Z][a-z])|St\. (?=Johnson\b))"
)
#: A quick test for a game with either kind of wording, in the regex polars has.
_LONG_WORDING_RE = (
    r"\b[A-Z][a-z]{1,2}\. [A-Z][a-z]|[A-Z]{4,}\d|[a-z] (?:(?:middle )?pass (?:(?:in)?complete\b|intercepted\b)|(?:rush|run) (?:for|over|up) |sacked by |(?:punt|kickoff) for "
    r"|extra point (?:GOOD|MISSED|BLOCKED)|\d+ (?:yard field goal|yd FG) (?:GOOD|MISSED|BLOCKED))"
)


def _long_name(name: str) -> str:
    """ "Steve Smith" as "S.Smith", the way the league (and every other game) writes him."""
    first, *rest = name.split(" ")
    rest = [part for part in rest if not re.fullmatch(r"[A-Z]\.|Jr\.?|Sr\.?|II|III|IV|V", part)] or rest
    initials = first if re.fullmatch(r"(?:[A-Z]\.){2,}", first) else f"{first[0]}."
    return f"{initials}{' '.join(rest).rstrip('.,')}"


def _long_names(names: str) -> str:
    """ "Chad Greenway and Ray Edwards" as "C.Greenway; R.Edwards"."""
    return "; ".join(_long_name(name) for name in names.split(" and "))


def _long_spot(spot: str) -> str:
    """ "NYGIANTS 36" as "NYG 36"."""
    if spot.startswith("50"):
        return "50"
    team, yard = re.fullmatch(r"([A-Z]+) ?(-?\d+)", spot).groups()  # type: ignore[union-attr]
    return f"{_LONG_TEAMS.get(team, team)} {yard}"


def _long_kick(g: Mapping[str, Any], who: str, ran: str) -> str:
    """A kickoff or punt of ESPN's long wording as the league writes it; *ran* is what its return did."""
    kicked = f"{who} {'punts' if g['kick'] == 'punt' else 'kicks'} {g['n']} yards"
    if g["tb"]:
        return f"{kicked} to end zone, Touchback."
    if g["oob"] is not None:
        spot = f" to {_long_spot(g['out'])}" if g["out"] else ""
        return f"{kicked}{spot}, out of bounds."
    if g["down"]:
        return f"{kicked} to {_long_spot(g['down'])}, downed."
    if g["fair"]:
        return f"{kicked} to {_long_spot(g['caught'])}, fair catch by {_long_name(g['fair'])}."
    return f"{kicked}. {_long_name(g['r'])}{ran}." if g["r"] else f"{kicked}."


def _long_play(match: Match[str], *, kind: str) -> str:
    """One clause of ESPN's long wording as the league writes it."""
    g = match.groupdict()
    who = _long_name(g["p"])
    lost = (g.get("y_lost") or "").replace("zero", "0")
    gain = f" for -{lost} yards" if lost.strip("0") else f" for {g.get('y') or 0} yards"
    if not (g.get("y") or lost or g.get("y_none")):
        gain = ""
    to = f" to {_long_spot(g['to'])}" if g.get("to") else ""
    by = f" ({_long_names(g['by'])})" if g.get("by") else ""
    if kind == "pass":
        return f"{who} pass to {_long_name(g['r'])}{to}{gain}{by}."
    if kind == "incomplete":
        target = f" to {_long_name(g['r'])}" if g["r"] else ""
        breakup = f" ({_long_names(g['d'])})" if g["d"] else ""
        return f"{who} pass incomplete{target}{breakup}."
    if kind in ("pick", "bare_pick"):
        thief = _long_name(g["d"])
        at = f" at {_long_spot(g['at'])}" if g.get("at") else ""
        return f"{who} pass INTERCEPTED by {thief}{at}. {thief}{to}{gain}{by}."
    if kind == "sack":
        at = f" at {_long_spot(g['to'])}" if g["to"] else ""
        shared = (
            f" (sack split by {' and '.join(map(_long_name, g['by'].split(' and ')))})"
            if " and " in (g["by"] or "")
            else by
        )
        return f"{who} sacked{at}{gain}{shared}."
    if kind == "run":
        # The league always names a gap. One ESPN doesn't give isn't made up: the full name and the verb stay.
        return f"{who} {g['gap']}{to}{gain}{by}." if g["gap"] else f"{g['p']} rush{gain}{to}{by}."
    if kind == "field_goal":
        return f"{who} {g['n']} yard field goal is {_LONG_KICKED[g['how']]}."
    if kind == "extra_point":
        return f"{who} extra point is {_LONG_KICKED[g['how']]}."
    return _long_kick(g, who, f"{to}{gain}{by}")


_LONG_PLAYS = {
    "pass": _LONG_PASS_RE,
    "incomplete": _LONG_INCOMPLETE_RE,
    "pick": _LONG_PICK_RE,
    "bare_pick": _LONG_BARE_PICK_RE,
    "sack": _LONG_SACK_RE,
    "run": _LONG_RUN_RE,
    "kick": _LONG_KICK_RE,
    "field_goal": _LONG_FIELD_GOAL_RE,
    "extra_point": _LONG_EXTRA_POINT_RE,
}


def _surname_first(text: str) -> str:
    """A third form, on a dozen rows of those games, put in the second one's words: "Schaub, Matt pass deep middle
    incomplete to Graham, Garrett thrown to the HOUSTON44 (Moore, Rahim)."."""
    name = r"([A-Z][A-Za-z'\-]+), ([A-Z][A-Za-z'.\-]+)"
    text = re.sub(r"([A-Z]{4,})(\d)", r"\1 \2", text)
    stop = re.search(rf" \({name}(?:;{name})?\)\.? *$", text)
    if stop:
        one, two = f"{stop[2]} {stop[1]}", f"{stop[4]} {stop[3]}" if stop[3] else ""
        text = f"{text[: stop.start()]}, {'broken up' if 'incomplete' in text else 'tackled'} by {one}{f' and {two}' if two else ''}"
    text = re.sub(name + r"(?= (?:pass|rush|punt|kickoff|for|thrown)\b)", r"\2 \1", text)
    text = re.sub(r"pass (?:short|deep) (?:left|middle|right) ((?:in)?complete)", r"pass \1", text)
    text = re.sub(r" thrown to the [A-Z]+ -?\d+", "", text).replace("rush up middle", "rush up the middle")
    text = re.sub(r"(punt|kickoff) (\d+) yards to the ", r"\1 for \2 yards to the ", text)
    return re.sub(r" to the [A-Z]+ -?\d+, touchback", " for a touchback", text)


def _league_wording(text: str) -> str:
    """ESPN's long wording as the league writes the same play; any other text comes back as it was.

    A sentence with a clause not known here (a lateral, a muff) is left alone rather than half read.
    """
    text = _SPACED_NAME_RE.sub(lambda match: match.group().rstrip(), text)
    lead = re.match(r"(?:\([^)]*\) *)*", text).group()  # type: ignore[union-attr]
    rest, tail = text[len(lead) :].strip(), ""

    def penalty(match: Match[str]) -> str:
        nonlocal tail
        team = _LONG_TEAMS.get(match["team"], match["team"])
        who = f"{team}-{_long_name(match['who'])}" if match["who"] else team
        if match["how"] == "accepted":
            yards = f", {match['n']} yards, enforced" if match["n"] else ""
            tail += f" PENALTY on {who}, {match['foul']}{yards}."
        else:
            tail += f" Penalty on {who}, {match['foul']}, {match['how']}."
        return ""

    def fumble(match: Match[str]) -> str:
        nonlocal tail
        team = _LONG_TEAMS.get(match["team"], match["team"])
        who = f"{team}-{_long_name(match['who'])}" if match["who"] else team
        forced = f" ({_long_name(match['forced'])})" if match["forced"] else ""
        tail = f" FUMBLES{forced}, recovered by {who} at {_long_spot(match['at'])}.{tail}"
        return ""

    # before any "(": the pass of a two-point try told in brackets isn't this play's
    way = re.match(r"[^(]*? pass ((?:short|deep) (?:left|middle|right)) (?:in)?complete", rest)
    if re.search(r"[A-Z]{4,}\d", rest):
        rest = _surname_first(rest)
    kick = _LONG_KICK_AFTER_RE.search(rest)  # "for a TD, (Cody Parkey KICK)"
    if kick:
        rest, tail = rest[: kick.start()], f" ({kick['try'].replace('KICK', 'Kick')})"
    rest = _LONG_PENALTY_RE.sub(penalty, rest)
    rest = _LONG_FUMBLE_RE.sub(fumble, rest)
    rest, first_downs = _LONG_FIRST_DOWN_RE.subn("", rest)
    rest, scores = _LONG_SCORE_RE.subn("", rest)
    for kind, pattern in _LONG_PLAYS.items():
        match = pattern.fullmatch(rest.rstrip(" .,"))
        if match:
            told = _long_play(match, kind=kind)
            if way:
                told = re.sub(r" pass( incomplete)?", rf" pass\1 {way[1]}", told, count=1)
            if scores:
                told = f"{told[:-1]}, TOUCHDOWN."
            return f"{lead}{told}{tail}{' 1ST down.' if first_downs else ''}"
    return text
