"""Parse stats.ncaa.org college-baseball (NCAA sport code ``MBA``) play-by-play
HTML into a tidy polars frame.

Structured, cfbfastR/nflfastR-style: one row per NCAA pbp row with inning context
+ a classified ``play_type`` + the batter, fielded position, hit trajectory, count
+ pitch sequence, RBI, sacrifice/double-play/error flags, and the runner movements
(runs scored, scoring runners, advancements, outs) lifted out of the play text --
keeping the raw ``description`` for anything not yet decomposed.

**Provenance.** Original sdv-py code. The HTML is the Akamai-``bm-verify``-gated
``/contests/{id}/play_by_play`` page, fetched by the shared browser transport in
:mod:`sportsdataverse.mbb.mbb_ncaa_fetch` (patchright + ``--headless=new`` +
residential IP). This module is the *parser* half; capture/discovery is a
producer concern. The ``stats.ncaa.org`` softball surface is the same table
layout, so :mod:`sportsdataverse.baseball.college_softball.college_softball_ncaa_pbp`
re-exports this parser unchanged.

Markup (fixture-verified, contests 6357953/6356679/6356680): one
``<table class="table">`` **per inning** (table order = inning number); header
row ``[away, "Score", home]``; each play row has the batting team's cell populated
(away col = top of inning, home col = bottom) with the running ``away-home`` score
in the middle. A description's clauses are joined by the literal token ``3a`` (a
source quirk, not an entity) -- the batter clause first, then runner-movement
clauses.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import polars as pl
from bs4 import BeautifulSoup

from sportsdataverse._codegen_runtime import _as_pandas

if TYPE_CHECKING:
    import pandas as pd

__all__ = [
    "PBP_SCHEMA",
    "decompose_college_baseball_plays",
    "parse_college_baseball_ncaa_pbp",
]

# NCAA "Last, F" / "Last, First" incl. hyphens and apostrophes ("S-Johnson, C").
# NCAA batter/runner name. Baseball writes "Last, First" (Brooks, M.); softball
# writes last-name only (Hasapis). The ", First" part is therefore OPTIONAL so one
# parser handles both -- verified e2e against a real WSB game (contest 6548848).
# Three era/site spellings: modern "Last, F." (Canci, A.), legacy R-era
# "First Last" (Andres Canci -- multi-word, verbs are lowercase so additional
# capitalized words are safely part of the name), softball bare "Last". Any word may be a bare
# initial ("BAINER L", 2012; "C Mcguire", 2024).
# A word may carry a lower-case prefix ("vanBreusegen", "deMayo", 2022) or a zero typed for an O ("MONTENEGR0", 2012);
# "Peña" and "Zepeda" + a long dash + "Felix" are 2023; "D?Amor" is a lost apostrophe (2024).
# "RBI", "SAC" and "SF" are the scorer's tags, never part of a name.
_WORD = r"(?!(?:RBI|SAC|SF)\b)(?:(?:van|von|de[lr]?|dela|d[aiu]|la|le|mac|mc)(?=[A-Z]))?[A-ZÀ-ÖØ-Þ][A-Za-zÀ-ÖØ-öø-ÿ0'\u2019?.\-\u2013]*"
_NAME = rf"{_WORD}(?:\s+{_WORD})*(?:,\s*{_WORD}\.?)?"

# Clause separator inside a description (literal "3a", always followed by a
# capital-led clause). Python re -> lookahead is fine here (not a polars expr).
# Clause separator inside a description. Baseball uses the literal token "3a";
# softball uses "; " (semicolon) -- accept either (verified e2e on WSB 6548848).
_SEP_RE = re.compile(
    r"(?:3a|;)\s+(?=[A-Z]|\.\s*[A-Z]|(?:van|von|ten|ter|de[lr]?|dela|d[aiu]|la|le|mac|mc)\s*[A-Z]|[a-z]+,[a-z]\b"
    r"|\d{1,2}\s+(?:out|advanced|scored|stole)\b)"  # uniform numbers for names: "3a 4 advanced to third" (2023)
    # "Gellos,D scored: 48 scored." (2022). A runner with a name is cut out of a ":" row by _RUNNER_START_RE.
    r"|:\s+(?=\d{1,2}\s+(?:out at|advanced|scored|stole)\b)"
)
# Count + pitch sequence, e.g. "(3-2 FBFBBF)" or "(0-0)".
_COUNT_RE = re.compile(r"\((\d+)-(\d+)(?:\s+([A-Z]+))?\)")
_RBI_RE = re.compile(r",\s*(\d+)?\s*RBI\b")
# "error by ss"; 2026 pages: "error throwing by p by Richter,Chase (E1)" or "a throwing error by Collins,Gavin (E7)".
_ERROR_POS_RE = re.compile(r"error (?:throwing |fielding )?by (\w+)(?:[^;(]*\(E([1-9])\))?")
_POSITION_BY_NUMBER = dict(zip("123456789", ("p", "c", "1b", "2b", "3b", "ss", "lf", "cf", "rf"), strict=True))
# Fielded position: short code right after "to " (rf/lf/cf/1b/2b/3b/ss/p/c/dh).
_POS_RE = re.compile(r"\bto\s+(rf|lf|cf|1b|2b|3b|ss|p|c|dh)\b")
# Fuller "to <phrase>" location when no short code (e.g. "right field", "second base").
# A base reached ("advanced to second", "from first base to third base") is not where the ball went.
_LOC_RE = re.compile(r"(?<!advanced )(?<!base )\bto\s+([a-z][a-z ]+?)(?=,|\s*\(|\s*\.?\s*$|\s+(?:for|putout|on the)\b)")
# The fielder who starts a batted-ball chain: "double play ss to 2b to 1b" is fielded by ss, not 2b.
_CHAIN_RE = re.compile(r"\b(rf|lf|cf|1b|2b|3b|ss|p|c) to (?:rf|lf|cf|1b|2b|3b|ss|p|c)\b")
# One fielder alone: "lined into double play 1b unassisted", or the 2026 "flied out to left center putout by cf".
_ALONE_RE = re.compile(r"\bputout by (rf|lf|cf|1b|2b|3b|ss|p|c)\b|\b(rf|lf|cf|1b|2b|3b|ss|p|c) unassisted\b")
# The scorer's sacrifice tag ("grounded out to p, SAC, bunt", "flied out to cf, SF, RBI") or the 2026 wording
# ("sacrifice bunt, p to 1b"). The comma matters: "(0-2 SF)" is a pitch sequence and "SAC pitching change:" a team.
_SAC_RE = re.compile(r",\s*(SAC|SF)\b|\b(?i:sacrifice(?:s| fly| bunt| hit))\b")
_LEADNAME_RE = re.compile(rf"^({_NAME})\s*,?\s+(.*)$", re.DOTALL)  # "ALLBRITTON, struck out" (2012)
# _NAME stops at a lower-case name part: "Van der Wel", "De la Cruz", "J. jr". Up to the row's first play verb, those
# parts belong to the name.
_APOSTROPHE_RE = re.compile(r"'?#393a")  # "O'#393aCONNELL": the page's own escape of an apostrophe
# Lower-case words that follow a name without being part of it.
_NOT_NAME = (
    r"(?:singled|doubled|tripled|homered|walked|intentionally|struck|hit|grounded|flied|lined|popped|fouled|reached|out|advanced"
    r"|scored|stole|picked|caught|failed|placed|pinch|sacrifice|infield|ground|to|for|at|on|in|of|by|and|the|an?|is|was|has|had"
    r"|then|who|with|after|before|from|batter|runner|play|call|called|pitcher|ball|pitch|ruled|safe|not|no|just|also|never|near"
    r"|nearly|almost|thrown|as|but|or|up|over|into)\b"
)
# "M. john", "C. handel", "L. sicklen": the page lower-cases some last names.
_PARTICLE = r"(?:van|von|ten|ter|den|der|del?|della|d[aiou]|dos|l[ae]|el|[js]r\.?|ii|iii|iv)"
# A particle after an initial has one reading only ("D." then "de"): with two, a long row backtracks exponentially.
_NAME_PART = rf"(?:[A-Z][a-z]?\.\s+(?!{_NOT_NAME}|{_PARTICLE}\b)[a-z]{{2,}}|{_WORD}|{_PARTICLE})"
_RUNNER = rf"{_NAME_PART}(?:[ ,]+{_NAME_PART})*"
# A last lower-case word of a name, right before "scored": "Luis o scored" (2017), "N. Burns ll scored" (2024).
# A scorer's comment is not one: "Two runs scored on the play.", "Wild Pitch that scored Fabian ..." (2022, 2026).
_LOWER_END = rf"(?:\s+(?!{_NOT_NAME}|(?:unearned|interference|runs?|runners|teams|that)\b)[a-z]+)?"
# Also ". Bowden" (no first name), "31" (a uniform number for a name, 2017), "curry,c" and "Claxton ward" (one lower-case word, only right before the verb).
_BY_VERB_RE = re.compile(
    rf"^((?:\.\s*)?(?:[a-z]+,[a-z]+|\d{{1,2}}|(?:\d{{1,2}}\s+)?{_RUNNER}(?:\s+(?!{_NOT_NAME})[a-z]+)?))\s*,?\s+((?:(?:infield )?singled|doubled|tripled|homered|walked|intentionally walked|struck out"
    r"|hit by pitch|hit (?:into|a sacrifice)|failed pickoff|(?:grounded|flied|lined|popped|fouled) (?:out|up|into)|reached\b|out (?:at|on)\b|advanced\b|scored\b"
    r"|stole\b).*)$",
    re.DOTALL,
)
_SCORED_RE = re.compile(
    rf"^((?:\.\s*|\d{{1,2}}\s+)?{_RUNNER}{_LOWER_END}|\d{{1,2}}),?\s+scored"
)  # "Dixon, B, scored" (2013)
# A runner (or the batter) who moves up and then scores in one clause: "... advanced to third, scored on an error".
_THEN_SCORED_RE = re.compile(r",\s*(?:scored\b|advanced to home\b(?!.*\bout at))")
# 2026 pages name the base left too: "advanced from first base to third base".
_ADVANCED_RE = re.compile(
    rf"^((?:\.\s*|\d{{1,2}}\s+)?{_RUNNER}|\d{{1,2}}),?\s+advanced (?:from \w+(?: base)? )?to (\w+)"
)
_BASES = {"1st": "first", "2nd": "second", "3rd": "third"}  # "Moore advances to 2nd on the same error" (2023)
_MOVE_RE = re.compile(r"\b(?:advanced (?:from \w+(?: base)? )?to (\w+)|(?:stole|steals) (second|third|2nd|3rd))\b")
# Present-tense pages (2022-2024) put each run in its own sentence: "... left field. Brown scores. Cates scores",
# or lead with it: "Booker scores on steal of home". Counted only on a present-tense page (see below).
# A uniform number stands in for a name here too: "Henderson scores. 9 scores" (2022).
_PRESENT_SCORES_RE = re.compile(rf"(?:^|\.\s+)({_NAME}|\d{{1,2}})\s+scores\b")  # "Escobar  scores" (two spaces, 2023)
# On a present-tense page each verb reads as its past-tense twin, so one classifier serves both. A past-tense
# page is never normalized: its scorer comments ("Martinez scores on PB on 1-1 pitch.", 2025) restate a run
# the row before already counted.
_PRESENT_TO_PAST = {
    "singles": "singled",
    "doubles": "doubled",
    "triples": "tripled",
    "homers": "homered",
    "walks": "walked",
    "is hit by pitch": "hit by pitch",
    "strikes out": "struck out",
    "grounds out": "grounded out",
    "flies out": "flied out",
    "lines out": "lined out",
    "pops up": "popped up",
    "pops out": "popped up",
    "reaches on": "reached on",
    "steals": "stole",
    "advances to": "advanced to",
}
_PRESENT_VERB_RE = re.compile(r"\b(" + "|".join(_PRESENT_TO_PAST) + r"|scores)\b")
_PAST_VERB_RE = re.compile(
    r"\b(?:singled|doubled|tripled|homered|walked|struck out|grounded|flied|lined|popped|scored|advanced|stole)\b"
)


def _to_past(text: str) -> str:
    return _PRESENT_VERB_RE.sub(lambda m: _PRESENT_TO_PAST.get(m.group(1), m.group(1)), text)


def _is_present_tense(descs: list[str]) -> bool:
    """A page (one call's rows) is present-tense when its present-tense verb rows outnumber the past-tense ones."""
    present = sum(bool(_PRESENT_VERB_RE.search(d)) for d in descs)
    return present > sum(bool(_PAST_VERB_RE.search(d)) for d in descs)


_OUT_RE = re.compile(r"\bout (?:at|on|caught stealing)\b")
# A runner put out with no "out at": "Christensen picked off.", "Nick Roark caught stealing c to 2b, double play."
_BARE_RUNNER_OUT_RE = re.compile(rf"^(?:{_NAME}\s*,?\s+)?(?:picked off|(?:is |was )?caught stealing)\b")
# The batter thrown out at first ("out at first 1b to p" is a 3-1 groundout). A chain that starts with the catcher
# is as often a runner, so it needs the pitch count or the sacrifice tag that only a plate appearance has.
_BATTER_OUT_AT_FIRST_RE = re.compile(
    r"^out at first (?:base,? )?(?:(?:p|1b|2b|3b|ss|lf|cf|rf)\b|c\b.*(?:, sac\b|\(\d-\d))", re.DOTALL
)
_REACHED_ON_ERROR_RE = re.compile(
    r"reached (?:first )?on (?:an? )?(?:(?:throwing |fielding )?error|dropped fly|muffed throw)"
    r"|^reached base on .*\(e\d\)"  # "reached base on Brandin Johnsons bobble(E5)" (2020)
    r"|sacrifice \w+\b[^;]*?, error (?:throwing |fielding )?by"
)
# Rows that are not a play: visits, timeouts, reviews, a bare score ("0-0") and the half-inning totals ("H: 1 LOB: 2").
_NOT_A_PLAY_RE = re.compile(
    r"\bvisits?\b|\btimeout\b|\bpickoff attempt\b|\bno play\b|^dropped foul ball\b"
    r"|^\W*$|^\d+-\d+$|^(?:(?:r|h|e|lob): ?\d+\s*)+$"
)


# The scorer's note about a play restates it: "Video review of Josh Pearson out at home confirmed.", "Failed sacrifice
# bunt attempt."
_COMMENT_RE = re.compile(
    r"^(?:after |video )?review\b|\b(?:under|is|was|being) review(?:ed)?\b"
    r"|^call (?:of|on|is|was|stands|upheld|confirmed|overturned)\b"
    r"|^failed sacrifice\b|^infield fly rule\b"
    # J. Challenge is a batter (2017). "UTM is challenging the call of out at 2nd", "The previous call was confirmed, runner is out at 2b."
    r"|\b(?:challeng(?:ed|ing)|appealing|overturned|upheld)\b|(?<!\b[a-z]\. )\bchallenges?\b(?!,\s*[a-z]\b|\s+(?:singled|doubled|tripled|homered|walked|struck|grounded|flied|lined|popped|fouled|reached|advanced|scored|stole)\b)|\b(?:ruling|call) (?:on|of)\b"
    r"|^the (?:play|call)\b|^play (?:is |was )?(?:confirmed|stands?)\b|\b(?:previous|original) (?:play|call)\b|\bcalls? (?:is |was )?(?:stands?|confirmed)\b|\bafter review\b"
)


def _runner_out(clause: str) -> str | None:
    """How a runner clause ends in an out: ``caught_stealing``, ``pickoff``, plain ``out``, or None (safe)."""
    low = clause.lower()
    if not _OUT_RE.search(low) and (not _BARE_RUNNER_OUT_RE.match(clause) or re.search(r"\badvanced\b|\bstole\b", low)):
        return None  # "advanced to second on an error by p, picked off" is a runner who was safe
    if "caught stealing" in low:
        return "caught_stealing"
    return "pickoff" if "picked off" in low else "out"


_POS_CODES = r"(?:p|1b|2b|3b|ss|lf|cf|rf|c|dh|ph|pr|dp|flex)"
# A "Last", "Last, F", or legacy "First Last" name (no intervening verbs).
_SUB_NAME = _NAME  # the same name shapes, bare initials included ("C Mcguire to p for Smith.")
# A substitution clause = "<player> to <pos>" (optionally "for <player>") and the
# WHOLE clause is just that. The player name sits DIRECTLY before "to <pos>" -- no
# action verb between -- which separates it both from a batted ball ("singled to
# rf ...") and from a runner out ("out at second ss to 2b").
_SUB_FULL_RE = re.compile(rf"^{_SUB_NAME},?\s+to\s+{_POS_CODES}\b(?:\s+for\s+(?:{_SUB_NAME}|\d+))?\.*$")
# "Drake pinch hit.", "Hague, Teddy pinch hit for Otaka, Dai Dai." and the 2026 "UCI pitching change: A replaces B."
_SUB_TEXT_RE = re.compile(
    r"\bpinch (?:hit|ran)(?: for\b|\.*$)|^lineup changed"
    r"|^\S.{0,40}?\b(?:pitching change|position change|(?:defensive |offensive )?substitution|pinch hitter|pinch runner): "
)


# Where a runner clause starts: a name (never a scoring tag) and a runner verb. Pages before ~2022 run the
# clauses on with no separator ("... RBI (0-2) TAYLOR, B. advanced to second HALLUM, C. scored.", 2012) or
# after a colon (2016-2021), so the 3a/; split alone left them inside the batter's clause.
_RUNNER_START_RE = re.compile(
    rf"(?<![A-Za-z0-9'.\-])(?:{_RUNNER}{_LOWER_END}\s+scored|{_RUNNER},?\s+"  # a digit: "E9DF, McColl,Patrick advanced" (2016)
    r"(?:scored|advanced (?:to|from)|out (?:at|on|caught)\b|stole|picked off|caught stealing|failed pickoff)"
    rf"|(?P<dbl>{_NAME}),?\s+(?P=dbl)(?=(?:,\s*unearned)?\s*(?:[.;]|3a|$)))"  # the name must END its clause
)
# stats.ncaa.org sometimes prints the runner's name where "scored" belongs:
# a bare doubled name ("Verlin, Nate Verlin, Nate.", 2019) or the name closing its own advance
# ("Kamrin Markwardt advanced to third on an error by rf, Kamrin Markwardt, unearned.", 2019). The page's own
# score column misses these runs too.
_DOUBLED_RE = re.compile(rf"^(?P<n>{_NAME}),?\s+(?P=n)(?:,\s*unearned)?\.?$")


# Two runners before one "scored": the page dropped what came between them. A doubled full name is that runner's own
# run ("D. Palmer D. Palmer Z. Seder scored", 2017); "Dai Dai Otaka" doubles one word, so it is one name. Otherwise both
# are full names in one style ("CURTIS,Steph CRUZ,J scored", "J. Selden Mi. Nickles scored", "M Stoots W Jackson scored").
# "May, Jr., D." and "BLANC,JR.,Er" have one word between commas: one name.
_LAST_FIRST = rf"{_WORD}(?:\s+{_WORD})*,\s*{_WORD}"
_INITIAL = r"[A-Z](?:[a-z]?\.\s*|\s+)"
_STUCK_NAME_RE = re.compile(
    rf"^(?:(?P<n>{_LAST_FIRST}|{_WORD}(?:\s+{_WORD})+),?\s+(?P=n)|{_LAST_FIRST}(?=\s+{_LAST_FIRST})"
    rf"|{_INITIAL}[A-Z][\w'\u2019\-]+(?:\s+[A-Z][\w'\u2019\-]+)*?(?=\s+{_INITIAL}[A-Z][\w'\u2019\-]))\s+(?=[A-Z])"
)
# A clause that is only a name: "RBI (1-1 BF)3a G. Smith." (2018), "3a Bianco, unearned" (2025).
_NAME_ONLY_RE = re.compile(rf"^({_RUNNER})(,\s*unearned)?\.*$")
# Two surnames in one, which only the RBI count shows: "2 RBI (0-2 KS) SMALL MALLOY." (2016).
# "VAN HORN, J." is one.
_TWO_SURNAMES_RE = re.compile(
    r"^(?!(?:VAN|VON|DER|DEL|DELA|DOS|LOS|LAS|SAN|SANTA|SAINT|MAC)\b)([A-Z]{3,}) ([A-Z]{3,}(?:, [A-Z]\.?)?)$"
)
# The same name run on to the clause before it: "RBI (0-0) CHRISTMAN.", "2 RBI: KING: GARELLA scored" (2017).
_TAIL_NAME_RE = re.compile(
    rf"(?:(?<!\S)(?!(?:by|for|to)\s)[a-z0-9][a-z0-9,]*|\)|:|\bRBI,?)\s+(?P<n>{_RUNNER}(?:,\s*unearned)?\.*)$"
)
# "... on an error by de la Cruz": the name after "by" is the fielder's, its lower-case parts included.
_BY_FIELDER_RE = re.compile(
    r"\bby\s+(?:(?:shortstop|pitcher|catcher|(?:first|second|third) base\w*|(?:left|right|center) field\w*)\s+$|(?:[A-Z][\w.\-]*\s+)*(?:(?i:van|von|ten|ter|de[lr]?|dela|d[aiou]s?|la|le)\s+)+$)"
)
# "Bender, D. interference, out at second", "SHERIDAN, C. unearned, scored": a scorer's word between a runner and his verb.
_NAME_WORD_RE = re.compile(
    r"(?P<n>\b[A-Z][\w'\u2019\-]*\.?) (?:interference|unearned)(?=, (?:scored|advanced|out (?:at|on))\b)"
)


def _name_closes(name: str, clause: str) -> bool:
    """True when ``name`` repeats as the last item of its own clause (the "scored" slot), the RBI tag aside."""
    return re.search(rf",\s*{re.escape(name)}(?:,\s*unearned)?(?:,\s*(?:\d+ )?RBI)?\.?\s*$", clause) is not None


def _clauses(desc: str) -> list[str]:
    out = []
    for piece in _SEP_RE.split(desc):  # the separators first, so none is left glued to a clause
        cuts = [m.start() for m in _RUNNER_START_RE.finditer(piece) if re.search("[A-Za-z]", piece[: m.start()])]
        out += [piece[a:b].strip(" :") for a, b in zip([0, *cuts], [*cuts, len(piece)], strict=True)]
    out = [c for c in out if c]
    if "RBI" in desc:  # a run the page leaves without a verb
        out = [part for c in out for part in _split_tail_name(c)]
    return out[:1] + [part for c in out[1:] for part in _split_stuck_names(c)]


def _split_tail_name(clause: str) -> list[str]:
    """Give each name that ends a clause its own: "A singled, RBI (0-0) BO." is ["A singled, RBI (0-0)", "BO."]."""
    names: list[str] = []
    while not _NAME_ONLY_RE.match(clause) and (tail := _TAIL_NAME_RE.search(clause)):
        if _BY_FIELDER_RE.search(clause[: tail.start("n")]):
            break
        # A name that also opens the clause is a run already, whatever the RBI count: "D. Wilson advanced to second on a
        # throwing error by ss, D. Wilson" (2022; the official score has it). After a steal only the RBI count says so:
        # "RBI3a K. Hanna stole second, K. Hanna.".
        full = _NAME_ONLY_RE.sub(r"\1", tail.group("n"))
        name = full if _name_closes(full, clause) else full.rstrip(".")  # "Jones, A." keeps his initial's period
        stole = clause.startswith((f"{name} stole second", f"{name} stole third"))
        if clause.startswith(name) and _name_closes(name, clause) and not stole:
            break
        names.insert(0, tail.group("n"))
        clause = clause[: tail.start("n")].strip(" :")
    return [clause, *names]


def _split_stuck_names(clause: str) -> list[str]:
    """Give each runner in a row of names a clause: "A. Bo C. Dy scored" is ["A. Bo", "C. Dy scored"]."""
    names: list[str] = []
    while (
        not _DOUBLED_RE.match(clause)
        and (run := _SCORED_RE.match(clause) or _NAME_ONLY_RE.match(clause))
        and (stuck := _STUCK_NAME_RE.match(run.group(1)))
    ):
        names.append(clause[: stuck.end()].strip(" ,"))
        clause = clause[stuck.end() :]
    return [*names, clause]


def _classify(rest: str, present: bool = False) -> tuple[str, dict]:
    """Map a batter clause's verb phrase to (play_type, extra fields)."""
    low = rest.lower()
    if present:
        low = _to_past(low)
    # Earlier decisions take priority even when a later runner clause describes another out.
    return _hit_or_award(low) or _batter_out(low) or _reached_or_sacrificed(low) or _runner_action(low, rest, present)


def _hit_or_award(low: str) -> tuple[str, dict] | None:
    # order: specific before general (substitution is detected upstream in _decompose)
    # "struck out swinging, hit into double play c to 2b" stays the batter's strikeout, and a hit stays a hit
    if "double play" in low and not low.startswith(("struck out", "singled", "doubled", "tripled")):
        # "reached on a fielders choice, grounded into double play 3b to 2b": both outs are runners
        return "double_play", {"is_double_play": True, "is_out": not low.startswith("reached")}
    if low.startswith(("singled", "infield singled", "bunted and reached on a base hit")):
        return "single", {"is_hit": True}
    if low.startswith(("doubled", "ground-rule doubled")):
        return "double", {"is_hit": True}
    if low.startswith("tripled"):
        return "triple", {"is_hit": True}
    if low.startswith(("homered", "hit an inside the park home")):
        return "home_run", {"is_hit": True}
    if (
        low.startswith("walked")
        or "intentionally walked" in low
        or re.match(r"reached on an? (?:intentional )?walk\b", low)
    ):
        return "walk", {}
    if low.startswith("hit by pitch"):
        return "hit_by_pitch", {}
    return None


def _batter_out(low: str) -> tuple[str, dict] | None:
    if low.startswith("struck out"):
        t = "swinging" if "swinging" in low else ("looking" if "looking" in low else None)
        # a dropped third strike: "struck out swinging, reached first on a wild pitch" is a strikeout and no out
        return "strikeout", {
            # unless he is then put out: "..., reached first on a wild pitch, out at second c to ss"
            "is_out": "reached" not in low or re.search(r"\breached\b.*\b(?:grounded out|out at)\b", low) is not None,
            "strikeout_type": t,
        }
    if low.startswith("hit into triple play"):  # the text does not say how the ball was hit
        return "groundout", {"is_out": True}
    if low.startswith(("grounded out", "grounded into triple play")):
        return "groundout", {"is_out": True, "hit_trajectory": "ground"}
    if low.startswith(("flied out", "flied into")):
        return "flyout", {"is_out": True, "hit_trajectory": "fly"}
    if low.startswith(("lined out", "lined into")):
        return "lineout", {"is_out": True, "hit_trajectory": "line"}
    if re.match(r"popped (?:up|out)\b|infield fly\b(?! rule)", low):
        return "popup", {"is_out": True, "hit_trajectory": "pop"}
    if low.startswith("fouled out"):
        return "foulout", {"is_out": True, "hit_trajectory": "foul"}
    return None


def _reached_or_sacrificed(low: str) -> tuple[str, dict] | None:
    if re.search(r"fielder'?s choice", low):  # 2020 pages drop the apostrophe
        # "grounds into fielder's choice to shortstop Brown" (2023) is the whole row: the runner's out has no clause
        return "fielders_choice", {"is_out": True} if low.startswith("grounds into") else {}
    if _REACHED_ON_ERROR_RE.search(low):
        return "reached_on_error", {}
    if re.match(r"(?:reached|awarded base) on catcher'?s'? interference", low):
        return "catcher_interference", {}
    # after the fielder's choice and error tests: a 2026 "sacrifice bunt" can end in either
    if low.startswith(("sacrifice fly", "hit a sacrifice fly")):
        return "flyout", {"is_out": True, "hit_trajectory": "fly"}
    if low.startswith(("sacrifice bunt", "sacrifice hit", "sacrifices", "hit a sacrifice bunt")):
        return "groundout", {"is_out": True, "hit_trajectory": "ground"}
    return None


def _runner_action(low: str, rest: str, present: bool) -> tuple[str, dict]:
    """Use the original capitalization for scorer and substitution notation."""
    if present and "scores on steal of home" in low:  # "Booker scores on steal of home" (2023)
        return "stolen_base", {}
    if "stole " in low and not low.startswith("out at"):  # "out at third c to 3b, stole third" is an out
        return "stolen_base", {}
    if not low.startswith("out at"):  # "out at home, c unassisted after advancing on passed ball" is the out
        if "wild pitch" in low:
            return "wild_pitch", {}
        if "passed ball" in low:
            return "passed_ball", {}
    if re.search(r"\bon a balk\b", low):
        return "balk", {}
    if low.startswith(("advanced to", "advanced from")) or "advanced to" in low[:20] or rest.startswith("scored"):
        return "runner_advance", {}
    return _runner_result(low, rest, present)


def _runner_result(low: str, rest: str, present: bool) -> tuple[str, dict]:
    how = _runner_out(low)
    # On a past-tense page a bare "Hartong picked off." or "Manuel caught stealing 2nd, catcher Floyd" is a scorer's
    # comment on the row before: counting it gave the half-inning four outs in all 30 such rows checked.
    if how in ("caught_stealing", "pickoff") and (present or _OUT_RE.search(low)):
        return how, {"is_out": True}
    if _OUT_RE.search(low):
        if _BATTER_OUT_AT_FIRST_RE.match(low):
            return "groundout", {"is_out": True, "hit_trajectory": "ground"}
        return "out", {"is_out": True}
    # a pickoff throw that got away: the runner is safe and moves up
    if re.match(r"(?:picked off|failed pickoff attempt), (?:advanced to|scored)\b", low):
        return "runner_advance", {}
    if low.startswith("placed on "):  # the extra-innings runner
        return "runner_placed", {}
    if re.search(r"\bfor\s+[A-Z/]", rest):  # softball courtesy-runner / sub notation ("... for Name")
        return "substitution", {}
    return "unknown", {}


def _normalize_description(desc: str) -> str:
    """Separate names from the verbs that start a runner or batter action."""
    # "A. Williams Failed pickoff attempt", "Trey Gossett Scored": the capital made it part of the name
    return re.sub(r"(?<=\S )(?:Failed pickoff|Scored)\b", lambda m: m.group(0).lower(), _APOSTROPHE_RE.sub("'", desc))


def _fielding_details(out: dict, clauses: list[str], rest: str) -> None:
    # fielded position: the fielder who starts the play, else the "to <phrase>"
    joined = "; ".join(clauses)  # not desc: in "error by ss3a Rives advanced" the separator sticks to the position
    fielder = _ALONE_RE.search(rest) or _CHAIN_RE.search(rest) or _POS_RE.search(rest) or _LOC_RE.search(rest)
    if out["is_hit"] or out["play_type"] == "reached_on_error":
        # where the hit went, not who made a later throw: "to right field, out at second 1b unassisted"
        hit = re.split(r",\s*(?:out|advanced|reached|scored|stole|grounded out)\b", rest)[0]
        fielder = _ALONE_RE.search(hit) or _CHAIN_RE.search(hit) or _POS_RE.search(hit) or _LOC_RE.search(hit)
        if not fielder and out["is_hit"]:
            fielder = re.search(r"\b([lcr]f) to \w+\b", rest)  # "up the middle, out at second cf to ss"
    if not fielder and out["play_type"] == "fielders_choice":  # "...; Copeland out at second ss to 2b"
        fielder = _CHAIN_RE.search(joined) or _ALONE_RE.search(joined)
    if fielder:
        out["fielded_position"] = next(g for g in fielder.groups() if g).strip()
    # error
    em = _ERROR_POS_RE.search(joined)
    if em:
        out["error_position"] = _POSITION_BY_NUMBER.get(em.group(2) or "", em.group(1))


def _batter_details(out: dict, desc: str, clauses: list[str], rest: str, lead_runner: bool) -> None:
    """Read the count, contact and fielders before counting any runner outs."""
    primary = clauses[0]
    plow = primary.lower()
    cm = _COUNT_RE.search(desc)
    if cm:
        out["count_balls"] = int(cm.group(1))
        out["count_strikes"] = int(cm.group(2))
        out["pitch_sequence"] = cm.group(3)
    # RBI
    rm = _RBI_RE.search(primary)
    if rm:
        out["rbi"] = int(rm.group(1)) if rm.group(1) else 1
    # sacrifice: a ball in the air is a fly unless the page says bunt; anything else is a bunt
    sm = _SAC_RE.search(rest)
    if sm:
        out["is_sacrifice"] = True
        in_air = sm.group(1) == "SF" or re.search(
            r"\bfl(?:y|ied)\b|\blined\b|\bpopped\b|\bfouled\b|\bby [lcr]f\b", rest
        )
        out["sac_type"] = "fly" if in_air and "bunt" not in plow else "bunt"
    _fielding_details(out, clauses, rest)
    if "unearned" in desc.lower():
        out["unearned"] = True

    # the batter's out counts as 1; on a double play the SECOND out arrives as
    # a separate "<runner> out on the play" clause counted in the loop below.
    # A batter who reaches and is then thrown out ("singled to center field, out at second cf to ss") is one too;
    # "out at first ss to 2b, reached on a fielders choice" is not, the out is the runner's clause.
    if out["is_out"] or (not lead_runner and re.search(r",.*\bout (?:at|on)\b", rest.lower())):
        out["outs_on_play"] += 1


def _record_advances(out: dict, clauses: list[str], present: bool) -> None:
    """Record bases reached safely, in clause order."""
    primary = clauses[0]
    batter = out["batter"]
    # every base gained beyond the play itself, the batter's own included ("singled, advanced to second on the throw")
    for c in clauses:
        who = _BY_VERB_RE.match(c) or _LEADNAME_RE.match(c)
        name = batter if c is primary else who and who.group(1)
        lost = {_BASES.get(b, b) for b in re.findall(r"\bout at (\w+)", c)}
        for g in _MOVE_RE.finditer(_to_past(c) if present else c) if name else ():
            base = _BASES.get(g.group(1) or g.group(2), g.group(1) or g.group(2))
            # home is a run or an out, and a base he is put out at ("advanced to second, out at second rf to ss",
            # "out at third, stole third") is not gained
            if base != "home" and base not in lost:
                out["runners_advanced"].append(f"{name}->{base}")


def _apply_runner_action(out: dict, c: str) -> tuple[str, str] | None:
    """Apply advances, steals and outs. Return any steal attempt or pickoff credited to a named runner."""
    ac = _ADVANCED_RE.match(c)
    if ac:
        is_out = _OUT_RE.search(c.lower()) is not None
        if (
            _THEN_SCORED_RE.search(c)
            or _name_closes(ac.group(1), c)
            or (ac.group(2) == "home" and not is_out)  # "KEETER, Nathan advanced to home on a fielder's choice."
        ):
            out["runs_scored"] += 1
            out["scoring_runners"].append(ac.group(1))
        elif is_out:  # "BIRKOFER advanced to third, out at home rf to ss to c."
            out["outs_on_play"] += 1
        return None
    sh = re.match(rf"^({_NAME})\s+stole home", c)  # a steal of home is a run
    if sh:
        out["runs_scored"] += 1
        out["scoring_runners"].append(sh.group(1))
        return None
    lr = _LEADNAME_RE.match(c)
    if lr and _THEN_SCORED_RE.search(c):  # "Mitchell,Mack advanced from second base, scored on play ..." (2026)
        out["runs_scored"] += 1
        out["scoring_runners"].append(lr.group(1))
        return None
    if how := _runner_out(c):
        out["outs_on_play"] += 1
        if how != "out" and lr:
            return how, lr.group(1)
    return None


def _runner_outcomes(out: dict, clauses: list[str], lead_runner: bool) -> list[tuple[int, str]]:
    """Count explicit runs and outs, retaining unresolved names in scoring order."""
    # runner clauses; a row led by a runner's advance ("Fogel, A. advanced to second Kaler, K. ...") counts it too
    no_verb = []  # runners named without a verb, and where each belongs among the scorers
    put_out = None  # the first runner caught stealing or picked off after someone else's advance
    for c in clauses if lead_runner else clauses[1:]:
        # a doubled name is a run only on a real play, never in a substitution or a commentary row
        # ("Terrific sliding catch. Dah-nuh-nuh. Dah-nuh-nuh.")
        sc = _SCORED_RE.match(c) or (
            _DOUBLED_RE.match(c) if out["play_type"] not in ("substitution", "unknown") else None
        )
        if sc:
            out["runs_scored"] += 1
            out["scoring_runners"].append(sc.group(1))
            continue
        if nameless := _NAME_ONLY_RE.match(c):
            if _COMMENT_RE.search(c.lower()):  # "Review." names nobody
                continue
            # the row's own last period is not the name's: "McCabe, G.." ends in two (2013), "Schultz,A." in one (2016)
            ends_row = c is clauses[-1] and not nameless.group(2)
            name = nameless.group(1).removesuffix("." if ends_row else "")
            no_verb.append((len(out["scoring_runners"]), name))
            continue
        runner_out = _apply_runner_action(out, c)
        if put_out is None:
            put_out = runner_out
    if put_out and out["play_type"] == "runner_advance":
        # "Mach advanced to second Champagne out at third c to 3b, caught stealing.": the row is Champagne's out
        out["play_type"], out["batter"] = put_out
        out["is_out"] = True
    # a row that opens with its runner scoring ("Mihos, D. scored on a wild pitch.") is a run too.
    return no_verb


def _finish_scoring(
    out: dict, desc: str, primary: str, present: bool, lead_runner: bool, no_verb: list[tuple[int, str]]
) -> None:
    """Reconcile batter runs and bare names only after explicit scoring is known."""
    if (ps := _SCORED_RE.match(primary)) and out["play_type"] != "home_run":
        out["runs_scored"] += 1
        out["scoring_runners"].append(ps.group(1))
    elif (
        out["batter"]
        and not lead_runner
        and out["play_type"] != "home_run"
        and (_THEN_SCORED_RE.search(primary) or _name_closes(out["batter"], primary))
    ):
        # the batter comes all the way round: "Vitaletti tripled to center field, scored on a throwing error"
        out["runs_scored"] += 1
        out["scoring_runners"].append(out["batter"])
    for pm in _PRESENT_SCORES_RE.finditer(desc) if present else ():
        out["runs_scored"] += 1
        out["scoring_runners"].append(pm.group(1))
    # on a home run the batter also scores, but NCAA text only lists the runners.
    if out["play_type"] == "home_run" and out["batter"]:
        out["runs_scored"] += 1
        out["scoring_runners"].append(out["batter"])
    # "2 RBI CURTIS,Steph CRUZ,J scored": the RBI count says the runner without a verb scored too
    short = out["rbi"] - out["runs_scored"]
    surnames = " " not in (out["batter"] or "").split(",")[0]  # "DUBET", "FERGUSON, C."; not "MATT DAVIS"
    if surnames and len(no_verb) == 1 and (two := _TWO_SURNAMES_RE.match(no_verb[0][1])):
        # with one RBI the page does not say which of the two scored ("RBI (1-1 BK) MAHONEY REESER.", 2017)
        no_verb = [(no_verb[0][0], name) for name in two.groups()]
    if no_verb and short >= len(no_verb):
        for at, name in reversed(no_verb):
            out["runs_scored"] += 1
            out["scoring_runners"].insert(at, name)
    # a standalone "<batter> stole home" primary is also a run.
    if (
        out["play_type"] == "stolen_base"
        and out["batter"]
        and "stole home" in primary.lower()
        and out["batter"] not in out["scoring_runners"]  # "X stole home, X, unearned." already counted
    ):
        out["runs_scored"] += 1
        out["scoring_runners"].append(out["batter"])
    # "hit into double play ss to 2b to 1b" with no clause for the runner is still two outs


def _decompose(desc: str, present: bool = False) -> dict:
    """Turn one raw pbp ``description`` into the structured field dict."""
    out: dict = {
        "batter": None,
        "play_type": "unknown",
        "hit_trajectory": None,
        "fielded_position": None,
        "is_hit": False,
        "is_out": False,
        "strikeout_type": None,
        "is_sacrifice": False,
        "sac_type": None,
        "is_double_play": False,
        "rbi": 0,
        "count_balls": None,
        "count_strikes": None,
        "pitch_sequence": None,
        "error_position": None,
        "unearned": False,
        "runs_scored": 0,
        "scoring_runners": [],
        "runners_advanced": [],
        "outs_on_play": 0,
        "is_scoring_play": False,
    }
    text = _normalize_description(desc)
    text = _NAME_WORD_RE.sub(r"\g<n>", text)
    clauses = _clauses(text)
    if not clauses:
        return out
    primary = clauses[0]
    plow = primary.lower()
    lead_runner = bool(_ADVANCED_RE.match(primary))
    if (
        _SUB_FULL_RE.match(primary)
        or _SUB_TEXT_RE.search(plow)  # incl. present-tense pages: "Lineup changed: Fluet in at pitcher"
    ):
        # roster move (defensive change / pitching change / pinch hitter-runner);
        # no batter/count/RBI to lift -- keep the raw description.
        out["play_type"] = "substitution"
    else:
        m = _BY_VERB_RE.match(_to_past(primary) if present else primary) or _LEADNAME_RE.match(primary)
        batter, rest = (m.group(1), m.group(2)) if m else (None, primary)
        out["batter"] = batter
        ptype, extra = _classify(rest, present)
        if ptype == "runner_advance" and len(clauses) > 1:
            # run-on pages put the cause after the LAST runner ("... advanced to third on a wild pitch.")
            cause, more = _classify(text[len(batter or "") :].lstrip(" ,"), present)
            if not more.get("is_out"):  # an out in there belongs to a later runner, counted in the loop below
                ptype, extra = cause, more
        if _COMMENT_RE.search(plow) or (ptype == "unknown" and len(clauses) == 1 and _NOT_A_PLAY_RE.search(plow)):
            out.update(play_type="other", batter=None)
            return out
        out["play_type"] = ptype
        out.update(extra)
        out["is_double_play"] = "double play" in rest.lower()

        # count + pitch sequence (anywhere in the row)
        _batter_details(out, desc, clauses, rest, lead_runner)
        _record_advances(out, clauses, present)

    no_verb = _runner_outcomes(out, clauses, lead_runner)
    _finish_scoring(out, desc, primary, present, lead_runner, no_verb)
    if out["is_double_play"] or "into triple play" in plow:
        out["outs_on_play"] = max(out["outs_on_play"], 2 if out["is_double_play"] else 3)
    out["is_scoring_play"] = out["runs_scored"] > 0
    return out


_RUNNING_PLAYS = {"runner_advance", "stolen_base", "wild_pitch", "passed_ball", "balk"}


def _surname(name: str) -> str:
    """The family name of a runner in any of the page's forms: "Tatom, J.", "J. Tatom", "Tatom"."""
    return (name.split(",")[0].split() or [name])[-1].casefold()


def _drop_restated_runs(rows: list[dict]) -> None:
    """Blank a scorer's comment that repeats the run of the row next to it.

    "Tatom, J. stole home." is followed by "Tatom stole home on a delayed steal ..." (2024): one run, two rows. The
    page's own score tells them apart. It moves once, so the row that names nobody but the same runner and leaves the
    score where it was is the comment, whichever of the two comes first. Rows without a score are left alone.

    Args:
        rows: One game's decomposed rows in page order, changed in place.
    """
    scores = [(r["score_away"], r["score_home"]) for r in rows]
    moved = [i > 0 and None not in scores[i] + scores[i - 1] and scores[i] != scores[i - 1] for i in range(len(rows))]
    for i in range(1, len(rows)):
        pair = rows[i - 1], rows[i]
        if moved[i - 1] == moved[i] or None in scores[i - 1] + scores[i]:
            continue
        if (pair[0]["inning"], pair[0]["inning_top_bot"]) != (pair[1]["inning"], pair[1]["inning_top_bot"]):
            continue
        comment, play = pair if moved[i] else pair[::-1]
        # only a base-running row led by the runner himself, with no one else in it, can be a comment on his run
        if comment["play_type"] not in _RUNNING_PLAYS or comment["runners_advanced"]:
            continue
        if comment["scoring_runners"] != [comment["batter"]]:
            continue
        if _surname(comment["batter"]) in map(_surname, play["scoring_runners"]):
            comment.update(play_type="other", batter=None, runs_scored=0, scoring_runners=[], is_scoring_play=False)


PBP_SCHEMA: dict[str, type[pl.DataType] | pl.DataType] = {
    "contest_id": pl.Utf8,
    "inning": pl.Int64,
    "inning_top_bot": pl.Utf8,
    "batting": pl.Utf8,
    "fielding": pl.Utf8,
    "play_number": pl.Int64,
    "score_away": pl.Int64,
    "score_home": pl.Int64,
    "batter": pl.Utf8,
    "play_type": pl.Utf8,
    "hit_trajectory": pl.Utf8,
    "fielded_position": pl.Utf8,
    "is_hit": pl.Boolean,
    "is_out": pl.Boolean,
    "strikeout_type": pl.Utf8,
    "is_sacrifice": pl.Boolean,
    "sac_type": pl.Utf8,
    "is_double_play": pl.Boolean,
    "rbi": pl.Int64,
    "count_balls": pl.Int64,
    "count_strikes": pl.Int64,
    "pitch_sequence": pl.Utf8,
    "error_position": pl.Utf8,
    "unearned": pl.Boolean,
    "runs_scored": pl.Int64,
    "scoring_runners": pl.List(pl.Utf8),
    "runners_advanced": pl.List(pl.Utf8),
    "outs_on_play": pl.Int64,
    "is_scoring_play": pl.Boolean,
    "description": pl.Utf8,
}


def decompose_college_baseball_plays(
    rows: list[dict],
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Decompose pre-extracted play rows into the full :data:`PBP_SCHEMA` frame.

    The row-level half of :func:`parse_college_baseball_ncaa_pbp` -- the play-text
    decomposition engine without the HTML extraction. This is the entry point
    for sources that already hold the base play fields, e.g. the legacy R-era
    ``baseballr-data`` trees (2012-2023: ``description``/``inning``/
    ``inning_top_bot``/``batting``/``fielding``/``score``), so legacy and
    freshly captured games resolve into IDENTICAL pbp columns.

    Args:
        rows: One dict per play. Recognized keys (all optional except
            ``description``): ``contest_id``, ``inning`` (int),
            ``inning_top_bot`` (``"top"``/``"bot"``), ``batting``, ``fielding``,
            ``play_number``, ``score_away``/``score_home`` (ints) or a combined
            ``score`` string (``"3-2"``, away-home), and ``description``.
            Unrecognized keys are ignored; ``play_number`` defaults to the
            1-based position in *rows*.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of ``polars``.

    Returns:
        One row per input play with every text-derivable :data:`PBP_SCHEMA`
        column populated (``play_type``, hit/out flags, ``rbi``,
        ``pitch_sequence``, runner movement, ...). Empty input returns a
        zero-row frame with the documented schema.

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import decompose_college_baseball_plays
            df = decompose_college_baseball_plays(
                [{"inning": 1, "inning_top_bot": "top", "score": "0-0",
                  "description": "Jack Moss singled to left field (1-2 KBFX)."}]
            )
            print(df.select("play_type", "is_hit", "pitch_sequence").row(0))

        See Also:
            * `baseballr`_ -- NCAA baseball via R (table-scrape pbp)

        .. _baseballr: https://billpetti.github.io/baseballr/
    """
    out: list[dict] = []
    present = _is_present_tense([r.get("description") or "" for r in rows])
    for i, r in enumerate(rows, start=1):
        sa, sh = r.get("score_away"), r.get("score_home")
        if sa is None and sh is None:
            sm = re.match(r"^\s*(\d+)\s*-\s*(\d+)\s*$", str(r.get("score") or ""))
            if sm:
                sa, sh = int(sm.group(1)), int(sm.group(2))
        desc = r.get("description") or ""
        row = {
            "contest_id": str(r["contest_id"]) if r.get("contest_id") is not None else None,
            "inning": int(r["inning"]) if r.get("inning") is not None else None,
            "inning_top_bot": r.get("inning_top_bot"),
            "batting": r.get("batting"),
            "fielding": r.get("fielding"),
            "play_number": int(r.get("play_number") or i),
            "score_away": sa,
            "score_home": sh,
            "description": desc,
        }
        row.update(_decompose(desc, present))
        out.append(row)
    _drop_restated_runs(out)
    df = pl.DataFrame(out, schema=PBP_SCHEMA) if out else pl.DataFrame(schema=PBP_SCHEMA)
    if return_as_pandas:
        # B-L36: an integer column with a missing value (the count on a play with no pitch count) stays a
        # nullable integer; plain to_pandas() would widen it to float64.
        return _as_pandas(df).astype({c: "Int64" for c, t in PBP_SCHEMA.items() if t == pl.Int64})
    return df


def parse_college_baseball_ncaa_pbp(
    html: str,
    contest_id: str | int | None = None,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Parse a stats.ncaa.org college-baseball ``play_by_play`` page into a tidy frame.

    One row per NCAA pbp row: inning context (``inning``/``inning_top_bot``/
    ``batting``/``fielding``/``score_away``/``score_home``), a classified
    ``play_type``, the ``batter``, fielded position, hit trajectory, count +
    ``pitch_sequence``, ``rbi``, sacrifice/double-play/error flags, and the runner
    movements (``runs_scored``/``scoring_runners``/``runners_advanced``/
    ``outs_on_play``). The raw ``description`` is retained.

    Args:
        html: Raw HTML of the ``/contests/{id}/play_by_play`` page.
        contest_id: Optional stats.ncaa.org contest id, stamped on every row.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of ``polars``.

    Returns:
        A ``polars.DataFrame`` (or ``pandas.DataFrame``) with one row per play.
        Empty/unparseable input returns a zero-row frame with the documented schema.

    Example:
        Quick start::

            from sportsdataverse.baseball.college_baseball import parse_college_baseball_ncaa_pbp
            df = parse_college_baseball_ncaa_pbp(open("contest_6357953.html").read(), contest_id=6357953)
            print(df.shape)

        See Also:
            * `baseballr`_ -- NCAA baseball via R (table-scrape pbp)

        .. _baseballr: https://billpetti.github.io/baseballr/
    """
    soup = BeautifulSoup(html or "", "html.parser")
    cid = str(contest_id) if contest_id is not None else None
    rows: list[dict] = []
    play_number = 0

    for inning_idx, table in enumerate(soup.select("table.table"), start=1):
        trs = table.find_all("tr")
        if not trs:
            continue
        header = [c.get_text(" ", strip=True) for c in trs[0].find_all(["th", "td"])]
        if len(header) < 3:
            continue
        away, home = header[0], header[2]
        for tr in trs[1:]:
            cells = [c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"])]
            if len(cells) < 3:
                continue
            away_txt, score, home_txt = cells[0], cells[1], cells[2]
            if away_txt.startswith("R:") or home_txt.startswith("R:"):
                continue  # inning run-summary row
            if away_txt:
                desc, batting, fielding, half = away_txt, away, home, "top"
            elif home_txt:
                desc, batting, fielding, half = home_txt, home, away, "bot"
            else:
                continue
            play_number += 1
            rows.append(
                {
                    "contest_id": cid,
                    "inning": inning_idx,
                    "inning_top_bot": half,
                    "batting": batting,
                    "fielding": fielding,
                    "play_number": play_number,
                    "score": score,
                    "description": desc,
                }
            )

    # extraction above, decomposition below -- one engine for HTML captures and
    # pre-extracted rows (the legacy R-era trees) alike
    return decompose_college_baseball_plays(rows, return_as_pandas=return_as_pandas)
