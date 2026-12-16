"""What ESPN's player box settles about the ids and passers a CFB play text leaves open.

``CFBPlayProcess`` matches a text name to an athlete by name, then by first initial and surname, then by surname
alone. The last two file one teammate under another: Selvin Young's carries went to Vince Young (252460251), because
ESPN's box and roster of that game list only Vince. They also carry real players the text names differently ("Carnell" /
"Cadillac" Williams), so :func:`_drop_contradicted_ids` asks the box which it is.

A nameless "pass incomplete to X" (mostly 2021-24) is filed as ``TEAM``; :func:`_fill_sole_passer` names the passer
where the box leaves only one.
"""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Sequence
from difflib import SequenceMatcher
from typing import Any

import polars as pl

from sportsdataverse.football.espn_box import parse_espn_player_box

#: ``role -> (box category, the key of its official count)`` for the roles ESPN's college box counts. Most boxes
#: before 2010 list no kick returner, so a kick return counts for nothing there.
_BOX_COUNTS = {
    "passer": ("passing", "completions/passingAttempts"),
    "rusher": ("rushing", "rushingAttempts"),
    "receiver": ("receiving", "receptions"),
    "interception": ("interceptions", "interceptions"),
    "kickoff_return": ("kickReturns", "kickReturns"),
    "punt_return": ("puntReturns", "puntReturns"),
    "fg_kicker": ("kicking", "fieldGoalsMade/fieldGoalAttempts"),
    "punter": ("punting", "punts"),
}

#: A first name this close to the box's is the same name spelled another way ("Micheal" / "Michael").
_SAME_SPELLING = 0.75

#: First names that are one name: the text and the box each use either form. A form the other starts or ends with
#: ("Matt" / "Matthew") needs no entry.
_SAME_NAMES = tuple(
    frozenset(forms.split())
    for forms in (
        "alejandro alexander",
        "alejandro ali",
        "andres andrew andy drew",
        "anthony tony",
        "benjamin benny",
        "bill billy will william",
        "bob bobby rob robert",
        "charles charlie chuck",
        "cliff clifton",
        "dan daniel danny",
        "dave david",
        "deion deon dion",
        "ed eddie eddy edward",
        "emmanuel manny manuel",
        "frank francis frankie",
        "fred freddie freddy frederick",
        "gabe gabriel",
        "gerald jerry",
        "ike isaac",
        "jack john johnny jon",
        "jacob jake",
        "jerome jerry",
        "james jamie jim jimmy",
        "joe joey joseph",
        "ken kenneth kenny",
        "larry lawrence",
        "micheal michael mike mikey",
        "nate nathan nathanael nathaniel",
        "nicholas nick",
        "reggie reginald",
        "richard rick ricky",
        "ron ronald ronnie",
        "stephen steve steven",
        "ted teddy theodore",
        "terrance terrence terry",
        "thomas tom tommy",
        "vince vincent vinny",
        "zach zachary zack",
    )
)

#: A throw whose text opens on "pass", with no passer: "pass incomplete to Jay Fagnano", or "pass incomplete" alone.
#: Not "TEAM pass incomplete", the credit a scorer gives a spike or a throw away.
_NAMELESS_PASS = r"(?i)^\s*pass (?:incomplete|complete|intercepted)\b"


def _name_parts(name: Any, norm: Callable[[Any], str]) -> list[str]:
    """The normalized words of a name; "#12 D.Haughton" (2021+) reads as ``["d", "haughton"]``."""
    dotted = re.match(r"^\s*([A-Za-z])\.\s*([A-Za-z'\-]{2,})", str(name))  # not "A.J. Brown"
    return [dotted[1].lower(), norm(dotted[2])] if dotted else norm(name).split()


def _is_initials(first: str) -> bool:
    """Whether a first name is initials: "J", or two letters no one is called by, such as "JJ", "DT" and "AJ"."""
    return len(first) == 1 or (len(first) == 2 and (first[1] == "j" or not set(first) & set("aeiouy")))


def _same_first_name(first: str, official: str) -> bool:
    """Whether two first names are forms of one: initials, a shortened or cut-off form, or a near spelling."""
    if _is_initials(first) or _is_initials(official):
        return first[0] == official[0]
    if any({first, official} <= forms for forms in _SAME_NAMES):
        return True
    if any(a.startswith(b) or a.endswith(b) for a, b in ((first, official), (official, first))):
        return True
    return first[0] == official[0] and SequenceMatcher(None, first, official).ratio() >= _SAME_SPELLING


def _contradicts(parts: Sequence[str], full_name: str) -> bool:
    """Whether a text name's first name is not the one in ``full_name``, an athlete with the same surname.

    A bare surname does not contradict, nor do two forms of one first name ("Cam" / "Cameron", "ornell" / "Cornell",
    "Mike" / "Michael"). Only the word before the shared surname is read, so a team code the capture kept in front is
    passed over ("PnSt Robert Bolden" / "Rob Bolden"). A nickname contradicts: only the box can tell "Cadillac"
    Williams from a teammate.
    """
    text, official = list(parts), full_name.split()
    while text and official and text[-1] == official[-1]:
        text.pop()
        official.pop()
    return bool(text and official) and not any(_same_first_name(text[-1], word) for word in official)


def _athlete_id(row: dict[str, Any]) -> int | None:
    """A box row's athlete id, ``None`` when it is missing or not a number (negative is the team's own row)."""
    try:
        return int(row["athlete_id"])
    except (TypeError, ValueError):
        return None


def _official_counts(boxscore: dict | None) -> tuple[dict[tuple[int, str], int], set[str]]:
    """``(athlete id, box category) -> official count``, and the categories this game's box lists a player under."""
    counts, categories = {}, set()
    for row in parse_espn_player_box(boxscore or {}):
        athlete_id = _athlete_id(row)
        for category, key in _BOX_COUNTS.values():
            number = re.search(r"(\d+)$", str(row.get(key) or 0)) if row["category"] == category else None
            if number and athlete_id is not None:
                categories.add(category)
                counts[(athlete_id, category)] = int(number[1])
    return counts, categories


def _counted_category(role: str, play: dict[str, Any]) -> str | None:
    """The box category that counts this role on this play. College charges a sack to the passer's carries."""
    if role == "passer":
        if play.get("pass") is not True:
            return None
        return "rushing" if play.get("sack") is True else "passing"
    flag = {"rusher": "rush", "receiver": "completion"}.get(role)
    if flag and play.get(flag) is not True:
        return None
    return _BOX_COUNTS[role][0] if role in _BOX_COUNTS else None


def _is_same_person(added: Counter, own: Counter, official: dict[str, int]) -> bool:
    """Whether the plays filed under a contradicting name are the box athlete's.

    ``added`` and ``own`` count those plays and the ones under his own name, per box category (``None`` for a play
    the box does not count). They are his when they bring his totals closer to the official ones; with no counted
    play (a kicker's kickoffs, a recovered fumble) there is nothing to overrule the name, even where the first initial
    agrees: of the 63 such names in 2004-13 that another game settles, 28 are another athlete's.
    """
    return sum(abs(n - own[c]) - abs(n - own[c] - added[c]) for c, n in official.items()) > 0


def _match_evidence(
    play_df: pl.DataFrame,
    given: pl.DataFrame,
    role_map: Iterable[tuple[str, str, str]],
    names: dict[int, set[str]],
    norm: Callable[[Any], str],
) -> tuple[dict[int, Counter], dict[tuple[str, int], Counter], dict[tuple[str, int], list[tuple[int, str]]]]:
    """``(own, added, cells)``: each athlete's plays under his own name, the plays a contradicting name adds to him,
    and the ``(row, id column)`` cells of those. An id in ``given`` came from ESPN, so it is always his own."""
    slots = [(n, i, re.sub(r"_player_name2?$", "", n)) for n, i, _ in role_map if {n, i} <= set(play_df.columns)]
    flags = [c for c in ("pass", "sack", "rush", "completion") if c in play_df.columns]
    plays = play_df.select(*flags, *dict.fromkeys(c for n, i, _ in slots for c in (n, i))).to_dicts()
    own: dict[int, Counter] = defaultdict(Counter)
    added: dict[tuple[str, int], Counter] = defaultdict(Counter)
    cells: dict[tuple[str, int], list[tuple[int, str]]] = defaultdict(list)
    for name_col, id_col, role in slots:
        from_espn = given[id_col].is_not_null().to_list() if id_col in given.columns else [False] * len(plays)
        for at, play in enumerate(plays):
            athlete_id, name = play[id_col], play[name_col]
            if athlete_id is None or not name:
                continue
            category, parts, known = _counted_category(role, play), _name_parts(name, norm), names.get(athlete_id)
            if from_espn[at] or not known or not all(_contradicts(parts, full) for full in known):
                own[athlete_id][category] += 1
                continue
            pair = (" ".join(parts), athlete_id)
            added[pair][category] += 1
            cells[pair].append((at, id_col))
    return own, added, cells


def _drop_contradicted_ids(
    play_df: pl.DataFrame,
    given: pl.DataFrame,
    role_map: Iterable[tuple[str, str, str]],
    records: Iterable[tuple[str, int, str]],
    boxscore: dict | None,
    norm: Callable[[Any], str],
) -> pl.DataFrame:
    """Null the ids matched on a surname whose athlete the box says is someone else.

    Args:
        play_df: The plays with every ``{role}_player_name`` / ``_id`` matched.
        given: The same rows before the match: an id ESPN's participants gave is never dropped.
        role_map: ``(name column, id column, team column)`` per role.
        records: ``(normalized name, athlete id, team id)`` of the roster and the box.
        boxscore: ESPN's ``boxscore`` payload, for the official counts.
        norm: The normalizer ``records`` was built with.

    Returns:
        ``play_df``, with the id (not the name) null where the text's first name contradicts the athlete's and
        :func:`_is_same_person` does not find the plays in his official line.
    """
    names = defaultdict(set)
    for full_name, athlete_id, _ in records:
        names[athlete_id].add(full_name)
    own, added, cells = _match_evidence(play_df, given, role_map, names, norm)
    if not added:
        return play_df
    counts, categories = _official_counts(boxscore)
    dropped = defaultdict(set)
    for (name, athlete_id), by_category in added.items():
        official = {c: counts.get((athlete_id, c), 0) for c in categories}
        if not _is_same_person(by_category, own[athlete_id], official):
            for at, id_col in cells[(name, athlete_id)]:
                dropped[id_col].add(at)
    return play_df.with_columns(
        pl.Series(c, [None if at in gone else v for at, v in enumerate(play_df[c])], dtype=play_df.schema[c])
        for c, gone in dropped.items()
    )


def _fill_sole_passer(play_df: pl.DataFrame, boxscore: dict | None) -> pl.DataFrame:
    """Name the passer of a nameless throw ("pass incomplete to X") where the team's box has exactly one passer.

    Args:
        play_df: The plays, after the id match.
        boxscore: ESPN's ``boxscore`` payload.

    Returns:
        ``play_df`` with ``passer_player_name`` / ``passer_player_id`` filled on a team's nameless throws when its box
        lists one passer and the named throws plus these are within his official attempts. The id replaced is null or
        the team's own (negative), never an athlete's. Otherwise they stay ``TEAM``: with two box passers nothing
        says whose a throw was, and a count over the box means a play filed twice.
    """
    need = {"text", "pass", "sack", "pos_team", "passer_player_name", "passer_player_id"}
    if not need <= set(play_df.columns):
        return play_df
    passers = defaultdict(list)
    for row in parse_espn_player_box(boxscore or {}):
        if row["category"] == "passing":
            passers[str(row["team_id"])].append(row)
    attempt = (pl.col("pass") == True) & (pl.col("sack") == True).fill_null(False).not_()
    named = (pl.col("passer_player_name") != "TEAM").fill_null(False)
    no_athlete = (pl.col("passer_player_id") < 0).fill_null(True)
    nameless = attempt & named.not_() & no_athlete & pl.col("text").str.contains(_NAMELESS_PASS).fill_null(False)
    official, _ = _official_counts(boxscore)
    for team_id, rows in passers.items():
        athlete_id, name = _athlete_id(rows[0]), rows[0]["athlete"]
        if len(rows) != 1 or athlete_id is None or athlete_id < 0 or not name:
            continue
        team = pl.col("pos_team").cast(pl.Utf8) == team_id
        throws = play_df.select((team & ((attempt & named) | nameless)).sum()).item()
        if throws > official.get((athlete_id, "passing"), 0):
            continue
        play_df = play_df.with_columns(
            pl.when(nameless & team).then(pl.lit(value)).otherwise(pl.col(c)).cast(play_df.schema[c]).alias(c)
            for c, value in (("passer_player_name", name), ("passer_player_id", athlete_id))
        )
    return play_df
