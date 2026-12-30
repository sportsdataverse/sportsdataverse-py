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
from collections.abc import Callable, Iterable, Iterator, Sequence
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
    """The normalized words of a name; "D.Haughton" (2021+, jersey number already cut) reads as ``["d", "haughton"]``."""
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
    "Mike" / "Michael"). His first name anywhere before the surname is his ("Johnnie Lee Higgins" / "Johnnie Higgins");
    else only the word next to the surname is read, so a team code the capture kept in front is passed over ("PnSt
    Robert Bolden" / "Rob Bolden"). A nickname contradicts: only the box can tell "Cadillac" Williams from a teammate.
    """
    text, official = list(parts), full_name.split()
    while text and official and text[-1] == official[-1]:
        text.pop()
        official.pop()
    if len(official) == 1 and official[0] in text:
        return False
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
    """The box category that counts this role on this play. College charges a sack to the passer's carries, and a
    fair catch is no return."""
    if role == "passer":
        if play.get("pass") is not True:
            return None
        return "rushing" if play.get("sack") is True else "passing"
    flag = {"rusher": "rush", "receiver": "completion"}.get(role)
    if flag and play.get(flag) is not True:
        return None
    if play.get({"punt_return": "punt_fair_catch", "kickoff_return": "kickoff_fair_catch"}.get(role, "")) is True:
        return None
    return _BOX_COUNTS[role][0] if role in _BOX_COUNTS else None


def _is_same_person(added: Counter, own: Counter, official: dict[str, int]) -> bool:
    """Whether the plays filed under a contradicting name are the box athlete's.

    ``added`` and ``own`` count those plays and the ones under his own name, per box category (``None`` for a play
    the box does not count). They are his when they bring one of his totals closer to the official one; with no
    counted play (a kicker's kickoffs, a recovered fumble) there is nothing to overrule the name.
    """
    return any(abs(n - own[c] - added[c]) < abs(n - own[c]) for c, n in official.items())


def _text_vouches(text: str, name: str, known: set[str], on_play: bool) -> bool:
    """Whether a play's own text shows that ``name`` is what it calls the athlete known as ``known``.

    Either ESPN's participants put him on the play (``on_play``) and the text has this name and not his own ("Greg
    Howell run for 9 yds ... Greg Howell fumbled", participant Buddy Howell), or the capture stopped inside "OSU
    BOLDEN, Silas".
    """
    if any(f" {name} {full.split()[0]} " in f" {text} " for full in known):
        return True
    return on_play and name in text and not any(full in text for full in known)


def _matched_names(
    play_df: pl.DataFrame, given: pl.DataFrame, role_map: Iterable[tuple[str, str, str]]
) -> Iterator[tuple[int, str, str, str, int, bool, dict[str, Any]]]:
    """``(row, id column, role, name, athlete id, from ESPN, play)`` for each role with a name and an id. An id in
    ``given`` came from ESPN's participants."""
    slots = [(n, i, re.sub(r"_player_name2?$", "", n)) for n, i, _ in role_map if {n, i} <= set(play_df.columns)]
    facts = ("text", "pass", "sack", "rush", "completion", "punt_fair_catch", "kickoff_fair_catch")
    cols = dict.fromkeys([*(c for c in facts if c in play_df.columns), *(c for n, i, _ in slots for c in (n, i))])
    given_ids = given.select(i for i in dict.fromkeys(i for _, i, _ in slots) if i in given.columns).to_dicts()
    for at, play in enumerate(play_df.select(*cols).to_dicts()):
        espn = given_ids[at] if given_ids else {}
        play["_espn_ids"] = {i for i in espn.values() if i is not None}
        for name_col, id_col, role in slots:
            if play[id_col] is not None and play[name_col]:
                yield at, id_col, role, play[name_col], play[id_col], espn.get(id_col) is not None, play


def _match_evidence(
    play_df: pl.DataFrame,
    given: pl.DataFrame,
    role_map: Iterable[tuple[str, str, str]],
    names: dict[int, set[str]],
    norm: Callable[[Any], str],
) -> tuple[dict[int, Counter], dict[tuple[str, int], Counter], dict[tuple[str, int], list[tuple[int, str]]]]:
    """``(own, added, cells)``: each athlete's plays under his own name, the plays a contradicting name adds to him,
    and the ``(row, id column)`` cells of those. A name some play's text vouches for is left out of the last two."""
    own: dict[int, Counter] = defaultdict(Counter)
    added: dict[tuple[str, int], Counter] = defaultdict(Counter)
    cells: dict[tuple[str, int], list[tuple[int, str]]] = defaultdict(list)
    vouched = set()
    for at, id_col, role, name, athlete_id, from_espn, play in _matched_names(play_df, given, role_map):
        category, parts, known = _counted_category(role, play), _name_parts(name, norm), names.get(athlete_id)
        if from_espn or not known or not all(_contradicts(parts, full) for full in known):
            own[athlete_id][category] += 1
            continue
        pair = (" ".join(parts), athlete_id)
        added[pair][category] += 1
        cells[pair].append((at, id_col))
        if _text_vouches(norm(play.get("text")), pair[0], known, athlete_id in play["_espn_ids"]):
            vouched.add(pair)
    for pair in vouched:
        del added[pair], cells[pair]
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
        ``play_df``, with the id (not the name) null where the text's first name contradicts the athlete's, no play's
        text vouches for it (:func:`_text_vouches`) and the plays are not in his official line
        (:func:`_is_same_person`).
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


def _matches_passing_line(plays: pl.DataFrame, team: int | str, typo: str, line: object) -> bool:
    """A name typo requires the complete game and the official completion/attempt split."""
    if not {"completion", "sack"} <= set(plays.columns):
        return False
    throws = plays.filter(
        (pl.col("pos_team") == team)
        & pl.col("pass")
        & pl.col("sack").fill_null(False).not_()
        & pl.col("text").str.starts_with(typo + " pass ")
    )
    return bool(throws.height) and f"{throws['completion'].sum()}/{throws.height}" == line


def _recover_box_passer_names(play_df: pl.DataFrame, passers: dict[str, list[dict]]) -> pl.DataFrame:
    """Recover a missing name only when the play and that offense's passing box agree.

    ESPN writes a zero for an O in some surnames and sometimes puts the pass
    after a rush clause. Keep the raw text and participant IDs intact. A box
    ID can differ from a roster ID even when the passing lines agree.
    """
    missing = pl.col("pass") & pl.col("passer_player_name").is_null()
    candidates = play_df.filter(missing).select("text", "pos_team").unique()
    for text, team in candidates.iter_rows():
        if not text or team is None:
            continue
        clause = re.match(r"^.+? rush for .+?, and (.+?) pass\b", text)
        typo = re.match(r"^([A-Za-z.'-]+ [A-Za-z.'-]+0) (?:pass|sacked)\b", text)
        match = clause or typo
        if not match:
            continue
        expected = match[1].casefold().replace("0", "o") if typo else match[1].casefold()
        matches = [
            row
            for row in passers.get(str(team), [])
            if isinstance(row["athlete"], str) and row["athlete"].casefold() == expected and (_athlete_id(row) or 0) > 0
        ]
        if len(matches) != 1:
            continue
        if typo and not _matches_passing_line(play_df, team, typo[1], matches[0].get("completions/passingAttempts")):
            continue
        play_df = play_df.with_columns(
            passer_player_name=pl.when(missing & (pl.col("text") == text) & (pl.col("pos_team") == team))
            .then(pl.lit(matches[0]["athlete"]))
            .otherwise(pl.col("passer_player_name"))
        )
    return play_df


def _numeric_box_passer(
    plays: pl.DataFrame, team: str, box: dict, roster: Sequence[dict], attempt: pl.Expr
) -> pl.Expr | None:
    """Require the same game, offense, unique jersey, player and complete passing line.

    ESPN's numeric token can disagree with the only passer's jersey (283342348),
    or represent extra plays beyond a complete passing line (400950579).
    """
    needed = {"game_id", "id", "completion", "statYardage"}
    if not roster or not needed <= set(plays.columns):
        return None
    token = pl.col("text").str.extract(r"^-\s*(\d{1,2}) pass (?:complete|incomplete)\b", 1)
    missing = pl.col("passer_player_name").is_null() & pl.col("passer_player_id").is_null()
    throws = plays.filter(attempt & (pl.col("pos_team").cast(pl.String) == team))
    candidates = throws.filter(missing & token.is_not_null())
    if (
        candidates.is_empty()
        or throws["game_id"].null_count()
        or throws["game_id"].n_unique() != 1
        or throws["id"].null_count()
        or throws["id"].n_unique() != throws.height
    ):
        return None
    game = str(throws["game_id"][0])
    jerseys = candidates.select(token).to_series().unique().to_list()
    if len(jerseys) != 1:
        return None
    matches = [
        row
        for row in roster
        if str(row.get("game_id")) == game
        and str(row.get("team_id")) == team
        and str(row.get("jersey")).strip() == jerseys[0]
    ]
    if (
        len(matches) != 1
        or str(matches[0].get("athlete_id")) != str(box["athlete_id"])
        or matches[0].get("full_name") != box["athlete"]
    ):
        return None
    known = (pl.col("passer_player_id") == _athlete_id(box)) & (pl.col("passer_player_name") == box["athlete"])
    if throws.filter(known).height + candidates.height != throws.height or throws["completion"].null_count():
        return None
    yards = throws.filter(pl.col("completion"))["statYardage"]
    verified = (
        not yards.null_count()
        and yards.sum() == box.get("passingYards")
        and f"{len(yards)}/{throws.height}" == box.get("completions/passingAttempts")
    )
    return attempt & missing & (token == jerseys[0]) if verified else None


def _fill_sole_passer(play_df: pl.DataFrame, boxscore: dict | None, roster: Sequence[dict] = ()) -> pl.DataFrame:
    """Use a sole box passer for nameless throws and check malformed named throws against the passing box.

    Args:
        play_df: The plays, after the id match.
        boxscore: ESPN's ``boxscore`` payload.
        roster: Captured game roster for corroborating numeric tokens.

    Returns:
        ``play_df`` with ``passer_player_name`` / ``passer_player_id`` filled on a team's nameless throws when its box
        lists one passer and the named throws plus these are within his official attempts. The id replaced is null or
        the team's own (negative), never an athlete's. Otherwise they stay ``TEAM``: with two box passers nothing
        says whose a throw was, and a count over the box means a play filed twice.
    """
    need = {"text", "pass", "sack", "pos_team", "passer_player_name", "passer_player_id"}
    if not need <= set(play_df.columns):
        return play_df
    passers: dict[str, list[dict]] = defaultdict(list)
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
        numeric = _numeric_box_passer(play_df, team_id, rows[0], roster, attempt)
        eligible = nameless if numeric is None else nameless | numeric
        play_df = play_df.with_columns(
            pl.when(eligible & team).then(pl.lit(value)).otherwise(pl.col(c)).cast(play_df.schema[c]).alias(c)
            for c, value in (("passer_player_name", name), ("passer_player_id", athlete_id))
        )
    return _recover_box_passer_names(play_df, passers) if passers else play_df
