"""One row per NFL player per roster move, from ESPN's and Yahoo's saved transaction feeds.

ESPN writes one entry per club and day ("Waived DE Charles Snowden. Signed LB Curtis Jacobs to a contract."), with no
player id and no move type. Yahoo writes one row per player, with its own id and type, and lists a trade or a claim on
both clubs' pages. Neither has every move: of the players new to a club in midseason 2026 on nflverse's weekly rosters,
ESPN had 95%, Yahoo 96% and the two together 99%.
"""

from __future__ import annotations

import datetime as dt
import re
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, overload

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse._common_crosswalk_basketball import normalize_name
from sportsdataverse.nfl.nfl_loaders import load_nfl_players
from sportsdataverse.nfl.nfl_season_loaders import load_nfl_espn_transactions
from sportsdataverse.nfl.nfl_tag_loaders import load_nfl_transactions

if TYPE_CHECKING:
    import pandas as _pd

__all__ = ["nfl_player_moves"]

NFL_PLAYER_MOVES_SCHEMA: dict[str, type[pl.DataType]] = {
    "transaction_date": pl.Date,
    "move": pl.String,
    "team_id": pl.Int64,
    "from_team_id": pl.Int64,
    "player_name": pl.String,
    "position": pl.String,
    "gsis_id": pl.String,
    "yahoo_player_id": pl.String,
    "in_espn": pl.Boolean,
    "in_yahoo": pl.Boolean,
    "espn_text": pl.String,
    "yahoo_text": pl.String,
    "espn_transaction_key": pl.String,
    "yahoo_transaction_key": pl.String,
}

# A position as either feed writes it, and the unit it plays in (two feeds rarely agree inside a unit: DE / LB / EDGE).
_POSITION_UNITS: dict[str, str] = {
    **dict.fromkeys(["QB"], "qb"),
    **dict.fromkeys(["RB", "HB", "FB", "TB"], "rb"),
    **dict.fromkeys(["WR", "KR", "PR", "TE"], "rec"),
    **dict.fromkeys(["OT", "OL", "OG", "OC", "C", "G", "T", "LT", "RT", "LG", "RG"], "ol"),
    **dict.fromkeys(["DE", "DT", "DL", "NT", "NG", "LB", "OLB", "ILB", "MLB", "EDGE", "ED"], "front"),
    **dict.fromkeys(["CB", "DB", "FS", "SS", "S", "SAF"], "db"),
    **dict.fromkeys(["K", "PK", "P", "LS"], "st"),
}
_POSITION_WORDS: dict[str, str] = {
    "quarterback": "QB",
    "running back": "RB",
    "fullback": "FB",
    "wide receiver": "WR",
    "tight end": "TE",
    "offensive tackle": "OT",
    "offensive lineman": "OL",
    "defensive lineman": "DL",
    "guard": "G",
    "center": "C",
    "defensive end": "DE",
    "defensive tackle": "DT",
    "nose tackle": "NT",
    "outside linebacker": "OLB",
    "inside linebacker": "ILB",
    "linebacker": "LB",
    "cornerback": "CB",
    "safety": "S",
    "kicker": "K",
    "punter": "P",
    "long snapper": "LS",
}

_ABBR = "|".join(sorted(_POSITION_UNITS, key=len, reverse=True))
_WORDS = "|".join(sorted(_POSITION_WORDS, key=len, reverse=True))
_POS = rf"(?:(?:{_ABBR})s?(?:[/-](?:{_ABBR}))*|(?i:{_WORDS})s?)"
_NAME_WORD = r"(?:[A-Z](?:\.|[A-Za-zÀ-ÿ'’`\-]+\.?)(?:[A-Z]\.?)*|(?:de|da|la|von|van|del|St\.)(?= [A-Z]))"
_SUFFIX = r"(?:,? (?:Jr|Sr|II|III|IV|V)\b\.?)"
# "From", "To", "On" open the rest of a sentence typed in capitals, not a surname
_NAME = rf"{_NAME_WORD}(?: (?!(?:From|To|On|Off|And)(?:\s|$)){_NAME_WORD}){{1,3}}{_SUFFIX}?"
_JOINT = r"(?:, and |, | and |; )"
#: A position and the name or names that share it: "WRs Tyler Johnson, Jalen Reagor and Isaiah Neyor".
_PLAYERS_RE = re.compile(
    rf"(?<![A-Za-z])(?:{_POS} )?(?P<pos>{_POS}) (?P<names>{_NAME}(?:{_JOINT}(?!{_POS} ){_NAME})*)(?![A-Za-z])"
)
#: Players with no position straight after the verb: "Elevated KhaDarel Hodge from the practice squad".
_NO_POSITION_RE = re.compile(
    rf"^[A-Z][a-z/-]+ (?!{_POS} )(?P<names>{_NAME}(?:{_JOINT}(?!{_POS} ){_NAME})*)"
    r"(?= (?:to|from|off|on|with|as|after|by|and)\b|, |$)"
)
#: A stray code before a name, not initials: "RN Jadarian Price".
_STRAY_CODE_RE = re.compile(r"^[A-Z]{1,3} (?=[A-Z][a-zÀ-ÿ'’.-]+ [A-Z])")
_NAME_JOINT_RE = re.compile(r", and |, (?!(?:Jr|Sr|II|III|IV|V)\b)| and |; ")
_VERB_WORDS = (
    r"(?:re-?)?signed|waived|waiving|released|placed|paced|activated|reinstated|claimed|acquired|elevated|elevating|traded"
    r"|designated|terminated|reverted|promoted|assigned|added|agreed|announced|suspended|tendered|exercised|restructured"
    r"|extended|cleared|retired|hired|fired|named"
)
#: The next move of an entry: a new sentence, or a second verb in the same one ("Released WR Bo Melton and signed him").
_NEXT_MOVE_RE = re.compile(
    rf"(?<=[a-z)IV0-9.])[.;]\s+(?=[A-Z][a-z/-]+)|[.;]\s+(?=(?i:{_VERB_WORDS})\b)|,? and (?=(?i:{_VERB_WORDS})\b)"
)
#: "Placed QB X on injured reserve and TE Y on the reserve/non-football illness list" is two placings.
_SECOND_LIST_RE = re.compile(rf"\b(reserve|list|IR),? and (?={_POS} [^.]* on )")
_PRONOUN_RE = re.compile(r"\b(?:him|them)\b")

_STAFF_RE = re.compile(
    r"^(?:hired|fired|named)\b|\bcoach|coordinator|general manager|\bpresident\b|\bdirector\b|\bassistant\b", re.I
)
_LISTS = (
    ("reverted", r"after being waived"),
    ("waived", r"on waivers"),
    ("tendered", r"tender|franchise tag|transition tag"),
    ("injured_reserve_return", r"designat\w+ (?:for|to) return"),
    ("return_window", r"\bIRD\b"),
    ("non_football_injury", r"non-?\s?football|\bNFI\b"),
    ("injured_reserve", r"injured reserve|\bIR\b|injur(?:ed|y) list"),
    ("physically_unable", r"\bPUP\b|physically unable"),
    ("retired", r"retire"),
    ("suspended", r"suspen"),
    ("reserve_list", r""),
)
_TO_PRACTICE_SQUAD = r"\bto (?:(?:the|its|their) )?practice squad"
#: The first verb of a sentence says what kind of move it is, and the rest of the sentence which one. First match wins.
#: Read from the verb, "Activated DE James Pearce Jr. from the suspended list" is an activation. Yahoo's sentences read
#: the same way as ESPN's.
_MOVES: list[tuple[re.Pattern[str], list[tuple[str, re.Pattern[str]]]]] = [
    (re.compile(rf"\b(?:{verb})\b", re.I), [(move, re.compile(rest, re.I)) for move, rest in moves])
    for verb, moves in (
        (r"traded|trade|acquired?", (("traded", ""),)),
        (r"claim(?:ed)?|awarded", (("signed_from_practice_squad", r"practice squad"), ("claimed", ""))),
        (r"elevat\w+", (("elevated", ""),)),
        (r"activat\w+|removed", (("activated", ""),)),
        (r"reinstated", (("reinstated", r"suspen|exempt|commissioner|retired"), ("activated", ""))),
        (r"suspension lifted", (("reinstated", ""),)),
        (r"designated", (("return_window", r"return"), ("reserve_list", ""))),
        (r"cleared|returned", (("return_window", r"return|practice"),)),
        (r"reverted", (("reverted", ""),)),
        (
            r"waiv(?:ed|ing)|terminated",
            (("waived_injured", r"^\S*(?:[/,-]\s*|\s+)injur|injury designation|due to injury"), ("waived", "")),
        ),
        (r"releas\w+|cut|parted ways", (("released", ""),)),
        (r"plac(?:ed?|ing)|paced|put", _LISTS),
        (r"suspended", (("suspended", ""),)),
        (r"retired|retirement|retiring", (("retired", ""),)),
        (r"re-?sign(?:ed)?", (("signed_practice_squad", _TO_PRACTICE_SQUAD), ("re_signed", ""))),
        (r"extended|extension|restructured", (("extended", ""),)),
        (r"tendered|exercised|franchise tag|transition tag", (("tendered", ""),)),
        (r"contract expired", (("contract_expired", ""),)),
        (r"(?:declared|elected) free agency", (("free_agent", ""),)),
        (
            r"sign(?:ed)?|agreed|added|inked|assigned|promoted",
            (
                ("reserve_future", r"reserve/future|futures? contract"),
                ("extended", r"extension"),
                ("tendered", r"tender|franchise tag|transition tag"),
                ("signed_practice_squad", _TO_PRACTICE_SQUAD),
                ("signed_from_practice_squad", r"practice squad|active roster"),
                ("signed", ""),
            ),
        ),
    )
]
_JOINS = {
    "signed",
    "re_signed",
    "extended",
    "signed_practice_squad",
    "signed_from_practice_squad",
    "reserve_future",
}
#: Moves the two feeds may word differently for one event. A pair must share a family.
_FAMILY: dict[str, str] = {
    **dict.fromkeys(_JOINS, "join"),
    **dict.fromkeys(["waived", "waived_injured", "released"], "leave"),
    **dict.fromkeys(
        ["injured_reserve", "injured_reserve_return", "physically_unable", "non_football_injury", "reserve_list"],
        "list",
    ),
    "reverted": "list",
    "reinstated": "activated",
}
_TURNS = {"join": "leave", "leave": "join"}
#: Of two names for one event, keep the one that says more.
_SAYS_LESS = {"signed", "waived", "released", "injured_reserve", "reserve_list", "activated", "reverted"}
#: Yahoo's own type decides where its sentence is silent or misspelled.
_YAHOO_TYPES: dict[str, str] = {
    # Yahoo's "IRD list" is ESPN's "designated to return": the practice window opens, weeks after the player went on
    "Placed on Injured Reserve, Designated for Return": "return_window",
    "Declared Free Agent": "free_agent",
    "Contract Expired": "contract_expired",
    "reserve/non football injury": "non_football_injury",
    "Placed on PUPL": "physically_unable",
    "traded": "traded",
    "retired": "retired",
}
#: ESPN's club ids. Yahoo's are the same numbers: "nfl.t.25" is club 25.
_CLUBS: dict[int, str] = {
    1: "Atlanta Falcons",
    2: "Buffalo Bills",
    3: "Chicago Bears",
    4: "Cincinnati Bengals",
    5: "Cleveland Browns",
    6: "Dallas Cowboys",
    7: "Denver Broncos",
    8: "Detroit Lions",
    9: "Green Bay Packers",
    10: "Tennessee Titans",
    11: "Indianapolis Colts",
    12: "Kansas City Chiefs",
    13: "Las Vegas Raiders",
    14: "Los Angeles Rams",
    15: "Miami Dolphins",
    16: "Minnesota Vikings",
    17: "New England Patriots",
    18: "New Orleans Saints",
    19: "New York Giants",
    20: "New York Jets",
    21: "Philadelphia Eagles",
    22: "Arizona Cardinals",
    23: "Pittsburgh Steelers",
    24: "Los Angeles Chargers",
    25: "San Francisco 49ers",
    26: "Seattle Seahawks",
    27: "Tampa Bay Buccaneers",
    28: "Washington Commanders",
    29: "Carolina Panthers",
    30: "Jacksonville Jaguars",
    33: "Baltimore Ravens",
    34: "Houston Texans",
}
_CITIES = [name.rpartition(" ")[0] for name in _CLUBS.values()]
#: What a sentence can call a club: its name, its nickname, or a city it has to itself ("Chicago", not "New York").
_CLUB_NAMES: dict[str, int] = {
    **{name: club for club, name in _CLUBS.items()},
    **{name.rpartition(" ")[2]: club for club, name in _CLUBS.items()},
    **{city: club for club, city in zip(_CLUBS, _CITIES, strict=True) if _CITIES.count(city) == 1},
}
_YAHOO_CLUBS = {f"nfl.t.{club}": club for club in _CLUBS}
_MATCH_DAYS = 3
#: Yahoo dates a March trade when it is agreed, ESPN when the league year opens and it counts.
_TRADE_MATCH_DAYS = 14
#: A player elevated for a game goes back to the practice squad on his own, which only Yahoo writes down.
_ELEVATION_DAYS = 7


class _Move(NamedTuple):
    date: dt.date
    move: str
    team_id: int | None
    from_team_id: int | None
    name: str
    position: str | None
    yahoo_player_id: str | None
    text: str
    key: str | None


def _move_type(sentence: str) -> str:
    """Kind of move a sentence tells, by its first verb; ``other`` when it has none we know."""
    first = min(
        ((found.start(), i, found) for i, (verb, _) in enumerate(_MOVES) if (found := verb.search(sentence))),
        default=None,
        key=lambda f: f[:2],
    )
    if first is None:
        return "other"
    told = sentence[first[2].start() :]
    return next((move for move, rest in _MOVES[first[1]][1] if rest.search(told)), "other")


def _position(text: str) -> str:
    word = text.lower()
    return _POSITION_WORDS.get(word) or _POSITION_WORDS.get(word.rstrip("s")) or re.split(r"[/-]", text)[0].rstrip("s")


def _named_players(sentence: str) -> list[tuple[str | None, str]]:
    """``(position, name)`` of each player a sentence names, in order."""
    named: list[tuple[str | None, str]] = [
        (_position(m["pos"]) if m["pos"] != "S" else "S", name.strip(" ,"))
        for m in _PLAYERS_RE.finditer(sentence)
        for name in _NAME_JOINT_RE.split(m["names"])
        if name.strip(" ,")
    ]
    if bare := _NO_POSITION_RE.search(sentence):
        told = [name.strip(" ,") for name in _NAME_JOINT_RE.split(_STRAY_CODE_RE.sub("", bare["names"]))]
        named = [(None, name) for name in told if name] + named
    return named


def _espn_entry_moves(text: str | None) -> list[tuple[str, str | None, str, str]]:
    """``(move, position, name, sentence)`` for each player of one ESPN entry."""
    out: list[tuple[str, str | None, str, str]] = []
    before: list[tuple[str | None, str]] = []
    entry = _SECOND_LIST_RE.sub(r"\1. Placed ", re.sub(r"\s+", " ", text or "").strip())
    for sentence in _NEXT_MOVE_RE.split(entry):
        sentence = sentence.strip(" .;")
        if not sentence:
            continue
        move = _move_type(sentence)
        # what a trade was for is another club's side of it
        told = re.split(r"\b(?:in exchange )?for\b", sentence)[0] if move == "traded" else sentence
        players = _named_players(told) or (before if _PRONOUN_RE.search(sentence) else [])
        before = players
        if not _STAFF_RE.search(sentence):
            out.extend((move, pos, name, sentence) for pos, name in players)
    return out


def _dated(feed: pl.DataFrame) -> pl.DataFrame:
    """A feed's dated rows, in an order that does not depend on the file's."""
    return (
        feed.with_columns(pl.col("transaction_date").cast(pl.Date))
        .filter(pl.col("transaction_date").is_not_null())
        .sort("transaction_date", "transaction_key", maintain_order=True)
    )


def _trade_clubs(sentence: str, filed_by: int | None) -> tuple[int | None, int | None]:
    """``(new club, old club)`` of a traded player. The other club is null where the sentence only says "Los Angeles"."""
    named = re.search(r"\b(?:to|from)\b(.*?)(?:\b(?:in exchange|for)\b|$)", sentence)
    told = named[1] if named else ""
    other = next((team for name, team in _CLUB_NAMES.items() if re.search(rf"\b{re.escape(name)}\b", told)), None)
    other = None if other == filed_by else other  # "from Dallas", filed by Dallas
    gave_up = re.match(r"traded", sentence, re.I) is not None
    return (other, filed_by) if gave_up else (filed_by, other)


def _same_trade(a: _Move, b: _Move) -> bool:
    """Whether two rows of one player tell one trade: no club contradicts, or both name the two clubs."""
    fits = all(
        one is None or two is None or one == two
        for one, two in ((a.team_id, b.team_id), (a.from_team_id, b.from_team_id))
    )
    told_backwards = None not in (a.team_id, a.from_team_id) and (a.team_id, a.from_team_id) == (
        b.from_team_id,
        b.team_id,
    )
    return abs((a.date - b.date).days) <= _TRADE_MATCH_DAYS and (fits or told_backwards)


def _espn_moves(espn: pl.DataFrame) -> list[_Move]:
    kept: list[_Move] = []
    last: dict[tuple[object, ...], int] = {}
    trades: dict[str, list[int]] = {}
    for date, team, text, key in (
        _dated(espn)
        .select("transaction_date", pl.col("team_id").cast(pl.Int64), "description", "transaction_key")
        .iter_rows()
    ):
        # a day's entry is appended to, so a repeated sentence is the same move
        for move, pos, name, line in dict.fromkeys(_espn_entry_moves(text)):
            if move == "traded":  # each club files its own side of one, and some file it twice
                new, old = _trade_clubs(line, team)
                m = _Move(date, move, new, old, name, pos, None, line, key)
                told = trades.setdefault(normalize_name(name), [])
                i = next((i for i in told if _same_trade(kept[i], m)), None)
                if i is None:
                    told.append(len(kept))
                    kept.append(m)
                else:
                    first = kept[i]
                    kept[i] = first._replace(team_id=first.team_id or new, from_team_id=first.from_team_id or old)
                continue
            # an entry can come again the next day
            again = last.get((team, name, move, line))
            if again is None or (date - kept[again].date).days > _MATCH_DAYS:
                turned = _TURNS.get(_FAMILY.get(move, move))
                for told_before in [k for k in last if k[:2] == (team, name)] if turned else ():
                    if _FAMILY.get(str(told_before[2])) == turned and kept[last[told_before]].date < date:
                        del last[told_before]  # signed, let go, signed again: the second signing is a new one
                last[(team, name, move, line)] = len(kept)
                kept.append(_Move(date, move, team, None, name, pos, None, line, key))
    return kept


def _yahoo_moves(yahoo: pl.DataFrame) -> list[_Move]:
    once = _dated(yahoo).unique(
        ["transaction_date", "yahoo_player_id", "type_id", "yahoo_team_from_id", "yahoo_team_to_id"],
        keep="first",
        maintain_order=True,
    )
    out = []
    for r in once.iter_rows(named=True):
        text = re.sub(r"\s+", " ", r["comment"] or "").strip()
        move = _YAHOO_TYPES.get(r["type_name"]) or _move_type(text)
        came, went = _YAHOO_CLUBS.get(r["yahoo_team_from_id"]), _YAHOO_CLUBS.get(r["yahoo_team_to_id"])
        two_clubs = r["type_name"] in {"Claimed", "traded"}
        team = _YAHOO_CLUBS.get(r["yahoo_team_id"])
        if two_clubs and (went is not None or team == came):  # the club that let a player go doesn't have him
            team = went
        out.append(
            _Move(
                r["transaction_date"],
                move,
                team,
                came if two_clubs and came != team else None,
                r["player_display_name"] or "",
                r["player_position"],
                r["yahoo_player_id"],
                text,
                r["transaction_key"],
            )
        )
    raised: dict[tuple[str | None, int | None], list[dt.date]] = {}
    for m in out:
        if m.move == "elevated":
            raised.setdefault((m.yahoo_player_id, m.team_id), []).append(m.date)
    return [
        m._replace(move="returned_to_practice_squad")
        if m.move == "signed_practice_squad"
        and " assigned " in m.text
        and any(0 <= (m.date - d).days <= _ELEVATION_DAYS for d in raised.get((m.yahoo_player_id, m.team_id), ()))
        else m
        for m in out
    ]


def _unit(position: str | None) -> str | None:
    return _POSITION_UNITS.get(_position(position or ""))


class _People:
    """nflverse's players by name."""

    def __init__(self, players: pl.DataFrame) -> None:
        self.by_name: dict[str, dict[str, dict[str, Any]]] = {}
        for p in players.filter(pl.col("gsis_id").is_not_null()).iter_rows(named=True):
            firsts = (p.get("first_name"), p.get("common_first_name"), p.get("football_name"))
            for name in {p.get("display_name"), *(f"{f} {p.get('last_name')}" for f in firsts if f)}:
                self.by_name.setdefault(normalize_name(name), {})[p["gsis_id"]] = p

    def active(self, name: str, year: int) -> list[dict[str, Any]]:
        """Players of that name whose career spans the year, give or take."""
        return [
            p
            for p in self.by_name.get(normalize_name(name), {}).values()
            if (p["rookie_season"] or year) - 1 <= year <= (p["last_season"] or year) + 2
        ]

    def are_two(self, e: _Move, y: _Move) -> bool:
        """Whether ESPN's and Yahoo's player of one name are two known players, by the units they play in."""
        units = {_unit(e.position), _unit(y.position)}
        if len(units) == 1 or None in units:
            return False
        return units <= {_POSITION_UNITS.get(p["position"] or "") for p in self.active(y.name, y.date.year)}

    def gsis_id(self, name: str, position: str | None, year: int) -> str | None:
        """The nflverse id, by name, then career span, then the unit the position plays in; null when not unique."""
        found = self.active(name, year)
        if len(found) > 1:
            unit = _unit(position)
            found = [p for p in found if unit and _POSITION_UNITS.get(p["position"] or "") == unit]
        return str(found[0]["gsis_id"]) if len(found) == 1 else None


def _pair(espn: list[_Move], yahoo: list[_Move], people: _People) -> list[tuple[_Move | None, _Move | None]]:
    """Pair each ESPN move with at most one Yahoo move of the same player, club and kind within three days.

    The feeds often list one player in two units, so that alone doesn't part them. Two players of that name do, one in
    each unit.
    """
    by_name: dict[str, list[int]] = {}
    for i, y in enumerate(yahoo):
        by_name.setdefault(normalize_name(y.name), []).append(i)
    options = []
    for e, move in enumerate(espn):
        for i in by_name.get(normalize_name(move.name), ()):
            y = yahoo[i]
            days = abs((move.date - y.date).days)
            trade = move.move == y.move == "traded"
            same_club = _same_trade(move, y) if trade else move.team_id == y.team_id
            kind = _FAMILY.get(move.move, move.move) == _FAMILY.get(y.move, y.move)
            window = _TRADE_MATCH_DAYS if trade else _MATCH_DAYS
            if days <= window and same_club and kind and not people.are_two(move, y):
                options.append((move.move != y.move, days, e, i))
    paired: dict[int, int] = {}
    taken: set[int] = set()
    for _, _, e, i in sorted(options):
        if e not in paired and i not in taken:
            paired[e] = i
            taken.add(i)
    rows: list[tuple[_Move | None, _Move | None]] = [
        (move, yahoo[paired[e]] if e in paired else None) for e, move in enumerate(espn)
    ]
    return rows + [(None, y) for i, y in enumerate(yahoo) if i not in taken]


def _row(e: _Move | None, y: _Move | None, people: _People) -> dict[str, object]:
    """One output row from ESPN's telling of a move, Yahoo's, or both."""
    first = e or y
    assert first is not None
    name, position = y.name if y else first.name, first.position or (y.position if y else None)
    return {
        "transaction_date": first.date,
        "move": y.move if e and y and e.move in _SAYS_LESS and y.move != "other" else first.move,
        "team_id": (y.team_id if y else None) or first.team_id,
        "from_team_id": (y.from_team_id if y else None) or first.from_team_id,
        "player_name": name,
        "position": position,
        "gsis_id": people.gsis_id(name, position, first.date.year),
        "yahoo_player_id": y.yahoo_player_id if y else None,
        "in_espn": e is not None,
        "in_yahoo": y is not None,
        "espn_text": e.text if e else None,
        "yahoo_text": y.text if y else None,
        "espn_transaction_key": e.key if e else None,
        "yahoo_transaction_key": y.key if y else None,
    }


@overload
def nfl_player_moves(
    seasons: int | list[int] | bool | None = ...,
    *,
    espn: pl.DataFrame | None = ...,
    yahoo: pl.DataFrame | None = ...,
    players: pl.DataFrame | None = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def nfl_player_moves(
    seasons: int | list[int] | bool | None = ...,
    *,
    espn: pl.DataFrame | None = ...,
    yahoo: pl.DataFrame | None = ...,
    players: pl.DataFrame | None = ...,
    return_as_pandas: Literal[True],
) -> _pd.DataFrame: ...


def nfl_player_moves(
    seasons: int | list[int] | bool | None = None,
    *,
    espn: pl.DataFrame | None = None,
    yahoo: pl.DataFrame | None = None,
    players: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | _pd.DataFrame:
    """List NFL roster moves as one row per player and move, from ESPN's and Yahoo's feeds together.

    Reads the saved feeds (``load_nfl_espn_transactions`` and ``load_nfl_transactions``), splits ESPN's day entries into
    players and moves, drops Yahoo's second copy of a trade or claim, and joins the two where they report the same
    player, club and kind of move within three days (two weeks for a trade). A move only one feed has is kept. Coaches and
    staff, and rows with no date, are left out.

    ``move`` is one of ``signed``, ``re_signed``, ``extended``, ``tendered``, ``reserve_future``,
    ``signed_practice_squad``, ``signed_from_practice_squad``, ``elevated``, ``activated``, ``return_window``,
    ``claimed``, ``traded``, ``waived``, ``waived_injured``, ``released``, ``injured_reserve``,
    ``injured_reserve_return``, ``returned_to_practice_squad``, ``physically_unable``,
    ``non_football_injury``, ``reserve_list``, ``reverted``, ``suspended``, ``reinstated``, ``retired``,
    ``free_agent``, ``contract_expired`` or ``other``.

    Neither feed is complete. ESPN's lists about three in four traded players, so use ``load_nfl_trades`` for trades.

    Args:
        seasons: Seasons to read, as the starting year (2026 = 2026-27). ``None`` is the current one, ``True`` all.
            Not used for a feed passed in.
        espn: A frame shaped like ``load_nfl_espn_transactions()``, in place of reading it.
        yahoo: A frame shaped like ``load_nfl_transactions()``, in place of reading it.
        players: A frame shaped like ``load_nfl_players()``, in place of reading it.
        return_as_pandas: If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: One row per player and move, by date. The date is ESPN's where both have the
            move. ``team_id`` and ``from_team_id`` are ESPN's club ids.

            |col_name              |type    |description                                                               |
            |:---------------------|:-------|:-------------------------------------------------------------------------|
            |transaction_date      |date    |Day of the move; ESPN's where both feeds have it.                         |
            |move                  |string  |Kind of move, from the list above.                                        |
            |team_id               |integer |ESPN id of the club that made the move; of a trade or claim, the new club. Null if unclear.|
            |from_team_id          |integer |ESPN id of the club a traded or claimed player left, where a feed names it.|
            |player_name           |string  |Name as Yahoo gives it, else as ESPN's entry does.                        |
            |position              |string  |Position as the feed gives it.                                            |
            |gsis_id               |string  |nflverse player id; null when the name fits no player or several.         |
            |yahoo_player_id       |string  |Yahoo player id (Yahoo only).                                             |
            |in_espn               |boolean |True when ESPN's feed has the move.                                       |
            |in_yahoo              |boolean |True when Yahoo's feed has the move.                                      |
            |espn_text             |string  |ESPN's sentence.                                                          |
            |yahoo_text            |string  |Yahoo's sentence.                                                         |
            |espn_transaction_key  |string  |Key of the row in ``load_nfl_espn_transactions``.                         |
            |yahoo_transaction_key |string  |Key of the row in ``load_nfl_transactions``.                              |

    Raises:
        SeasonNotFoundError: If a requested season is before 2026.
        NoDataError: If a requested season has no published file.

    Example:
        Quick start::

            from sportsdataverse.nfl import nfl_player_moves
            moves = nfl_player_moves(2026)
            print(moves.group_by("move").len().sort("len", descending=True))

        Players one club brought in::

            import polars as pl
            joined = ["signed", "signed_from_practice_squad", "claimed", "traded"]
            print(moves.filter(pl.col("team_id") == 9, pl.col("move").is_in(joined)))

        See Also:
            * ``load_nfl_trades`` -- every trade, with the picks
            * `nflreadr <https://nflreadr.nflverse.com>`_ -- nflverse's weekly rosters, which show who was on a team
    """
    espn = load_nfl_espn_transactions(seasons) if espn is None else espn
    yahoo = load_nfl_transactions(seasons) if yahoo is None else yahoo
    told = _espn_moves(espn) if espn.height else []
    listed = _yahoo_moves(yahoo) if yahoo.height else []
    rows: list[dict[str, object]] = []
    if told or listed:
        people = _People(load_nfl_players() if players is None else players)
        rows = [_row(e, y, people) for e, y in _pair(told, listed, people)]
    out = pl.DataFrame(rows, schema=NFL_PLAYER_MOVES_SCHEMA).sort(
        "transaction_date", "team_id", "player_name", "move", maintain_order=True
    )
    return _as_pandas(out) if return_as_pandas else out
