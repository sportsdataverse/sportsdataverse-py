"""Build the ``soccer_world_cup`` release tables: every men's World Cup match, 1930 to 2026.

Sources, both CC0 1.0 (public domain dedication) and read at a pinned commit:

- ``openfootball/worldcup.json``: ``<year>/worldcup-full.json`` (matches, goals, lineups, shootout kicks, referees)
  and ``2026/worldcup.squads.json`` (clubs of the 2026 squads).
- ``openfootball/worldcup``: ``more/<year>_full.txt`` (bookings: the JSON file folds a second yellow and the first into
  one card from 1986 to 2014), ``more/<year>_squads.txt`` (squads with birth dates), ``<year>--<host>/squads.txt``
  (accented names, clubs, caps) and ``<year>--<host>/stadiums.csv``.

ESPN's public scoreboard (``fifa.world``) supplies ``game_id`` and ``team_id`` only. No score, goal or name comes from
it. The build stops when a match has no ESPN event, when a listed goal total is not the score, or when a table breaks
one of the checks in :func:`check`.

Run::

    uv run python tools/build_soccer_world_cup.py --out build/soccer_world_cup            # build only
    uv run python tools/build_soccer_world_cup.py --out build/soccer_world_cup --upload   # and publish
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import re
import sys
import unicodedata
from collections import Counter
from collections.abc import Callable
from difflib import SequenceMatcher
from functools import cache
from pathlib import Path
from typing import Any

import polars as pl

TAG = "soccer_world_cup"
JSON_COMMIT = "80111f3af1dc58cadda66ac90f139cd440ad1dd4"
TEXT_COMMIT = "25260b1d629c74ade80b5724b0b7e21cd1104458"
SOURCES = {
    "json": f"https://raw.githubusercontent.com/openfootball/worldcup.json/{JSON_COMMIT}/",
    "text": f"https://raw.githubusercontent.com/openfootball/worldcup/{TEXT_COMMIT}/",
    "espn": "https://site.api.espn.com/apis/site/v2/sports/soccer/fifa.world/scoreboard?limit=500&dates=",
}
HOSTS = {
    1930: "uruguay", 1934: "italy", 1938: "france", 1950: "brazil", 1954: "switzerland", 1958: "sweden",
    1962: "chile", 1966: "england", 1970: "mexico", 1974: "west_germany", 1978: "argentina", 1982: "spain",
    1986: "mexico", 1990: "italy", 1994: "usa", 1998: "france", 2002: "south_korea-n-japan", 2006: "germany",
    2010: "south_africa", 2014: "brazil", 2018: "russia", 2022: "qatar", 2026: "canada-usa-mexico",
}  # fmt: skip
MATCHES_PER_SEASON = {
    1930: 18, 1934: 17, 1938: 18, 1950: 22, 1954: 26, 1958: 35, 1962: 32, 1966: 32, 1970: 32, 1974: 38, 1978: 38,
    1982: 52, 1986: 52, 1990: 52, 1994: 52, 1998: 64, 2002: 64, 2006: 64, 2010: 64, 2014: 64, 2018: 64, 2022: 64,
    2026: 104,
}  # fmt: skip

#: openfootball team name (folded) -> ESPN display name (folded), where they differ.
ESPN_TEAM = {
    "bosniaandherzegovina": "bosniaherzegovina",
    "caboverde": "capeverde",
    "cotedivoire": "ivorycoast",
    "czechrepublic": "czechia",
    "eastgermany": "germanydr",
    "ireland": "republicofireland",
    "serbiaandmontenegro": "serbiamontenegro",
    "turkey": "turkiye",
    "usa": "unitedstates",
    "westgermany": "germanyfr",
}
#: Squad-file team name -> the match file's, where one tournament's two files differ.
SQUAD_TEAM = {
    (2006, "Czech Republic"): "Czechia", (2006, "Serbia"): "Serbia and Montenegro",
    (2026, "Czechia"): "Czech Republic", (2026, "Türkiye"): "Turkey",
}  # fmt: skip
#: Match-file name -> squad-file name, for the players no spelling rule can link.
SAME_PLAYER = {
    "ABDULLAH ALMUAIOUF": "Abdullah Al-Mayouf",  # Saudi Arabia 2018
    "BASIM QASIM": "QASSIM BASSIM",  # Iraq 1986
    "Hamadi AGREBI": "Agrebi BEN REHAIEM",  # Tunisia 1978
    "Laszlo GERGELY": "Vasile GERGELI",  # Romania 1970
    "MOHAMMED ALSHALHOUB": "Mohammad AL SHALHOUB",  # Saudi Arabia 2002
    "NADHIM SHAKER": "SHAKER NADHUM",  # Iraq 1986
}
#: Club-list heading -> the other files' name (``Yuguslavia`` is the source's spelling).
CLUB_TEAM = {
    "Cape Verde": "Cabo Verde", "DR Congo": "Congo DR", "Deutschland": "Germany", "Ivory Coast": "Côte d'Ivoire",
    "Korea": "South Korea", "Trinidad n Tobago": "Trinidad and Tobago", "United States": "USA",
    "Yuguslavia": "Yugoslavia",
}  # fmt: skip
#: (season, match-file stadium) -> stadiums.csv name, where the city alone does not decide it.
STADIUM = {(2018, "Lenin"): "Luzhniki Stadium", (2018, "Otkrytiye Arena"): "Otkritie Arena (Spartak Stadium)"}
CITY = {(2026, "New Jersey"): "New York/New Jersey"}
# Tournaments whose source file counts elapsed minutes (Goetze's 2014 final goal is 112, officially 113).
ELAPSED = (2010, 2014)
# Goals and cards the source puts at 45 that came in the 46th minute (46' in openfootball/worldcup wikipedia/<year>.txt).
SECOND_HALF = {(2002, "Richard MORALES"), (2010, "Daniel AGGER"), (2010, "Lucas NEILL")}

STAGES = {
    "group matches": "group", "group stage": "group", "first stage": "group", "second round": "second_group",
    "final round": "final_group", "preliminary round": "round_of_16", "1st round": "round_of_16",
    "round of 32": "round_of_32", "round of 16": "round_of_16", "quarter-final": "quarterfinal",
    "semi-final": "semifinal", "match for third place": "third_place", "play-off for third place": "third_place",
    "bronze final": "third_place", "final": "final",
}  # fmt: skip
CARDS = {"Y": "yellow", "Y/R": "second_yellow", "R": "red"}

_I, _S, _B, _F = pl.Int64, pl.String, pl.Boolean, pl.Float64
_KEY = {"game_id": _I, "season": _I, "date": pl.Date}
_SQUAD_REF = {"squad_name": _S, "shirt_number": _I, "position": _S, "birth_date": pl.Date}
SCHEMAS: dict[str, dict[str, Any]] = {
    "matches": {
        **_KEY, "kickoff_utc": pl.Datetime("us", "UTC"), "kickoff_local": _S, "utc_offset": _S, "round": _S,
        "stage": _S, "group": _S, "team1_id": _I, "team1": _S, "team2_id": _I, "team2": _S, "team1_score": _I,
        "team2_score": _I, "team1_score_halftime": _I, "team2_score_halftime": _I, "team1_score_90": _I,
        "team2_score_90": _I, "is_extra_time": _B, "is_shootout": _B, "team1_shootout_score": _I,
        "team2_shootout_score": _I, "winner_id": _I, "winner": _S, "stadium": _S, "city": _S, "attendance": _I,
    },
    "goals": {
        **_KEY, "goal_number": _I, "team_id": _I, "team": _S, "player": _S, "player_team_id": _I, "player_team": _S,
        "minute": _I, "stoppage_minute": _I, "period": _I, "is_penalty": _B, "is_own_goal": _B, **_SQUAD_REF,
    },
    "lineups": {
        **_KEY, "team_id": _I, "team": _S, "player": _S, "is_starter": _B, "is_captain": _B, "on_minute": _I,
        "on_stoppage_minute": _I, "off_minute": _I, "off_stoppage_minute": _I, "replaced_player": _S, **_SQUAD_REF,
    },
    "bookings": {
        **_KEY, "team_id": _I, "team": _S, "player": _S, "minute": _I, "stoppage_minute": _I, "card": _S, **_SQUAD_REF,
    },
    "shootouts": {
        **_KEY, "kick_number": _I, "team_id": _I, "team": _S, "player": _S, "is_scored": _B,
        "team1_shootout_score": _I, "team2_shootout_score": _I, **_SQUAD_REF,
    },
    "referees": {**_KEY, "official_number": _I, "official": _S, "country_code": _S},
    "squads": {
        "season": _I, "team_id": _I, "team": _S, "player": _S, "role": _S, "shirt_number": _I, "position": _S,
        "birth_date": pl.Date, "display_name": _S, "club": _S, "club_country_code": _S, "caps": _I,
    },
    "stadiums": {
        "season": _I, "stadium": _S, "city": _S, "country_code": _S, "matches": _I, "official_name": _S,
        "capacity": _I, "latitude": _F, "longitude": _F,
    },
}  # fmt: skip

Reader = Callable[[str, str], str]
Row = dict[str, Any]


# ---- reading ---------------------------------------------------------------------------------------------------------


def http_reader(folder: Path | None = None) -> Reader:
    """Read ``(source, path)`` over HTTP, keeping each body under ``folder`` when given."""

    def read(source: str, path: str) -> str:
        from sportsdataverse._codegen_runtime import _check_response
        from sportsdataverse.dl_utils import download

        kept = folder / source / path if folder else None
        if kept and kept.exists():
            return kept.read_text(encoding="utf-8")
        url = SOURCES[source] + path
        resp = download(url)
        _check_response(resp, url)
        text: str = resp.content.decode("utf-8")
        if kept:
            kept.parent.mkdir(parents=True, exist_ok=True)
            kept.write_text(text, encoding="utf-8", newline="\n")
        return text

    return read


# ---- names and minutes -----------------------------------------------------------------------------------------------


@cache
def _words(name: str) -> tuple[str, ...]:
    for a, b in (("ø", "o"), ("ı", "i"), ("ł", "l"), ("đ", "d"), ("ß", "ss"), ("æ", "ae"), ("'", ""), ("’", "")):
        name = name.lower().replace(a, b)
    plain = "".join(c for c in unicodedata.normalize("NFKD", name) if not unicodedata.combining(c))
    return tuple(re.findall(r"[a-z]+", plain))


def fold(name: str) -> str:
    """Lowercase letters only, accents removed."""
    return "".join(_words(name))


def squad_member(name: str, squad: list[Row]) -> Row | None:
    """The one squad row ``name`` can mean, or None.

    A match file and a squad file spell some names differently (``CHOI Youngil`` / ``CHOI Young Il``, ``NEUER Manuel``
    / ``Manuel NEUER``). Each rule in turn narrows the players the last one left, until one is left. Two namesakes (the
    two PAK Nam Chol of North Korea, 2010) stay two, and get no link.
    """
    name = SAME_PLAYER.get(name, name)
    words = _words(name)
    surnames = {fold(w) for w in name.split() if len(w) > 2 and w.isupper()}  # Lucien LAURENT
    letters, folded = sorted("".join(words)), "".join(words)
    rules: tuple[Callable[[str], bool], ...] = (
        lambda n: n == name,
        lambda n: fold(n) == folded,
        lambda n: sorted(fold(n)) == letters,
        lambda n: set(words) <= set(_words(n)) or set(_words(n)) <= set(words),
        lambda n: bool(surnames & set(_words(n))),
        lambda n: SequenceMatcher(None, folded, fold(n)).ratio() > 0.8,
    )
    for rule in rules:
        squad = [p for p in squad if rule(p["player"])] or squad
        if len(squad) == 1:
            return squad[0]
    return None


def _squad_ref(name: str, squad: list[Row]) -> Row:
    p = squad_member(name, squad)
    if p is None:
        return dict.fromkeys(_SQUAD_REF)
    return {
        "squad_name": p["player"],
        "shirt_number": p["shirt_number"],
        "position": p["position"],
        "birth_date": p["birth_date"],
    }


def minute(text: str) -> tuple[int, int | None]:
    """``"45+2"`` -> ``(45, 2)``; ``"54"`` -> ``(54, None)``."""
    m = re.fullmatch(r"(\d+)(?:\+(\d+))?", text)
    if not m:
        raise SystemExit(f"unreadable minute {text!r}")
    return int(m[1]), int(m[2]) if m[2] else None


def clock(
    text: str, season: int, player: str, *, is_sub: bool = False, extra_time: bool = False
) -> tuple[int, int | None]:
    """The official minute, where the first minute of play is 1 and stoppage time is counted past the end of the half.

    The source gives elapsed minutes, one lower, for all of 2010 and 2014, and for half-time substitutions up to 2006.
    An elapsed 45 is the first minute of stoppage time or of the second half: a substitution is at the break, and
    ``SECOND_HALF`` names the other events that came after the break.
    """
    at, extra = minute(text)
    if extra is None and at > 120:
        return 120, at - 120
    if at == 45 and extra is None and (season, player) in SECOND_HALF:
        return 46, None
    if season not in ELAPSED:
        return (46, None) if is_sub and season <= 2006 and (at, extra) == (45, None) else (at, extra)
    if extra is not None:
        return at, extra + 1
    at_break = is_sub and (at in (45, 105) or (at == 90 and extra_time))
    return (at, 1) if at in (45, 90, 105, 120) and not at_break else (at + 1, None)


def period(minute_: int) -> int:
    """1 and 2 are the halves, 3 and 4 the halves of extra time. Stoppage time belongs to the half it follows."""
    return 1 + sum(minute_ > end for end in (45, 90, 105))


# ---- one file at a time ----------------------------------------------------------------------------------------------


def _birth_date(text: str | None) -> dt.date | None:
    return dt.date(*map(int, text.split("/"))) if text else None


def parse_squads(season: int, text: str) -> dict[str, list[Row]]:
    """``more/<year>_squads.txt`` -> ``{team: rows}``."""
    out: dict[str, list[Row]] = {}
    team = ""
    for line in text.splitlines():
        s = line.split("#")[0].rstrip()
        if not s.strip() or re.match(r"=\s", s):
            continue
        if s.startswith("=="):
            name = s.strip("= ")
            team = SQUAD_TEAM.get((season, name), name)
            out[team] = []
            continue
        m = re.fullmatch(r"\s*(?:(\d+|-),)?\s*(.+?),\s+([A-Z]{2}|\?),(?:\s+b\. (\d{4}/\d\d/\d\d))?\s*", s)
        if not m:
            raise SystemExit(f"{season} squads: unreadable line {line!r}")
        manager = m[3] == "MG"
        out[team].append(
            {
                "season": season,
                "team": team,
                "player": m[2],
                "role": "manager" if manager else "player",
                "shirt_number": int(m[1]) if m[1] and m[1] != "-" else None,
                "position": None if manager or m[3] == "?" else m[3],
                "birth_date": _birth_date(m[4]),
                "display_name": None,
                "club": None,
                "club_country_code": None,
                "caps": None,
            }
        )
    return out


def parse_clubs(season: int, text: str) -> list[tuple[str | None, list[Row]]]:
    """``<year>--<host>/squads.txt`` (or the 2026 JSON) -> ``(team, players)`` in file order.

    The 2014 file has no team headings, so its teams are None.
    """
    if season == 2026:
        return [
            (
                SQUAD_TEAM.get((season, t["name"]), t["name"]),
                [
                    {
                        "number": p["number"],
                        "display_name": p["name"],
                        "club": p["club"]["name"],
                        "club_country_code": p["club"]["country"],
                        "caps": None,
                    }
                    for p in t["players"]
                ],
            )
            for t in json.loads(text)
        ]
    teams: list[tuple[str | None, list[Row]]] = []
    for line in text.splitlines():
        m = re.fullmatch(
            r"\s*(?:\((\d+)\)|-)\s+([A-Z]{2})\s+(.+?)\s*##\s*(\d+|-),\s*(.*?)\s*(?:\(([A-Z]{3})\))?\s*", line
        )
        if not m:
            # 1986 lists a 23rd Canadian slot with no name in it.
            if line.strip() and not line.startswith(("=", "#")) and not re.fullmatch(r"\(\d+\)\s+##.*", line):
                raise SystemExit(f"{season} clubs: unreadable line {line!r}")
            if line.startswith("=="):
                heading = re.sub(r"\s*\([A-Z]{3}\).*", "", line.strip("= "))
                teams.append((SQUAD_TEAM.get((season, heading), heading), []))
            continue
        # Without headings a team's list opens with its first goalkeeper.
        if not teams or (teams[-1][0] is None and m[2] == "GK" and teams[-1][1][-1]["pos"] != "GK"):
            teams.append((None, []))
        teams[-1][1].append(
            {
                "number": int(m[1]) if m[1] else None,
                "pos": m[2],
                "display_name": m[3],
                "club": m[5] or None,
                "club_country_code": m[6],
                "caps": int(m[4]) if m[4] != "-" else None,
            }
        )
    return teams


def add_clubs(squads: dict[str, list[Row]], clubs: list[tuple[str | None, list[Row]]]) -> None:
    """Fill accented name, club and caps on the squad rows the club list agrees with; the rest stay null.

    A listed shirt number must be the squad row's, so a loose name alone never moves a club to another player.
    """
    letters = {t: {"".join(sorted(fold(p["player"]))) for p in squad} for t, squad in squads.items()}
    for heading, team in clubs:
        names = {"".join(sorted(fold(c["display_name"]))) for c in team}
        name = heading or max(squads, key=lambda t: len(names & letters[t]))
        name = name if name in squads else CLUB_TEAM[name]
        players = [p for p in squads[name] if p["role"] == "player"]
        found = [(squad_member(c["display_name"], players), c) for c in team]
        kept = [(p, c) for p, c in found if p and (c["number"] is None or c["number"] == p["shirt_number"])]
        if heading is None and len(kept) < len(team) / 2:
            raise SystemExit(f"no squad matches the club list that starts {team[0]['display_name']!r}")
        seen = Counter(id(p) for p, _ in kept)
        for player, c in kept:
            if seen[id(player)] == 1:
                player.update({k: c[k] for k in ("display_name", "club", "club_country_code", "caps")})


def _degrees(text: str) -> tuple[float | None, float | None]:
    out = []
    for part in text.split():
        m = re.fullmatch(r"([\d.]+)°(?:(\d+)'(?:([\d.]+)\")?)?([NSEW])", part)
        if not m:
            raise SystemExit(f"unreadable coordinates {text!r}")
        value = float(m[1]) + float(m[2] or 0) / 60 + float(m[3] or 0) / 3600
        out.append(round(-value if m[4] in "SW" else value, 6))
    return (out[0], out[1]) if len(out) == 2 else (None, None)


def parse_stadiums(season: int, text: str) -> list[Row]:
    lines = [s.split("#")[0] for s in text.splitlines() if s.split("#")[0].strip()]
    rows = [[c.strip() for c in r] for r in csv.reader(io.StringIO("\n".join(lines)), quoting=csv.QUOTE_NONE)]
    # 2002 has no heading row; 2006 heads its country column with the country itself.
    head = ["name", "city", "cc"] if season in (2002, 2006) else rows[0]
    one_country = {2014: "br", 2018: "ru", 2022: "qa"}.get(season)
    out = []
    for r in rows if season == 2002 else rows[1:]:
        d = dict(zip(head, r))
        lat, lon = _degrees(d.get("coords", ""))
        out.append(
            {
                "official_name": d["name"],
                "csv_city": re.sub(r"\s*\(.*\)$", "", d["city"]),
                "country_code": (d.get("cc") or one_country or "").upper() or None,
                "capacity": int(d["capacity"]) if d.get("capacity") else None,
                "latitude": lat,
                "longitude": lon,
            }
        )
    return out


def stadium_row(season: int, stadium: str, city: str, listed: list[Row]) -> Row:
    """The stadiums.csv row for a match's ground: by name, then by city when the city has one stadium."""
    want = STADIUM.get((season, stadium), stadium)
    named = [s for s in listed if fold(s["official_name"]) == fold(want)]
    local = [s for s in listed if s["csv_city"] == CITY.get((season, city), city)]
    hits = [s for s in named if s in local] or named or local
    if len(hits) != 1:
        raise SystemExit(f"{season}: {len(hits)} listed stadiums for {stadium}, {city}")
    return {k: v for k, v in hits[0].items() if k != "csv_city"}


def parse_cards(text: str, teams: list[str]) -> list[list[tuple[str, str, str]]]:
    """``[(player, type, minute), ...]`` for each side, in the order of ``teams`` (team1, team2 of every match).

    A side is one paragraph, ``Netherlands: Maarten Stekelenburg - John HEITINGA [Y 56'] [Y/R 108'], ...``."""
    blocks = []
    for paragraph in re.split(r"\n(?=\S)", text):
        team, _, lineup = paragraph.partition(":")
        if team not in teams:
            continue
        cards = []
        lineup = " ".join(lineup.split("\n\n")[0].split())
        for name, marks in re.findall(r"([^\[\](),;]+?)((?: \[[^\]]*\])+)", lineup):
            player = re.sub(r"^[\d+]+' ", "", name.split(" - ")[-1].strip())
            cards += [(player, card, at) for card, at in re.findall(r"\[(Y/R|Y|R) ([\d+]+)'\]", marks)]
        blocks.append((team, cards))
    if [team for team, _ in blocks] != teams:
        raise SystemExit(f"{len(blocks)} lineups in the text file do not follow the {len(teams)} sides of the matches")
    if sum(len(cards) for _, cards in blocks) != len(re.findall(r"\[(?:Y/R|Y|R) \d", text)):
        raise SystemExit("a card in the text file has no player")
    return [cards for _, cards in blocks]


def espn_events(payload: Row) -> list[Row]:
    """``[{game_id, date, teams: {folded name: team_id}}]`` from one scoreboard."""
    out = []
    for e in payload["events"]:
        teams = {fold(c["team"]["displayName"]): int(c["team"]["id"]) for c in e["competitions"][0]["competitors"]}
        out.append({"game_id": int(e["id"]), "date": dt.date.fromisoformat(e["date"][:10]), "teams": teams})
    return out


def espn_match(match: Row, events: list[Row]) -> tuple[int, int, int]:
    """``(game_id, team1_id, team2_id)``: same two teams, on the local date or, failing that, a day either side.

    ESPN dates a match in UTC, so an evening kickoff in the Americas falls on the next day. The exact date goes first
    because a replay can follow a day later (Italy v Spain, 1934)."""
    names = [ESPN_TEAM.get(fold(match[t]), fold(match[t])) for t in ("team1", "team2")]
    day = dt.date.fromisoformat(match["date"])
    near = [e for e in events if set(e["teams"]) == set(names) and abs((e["date"] - day).days) <= 1]
    hits = [e for e in near if e["date"] == day] or near
    if len(hits) != 1:
        raise SystemExit(f"{match['date']} {match['team1']} v {match['team2']}: {len(hits)} ESPN events")
    return hits[0]["game_id"], hits[0]["teams"][names[0]], hits[0]["teams"][names[1]]


# ---- one match -------------------------------------------------------------------------------------------------------


def _stage(round_: str) -> tuple[str, str | None]:
    name, _, group = round_.partition(", Group ")
    return STAGES[name.lower()], group or None


def _has_extra_time(match: Row) -> bool:
    return isinstance(match["score"], dict) and "et" in match["score"]


def _goals(match: Row, base: Row, sides: list[Row], squads: dict[str, list[Row]]) -> list[Row]:
    rows = []
    for i, side in enumerate(sides):
        for g in match.get(f"goals{i + 1}", []):
            scorer = sides[1 - i] if g.get("owngoal") else side
            at, extra = clock(g["minute"], base["season"], g["name"])
            rows.append(
                {
                    **base,
                    **side,
                    "player": g["name"],
                    "player_team_id": scorer["team_id"],
                    "player_team": scorer["team"],
                    "minute": at,
                    "stoppage_minute": extra,
                    "period": period(at),
                    "is_penalty": bool(g.get("penalty")),
                    "is_own_goal": bool(g.get("owngoal")),
                    **_squad_ref(g["name"], squads[scorer["team"]]),
                }
            )
    rows.sort(key=lambda r: (r["minute"], r["stoppage_minute"] or 0))
    return [{**r, "goal_number": n} for n, r in enumerate(rows, 1)]


def _lineup(lineup: Row, base: Row, side: Row, squad: list[Row], extra_time: bool) -> list[Row]:
    subs = [
        (s["on"], s["off"], *clock(s["minute"], base["season"], s["on"], is_sub=True, extra_time=extra_time))
        for s in lineup.get("subs", [])
    ]
    came_on = {on: (off, at, extra) for on, off, at, extra in subs}
    went_off = {off: (at, extra) for _, off, at, extra in subs}
    starters = [(p["name"], bool(p.get("captain"))) for p in lineup["starter"]]
    rows = []
    for name, captain in starters + [(on, False) for on in came_on]:
        off, on_at, on_extra = came_on.get(name, (None, None, None))
        off_at, off_extra = went_off.get(name, (None, None))
        rows.append(
            {
                **base,
                **side,
                "player": name,
                "is_starter": on_at is None,
                "is_captain": captain,
                "on_minute": on_at,
                "on_stoppage_minute": on_extra,
                "off_minute": off_at,
                "off_stoppage_minute": off_extra,
                "replaced_player": off,
                **_squad_ref(name, squad),
            }
        )
    return rows


def _shootout(match: Row, base: Row, sides: list[Row], squads: dict[str, list[Row]]) -> list[Row]:
    """The kicks in order. The source gives no team: a scored kick moves its team's count, a miss is placed by name."""
    rows, score = [], [0, 0]
    played = [{p["name"] for p in lu["starter"]} | {s["on"] for s in lu.get("subs", [])} for lu in match["lineup"]]
    for n, kick in enumerate(match.get("penalties", []), 1):
        if "score" in kick:
            moved = [i for i in (0, 1) if kick["score"][i] == score[i] + 1 and kick["score"][1 - i] == score[1 - i]]
            score = list(kick["score"])
        else:
            moved = [i for i in (0, 1) if kick["name"] in played[i]]
        if len(moved) != 1:
            raise SystemExit(f"{base['date']} {sides[0]['team']} v {sides[1]['team']}: kick {n} has no clear team")
        side = sides[moved[0]]
        rows.append(
            {
                **base,
                **side,
                "kick_number": n,
                "player": kick["name"],
                "is_scored": "score" in kick,
                "team1_shootout_score": score[0],
                "team2_shootout_score": score[1],
                **_squad_ref(kick["name"], squads[side["team"]]),
            }
        )
    return rows


def _match(match: Row, base: Row, sides: list[Row], goals: list[Row]) -> Row:
    raw = match["score"]
    score = raw if isinstance(raw, list) else raw.get("et") or raw["ft"]
    kicks = raw.get("p") if isinstance(raw, dict) else None
    kickoff, offset = match["time"].split()
    stadium, city = match["ground"].rsplit(", ", 1)
    stage, group = _stage(match["round"])

    def scored_by(last_period: int) -> list[int]:
        return [sum(g["team_id"] == s["team_id"] and g["period"] <= last_period for g in goals) for s in sides]

    half, ninety = scored_by(1), scored_by(2)
    if isinstance(raw, dict) and "ht" in raw and (raw["ht"], raw["ft"]) != (half, ninety):
        raise SystemExit(f"{base['date']} {sides[0]['team']}: goal minutes give {half} {ninety}, the source {raw}")
    if scored_by(4) != score:
        raise SystemExit(f"{base['date']} {sides[0]['team']}: goals add up to {scored_by(4)}, not {score}")
    lead = (kicks or score)[0] - (kicks or score)[1]
    winner = sides[0] if lead > 0 else sides[1] if lead < 0 else {"team": None, "team_id": None}
    local = dt.datetime.fromisoformat(f"{match['date']}T{kickoff}")
    row = {
        **base,
        "kickoff_utc": (local - dt.timedelta(hours=float(offset.removeprefix("UTC")))).replace(tzinfo=dt.timezone.utc),
        "kickoff_local": kickoff,
        "utc_offset": offset,
        "round": match["round"],
        "stage": stage,
        "group": group,
        "is_extra_time": _has_extra_time(match),
        "is_shootout": kicks is not None,
        "winner_id": winner["team_id"],
        "winner": winner["team"],
        "stadium": stadium,
        "city": city,
        "attendance": match.get("attendance"),
    }
    for i, side in enumerate(sides):
        n = f"team{i + 1}"
        row |= {n: side["team"], f"{n}_id": side["team_id"], f"{n}_score": score[i]}
        row |= {f"{n}_score_halftime": half[i], f"{n}_score_90": ninety[i]}
        row[f"{n}_shootout_score"] = kicks[i] if kicks else None
    return row


# ---- the whole build -------------------------------------------------------------------------------------------------


def build_season(season: int, read: Reader) -> dict[str, list[Row]]:
    """Every table's rows for one tournament."""
    rows: dict[str, list[Row]] = {t: [] for t in SCHEMAS}
    folder = f"{season}--{HOSTS[season]}"
    matches = json.loads(read("json", f"{season}/worldcup-full.json"))["matches"]
    events = espn_events(json.loads(read("espn", str(season))))
    squads = parse_squads(season, read("text", f"more/{season}_squads.txt"))
    if season == 2026:
        add_clubs(squads, parse_clubs(season, read("json", "2026/worldcup.squads.json")))
    elif season not in (2018, 2022):  # the source has no club list for these two
        add_clubs(squads, parse_clubs(season, read("text", f"{folder}/squads.txt")))
    listed = parse_stadiums(season, read("text", f"{folder}/stadiums.csv"))
    cards = parse_cards(read("text", f"more/{season}_full.txt"), [m[t] for m in matches for t in ("team1", "team2")])
    team_ids: dict[str, int] = {}
    grounds: Counter[tuple[str, str]] = Counter()
    for number, m in enumerate(matches):
        game_id, *ids = espn_match(m, events)
        base = {"game_id": game_id, "season": season, "date": dt.date.fromisoformat(m["date"])}
        sides = [{"team_id": ids[0], "team": m["team1"]}, {"team_id": ids[1], "team": m["team2"]}]
        team_ids |= {s["team"]: s["team_id"] for s in sides}
        goals = _goals(m, base, sides, squads)
        match = _match(m, base, sides, goals)
        grounds[(match["stadium"], match["city"])] += 1
        rows["matches"].append(match)
        rows["goals"] += goals
        rows["shootouts"] += _shootout(m, base, sides, squads)
        for i, side in enumerate(sides):
            rows["lineups"] += _lineup(m["lineup"][i], base, side, squads[side["team"]], _has_extra_time(m))
            for name, card, text in cards[2 * number + i]:
                at, extra = clock(text, season, name)
                ref = _squad_ref(name, squads[side["team"]])
                booking = {"player": name, "minute": at, "stoppage_minute": extra, "card": CARDS[card]}
                rows["bookings"].append({**base, **side, **booking, **ref})
        for n, r in enumerate(m["referees"], 1):
            rows["referees"].append({**base, "official_number": n, "official": r["name"], "country_code": r["country"]})
    if set(team_ids) != set(squads):
        raise SystemExit(f"{season}: teams with a squad or matches but not both: {set(team_ids) ^ set(squads)}")
    rows["squads"] = [{**p, "team_id": team_ids[t]} for t, squad in squads.items() for p in squad]
    for (stadium, city), n in sorted(grounds.items()):
        row = {"season": season, "stadium": stadium, "city": city, "matches": n}
        rows["stadiums"].append({**row, **stadium_row(season, stadium, city, listed)})
    return rows


def build_tables(read: Reader, seasons: list[int] | None = None) -> dict[str, pl.DataFrame]:
    """The eight tables, checked."""
    rows: dict[str, list[Row]] = {t: [] for t in SCHEMAS}
    for season in seasons or list(HOSTS):
        for table, new in build_season(season, read).items():
            rows[table] += new
    tables = {
        t: pl.DataFrame([{c: r[c] for c in SCHEMAS[t]} for r in rows[t]], schema=SCHEMAS[t], orient="row")
        for t in SCHEMAS
    }
    check(tables)
    return tables


def check(tables: dict[str, pl.DataFrame]) -> None:
    """Refuse a build that breaks a rule every World Cup file must keep."""
    m, goals, lineups, kicks = (tables[t] for t in ("matches", "goals", "lineups", "shootouts"))

    def need(ok: bool, what: str) -> None:
        if not ok:
            raise SystemExit(f"check failed: {what}")

    played = dict(m.group_by("season").len().iter_rows())
    need(played == {s: MATCHES_PER_SEASON[s] for s in played}, f"matches per tournament {played}")
    need(m["game_id"].n_unique() == m.height, "one ESPN event per match")
    for table, key in {
        "goals": ["game_id", "goal_number"],
        "lineups": ["game_id", "team_id", "player"],
        "shootouts": ["game_id", "kick_number"],
        "referees": ["game_id", "official_number"],
        "squads": ["season", "team_id", "player", "shirt_number", "birth_date"],
        "stadiums": ["season", "stadium", "city"],
    }.items():
        need(not tables[table].select(key).is_duplicated().any(), f"{table} has one row per {key}")
        need(tables[table].select(key[:3]).drop_nulls().height == tables[table].height, f"{table} key is never null")
    finals = dict(m.filter(pl.col("stage") == "final").group_by("season").len().iter_rows())
    need(finals == {s: 1 for s in played if s != 1950}, f"one final per tournament but 1950 {finals}")
    need(m.filter(pl.col("is_shootout") == True)["winner_id"].null_count() == 0, "every shootout has a winner")
    knockout = ["round_of_32", "round_of_16", "quarterfinal", "semifinal", "third_place", "final"]
    level = m.filter(pl.col("stage").is_in(knockout) & pl.col("winner_id").is_null())
    need(set(level["season"]) <= {1934, 1938}, "only the 1934 and 1938 replays leave a knockout match level")
    for i in (1, 2):
        side = m.select("game_id", pl.col(f"team{i}_id").alias("team_id"), pl.col(f"team{i}_shootout_score").alias("n"))
        scored = kicks.filter(pl.col("is_scored") == True).group_by("game_id", "team_id").len()
        off = side.filter(pl.col("n") > 0).join(scored, on=["game_id", "team_id"], how="left")
        need(off.filter(pl.col("n") != pl.col("len").fill_null(0)).is_empty(), "scored kicks add up to the shootout")
    need(set(m.filter(pl.col("is_shootout") == True)["game_id"]) == set(kicks["game_id"]), "kicks for every shootout")
    once = tables["bookings"].group_by("game_id", "team_id", "player").agg(pl.col("card").sort())
    extra = once.filter(pl.col("card").list.len() > 1)["card"].to_list()
    need(
        all(c in (["second_yellow", "yellow"], ["red", "yellow"]) for c in extra),
        "two cards are a yellow and a dismissal",
    )
    sent = set(once.filter(pl.col("card").list.contains("second_yellow"))["card"].list.len())
    need(sent <= {2}, "every second yellow has a first")
    linked = lineups.filter(pl.col("squad_name").is_not_null())
    twice = linked.select("game_id", "team_id", "squad_name", "birth_date").is_duplicated()
    need(not twice.any(), f"no squad player is two people in one match {linked.filter(twice)['player'].to_list()}")
    loose = {(r[0], r[1]) for r in lineups.filter(pl.col("squad_name").is_null()).select("season", "player").rows()}
    need(loose <= {(2010, "PAK Nam Chol")}, f"every lineup name but the two PAK Nam Chol links to a squad {loose}")
    order = lineups.filter(pl.col("on_minute") > pl.col("off_minute"))
    need(order.is_empty(), "nobody goes off before coming on")
    need(goals.filter(pl.col("minute") > 120).is_empty(), "no goal after the 120th minute")


README = """# soccer_world_cup

Every men's World Cup match, 1930 to 2026: {matches:,} matches in eight tables, read by sportsdataverse-py's
`load_soccer_world_cup_*`.

- Sources: https://github.com/openfootball/worldcup.json at {json_commit} and
  https://github.com/openfootball/worldcup at {text_commit}
- License: CC0 1.0 Universal (public domain dedication), the license both sources publish under.
- `game_id` and `team_id` are ESPN's ids. Nothing else comes from ESPN.
- Known gaps in the source: South Korea's lineup against Turkey in 1954 has 10 starters; Pierre Littbarski has no lineup
  row against Colombia in 1990; Josip Simunic (Croatia v Australia, 2006) has one yellow, not his three and the
  dismissal; up to 1990 some dismissals for a second yellow read as red; about a third of 1994 substitution minutes run
  a minute or two low; attendance starts in 2018, stadium capacity and coordinates in 2014.
- Built: {built} (UTC) with `tools/build_soccer_world_cup.py` in sportsdataverse-py.

| file | rows | sha256 |
|---|---|---|
{rows}
"""


def write(tables: dict[str, pl.DataFrame], out: Path) -> list[Path]:
    """Write the parquet files, ``SHA256SUMS`` and ``README.md``."""
    out.mkdir(parents=True, exist_ok=True)
    files, sums, rows = [], [], []
    for table, df in tables.items():
        path = out / f"{table}.parquet"
        df.write_parquet(path)
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        files.append(path)
        sums.append(f"{digest}  {path.name}")
        rows.append(f"| {path.name} | {df.height:,} | `{digest}` |")
        print(f"{path.name}: {df.height:,} rows, {digest}")
    (out / "SHA256SUMS").write_text("\n".join(sums) + "\n", encoding="utf-8", newline="\n")
    readme = README.format(
        matches=tables["matches"].height,
        json_commit=JSON_COMMIT,
        text_commit=TEXT_COMMIT,
        built=dt.datetime.now(dt.timezone.utc).date().isoformat(),
        rows="\n".join(rows),
    )
    (out / "README.md").write_text(readme, encoding="utf-8", newline="\n")
    return [*files, out / "SHA256SUMS", out / "README.md"]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--cache", type=Path, help="keep the source files here and read them back on the next run")
    ap.add_argument("--upload", action="store_true", help=f"upload to the {TAG} release (created if absent)")
    args = ap.parse_args(argv)
    files = write(build_tables(http_reader(args.cache)), args.out)
    if args.upload:
        import subprocess

        from sportsdataverse.release import _gh_env, _invoke_gh, sportsdataverse_upload

        repo = "sportsdataverse/sportsdataverse-data"
        view = subprocess.run(["gh", "release", "view", TAG, "-R", repo], capture_output=True, text=True, env=_gh_env())
        if view.returncode and "not found" not in view.stderr.lower():
            raise SystemExit(f"gh release view {TAG} failed: {view.stderr.strip()}")  # auth or network, not absence
        if view.returncode:
            notes = "Men's World Cup matches, 1930 to 2026, from openfootball (CC0 1.0). See README.md."
            _invoke_gh(["release", "create", TAG, "-R", repo, "--title", TAG, "--notes", notes])
        sportsdataverse_upload(files, TAG, pkg_function="sportsdataverse.soccer.load_soccer_world_cup_*()")
    return 0


if __name__ == "__main__":
    sys.exit(main())
