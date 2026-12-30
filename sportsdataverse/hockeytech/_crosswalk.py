"""One id per hockey player across the NHL and the HockeyTech leagues, and how many players each pair of leagues shares.

The leagues number their players separately, so a skater who went from the OHL to the AHL to the NHL has three ids. They
are matched on name, birth date and the seasons played. Many of these players are minors: birth dates are read,
used and dropped inside :func:`hockey_player_crosswalk`, and no column it returns holds one.

``tools/measure_hockey_crosswalk.py`` scores each matching step on hometowns, which the matching does not use;
docs/docs/architecture/hockey-player-crosswalk.md has the numbers.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator
from datetime import date, datetime
from difflib import SequenceMatcher
from typing import Any, NamedTuple

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse._common_crosswalk_basketball import normalize_name
from sportsdataverse.hockeytech import _client
from sportsdataverse.hockeytech._leagues import LEAGUES, SPECIAL_EVENT_SEASON_RE
from sportsdataverse.hockeytech._parsers import TWO_YEAR_NAME_RE, parse_seasons
from sportsdataverse.nhl.nhl_stats_rest import nhl_stats_rest_goalie_report, nhl_stats_rest_skater_report

#: First names that are the same name. A shortened form ("Matt", "Matthew") needs no entry.
NICKNAMES = (
    "alexander alexandre alex sasha aleksandr alexandr oleksandr",
    "andrew andy drew",
    "anthony tony",
    "charles charlie chuck",
    "christopher chris kristopher kris",
    "cody kody",
    "daniel danny",
    "david dave davey",
    "dmitri dmitry dimitri",
    "edward eddie ted",
    "eric erik erick",
    "evgeny evgeni yevgeni yevgeny evgenii",
    "frederick frederic fredrik fred freddy freddie",
    "gabriel gabe",
    "geoffrey geoff jeffrey jeff",
    "henry hank",
    "ilya ilia",
    "jacob jake jakob",
    "james jim jimmy jamie",
    "john johnny jack jon",
    "jonathan johnathan jonathon jon john",
    "joseph joe joey",
    "lukas lucas",
    "marc mark",
    "matthew mathew matt",
    "maxim maxime maksim max",
    "michael mike mikey",
    "nathan nathaniel nate",
    "nicholas nicolas nikolas nick nico",
    "nikolai nikolay",
    "patrick pat paddy",
    "philip phillip philippe phil",
    "richard rick ricky dick",
    "robert rob bob bobby robbie",
    "sean shawn shaun",
    "stephen steven steve stephane",
    "theodore theo teddy ted",
    "thomas tom tommy",
    "timothy tim timmy",
    "tyler ty",
    "tyrell ty",
    "vladimir vlad",
    "william will bill billy",
    "yegor egor",
    "zachary zach zack zac zak zachery",
)
_NICKNAMES: dict[str, frozenset[int]] = {
    name: frozenset(i for i, group in enumerate(NICKNAMES) if name in group.split())
    for name in {n for group in NICKNAMES for n in group.split()}
}

#: How a row was matched, strictest first.
STEPS = ("name and birth date", "first name differs", "last name differs", "birth date differs")

#: Seasons between two records whose birth dates differ by a slip, at most.
MAX_GAP = 2

#: Leagues that are not junior ones.
OPEN_AGE = ("nhl", "pwhl", "ahl", "echl", "sphl")
#: The year a season ends in minus the birth year, lowest and highest believed. In 16 junior feeds, 2009-10 to 2025-26,
#: over 99% of the birth dates give 16 to 21; one OJHL date in ten gives anything from 12 to 25.
JUNIOR_AGES, OPEN_AGES = (16, 21), (17, 50)

_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "hockey_id": pl.String,
    "league": pl.String,
    "season": pl.Int64,
    "player_id": pl.Int64,
    "player_name": pl.String,
    "position": pl.String,
    "team": pl.String,
    "games": pl.Int64,
    "goals": pl.Int64,
    "assists": pl.Int64,
    "leagues": pl.Int64,
    "matched_on": pl.String,
}
_PLAYERS = {k: v for k, v in _SCHEMA.items() if k not in ("hockey_id", "leagues", "matched_on")} | {
    "first": pl.String,
    "last": pl.String,
    "shoots": pl.String,
    "hometown": pl.String,
    "birth_date": pl.Date,
}


class _Player(NamedTuple):
    """One id of one league."""

    league: str
    player_id: int
    first: str
    last: str
    shoots: str
    goalie: bool
    born: date | None
    seasons: frozenset[int]


#: Letters that accent folding leaves out: one feed writes "Søgaard", another "Sogaard".
_LETTERS = str.maketrans({"ø": "o", "Ø": "O", "ł": "l", "Ł": "L", "đ": "d", "Đ": "D", "æ": "ae", "Æ": "Ae", "ß": "ss"})


def _clean(name: str | None) -> str:
    """Letters only: "J.J." is "jj", a "(AP)" or "*" beside the name goes, accents are folded."""
    return normalize_name(re.sub(r"\(.*?\)|[.*\"]", "", (name or "").translate(_LETTERS)))


def _birth_date(text: str | None) -> date | None:
    """The feeds write ``2004-05-13`` or ``May 13, 2004``; anything else is no birth date."""
    if not isinstance(text, str) or not text.strip():
        return None
    value = " ".join(text.split())
    pattern = "%Y-%m-%d" if "-" in value else "%b %d, %Y"
    try:
        return datetime.strptime(value, pattern).date()
    except ValueError:
        return None


def _int(value: object) -> int | None:
    text = str(value if value is not None else "").strip()
    return int(text) if re.fullmatch(r"-?\d+", text) else None


def _hockeytech_players(league: str, seasons: Iterable[int]) -> list[dict[str, Any]]:
    """Everyone who played a regular season of ``league``, goalies too: one request a season."""
    listed = parse_seasons(_client.hockeytech_api(league, "modulekit", "seasons"))
    if listed.is_empty():
        return []
    name = pl.col("season_name").fill_null("")
    wanted = listed.filter(
        (pl.col("game_type_label") == "regular")
        & pl.col("season_yr").is_in(list(seasons))
        & ~name.str.contains(SPECIAL_EVENT_SEASON_RE)
    ).with_columns(spans=name.str.contains(TWO_YEAR_NAME_RE))
    # A cup named after one year ("2014 Sutherland Cup") is not the season, unless the league lists nothing else.
    wanted = wanted.filter(pl.col("spans") | ~pl.col("spans").any().over("season_yr"))
    rows = []
    for season_id, season in wanted.select("season_id", "season_yr").iter_rows():
        answer = _client.hockeytech_api(
            league,
            "modulekit",
            "statviewtype",
            {"type": "topscorers", "season_id": season_id, "first": 0, "limit": 5_000},
        )
        kit = answer.get("SiteKit") if isinstance(answer, dict) else None
        for player in (kit or {}).get("Statviewtype") or []:
            if not isinstance(player, dict) or _int(player.get("player_id")) is None:
                continue
            rows.append(
                {
                    "league": league,
                    "season": season,
                    "player_id": _int(player.get("player_id")),
                    "player_name": f"{player.get('first_name') or ''} {player.get('last_name') or ''}".strip(),
                    "position": player.get("position") or None,
                    "team": player.get("team_name") or None,
                    **{new: _int(player.get(old)) for new, old in _COUNTS.items()},
                    "first": _clean(player.get("first_name")),
                    "last": _clean(player.get("last_name")),
                    "shoots": str(player.get("shoots") or "")[:1],
                    "hometown": _clean((player.get("hometown") or "").partition(",")[0]) or None,
                    "birth_date": _birth_date(player.get("birthdate")),
                }
            )
    return rows


_COUNTS = {"games": "games_played", "goals": "goals", "assists": "assists"}


def _nhl_players(seasons: Iterable[int]) -> list[dict[str, Any]]:
    """Everyone who played an NHL regular season, from the league's bios report, 100 a request."""
    rows = []
    for season in seasons:
        for report, kind in ((nhl_stats_rest_skater_report, "skater"), (nhl_stats_rest_goalie_report, "goalie")):
            start = 0
            while True:
                # The host answers 400 (CANONICAL_ORDER) unless the parameters come in this order.
                page = report(
                    report="bios",
                    isAggregate="true",
                    isGame="false",
                    start=start,
                    limit=100,
                    sort='[{"property":"playerId","direction":"ASC"}]',
                    cayenneExp=f"gameTypeId=2 and seasonId<={season - 1}{season} and seasonId>={season - 1}{season}",
                )
                for player in page.iter_rows(named=True):
                    full, last = player[f"{kind}_full_name"], player["last_name"]
                    rows.append(
                        {
                            "league": "nhl",
                            "season": season,
                            "player_id": player["player_id"],
                            "player_name": full,
                            "position": player.get("position_code") or "G",
                            "team": None,
                            **{new: player.get(old) for new, old in _COUNTS.items()},
                            "first": _clean(full.removesuffix(last)),
                            "last": _clean(last),
                            "shoots": str(player.get("shoots_catches") or "")[:1],
                            "hometown": None,  # the report has the birthplace, which is another thing
                            "birth_date": _birth_date(player["birth_date"]),
                        }
                    )
                start += 100
                if page.height < 100:
                    break
    return rows


def _same_first(a: str, b: str) -> bool:
    """Whether two first names are the same name: one shortens the other, initials, a nickname, or one letter apart."""
    letters = ["".join(part[0] for part in name.split()) for name in (a, b)]
    a, b = a.replace(" ", ""), b.replace(" ", "")
    if min(len(a), len(b)) > 1 and (a == letters[1] or b == letters[0]):  # "J-F" and "Jean-Francois"
        return True
    if min(len(a), len(b)) >= 3 and (a.startswith(b) or b.startswith(a)):
        return True
    if _NICKNAMES.get(a, frozenset()) & _NICKNAMES.get(b, frozenset()):
        return True
    return a[:1] == b[:1] and SequenceMatcher(None, a, b).ratio() >= 0.8


def _same_last(a: str, b: str) -> bool:
    """Whether two last names are the same name: one part of the other ("Smith-Jones", "Smith"), or a slip."""
    if {part for part in a.split() if len(part) > 3} & set(b.split()):  # not on a "van" or a "de"
        return True
    return SequenceMatcher(None, a.replace(" ", ""), b.replace(" ", "")).ratio() >= 0.85


def _date_slip(a: date, b: date) -> bool:
    """Whether two birth dates look like one typed wrong: one of year, month and day differs, or two are swapped."""
    if (a.year, a.month, a.day) == (b.year, b.day, b.month):
        return True
    return (a.year == b.year) + (a.month == b.month) + (a.day == b.day) == 2


def _first_differs(a: _Player, b: _Player) -> bool:
    """The same last name, and a first name that can be the same."""
    return a.last.replace(" ", "") == b.last.replace(" ", "") and _same_first(a.first, b.first)


def _last_differs(a: _Player, b: _Player) -> bool:
    """The same first name, and a last name that can be the same."""
    return bool(a.first) and a.first.replace(" ", "") == b.first.replace(" ", "") and _same_last(a.last, b.last)


def _date_differs(a: _Player, b: _Player) -> bool:
    """A birth date that looks mistyped, when position, shooting side and seasons agree."""
    if a.born is None or b.born is None or a.goalie != b.goalie or (a.shoots and b.shoots and a.shoots != b.shoots):
        return False
    gap = max(min(a.seasons) - max(b.seasons), min(b.seasons) - max(a.seasons))
    return gap <= MAX_GAP and _date_slip(a.born, b.born)


class _Groups:
    """Players joined into people; ``root`` of two players is equal when they are one person."""

    def __init__(self, players: list[_Player]) -> None:
        self.players = players
        self.parent = list(range(len(players)))
        self.members = {i: [i] for i in self.parent}
        self.step = [""] * len(players)
        self.links: list[tuple[str, list[int], list[int]]] = []

    def root(self, i: int) -> int:
        while self.parent[i] != i:
            self.parent[i] = self.parent[self.parent[i]]
            i = self.parent[i]
        return i

    def join(self, a: int, b: int, step: str) -> None:
        a, b = self.root(a), self.root(b)
        if a == b:
            return
        self.links.append((step, list(self.members[a]), list(self.members[b])))
        # the looser step is recorded on the smaller side: the records that needed it
        if len(self.members[a]) < len(self.members[b]):
            a, b = b, a
        for i in self.members[b]:
            self.step[i] = step
        if len(self.members[a]) == 1 and not self.step[a]:
            self.step[a] = step
        self.parent[b] = a
        self.members[a] += self.members.pop(b)

    def clash(self, a: int, b: int) -> bool:
        """Whether the two played one season of one league under different ids, as two people would."""
        played = {(self.players[i].league, s) for i in self.members[a] for s in self.players[i].seasons}
        return any((self.players[i].league, s) in played for i in self.members[b] for s in self.players[i].seasons)


def _pairs(
    groups: _Groups, block: Iterable[list[int]], same: Callable[[_Player, _Player], bool]
) -> Iterator[tuple[int, int]]:
    """Pairs of people in one block that ``same`` accepts, when each is the other's only candidate."""
    for members in block:
        roots = sorted({groups.root(i) for i in members})
        found: dict[int, set[int]] = defaultdict(set)
        by_root: dict[int, list[int]] = defaultdict(list)
        for i in members:
            by_root[groups.root(i)].append(i)
        for n, a in enumerate(roots):
            for b in roots[n + 1 :]:
                if any(same(groups.players[i], groups.players[j]) for i in by_root[a] for j in by_root[b]):
                    found[a].add(b)
                    found[b].add(a)
        for a, others in found.items():
            if len(others) == 1:
                (b,) = others
                if a < b and found[b] == {a} and not groups.clash(a, b):
                    yield a, b


def _match(players: list[_Player]) -> _Groups:
    """Join the players of all leagues into people, strictest step first."""
    groups = _Groups(players)
    exact: dict[tuple[str, date], list[int]] = defaultdict(list)
    born: dict[date, list[int]] = defaultdict(list)
    named: dict[str, list[int]] = defaultdict(list)
    for i, p in enumerate(players):
        name = (p.first + p.last).replace(" ", "")
        if p.born is None or not name:
            continue
        exact[name, p.born].append(i)
        born[p.born].append(i)
        named[name].append(i)
    for members in exact.values():
        for i in members[1:]:
            groups.join(members[0], i, STEPS[0])

    for step, block, same in (
        (STEPS[1], born, _first_differs),
        (STEPS[2], born, _last_differs),
        (STEPS[3], named, _date_differs),
    ):
        for a, b in list(_pairs(groups, block.values(), same)):
            groups.join(a, b, step)
    return groups


def _agreed_birth_date() -> pl.Expr:
    """Only consistent non-missing dates can anchor an identity across leagues."""
    dates = pl.col("birth_date").drop_nulls()
    return pl.when(dates.n_unique() == 1).then(dates.first())


def _players(rows: pl.DataFrame) -> list[_Player]:
    """One :class:`_Player` per league and id, named as in the latest season."""
    ids = (
        rows.sort("season")
        .group_by("league", "player_id", maintain_order=True)
        .agg(
            pl.col("first", "last").last(),
            pl.col("shoots").last().fill_null(""),
            goalie=(pl.col("position") == "G").mean().fill_null(0) > 0.5,
            born=_agreed_birth_date(),
            seasons=pl.col("season").unique(),
        )
        .sort("league", "player_id")
    )
    # A date that makes a junior 26, or 12, is a typing error or somebody else's: no date is better than that one.
    first, last = (pl.col("seasons").list.min(), pl.col("seasons").list.max())
    likely = pl.any_horizontal(
        kind & (first - pl.col("born").dt.year() >= low) & (last - pl.col("born").dt.year() <= high)
        for kind, (low, high) in (
            (pl.col("league").is_in(OPEN_AGE), OPEN_AGES),
            (~pl.col("league").is_in(OPEN_AGE), JUNIOR_AGES),
        )
    )
    ids = ids.with_columns(born=pl.when(likely).then(pl.col("born")))
    return [_Player(**{**row, "seasons": frozenset(row["seasons"])}) for row in ids.iter_rows(named=True)]


def read_players(seasons: Iterable[int], leagues: Iterable[str]) -> pl.DataFrame:
    """One row per league, season and player, birth date included: never write this frame anywhere."""
    years = list(seasons)
    rows: list[dict[str, Any]] = []
    for league in leagues:
        rows += _nhl_players(years) if league == "nhl" else _hockeytech_players(league, years)
    keys = ["league", "season", "player_id"]
    counts = list(_COUNTS)
    # The BCHL lists its British Columbia and Alberta halves of 2023-24 as two seasons: one row for who played in both.
    return (
        pl.DataFrame(rows, schema=_PLAYERS)
        # Conflicts inside a split season must not be hidden by the season aggregation.
        .with_columns(
            pl.when(pl.col("birth_date").drop_nulls().n_unique().over("league", "player_id") <= 1)
            .then(pl.col("birth_date"))
            .alias("birth_date")
        )
        .group_by(keys, maintain_order=True)
        .agg(
            pl.all().exclude(*keys, *counts).drop_nulls().last(),
            # a sum of nothing but nulls (an NHL goalie's goals) is null, not 0
            *(pl.when(pl.col(count).count() > 0).then(pl.col(count).sum()).alias(count) for count in counts),
        )
        .select(*_PLAYERS)
    )


def match_players(rows: pl.DataFrame) -> pl.DataFrame:
    """The crosswalk of ``rows`` (``_PLAYERS`` columns, one per league, season and player), without the birth dates."""
    players = _players(rows)
    groups = _match(players)
    order = {league: n for n, league in enumerate(("nhl", *LEAGUES))}
    keys = []
    for members in groups.members.values():
        first = min((players[i] for i in members), key=lambda p: (order.get(p.league, 99), p.league, p.player_id))
        leagues = len({players[i].league for i in members})
        for i in members:
            step = groups.step[i] if len(members) > 1 else None
            keys.append((f"{first.league}:{first.player_id}", players[i].league, players[i].player_id, leagues, step))
    ids = pl.DataFrame(
        keys,
        schema={c: _SCHEMA[c] for c in ("hockey_id", "league", "player_id", "leagues", "matched_on")},
        orient="row",
    )
    return (
        rows.join(ids, on=["league", "player_id"])
        .select(pl.col(c).cast(t) for c, t in _SCHEMA.items())
        .sort("hockey_id", "season", "league", "player_id")
    )


def hockey_player_crosswalk(
    seasons: int | Iterable[int], leagues: Iterable[str] | None = None, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Match hockey players across the NHL and the HockeyTech leagues, by name, birth date and season.

    Everyone who played a regular season of the leagues asked for is read and matched: first on the same name and birth
    date; then on the same birth date with a nickname or a spelling slip in one of the names; then on the same name with
    a birth date that looks mistyped, when position, shooting side and seasons agree. The looser steps join two people
    only when neither has another candidate and they never played one season of one league under two ids. Someone with
    no birth date in a feed is not matched.

    Many of these players are minors. Birth dates are used while the function runs and are not returned.

    The HockeyTech feeds take one request a league and season, the NHL about twelve a season. Ask for all the seasons
    you need at once: ``hockey_id`` depends on the leagues and seasons read, so two calls can name a person differently.

    Args:
        seasons: Season or seasons to read, as the year they end in (2026 is 2025-26).
        leagues: League codes: ``"nhl"`` and the codes of ``hockeytech.LEAGUES`` (``"ahl"``, ``"ohl"``, ...). All of
            them when not given.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per league, season and player.

        |col_name     |type   |description                                                                       |
        |:------------|:------|:---------------------------------------------------------------------------------|
        |hockey_id    |String |The person: the NHL id if there is one (``nhl:8478402``), else the first league's. |
        |league       |String |League code.                                                                      |
        |season       |Int64  |Season, as the year it ends in.                                                   |
        |player_id    |Int64  |Player id in that league.                                                         |
        |player_name  |String |Name in that league's feed.                                                       |
        |position     |String |Position in that league's feed.                                                   |
        |team         |String |Team in the HockeyTech feeds, the latest that season; null for the NHL.           |
        |games        |Int64  |Regular-season games played.                                                      |
        |goals        |Int64  |Goals.                                                                            |
        |assists      |Int64  |Assists.                                                                          |
        |leagues      |Int64  |Leagues this person was found in.                                                 |
        |matched_on   |String |The step that matched this id to the person's others; null when there is no other. |

    Raises:
        ValueError: a league code is unknown, or no season was asked for.
        AssetFetchError: a feed failed. Nothing is returned, because a missing league would look like no overlap.
        NoDataError: a feed answered 404.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.hockeytech import hockey_player_crosswalk
            players = hockey_player_crosswalk(range(2024, 2027), leagues=["nhl", "ahl", "echl"])
            print(players.filter(pl.col("leagues") == 3).head())

        Players two leagues share::

            from sportsdataverse.hockeytech import hockey_league_overlap
            hockey_league_overlap(players)

        See Also:
            * `fastRhockey`_ -- the R package for NHL, PWHL and minor-league hockey data

        .. _fastRhockey: https://fastRhockey.sportsdataverse.org
    """
    years = sorted({seasons} if isinstance(seasons, int) else set(seasons))
    codes = list(dict.fromkeys(("nhl", *LEAGUES) if leagues is None else leagues))
    unknown = sorted(set(codes) - {"nhl", *LEAGUES})
    if unknown:
        raise ValueError(f"unknown league {', '.join(unknown)}; expected 'nhl' or one of {sorted(LEAGUES)}")
    if not years:
        raise ValueError("give at least one season")
    crosswalk = match_players(read_players(years, codes))
    return _as_pandas(crosswalk) if return_as_pandas else crosswalk


def hockey_league_overlap(
    crosswalk: pl.DataFrame, *, min_games: int = 1, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Count the players each pair of leagues shares, and how many moved between them a season apart.

    A league translation is fitted on players who played in both leagues close together, so ``linked`` says which pairs
    can be compared directly and which need a league between them.

    Args:
        crosswalk: What :func:`hockey_player_crosswalk` returned, as polars.
        min_games: Count a player's season in a league only from this many games.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per pair of leagues with a player in common, most ``linked`` first.

        |col_name     |type   |description                                                                |
        |:------------|:------|:--------------------------------------------------------------------------|
        |league_a     |String |The pair's first league code, in alphabetical order.                       |
        |league_b     |String |The second.                                                                |
        |players      |Int64  |Players found in both, however far apart.                                  |
        |same_season  |Int64  |Players with a season in both at once.                                     |
        |a_then_b     |Int64  |Players in ``league_a`` one season and ``league_b`` the next.              |
        |b_then_a     |Int64  |Players in ``league_b`` one season and ``league_a`` the next.              |
        |linked       |Int64  |Players counted in any of the last three, once each.                       |

    Example:
        Quick start::

            from sportsdataverse.hockeytech import hockey_league_overlap, hockey_player_crosswalk
            players = hockey_player_crosswalk([2025, 2026], leagues=["ahl", "echl", "sphl"])
            print(hockey_league_overlap(players, min_games=10))

        See Also:
            * :func:`hockey_player_crosswalk` -- the matched players this counts
    """
    played = crosswalk.filter(pl.col("games") >= min_games).select("hockey_id", "league", "season").unique()
    pairs = played.join(played, on="hockey_id", suffix="_b").filter(pl.col("league") < pl.col("league_b"))
    gap = pl.col("season_b") - pl.col("season")

    def people(rows: pl.Expr) -> pl.Expr:
        return pl.col("hockey_id").filter(rows).n_unique().cast(pl.Int64)

    overlap = (
        pairs.group_by(league_a="league", league_b="league_b")
        .agg(
            players=people(pl.lit(True)),
            same_season=people(gap == 0),
            a_then_b=people(gap == 1),
            b_then_a=people(gap == -1),
            linked=people(gap.abs() <= 1),
        )
        .sort(["linked", "players", "league_a", "league_b"], descending=[True, True, False, False])
    )
    return _as_pandas(overlap) if return_as_pandas else overlap
