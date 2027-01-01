"""One lasting id per college player, across seasons and schools.

stats.ncaa.org gives every player a new ``player_id`` each season, so nothing in the ``ncaa_{mbb,wbb}_*`` releases
says that two seasons belong to one person. :func:`link_player_careers` joins the roster rows of every season into
careers. It works down a list of evidence, strongest first, and a link is only made when the two careers it would
join never sit on two rosters in one season:

1. ``listed twice``: one name entered twice on one team's roster.
2. ``espn id``: the same ESPN athlete id, which ESPN keeps from school to school, and the same name.
3. ``same school``: the same name at the same school up to three seasons apart.
4. ``espn id, new name``: the same ESPN id under another name (a marriage, a nickname, a typo).
5. ``hometown``: the same name at two schools whose rosters give the same hometown or high school (2022 on).
6. ``other id``: the same id at another provider (Yahoo, Fox) and one name, for players ESPN gave two ids.
7. ``rare name``: a name that only two schools ever list, same height, a class that fits, and at least one side
   without an ESPN id.
8. ``respelled``: two spellings of one name at one school, or from one hometown and high school.

What is left unlinked starts a career of its own. Pairs that fit a name but not the evidence are returned by
:func:`possible_career_links`, so nobody has to guess what was left out.
"""

from __future__ import annotations

from collections import defaultdict
from difflib import SequenceMatcher

import polars as pl

from sportsdataverse.mbb.mbb_ncaa_rapm_input import TEAM_PSEUDO_PLAYER, normalize_player_key

__all__ = ["link_player_careers", "possible_career_links"]

#: How many seasons apart two rows of one career may be, by evidence.
ESPN_GAP, SCHOOL_GAP, HOMETOWN_GAP, NAME_GAP = 5, 3, 4, 2
#: Heights that differ by more than this are two people, unless an id says otherwise.
HEIGHT_SLACK = 1
#: Similarity (0 to 1) that makes two full names one, and two surnames one beside a matching first name.
NEARLY_SAME, SAME_SPELLING = 0.90, 0.85
_CLASS = {"FR": 1, "SO": 2, "JR": 3, "SR": 4, "GR": 5}
_SUFFIXES = {"JR", "SR", "II", "III", "IV", "V"}
_OTHER_IDS = ("fox_athlete_id", "yahoo_player_id")
_COLUMNS = (
    *_OTHER_IDS,
    "season",
    "player_id",
    "org",
    "key",
    "espn",
    "height",
    "year",
    "town",
    "school",
    "jersey",
    "gp",
)


def _plain(col: str) -> pl.Expr:
    """Letters only, accents dropped; null when none are left."""
    return (pl.col(col).cast(pl.Utf8).str.normalize("NFKD").str.to_lowercase().str.replace_all(r"[^a-z]", "")).replace(
        "", None
    )


def _id(col: str) -> pl.Expr:
    """An id as text. A blank one is no id."""
    return pl.col(col).cast(pl.Utf8).str.strip_chars().replace("", None)


def _as_ids(frame: pl.DataFrame) -> pl.DataFrame:
    """the published aliases, school seasons and player crosswalk under the names used here; anything else as it is."""
    if "source_player_id" in frame.columns:
        return frame.filter(pl.col("source") == "ncaa").select(
            pl.col("valid_from").alias("season"),
            pl.col("source_player_id").alias("player_id"),
            pl.col("athlete_id").alias("espn_athlete_id"),
        )
    if "ncaa_team_id" in frame.columns and "team_id" not in frame.columns:  # its seasons read "2023-24"
        return frame.select(
            pl.col("season").cast(pl.Utf8).str.slice(0, 4).cast(pl.Int64) + 1,
            pl.col("ncaa_team_id").alias("team_id"),
            "ncaa_org_id",
        )
    if "ncaa_player_id" in frame.columns and "player_id" not in frame.columns:
        return frame.rename({"ncaa_player_id": "player_id"})
    return frame


def _rows(
    rosters: pl.DataFrame, espn_ids: pl.DataFrame, schools: pl.DataFrame, other_ids: pl.DataFrame | None
) -> pl.DataFrame:
    """The roster rows with what the rules read, one per ``(season, player_id)``, in a fixed order."""
    espn_ids, schools = _as_ids(espn_ids), _as_ids(schools)
    other_ids = None if other_ids is None else _as_ids(other_ids)
    has = set(rosters.columns)
    text = [pl.lit(None, dtype=pl.Utf8).alias(c) for c in ("hometown", "high_school", "jersey") if c not in has]
    out = (
        rosters.with_columns(*text)
        .select(
            pl.col("season").cast(pl.Int64),
            pl.col("player_id").cast(pl.Utf8),
            pl.col("team_id").cast(pl.Int64),
            pl.col("team").cast(pl.Utf8),
            pl.col("clean_name").cast(pl.Utf8).alias("player"),
            normalize_player_key(pl.col("player").cast(pl.Utf8)).alias("key"),
            pl.col("ht_inches").cast(pl.Int64, strict=False).alias("height"),
            pl.col("class")
            .cast(pl.Utf8)
            .str.to_uppercase()
            .str.slice(0, 2)
            .replace_strict(_CLASS, default=None, return_dtype=pl.Int64)
            .alias("year"),
            pl.col("class").cast(pl.Utf8),
            pl.col("hometown").cast(pl.Utf8).str.split(",").list.first().alias("hometown"),
            pl.col("high_school")
            .cast(pl.Utf8)
            .str.to_lowercase()
            .str.replace_all(r"\b(hs|high|school|academy|prep|the|of|secondary)\b", "")
            .alias("high_school"),
            pl.col("jersey").cast(pl.Utf8).str.strip_chars_start("0"),
            pl.col("gp").cast(pl.Int64, strict=False).fill_null(0),
        )
        .with_columns(_plain("hometown").alias("town"), _plain("high_school").alias("school"))
        .filter((pl.col("key") != TEAM_PSEUDO_PLAYER) & (pl.col("key") != ""))
        .sort("season", "player_id")
        .unique(["season", "player_id"], keep="first", maintain_order=True)
    )
    # Two different ids for one player in one season say nothing; the same row twice is still one id.
    ids = (
        espn_ids.select(pl.col("season").cast(pl.Int64), _id("player_id"), _id("espn_athlete_id"))
        .drop_nulls()
        .unique()
        .unique(["season", "player_id"], keep="none")
    )
    orgs = schools.select(
        pl.col("season").cast(pl.Int64), pl.col("team_id").cast(pl.Int64), pl.col("ncaa_org_id").cast(pl.Int64)
    ).drop_nulls()
    orgs = orgs.sort(orgs.columns).unique(["season", "team_id"], keep="first")
    out = out.join(ids, on=["season", "player_id"], how="left", maintain_order="left").join(
        orgs, on=["season", "team_id"], how="left", maintain_order="left"
    )
    for col in _OTHER_IDS:
        if other_ids is None or col not in other_ids.columns:
            out = out.with_columns(pl.lit(None, dtype=pl.Utf8).alias(col))
            continue
        # An id on two players in one season is a matching error there, so it says nothing that season.
        one = (
            other_ids.select(pl.col("season").cast(pl.Int64), _id("player_id"), _id(col))
            .drop_nulls()
            .unique()
            .filter((pl.len().over("season", "player_id") == 1) & (pl.len().over("season", col) == 1))
        )
        out = out.join(one, on=["season", "player_id"], how="left", maintain_order="left")
    # A team without a school id is its own school: its seasons join on ESPN ids and hometowns only.
    return out.with_columns(
        pl.coalesce("ncaa_org_id", -pl.col("team_id")).alias("org"), pl.col("espn_athlete_id").alias("espn")
    )


class _Careers:
    """Union-find over roster rows that refuses one person on two rosters in a season, or a career that starts over."""

    def __init__(self, rows: list[dict]) -> None:
        self.rows = rows
        self.parent = list(range(len(rows)))
        self.members: dict[int, list[int]] = {i: [i] for i in range(len(rows))}
        self.joins: dict[int, list[tuple[int, str]]] = defaultdict(list)

    def find(self, i: int) -> int:
        while self.parent[i] != i:
            self.parent[i] = self.parent[self.parent[i]]
            i = self.parent[i]
        return i

    def seasons(self, i: int) -> set[int]:
        return {self.rows[m]["season"] for m in self.members[self.find(i)]}

    def join(self, a: int, b: int, how: str, *, same_season: bool = False) -> bool:
        """Join the careers of rows ``a`` and ``b``; ``a`` is the earlier row. False when they can't be one."""
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return True
        if not same_season and (self.seasons(ra) & self.seasons(rb) or self._clash(ra, rb)):
            return False
        keep, drop = min(ra, rb), max(ra, rb)
        self.parent[drop] = keep
        self.members[keep] += self.members.pop(drop)
        self.joins[a].append((b, how))
        self.joins[b].append((a, how))
        return True

    def _clash(self, ra: int, rb: int) -> bool:
        """Where the two careers meet in time, neighbouring rows are plainly two people."""
        line = sorted(self.members[ra] + self.members[rb], key=lambda m: self.rows[m]["season"])
        mine = set(self.members[ra])
        return any(
            (a in mine) != (b in mine) and _two_people(self.rows[a], self.rows[b]) for a, b in zip(line, line[1:])
        )

    def evidence(self) -> dict[int, str]:
        """The join that ties each row to its career's first row, or to a row already tied to it."""
        out: dict[int, str] = {}
        for root in self.members:
            seen, todo = {root}, [root]
            while todo:
                at = todo.pop(0)
                for to, how in self.joins[at]:
                    if to not in seen:
                        seen.add(to)
                        out[to] = how
                        todo.append(to)
        return out


def _groups(rows: list[dict], *cols: str) -> dict[tuple, list[int]]:
    """Row numbers by the values of ``cols``; rows with a null among them are left out."""
    out: dict[tuple, list[int]] = defaultdict(list)
    for i, r in enumerate(rows):
        key = tuple(r[c] for c in cols)
        if None not in key:
            out[key].append(i)
    return out


def _neighbours(rows: list[dict], members: list[int], gap: int) -> list[tuple[int, int]]:
    """``(earlier, later)`` pairs up to ``gap`` seasons apart, the nearest first."""
    pairs = [
        (rows[b]["season"] - rows[a]["season"], a, b)
        for x, a in enumerate(members)
        for b in members[x + 1 :]
        if 0 < rows[b]["season"] - rows[a]["season"] <= gap
    ]
    return [(a, b) for _, a, b in sorted(pairs)]


def _tokens(key: str) -> list[str]:
    return [t for t in key.split(".") if t and t not in _SUFFIXES] or [key]


def _same_name(a: str, b: str) -> bool:
    """Two spellings of one name: nearly equal, or one surname with a first name cut short or as initials."""
    ta, tb = _tokens(a), _tokens(b)
    if sorted(ta) == sorted(tb) or SequenceMatcher(None, "".join(ta), "".join(tb)).ratio() >= NEARLY_SAME:
        return True
    if len(set(ta) & set(tb)) >= 2:  # a second surname left off
        return True
    la, lb = ta[-1], tb[-1]
    if not (la == lb or (min(len(la), len(lb)) >= 4 and SequenceMatcher(None, la, lb).ratio() >= SAME_SPELLING)):
        return False
    fa, fb = sorted((ta[0], tb[0]), key=len)
    return fb.startswith(fa) or (len(fa) > 2 and fb.startswith(fa[:3]) and len(ta) + len(tb) > 4)


def _shares_a_name(a: str, b: str) -> bool:
    """Any first or last name in common: enough beside a shared ESPN id, never alone (sisters share a surname)."""
    return bool(set(_tokens(a)) & set(_tokens(b))) or _same_name(a, b)


def _height_ok(a: dict, b: dict, *, known: bool = False) -> bool:
    if a["height"] is None or b["height"] is None:
        return not known
    return bool(abs(a["height"] - b["height"]) <= HEIGHT_SLACK)


def _class_ok(a: dict, b: dict) -> bool:
    """Never backwards, and never more years of class than seasons passed."""
    if a["year"] is None or b["year"] is None:
        return True
    return bool(0 <= b["year"] - a["year"] <= b["season"] - a["season"])


def _same_home(a: dict, b: dict) -> bool:
    return any(a[c] is not None and a[c] == b[c] for c in ("town", "school"))


def _other_home(a: dict, b: dict) -> bool:
    return not _same_home(a, b) and any(a[c] is not None and b[c] is not None for c in ("town", "school"))


def _other_espn(a: dict, b: dict) -> bool:
    return a["espn"] is not None and b["espn"] is not None and a["espn"] != b["espn"]


def _two_people(a: dict, b: dict) -> bool:
    """One id or one name, two people: the class starts over, and the height, the hometown or the other ids differ."""
    restarts = a["year"] is not None and b["year"] is not None and b["year"] < a["year"]
    return restarts and not _same_home(a, b) and (not _height_ok(a, b) or _other_home(a, b) or _other_ids_differ(a, b))


def _other_ids_differ(a: dict, b: dict) -> bool:
    """Both other providers have them as two people; one alone often just gave a transfer a new id."""
    return all(a[c] is not None and b[c] is not None and a[c] != b[c] for c in _OTHER_IDS)


def _rare(rows: list[dict], careers: _Careers) -> set[str]:
    """Names that exactly two careers carry over all seasons."""
    seen: dict[str, set[int]] = defaultdict(set)
    for i, r in enumerate(rows):
        seen[r["key"]].add(careers.find(i))
    return {k for k, v in seen.items() if len(v) == 2}


def _respelled(rows: list[dict], careers: _Careers) -> None:
    """Join a career that ends to one that starts when only the spelling changed."""
    first = {min(m, key=lambda i: rows[i]["season"]) for m in careers.members.values()}
    last = {max(m, key=lambda i: rows[i]["season"]) for m in careers.members.values()}
    found = []
    for cols, gap in ((("org",), SCHOOL_GAP), (("town", "school"), HOMETOWN_GAP)):
        for members in _groups(rows, *cols).values():
            ends, starts = [i for i in members if i in last], [i for i in members if i in first]
            for a in ends:
                for b in starts:
                    ra, rb = rows[a], rows[b]
                    if not 0 < rb["season"] - ra["season"] <= gap or _other_home(ra, rb):
                        continue
                    if _height_ok(ra, rb, known=True) and _class_ok(ra, rb) and _same_name(ra["key"], rb["key"]):
                        found.append((a, b))
    found = sorted(set(found), key=lambda ab: (rows[ab[1]]["season"] - rows[ab[0]]["season"], ab))
    ends_seen = defaultdict(set)
    for a, b in found:
        ends_seen[("a", careers.find(a))].add(careers.find(b))
        ends_seen[("b", careers.find(b))].add(careers.find(a))
    single = [
        (a, b)
        for a, b in found
        if len(ends_seen[("a", careers.find(a))]) == len(ends_seen[("b", careers.find(b))]) == 1
    ]
    for a, b in single:
        careers.join(a, b, "respelled")


def _listed_twice(rows: list[dict], careers: _Careers) -> None:
    for members in _groups(rows, "season", "org", "key").values():
        for b in members[1:]:
            if _height_ok(rows[members[0]], rows[b]):
                careers.join(members[0], b, "listed twice", same_season=True)


def _same_school(rows: list[dict], careers: _Careers) -> None:
    for members in _groups(rows, "org", "key").values():
        for a, b in _neighbours(rows, members, SCHOOL_GAP):
            if not _other_espn(rows[a], rows[b]) or _height_ok(rows[a], rows[b]):
                careers.join(a, b, "same school")


def _same_espn(rows: list[dict], careers: _Careers) -> None:
    """One ESPN id under two names: a name in common, or height and class that fit."""
    for members in _groups(rows, "espn").values():
        for a, b in _neighbours(rows, members, ESPN_GAP):
            ra, rb = rows[a], rows[b]
            alike = _height_ok(ra, rb, known=True) and _class_ok(ra, rb)
            if alike or _shares_a_name(ra["key"], rb["key"]):
                careers.join(a, b, "espn id, new name")


def _same_other_id(rows: list[dict], careers: _Careers) -> None:
    for col in _OTHER_IDS:
        for members in _groups(rows, col).values():
            for a, b in _neighbours(rows, members, ESPN_GAP):
                ra, rb = rows[a], rows[b]
                fits = _class_ok(ra, rb) and _height_ok(ra, rb) and not _other_home(ra, rb)
                if fits and _same_name(ra["key"], rb["key"]):
                    careers.join(a, b, "other id")


def _rare_name(rows: list[dict], careers: _Careers) -> None:
    rare = _rare(rows, careers)
    for (key,), members in _groups(rows, "key").items():
        for a, b in _neighbours(rows, members, NAME_GAP) if key in rare else []:
            ra, rb = rows[a], rows[b]
            fits = _height_ok(ra, rb, known=True) and _class_ok(ra, rb)
            if fits and not _other_espn(ra, rb) and not _other_home(ra, rb):
                careers.join(a, b, "rare name")


def _link(rows: list[dict], *, use_espn: bool = True, use_home: bool = True) -> _Careers:
    """Run the rules in order. The two switches leave one kind of evidence out, so it can check the rest."""
    # Blank what is left out, so no rule and no conflict check can read it.
    hidden = ([] if use_espn else ["espn"]) + ([] if use_home else ["town", "school"])
    rows = [{**row, **dict.fromkeys(hidden)} for row in rows]
    careers = _Careers(rows)
    _listed_twice(rows, careers)
    for members in _groups(rows, "espn", "key").values():
        for a, b in _neighbours(rows, members, ESPN_GAP):
            careers.join(a, b, "espn id")
    _same_school(rows, careers)
    _same_espn(rows, careers)
    for members in _groups(rows, "key").values():
        for a, b in _neighbours(rows, members, HOMETOWN_GAP):
            if _same_home(rows[a], rows[b]):
                careers.join(a, b, "hometown")
    _same_other_id(rows, careers)
    _rare_name(rows, careers)
    _respelled(rows, careers)
    return careers


def _prepared(
    rosters: pl.DataFrame, espn_ids: pl.DataFrame, schools: pl.DataFrame, other_ids: pl.DataFrame | None, league: str
) -> tuple[pl.DataFrame, list[dict]]:
    if league not in ("mbb", "wbb"):
        raise ValueError(f"league must be 'mbb' or 'wbb', got {league!r}")
    frame = _rows(rosters, espn_ids, schools, other_ids)
    return frame, frame.select(_COLUMNS).to_dicts()


def link_player_careers(
    rosters: pl.DataFrame,
    espn_ids: pl.DataFrame,
    schools: pl.DataFrame,
    other_ids: pl.DataFrame | None = None,
    *,
    league: str = "mbb",
    use_espn: bool = True,
    use_home: bool = True,
) -> pl.DataFrame:
    """Give every college roster row a ``person_id`` that lasts across seasons and schools.

    Run it on every season at once, and treat the ids as belonging to that run. Adding seasons can change them: new
    evidence can join two careers, which then take the older one's id, a name that has become common no longer joins
    rows by itself, and an id comes from a career's first row.

    Args:
        rosters: ``ncaa_{mbb,wbb}_team_rosters`` of every season, in one frame.
        espn_ids: ``load_{mbb,wbb}_player_aliases()``, or any frame of ``season``, ``player_id``, ``espn_athlete_id``.
        schools: ``ncaa_espn_school_seasons(league)``, or any frame of ``season``, ``team_id``, ``ncaa_org_id``. It says
            which team ids, new every season, are one school.
        other_ids: ``load_{mbb,wbb}_player_crosswalk(seasons)``, or any frame of ``season``, ``player_id`` and
            ``fox_athlete_id`` or ``yahoo_player_id``. Settles most of the players ESPN gave two ids.
        league: ``"mbb"`` or ``"wbb"``, the first letter of the id.
        use_espn: False leaves ESPN's ids out (a check on them).
        use_home: False leaves hometowns and high schools out (a check with them).

    Returns:
        One row per roster row (``season``, ``player_id``). Team totals and rows without a name are left out.

        |col_name        |types     |description                                                                      |
        |:---------------|:---------|:--------------------------------------------------------------------------------|
        |season          |integer   |Ending year of the season.                                                       |
        |player_id       |character |The stats.ncaa.org id, good for this season only.                                |
        |person_id       |character |The lasting id: league letter and the ``player_id`` of the career's first row.   |
        |link            |character |Evidence that joined this row to an earlier one; null on a career's first row.   |
        |team_id         |integer   |stats.ncaa.org team id, good for this season only.                               |
        |team            |character |Team name on stats.ncaa.org.                                                     |
        |ncaa_org_id     |integer   |The school's lasting id.                                                         |
        |player          |character |Display name that season.                                                        |
        |class           |character |Class that season.                                                               |
        |ht_inches       |integer   |Listed height that season.                                                       |
        |gp              |integer   |Games played that season.                                                        |
        |espn_athlete_id |character |ESPN's id that season, if known.                                                 |

    Raises:
        ValueError: If ``league`` is neither.

    Example:
        Link three men's seasons::

            from sportsdataverse.mbb import (
                link_player_careers, load_mbb_player_aliases, load_ncaa_mbb_team_rosters, ncaa_espn_school_seasons,
            )

            rosters = load_ncaa_mbb_team_rosters([2024, 2025, 2026])
            careers = link_player_careers(rosters, load_mbb_player_aliases(), ncaa_espn_school_seasons("mbb"))
            careers.group_by("person_id").len()
    """
    frame, rows = _prepared(rosters, espn_ids, schools, other_ids, league)
    careers = _link(rows, use_espn=use_espn, use_home=use_home)
    how = careers.evidence()
    person, link = [], []
    for i in range(len(rows)):
        root = careers.find(i)  # the lowest row number, so the first season's entry
        person.append(f"{league[0]}{rows[root]['player_id']}")
        link.append(how.get(i))
    return frame.with_columns(
        pl.Series("person_id", person, dtype=pl.Utf8), pl.Series("link", link, dtype=pl.Utf8)
    ).select(
        "season",
        "player_id",
        "person_id",
        "link",
        "team_id",
        "team",
        "ncaa_org_id",
        "player",
        "class",
        pl.col("height").alias("ht_inches"),
        "gp",
        "espn_athlete_id",
    )


def _doubt(a: dict, b: dict, name_is_rare: bool) -> str:
    """Why a pair that fits on name, height and class was not joined."""
    if _other_espn(a, b):
        return "two espn ids"
    if a["height"] is None or b["height"] is None:
        return "height unknown"
    return "long gap" if name_is_rare else "common name"


def possible_career_links(
    rosters: pl.DataFrame,
    espn_ids: pl.DataFrame,
    schools: pl.DataFrame,
    other_ids: pl.DataFrame | None = None,
    *,
    league: str = "mbb",
) -> pl.DataFrame:
    """The career pairs that could be one person but aren't joined: same name, and nothing that rules it out.

    A pair is the last row of one career and the first row of a later one, up to five seasons on, with the same name,
    a class that fits, heights that don't clash and no clashing hometown. A player can be in more than one pair.

    Args:
        rosters: See :func:`link_player_careers`.
        espn_ids: See :func:`link_player_careers`.
        schools: See :func:`link_player_careers`.
        other_ids: See :func:`link_player_careers`.
        league: ``"mbb"`` or ``"wbb"``.

    Returns:
        One row per pair.

        |col_name        |types     |description                                                                      |
        |:---------------|:---------|:--------------------------------------------------------------------------------|
        |person_id       |character |The earlier career.                                                              |
        |person_id_later |character |The later career.                                                                |
        |player          |character |Name in the earlier career's last season.                                        |
        |season          |integer   |Last season of the earlier career.                                               |
        |season_later    |integer   |First season of the later career.                                                |
        |team            |character |Team in the earlier career's last season.                                        |
        |team_later      |character |Team in the later career's first season.                                         |
        |reason          |character |Why it is only possible: two espn ids, height unknown, common name or long gap.  |

    Raises:
        ValueError: If ``league`` is neither.

    Example:
        Count the doubtful pairs by reason::

            from sportsdataverse.mbb import (
                load_mbb_player_aliases, load_ncaa_mbb_team_rosters, ncaa_espn_school_seasons, possible_career_links,
            )

            rosters = load_ncaa_mbb_team_rosters([2024, 2025, 2026])
            pairs = possible_career_links(rosters, load_mbb_player_aliases(), ncaa_espn_school_seasons("mbb"))
            pairs["reason"].value_counts()
    """
    frame, rows = _prepared(rosters, espn_ids, schools, other_ids, league)
    careers = _link(rows)
    rare = _rare(rows, careers)
    first = {min(m, key=lambda i: rows[i]["season"]) for m in careers.members.values()}
    last = {max(m, key=lambda i: rows[i]["season"]) for m in careers.members.values()}
    label = frame.select("player_id", "player", "team").to_dicts()
    out = []
    for (key,), members in _groups(rows, "key").items():
        for a in (i for i in members if i in last):
            for b in (i for i in members if i in first):
                ra, rb = rows[a], rows[b]
                fits = 0 < rb["season"] - ra["season"] <= ESPN_GAP and _height_ok(ra, rb) and _class_ok(ra, rb)
                if fits and careers.find(a) != careers.find(b) and not _other_home(ra, rb):
                    out.append(
                        {
                            "person_id": f"{league[0]}{rows[careers.find(a)]['player_id']}",
                            "person_id_later": f"{league[0]}{rows[careers.find(b)]['player_id']}",
                            "player": label[a]["player"],
                            "season": ra["season"],
                            "season_later": rb["season"],
                            "team": label[a]["team"],
                            "team_later": label[b]["team"],
                            "reason": _doubt(ra, rb, key in rare),
                        }
                    )
    text = ("person_id", "person_id_later", "player", "team", "team_later", "reason")
    names = ("person_id", "person_id_later", "player", "season", "season_later", "team", "team_later", "reason")
    return pl.DataFrame(out, schema={c: pl.Utf8 if c in text else pl.Int64 for c in names}).sort(names[3], *names[:2])
