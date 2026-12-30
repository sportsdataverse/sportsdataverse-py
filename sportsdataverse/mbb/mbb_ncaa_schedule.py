"""NCAA team schedule + roster scrapers (bigballR port, stats.ncaa.org).

Faithful polars port of bigballR ``get_team_schedule`` (all_functions.R:1456-
1680) and ``get_team_roster`` (:1709-1845), shared by MBB and WBB through the
``league`` knob (spec_wbigballr_divergence.md section 3: one core, per-league
data tables).

Documented divergences from the R sources:

- **Per-league team-name resolution** (deliberate fix of the wbigballR bug):
  wbigballR resolves both the name->id lookup and the self-team reverse lookup
  against ``bigballR::teamids`` -- the MEN'S crosswalk -- so a women's team id
  finds no name and the schedule's ``Home``/``Away`` self cells come out NA.
  Here both lookups use the *league*'s own crosswalk
  (:mod:`sportsdataverse.mbb.mbb_ncaa_team_ids`).
- **Each game's id from its own row**: bigballR fills the ids by position,
  skipping ``Ppd`` and ``Canceled`` rows (:1649; wbigballR only ``Canceled``,
  W:1513). A played game without a link then gives its successor's id to every
  game after it, so the link in the row is read instead.
- **Lookaround regexes rewritten as capture groups** (game ids:
  ``contests/(\\d+)/`` for R's ``(?<=contests/)\\d+(?=[/])``; rank prefix:
  ``[#\\[0-9]+\\] (.*)`` for the lookbehind form).
- **Row order is raw page order.** The R oracle for MBB was captured through
  chromote, whose rendered DataTable re-sorts roster rows alphabetically; the
  static-HTML path (and this port) keeps the server's row order.
- Scores and attendance are typed columns (``Int64``); ids are ``Utf8``
  (contest ids are opaque). R keeps everything character.
- Improper requests raise :class:`ValueError` instead of R's
  ``message() + NULL``.
"""

from __future__ import annotations

import re
import warnings
from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import UnsupportedPageFormatWarning
from sportsdataverse.mbb.mbb_ncaa_pbp_names import _normalize_v2_name
from sportsdataverse.mbb.mbb_ncaa_html import parse_html
from sportsdataverse.mbb.mbb_ncaa_team_ids import _ncaa_bb_team_ids, resolve_ncaa_team_id

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd
    from bs4 import Tag

    from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher

# all_functions.R:1543 -- strips MTE/event suffixes like
# "Campbell 2022-23 MBB App State MTE". ponytail: hardcoded decade, verbatim
# from R; breaks for "203x-xx" event names in 2030 -- widen then.
_EVENT_SUFFIX_RE = re.compile(r" 202.*$")
# :1547 -- strips neutral-site venue ("UC Santa Barbara @Phoenix, AZ ...").
_VENUE_RE = re.compile(r" @[A-Z].*$")
# :1551 -- R lookaround "(?<=contests/)\d+(?=[/])" -> capture group.
_CONTEST_ID_RE = re.compile(r"contests/(\d+)/")
# :1558 -- R lookbehind "(?<=[\#[0-9]+] ).*" (rank-prefix strip) -> capture.
# stringr/ICU treats "[" inside a class as a NESTED set, so the R class is
# the single-char set {#, 0-9, +}: one such char + a space precede the kept
# text ("#9 Indiana" -> "Indiana").
_RANK_RE = re.compile(r"[#0-9+] (.*)$")
_WS_RE = re.compile(r"\s+")

_SCHEDULE_SCHEMA: dict[str, type] = {
    "game_date": pl.Utf8,
    "home": pl.Utf8,
    "home_score": pl.Int64,
    "away": pl.Utf8,
    "away_score": pl.Int64,
    "box_id": pl.Utf8,
    "game_id": pl.Utf8,
    "is_neutral": pl.Boolean,
    "detail": pl.Utf8,
    "attendance": pl.Int64,
}

#: site header -> snake_case for the roster's first 9 columns (2024-era site).
_ROSTER_HEADER_SNAKE = {
    "GP": "gp",
    "GS": "gs",
    "#": "jersey",
    "Name": "name",
    "Class": "class",
    "Position": "position",
    "Height": "height",
    "Hometown": "hometown",
    "High School": "high_school",
}
_ROSTER_SCHEMA: dict[str, type] = {
    **dict.fromkeys(_ROSTER_HEADER_SNAKE.values(), pl.Utf8),
    "player": pl.Utf8,
    "clean_name": pl.Utf8,
    "ht_inches": pl.Int64,
    # Python-only additive vs the bigballR oracle: the stats.ncaa.org player id
    # from each row's ``/players/{id}`` link (Utf8 -- NCAA ids stay strings).
    "player_id": pl.Utf8,
}

_PLAYER_HREF_RE = re.compile(r"/players/(\d+)")
_TEAM_HREF_RE = re.compile(r"^/teams/(\d+)")
_POLL_RE = re.compile(r"^#\d+\s+")


def _cell(el: Tag) -> str:
    """Cell text, whitespace-collapsed + trimmed (rvest/readHTMLTable parity)."""
    return _WS_RE.sub(" ", el.get_text()).strip()


def _find_table(html: str, required: tuple[str, ...]) -> Tag | None:
    """First ``<table>`` whose ``<th>`` headers include all of *required*.

    R takes ``readHTMLTable(html)[[1]]`` (first table); header-matching is the
    order-robust equivalent -- on the fixture pages the schedule/roster table
    is also the first table.
    """
    soup = parse_html(html)
    for table in soup.find_all("table"):
        headers = {_cell(th) for th in table.find_all("th")}
        if all(col in headers for col in required):
            return table
    return None


def _r_split_at(s: str) -> list[str]:
    """``strsplit(s, "@")`` with R semantics (trailing empty pieces dropped)."""
    parts = s.split("@")
    while len(parts) > 1 and parts[-1] == "":
        parts.pop()
    return parts


def _linked_team(cell: Tag, names: dict[int, str]) -> str | None:
    """The opponent's name from its ``/teams/{id}`` link: the crosswalk's, else the link's without "#8 ".

    stats.ncaa.org links every NCAA member and nobody else. It writes today's name on a page of any season
    ("UAlbany" in 2014), where the crosswalk has that season's ("Albany (NY)"), so the id decides.
    """
    link = cell.find("a", href=_TEAM_HREF_RE)
    if link is None:
        return None
    linked = _TEAM_HREF_RE.search(str(link["href"]))
    return (names.get(int(linked[1])) if linked else None) or _POLL_RE.sub("", _cell(link)).strip() or None


def _clean_pieces(pieces: list[str], team_set: set[str]) -> list[str]:
    """Rank-prefix strip + incremental-prefix team matching (R :1555-1571).

    Per piece, take the text after a ``"...] "`` rank prefix (fallback: the
    raw piece). If NO trimmed piece is a known team name, grow each piece's
    prefix one character at a time until it hits a known team name (handles
    names glued to venue text); an exhausted search keeps the whole piece.
    """
    t: list[str] = []
    for x in pieces:
        m = _RANK_RE.search(x)
        t.append(m.group(1) if m is not None else x)
    if not any(p.strip() in team_set for p in t):
        out: list[str] = []
        for p in t:
            i = 1
            while p[:i] not in team_set and i <= len(p):
                i += 1
            out.append(p[:i])
        t = out
    return t


def _parse_result(result: str | None) -> tuple[str | None, str | None, str | None]:
    """R :1627-1644 -> ``(selected_score, opponent_score, detail)``.

    ``selected_score`` is the scraped team's score ("W"/"L" stripped),
    ``opponent_score`` the other side, ``detail`` the parenthetical OT note
    (or ``"Canceled"``/``"Ppd"``, in which case the score moves to detail).
    """
    if result is None or result == "":
        # R strsplit("") -> character(0): both scores NA.
        return None, None, None
    parts = result.split("-")
    selected: str | None = parts[0].replace("L", "").replace("W", "").strip()
    opponent: str | None = None
    detail: str | None = None
    if len(parts) > 1:
        opp_raw = parts[1].strip()
        paren = opp_raw.split("(")
        detail = paren[1].replace(")", "") if len(paren) > 1 else None
        opponent = opp_raw.split(" (")[0]
    if selected in ("Canceled", "Ppd"):
        detail = selected
        selected = None
    return selected, opponent, detail


def _dash_na(value: str | None) -> str | None:
    """R :1667 ``team_data[team_data == "-"] <- NA`` (site's blank marker)."""
    return None if value == "-" else value


def _schedule_rows(table: Tag, data_rows: list[Tag], names: dict[int, str]) -> list[dict[str, str | None]]:
    """Read the schedule cells in page order, ignoring each game's detail row."""
    header = [_cell(th) for th in table.find_all("th")]
    idx = {name: header.index(name) for name in ("Date", "Opponent", "Result", "Attendance") if name in header}
    # R :1538 -- the table ships doubled rows; keep the odd (1-based) ones.
    data_rows = data_rows[::2]

    def _at(cells: list[Tag], name: str) -> str | None:
        i = idx.get(name)
        if i is None or i >= len(cells):
            return None
        return _cell(cells[i])

    rows: list[dict[str, str | None]] = []
    for tr in data_rows:
        cells = tr.find_all("td")
        opponent = _at(cells, "Opponent")
        if opponent is None:  # R :1539 -- drop is.na(Opponent) rows
            continue
        rows.append(
            {
                "date": _at(cells, "Date"),
                "opponent": opponent,
                "linked": _linked_team(cells[idx["Opponent"]], names),
                "contest": contest[1] if (contest := _CONTEST_ID_RE.search(str(tr))) else None,
                "result": _at(cells, "Result"),
                "attendance": _at(cells, "Attendance"),
            }
        )
    return rows


def _schedule_site(opp: str, linked: str | None, team_set: set[str]) -> tuple[str | None, str | None, bool]:
    """Keep the venue for the neutral flag, but strip it for the team lookup.

    *linked* is the name in the opponent's link and wins. *team_set* is empty on a page that links its
    opponents, so that one without a link (no NCAA member) keeps its whole name: matched by its start,
    "Texas Col." was Texas.
    """
    with_detail = _EVENT_SUFFIX_RE.sub("", opp)
    opp_clean = _VENUE_RE.sub("", with_detail)
    pieces = _clean_pieces(_r_split_at(opp_clean), team_set)
    pieces_detail = _clean_pieces(_r_split_at(with_detail), team_set)

    # R :1594-1622 -- leading "@" => opponent is home; else opponent away.
    opp_is_home = len(pieces) > 1 and pieces[0] == ""
    name = linked or pieces[int(opp_is_home)].strip()
    home_team, away_team = (name, None) if opp_is_home else (None, name)
    is_neutral = len(pieces_detail) == 2 and pieces_detail[0] != ""
    return home_team, away_team, is_neutral


def _schedule_game(
    row: dict[str, str | None], team_name: str | None, team_set: set[str]
) -> dict[str, str | int | bool | None]:
    home, away, neutral = _schedule_site(row["opponent"] or "", row["linked"], team_set)
    selected, opponent, detail = _parse_result(row["result"])
    attendance = (row["attendance"] or "").replace(",", "")
    return {
        "game_date": _dash_na(row["date"]),
        "home": _dash_na(home if home is not None else team_name),
        "home_score": _dash_na(opponent if home is not None else selected),
        "away": _dash_na(away if away is not None else team_name),
        "away_score": _dash_na(opponent if away is not None else selected),
        "is_neutral": neutral,
        "detail": _dash_na(detail),
        "attendance": int(attendance) if attendance.isdigit() else None,
    }


def parse_ncaa_bb_team_schedule(html: str, team_id: int, *, league: str = "mbb") -> pl.DataFrame:
    """Parse a ``stats.ncaa.org/teams/{team_id}`` page into a schedule frame.

    Pure core of bigballR ``get_team_schedule`` (all_functions.R:1456-1680):
    de-doubles the schedule table's rows, cleans opponent strings (MTE-suffix
    + venue strips, the name in the opponent's team link, or on a page without
    links incremental-prefix matching against the *league* crosswalk), derives home/away/neutral, splits the
    Result column into scores + OT detail, and takes each game's id from
    the ``contests/{id}/`` link in its own row.

    Args:
        html: Raw team-page HTML.
        team_id: The season-specific stats.ncaa.org team id (used to resolve
            the self team name from the crosswalk).
        league: ``"mbb"`` or ``"wbb"`` -- selects the crosswalk used for the
            self-name lookup and opponent matching. (wbigballR always used
            the men's table -- fixed here; see module docstring.)

    Page format: the current stats.ncaa.org team page bigballR reads, where
    each game is a ``tr.underline_rows`` row followed by a blank detail row and
    the table has an ``Attendance`` column. The older layout (one row per game,
    no ``Attendance``; e.g. the 2016 baseball team page) is NOT read.

    Returns:
        One row per game: ``game_date``, ``home``, ``home_score``, ``away``,
        ``away_score``, ``box_id``, ``game_id``, ``is_neutral``, ``detail``,
        ``attendance``. Zero-row frame with the same schema when the page has
        no schedule table, or is in the older layout (with a warning).

    Warns:
        UnsupportedPageFormatWarning: The schedule table has game rows but no
            ``underline_rows`` row: the older one-row-per-game layout, which
            this parser would otherwise mis-pair (half the games, shifted ids).

    Example:
        Parse an on-disk capture::

            from pathlib import Path
            from sportsdataverse.mbb.mbb_ncaa_schedule import parse_ncaa_bb_team_schedule
            df = parse_ncaa_bb_team_schedule(Path("team_609554.html").read_text(), 609554)
            print(df.shape)
    """
    table = _find_table(html, ("Date", "Opponent", "Result"))
    if table is None:
        return pl.DataFrame(schema=_SCHEDULE_SCHEMA)

    data_rows = [tr for tr in table.find_all("tr") if tr.find("td") is not None]
    if data_rows and not any("underline_rows" in (tr.get("class") or []) for tr in data_rows):
        warnings.warn(
            f"parse_ncaa_bb_team_schedule: team {team_id} is the older stats.ncaa.org team-page layout "
            "(one row per game, no 'underline_rows' rows or Attendance column, as served for 2016 baseball), "
            "which this parser does not read; returning the zero-row frame.",
            UnsupportedPageFormatWarning,
            stacklevel=2,
        )
        return pl.DataFrame(schema=_SCHEDULE_SCHEMA)
    crosswalk = _ncaa_bb_team_ids(league)
    names = dict(crosswalk.select("id", "team").iter_rows())  # an id belongs to one team in one season
    rows = _schedule_rows(table, data_rows, names)
    links = any(row["linked"] for row in rows)
    team_set = set() if links else set(names.values())
    team_name = names.get(int(team_id))

    games = [_schedule_game(row, team_name, team_set) for row in rows]
    for row, game in zip(rows, games):
        gid = None if game["detail"] in ("Ppd", "Canceled") else row["contest"]
        game["box_id"] = game["game_id"] = gid

    return (
        pl.DataFrame(
            games,
            schema={**_SCHEDULE_SCHEMA, "home_score": pl.Utf8, "away_score": pl.Utf8},
        )
        .with_columns(
            pl.col("home_score").cast(pl.Int64, strict=False),
            pl.col("away_score").cast(pl.Int64, strict=False),
        )
        .select(list(_SCHEDULE_SCHEMA))
    )


def _ht_inches(height: str | None) -> int | None:
    """R :1836-1839 -- ``"6-2"`` -> 74; NA on malformed heights.

    ponytail: Int64 -- NCAA heights are whole inches; go Float64 if a
    half-inch ever ships.
    """
    parts = (height or "").split("-")
    if len(parts) != 2:
        return None
    try:
        feet, inches = map(int, parts)
        return 12 * feet + inches if 0 <= inches < 12 else None
    except ValueError:
        return None


def parse_ncaa_bb_team_roster(html: str, team_id: int) -> pl.DataFrame:
    """Parse a ``stats.ncaa.org/teams/{team_id}/roster`` page.

    Pure core of bigballR ``get_team_roster`` (all_functions.R:1709-1845):
    the site's first 9 roster columns (snake_cased) plus the four derived
    columns -- ``player`` (the normalized ``FIRST.LAST`` join key, byte-
    matching the play-by-play name normalization), ``clean_name`` (the raw
    display name), ``ht_inches``, and ``player_id`` (from the row's
    ``/players/{id}`` link).

    Rows are emitted in raw page order; the R oracle's chromote-rendered
    DataTable re-sorts alphabetically (see module docstring).

    Args:
        html: Raw roster-page HTML.
        team_id: The season-specific stats.ncaa.org team id (provenance only;
            the page is self-contained).

    Returns:
        One row per player: ``gp``, ``gs``, ``jersey``, ``name``, ``class``,
        ``position``, ``height``, ``hometown``, ``high_school``, ``player``,
        ``clean_name``, ``ht_inches``, ``player_id`` (the stats.ncaa.org id
        from the row's ``/players/{id}`` link -- Utf8, Python-only additive
        vs the bigballR oracle). Zero-row frame with the same schema when
        the page has no roster table.

    Example:
        Parse an on-disk capture::

            from pathlib import Path
            from sportsdataverse.mbb.mbb_ncaa_schedule import parse_ncaa_bb_team_roster
            df = parse_ncaa_bb_team_roster(Path("roster_609554.html").read_text(), 609554)
            print(df.get_column("player").to_list()[:3])
    """
    table = _find_table(html, ("Name", "Height"))
    if table is None:
        return pl.DataFrame(schema=_ROSTER_SCHEMA)

    header = [_cell(th) for th in table.find_all("th")][:9]  # R [, 1:9]
    snake = [_ROSTER_HEADER_SNAKE.get(h, underscore(h.replace(" ", "_"))) for h in header]
    records: list[list[str | None]] = []
    player_ids: list[str | None] = []
    for tr in table.find_all("tr"):
        cells = tr.find_all("td")
        if not cells:
            continue
        values: list[str | None] = [_cell(td) for td in cells[:9]]
        values.extend([None] * (len(header) - len(values)))
        records.append(values)
        pid: str | None = None
        for a in tr.find_all("a", href=True):
            m = _PLAYER_HREF_RE.search(a["href"])
            if m:
                pid = m.group(1)
                break
        player_ids.append(pid)

    data: dict[str, list[str | None]] = {col: [rec[i] for rec in records] for i, col in enumerate(snake)}
    names = data.get("name", [None] * len(records))
    heights = data.get("height", [None] * len(records))
    data["player"] = [_normalize_v2_name(n) if n is not None else None for n in names]
    data["clean_name"] = list(names)
    data["player_id"] = player_ids
    df = pl.DataFrame(data, schema=dict.fromkeys([*snake, "player", "clean_name", "player_id"], pl.Utf8))
    return df.with_columns(pl.Series("ht_inches", [_ht_inches(h) for h in heights], dtype=pl.Int64)).select(
        [c for c in _ROSTER_SCHEMA if c in [*snake, "player", "clean_name", "ht_inches", "player_id"]]
    )


def _resolve_id(team_id: int | None, team: str | None, season: str | None, league: str) -> int:
    """bigballR's NA-resolution ladder, with ValueError instead of NULL."""
    if team_id is not None:
        return int(team_id)
    if team is None or season is None:
        raise ValueError("Improper request: pass team_id, or both team= and season=.")
    resolved = resolve_ncaa_team_id(team, season, league=league)
    if resolved is None:
        raise ValueError(f"No {league} team id for team={team!r}, season={season!r}.")
    return resolved


def _fetch_html(fetcher: NcaaFetcher | None, path: str) -> str:
    if fetcher is not None:
        return fetcher.fetch_html(path)
    from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher

    with NcaaFetcher.with_browser() as browser_fetcher:
        return browser_fetcher.fetch_html(path)


def ncaa_mbb_team_schedule(
    team_id: int | None = None,
    *,
    team: str | None = None,
    season: str | None = None,
    fetcher: NcaaFetcher | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Scrape a men's team's season schedule from stats.ncaa.org.

    Port of bigballR ``get_team_schedule``. Give either the season-specific
    ``team_id`` or a ``team`` + ``season`` pair (resolved through the bundled
    men's crosswalk).

    Args:
        team_id: stats.ncaa.org team id (changes every season) -- the number
            in the team page URL.
        team: School name, e.g. ``"Illinois"`` (not the mascot form).
        season: Season string, e.g. ``"2025-26"``; required with ``team``.
        fetcher: Injectable :class:`~sportsdataverse.mbb.mbb_ncaa_fetch.
            NcaaFetcher`; defaults to a fresh browser-transport fetcher
            (stats.ncaa.org blocks plain HTTP clients).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per scheduled game -- see
        :func:`parse_ncaa_bb_team_schedule` for the column contract.

    Raises:
        ValueError: Neither ``team_id`` nor a resolvable ``team``/``season``
            pair was given.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mbb import ncaa_mbb_team_schedule
            df = ncaa_mbb_team_schedule(team="Illinois", season="2025-26")
            print(df.shape)

        Pipeline next step (one line)::

            df.filter(pl.col("is_neutral") == True).head()

    See Also:
        * `hoopR`_ -- men's college basketball in R

    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    resolved = _resolve_id(team_id, team, season, "mbb")
    html = _fetch_html(fetcher, f"teams/{resolved}")
    df = parse_ncaa_bb_team_schedule(html, resolved, league="mbb")
    return _as_pandas(df) if return_as_pandas else df


def ncaa_mbb_team_roster(
    team_id: int | None = None,
    *,
    team: str | None = None,
    season: str | None = None,
    fetcher: NcaaFetcher | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Scrape a men's team roster from stats.ncaa.org.

    Port of bigballR ``get_team_roster``. The ``player`` column is the
    normalized ``FIRST.LAST`` key that byte-matches the play-by-play name
    normalization, so roster<->pbp joins line up.

    Args:
        team_id: stats.ncaa.org team id (changes every season).
        team: School name, e.g. ``"Illinois"``.
        season: Season string, e.g. ``"2025-26"``; required with ``team``.
        fetcher: Injectable :class:`~sportsdataverse.mbb.mbb_ncaa_fetch.
            NcaaFetcher`; defaults to a fresh browser-transport fetcher.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per player -- see :func:`parse_ncaa_bb_team_roster` for the
        column contract.

    Raises:
        ValueError: Neither ``team_id`` nor a resolvable ``team``/``season``
            pair was given.

    Example:
        Quick start::

            from sportsdataverse.mbb import ncaa_mbb_team_roster
            df = ncaa_mbb_team_roster(team="Illinois", season="2025-26")
            print(df.select("jersey", "player", "ht_inches").head())

    See Also:
        * `hoopR`_ -- men's college basketball in R

    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    resolved = _resolve_id(team_id, team, season, "mbb")
    html = _fetch_html(fetcher, f"teams/{resolved}/roster")
    df = parse_ncaa_bb_team_roster(html, resolved)
    return _as_pandas(df) if return_as_pandas else df


__all__ = [
    "parse_ncaa_bb_team_schedule",
    "parse_ncaa_bb_team_roster",
    "ncaa_mbb_team_schedule",
    "ncaa_mbb_team_roster",
]
