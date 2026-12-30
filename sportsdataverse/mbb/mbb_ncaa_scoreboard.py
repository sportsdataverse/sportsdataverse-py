"""stats.ncaa.org scoreboard discovery — bigballR ``get_date_games`` port.

Faithful polars port of bigballR ``get_date_games`` (``all_functions.R:1119-1427``)
and its wbigballR sibling (``all_functions.R:1100-1328``) — the daily-scoreboard
scraper that discovers every game (and its ``/contests/{id}`` game id) played on
a given date. Per ``dev/bigballr_port/spec_wbigballr_divergence.md`` §2.2 the two
R implementations differ only in transport (gone here — one fetch layer) and the
league season-id table (a data knob), so this module is one shared core
(:func:`parse_ncaa_bb_scoreboard` + :func:`_ncaa_bb_date_games`) with the MBB
public binding; the WBB family binds the same core with
:data:`NCAA_WBB_SEASON_DIVISIONS`.

**Table readout semantics (the one substantive porting decision).** The
scoreboard table ships 5 rows per game (R: ``starting_rows <- (1:(nrow/5))*5-4``)
where the two middle rows are a NESTED line-score table (per-half / per-quarter
points). The two R packages read that layout through different HTML-table
engines and disagree:

* wbigballR (and bigballR's non-chromote path) uses ``XML::readHTMLTable``,
  whose per-row cells are the ``<tr>``'s DIRECT ``<td>`` children — the nested
  line-score table collapses into one cell, so V5/V6/V7 of the block's first
  row are the real final away score / neutral-site cell / attendance.
* bigballR's chromote path (``rvest::html_table`` on an ``xml_document``)
  expands the nested table's cells into the parent row, silently shifting
  V5/V6/V7 onto period scores (away score becomes the away FIRST-HALF score,
  attendance becomes the home first-half score, neutral-site is always truthy).

This port implements the **direct-cell readout** — the layout the V1..V7 field
positions were designed against, and the one that yields correct data. The MBB
oracle fixture was captured through the chromote path, so its ``Away_Score`` /
``Neutral_Site`` / ``Attendance`` columns are wrong-by-construction and the MBB
parity test skips exactly those three (see
``tests/mbb/test_mbb_ncaa_scoreboard_parity.py``); the WBB oracle
(``readHTMLTable`` path) matches this port exactly on all 14 columns.

Deliberate divergences from R (each documented at its site):

* Unknown season raises :class:`ValueError` instead of returning the STRING
  ``"Season Not Available"`` (R's type-unstable return, M:1210-1212).
* Conference-name normalization strips ALL non-alphanumeric characters;
  R's ``sub("[^[:alnum:]=\\.]", "", conference)`` (M:1216-1217) uses ``sub``
  not ``gsub`` and therefore strips only the FIRST such character — a bug
  (e.g. ``"Big Ten "`` normalizes to ``"bigten "`` and misses the table).
* An unknown conference name raises :class:`ValueError` instead of R's
  ``message("Conference ID not found, using all")`` fallback to id 0, which
  silently turned an unlisted label into an unfiltered scoreboard.
* A game-id count mismatch against the assignable-game mask raises
  :class:`ValueError` instead of R's silent vector recycling (M:1367).
* R's lookaround regexes (``(?<=/contests/)\\d+(?=/box_score)`` etc.) are
  rewritten as capture groups — Rust/polars regex has no lookaround, and the
  plain-``re`` rewrites keep the module engine-agnostic.

Example:
    Parse a saved scoreboard page offline::

        from sportsdataverse.mbb.mbb_ncaa_scoreboard import parse_ncaa_bb_scoreboard
        html = open("scoreboard.html", encoding="utf-8").read()
        df = parse_ncaa_bb_scoreboard(html, "11/11/2025")
        print(df.shape)

    Live discovery for yesterday's MBB slate (browser transport)::

        from sportsdataverse.mbb.mbb_ncaa_scoreboard import ncaa_mbb_date_games
        games = ncaa_mbb_date_games()
        game_ids = games["game_id"].drop_nulls().to_list()

See Also:
    * `hoopR <https://hoopR.sportsdataverse.org>`_ -- R men's basketball companion package
    * `wehoop <https://wehoop.sportsdataverse.org>`_ -- R women's basketball companion package
"""

from __future__ import annotations

import re
from datetime import date as date_cls
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Literal, overload
from collections.abc import Callable

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.mbb.mbb_ncaa_html import jsoup_text, parse_html
from sportsdataverse.errors import SeasonNotFoundError
from sportsdataverse.scrape.ncaa.seasons import _d1_ids_by_label, ncaa_season_division_id

if TYPE_CHECKING:
    import pandas as pd

    from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher

__all__ = [
    "NCAA_BB_CONFERENCE_IDS",
    "NCAA_MBB_SEASON_DIVISIONS",
    "NCAA_WBB_SEASON_DIVISIONS",
    "SCOREBOARD_SCHEMA",
    "ncaa_mbb_date_games",
    "parse_ncaa_bb_scoreboard",
]

#: MBB D-I ``season_divisions`` ids by season label (``"2026-27"``), read from the table every
#: stats.ncaa.org sport shares (:mod:`sportsdataverse.scrape.ncaa.seasons`). Kept for callers of the
#: bigballR-era dict; new code should call :func:`~sportsdataverse.scrape.ncaa.seasons
#: .ncaa_season_division_id`, which also resolves a season opened after the package was built.
NCAA_MBB_SEASON_DIVISIONS: dict[str, int] = _d1_ids_by_label("MBB")

#: WBB D-I ``season_divisions`` ids by season label, from the same table.
NCAA_WBB_SEASON_DIVISIONS: dict[str, int] = _d1_ids_by_label("WBB")

# Deliberate fix of R's sub() (first-char-only) normalization (M:1216-1217):
# strip EVERY character outside R's keep-class [[:alnum:]=.].
_CONF_NORM_RE = re.compile(r"[^0-9A-Za-z=.]")

#: stats.ncaa.org conference id -> every label that names it. Keyed by the id
#: because stats.ncaa.org relabels a conference in place (871 MAAC -> Metro,
#: 923 WAC -> UAC, 823 AAC -> American) and shows the current label for every
#: season. The first label is the current stats.ncaa.org / NCAA.com one; the
#: rest are bigballR's abbreviation (all_functions.R:1218-1253, identical in
#: wbigballR; ids are cross-sport) and the older or long-form names.
_NCAA_BB_CONFERENCE_LABELS: dict[int, tuple[str, ...]] = {
    821: ("ACC", "Atlantic Coast Conference"),
    845: ("America East", "America East Conference"),
    823: ("American", "AAC", "The American", "American Athletic Conference", "American Conference"),
    920: ("ASUN", "Atlantic Sun", "Atlantic Sun Conference", "ASUN Conference"),
    820: ("Atlantic 10", "A-10", "Atlantic 10 Conference"),
    25354: ("Big 12", "Big 12 Conference"),
    30184: ("Big East", "Big East Conference"),
    825: ("Big Sky", "Big Sky Conference"),
    826: ("Big South", "Big South Conference"),
    827: ("Big Ten", "Big 10", "B1G", "Big Ten Conference"),
    904: ("Big West", "Big West Conference"),
    837: ("CAA", "Coastal Athletic Association", "Colonial Athletic Association"),
    24312: ("CUSA", "C-USA", "Conference USA"),
    881: ("Horizon", "Horizon League"),
    865: ("Ivy League", "Ivy"),
    875: ("MAC", "Mid-American Conference"),
    876: ("MEAC", "Mid-Eastern Athletic Conference"),
    871: ("Metro", "MAAC", "Metro Conference", "Metro Atlantic Athletic Conference"),
    5486: ("Mountain West", "MWC", "Mountain West Conference"),
    884: ("MVC", "Missouri Valley Conference"),
    846: ("NEC", "Northeast Conference"),
    902: ("OVC", "Ohio Valley Conference"),
    905: ("Pac-12", "Pac-12 Conference"),
    838: ("Patriot", "Patriot League"),
    911: ("SEC", "Southeastern Conference"),
    912: ("SoCon", "Southern Conference"),
    914: ("Southland", "Southland Conference"),
    819: ("Summit League", "Summit", "The Summit League"),
    818: ("Sun Belt", "Sun Belt Conference"),
    916: ("SWAC", "Southwestern Athletic Conference"),
    923: ("UAC", "WAC", "United Athletic Conference", "Western Athletic Conference"),
    922: ("WCC", "West Coast Conference"),
    0: ("All",),
}

#: Normalized conference label -> stats.ncaa.org conference id, derived from
#: the id-keyed label table above. Keys are the form produced by
#: :func:`_resolve_conference_id` (lowercased, every non-``[0-9A-Za-z=.]``
#: character stripped), so ``"UAC "``, ``"Pac-12"`` and ``"big ten"`` all hit.
#: ``"all"`` -> 0 asks for every conference.
NCAA_BB_CONFERENCE_IDS: dict[str, int] = {
    _CONF_NORM_RE.sub("", label).lower(): cid for cid, labels in _NCAA_BB_CONFERENCE_LABELS.items() for label in labels
}

#: Output contract (snake_case of R's ``Date, Start_Time, Home, Away, BoxID,
#: GameID, Home_Score, Away_Score, Attendance, Neutral_Site, Home_Wins,
#: Home_Losses, Away_Wins, Away_Losses``; M:1402-1420). Scores/ids/attendance
#: stay Utf8 — R emits them as character, and score cells legitimately hold
#: ``"Canceled"`` / ``"Ppd"`` for unplayed games.
SCOREBOARD_SCHEMA: dict[str, pl.DataType] = {
    "date": pl.Utf8,
    "start_time": pl.Utf8,
    "home": pl.Utf8,
    "away": pl.Utf8,
    "box_id": pl.Utf8,
    "game_id": pl.Utf8,
    "home_score": pl.Utf8,
    "away_score": pl.Utf8,
    "attendance": pl.Utf8,
    "neutral_site": pl.Boolean,
    "home_wins": pl.Int64,
    "home_losses": pl.Int64,
    "away_wins": pl.Int64,
    "away_losses": pl.Int64,
}

# R: str_extract_all(html, "(?<=/contests/)\\d+(?=/box_score)") (M:1362) —
# lookaround rewritten as a capture group.
_GAME_ID_RE = re.compile(r"/contests/(\d+)/box_score")
# R: gsub(" \\([0-9].+", "", team) (M:1385) — strip the "(W-L)" record tail.
_RECORD_STRIP_RE = re.compile(r" \([0-9].+")
# R: gsub('\\#[0-9]{1,2} ', "", team) (M:1386) — strip an "#NN " rank prefix.
_RANK_STRIP_RE = re.compile(r"#[0-9]{1,2} ")
# R: "(?<=[(])\\d+(?=-)" / "(?<=-)\\d+(?=[)])" (M:1387-1394) — capture rewrites.
_WINS_RE = re.compile(r"\((\d+)-")
_LOSSES_RE = re.compile(r"-(\d+)\)")


def _empty_scoreboard() -> pl.DataFrame:
    """Zero-row frame carrying the documented scoreboard schema."""
    return pl.DataFrame(schema=SCOREBOARD_SCHEMA)


def _clean_team(raw: str | None) -> str | None:
    """Strip the record tail then the rank prefix (M:1385-1386)."""
    if raw is None:
        return None
    return _RANK_STRIP_RE.sub("", _RECORD_STRIP_RE.sub("", raw))


def _extract_int(pattern: re.Pattern[str], raw: str | None) -> int | None:
    """First capture of *pattern* in *raw* as int, else None (R: NA)."""
    if raw is None:
        return None
    m = pattern.search(raw)
    return int(m.group(1)) if m else None


def _scoreboard_rows(html: str) -> list[list[str]]:
    """Preserve nested score rows, since each game consumes a block of five."""
    soup = parse_html(html)
    table = soup.find("table")
    if table is None:
        # R: stop("No Games Table Found") (M:1337).
        raise ValueError("No Games Table Found")

    # Rows = every descendant <tr> that has direct <td> children (the th-only
    # header row drops out; the nested line-score tables' rows stay, matching
    # both R engines' recursive row walk that makes the 5-row block math work).
    rows: list[list[str]] = []
    for tr in table.find_all("tr"):
        tds = tr.find_all("td", recursive=False)
        if tds:
            rows.append([jsoup_text(td) for td in tds])

    return rows


def _scoreboard_game_ids(
    html: str, season_id: int | None, away_scores: list[str | None], box_present: list[bool]
) -> list[str | None]:
    """Map contest links only to games with an available box score."""
    game_ids = _GAME_ID_RE.findall(html)
    if season_id is not None:
        game_ids = [g for g in game_ids if g != str(season_id)]

    # R: id_found[!away_score %in% c("Canceled","Ppd") & box_score_present]
    #    <- game_ids (M:1366-1367). NA away_score passes the %in% filter in R
    # (NA %in% c(...) is FALSE), so None passes here too.
    assignable = [a not in ("Canceled", "Ppd") and b for a, b in zip(away_scores, box_present, strict=True)]
    n_assignable = sum(assignable)
    if len(game_ids) != n_assignable:
        # Deliberate divergence: R silently recycles on mismatch (spec §2
        # R-gotcha) — that can only mis-key games, so fail loudly instead.
        raise ValueError(
            f"scoreboard game-id count mismatch: {len(game_ids)} /contests/ links "
            f"vs {n_assignable} assignable games — page layout drift?"
        )
    # Doubleheaders can repeat both schools, but each contest has its own
    # box. A repeated ID could otherwise silently merge two separate games.
    if len(set(game_ids)) != len(game_ids):
        raise ValueError("scoreboard repeats a contest ID across games")
    id_found: list[str | None] = [None] * len(away_scores)
    id_iter = iter(game_ids)
    for i, ok in enumerate(assignable):
        if ok:
            id_found[i] = next(id_iter)

    return id_found


def parse_ncaa_bb_scoreboard(
    html: str,
    date: str,
    *,
    season_id: int | None = None,
) -> pl.DataFrame:
    """Parse a stats.ncaa.org scoreboard page into one row per game.

    Pure core shared by the MBB and WBB date-games scrapers — the transform
    half of bigballR ``get_date_games`` (all_functions.R:1336-1426), applied
    to an already-fetched ``/season_divisions/{sid}/scoreboards`` page.

    The first ``<table>`` on the page lays out each game as a 5-row block
    (R: ``starting_rows <- (1:(nrow(table)/5))*5 - 4``):
    block row 1 = date/time, away team, nested line-score table, final away
    score, neutral-site cell, attendance (direct cells V1/V3/V5/V6/V7);
    rows 2-3 = the nested line-score table's own rows; row 4 = home team +
    final home score (V2/V3); row 5 = the "Box Score" link cell (V1). Cells
    are the row's DIRECT ``<td>`` children — see the module docstring for why
    this (and not rvest's nested-cell expansion) is the correct readout.

    Game ids come from ``/contests/{id}/box_score`` hrefs in the raw HTML and
    are assigned, in document order, to the games that are neither
    ``"Canceled"`` nor ``"Ppd"`` and have a box-score link (M:1361-1367).

    Args:
        html: Raw scoreboard-page HTML.
        date: The requested date, ``"MM/DD/YYYY"`` (echoed into the output;
            R derives ``Date``/``Start_Time`` from the page's own date cell,
            and so does this port — *date* is only used for messages upstream).
        season_id: When given, drop any extracted game id equal to it
            (R: ``game_ids[which(!game_ids %in% seasonid)]``, M:1363 — a
            defensive filter against the season id leaking into the link set).

    Returns:
        One row per game with the 14-column :data:`SCOREBOARD_SCHEMA`
        contract. Zero-row frame (same schema) when the page has no game
        blocks.

    Raises:
        ValueError: No ``<table>`` on the page (R: ``stop("No Games Table
            Found")``, M:1337), or the extracted game-id count does not match
            the number of assignable games (R silently recycles — see module
            docstring).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_scoreboard import parse_ncaa_bb_scoreboard
            html = open("scoreboard_18703_11-11-2025.html", encoding="utf-8").read()
            df = parse_ncaa_bb_scoreboard(html, "11/11/2025", season_id=18703)
            print(df.shape)  # (82, 14)

        Pipeline next step (one line)::

            df.filter(pl.col("game_id").is_not_null()).select("game_id", "home", "away")
    """
    rows = _scoreboard_rows(html)
    return _scoreboard_frame(rows, html, season_id)


def _scoreboard_frame(rows: list[list[str]], html: str, season_id: int | None) -> pl.DataFrame:
    """Read five-row game blocks, dropping a ragged tail before assigning contest ids."""
    n_games = len(rows) // 5  # R: 1:(nrow(table)/5) truncates a ragged tail.
    if n_games == 0:
        return _empty_scoreboard()

    def cell(r: int, c: int) -> str | None:
        """0-based cell lookup; short rows read as None (R's NA padding)."""
        row = rows[r]
        return row[c] if c < len(row) else None

    game_dates: list[str] = []
    away_teams: list[str | None] = []
    home_teams: list[str | None] = []
    away_scores: list[str | None] = []
    home_scores: list[str | None] = []
    attendance: list[str | None] = []
    neutral_site: list[bool | None] = []
    box_present: list[bool] = []
    for i in range(n_games):
        s = i * 5
        game_dates.append(cell(s, 0) or "")  # V1[start] (M:1348)
        away_teams.append(cell(s, 2))  # V3[start] (M:1351)
        away_scores.append(cell(s, 4))  # V5[start] (M:1355)
        neutral_cell = cell(s, 5)  # V6[start] != "" (M:1370)
        neutral_site.append(None if neutral_cell is None else neutral_cell != "")
        attendance.append(cell(s, 6))  # V7[start] (M:1349)
        home_teams.append(cell(s + 3, 1))  # V2[start+3] (M:1352)
        home_scores.append(cell(s + 3, 2))  # V3[start+3] (M:1354)
        box_present.append(cell(s + 4, 0) == "Box Score")  # V1[start+4] (M:1358)

    id_found = _scoreboard_game_ids(html, season_id, away_scores, box_present)

    return pl.DataFrame(
        {
            # R: substr(game_date, 1, 10) / substr(game_date, 12, 19) (M:1403-1404).
            "date": [gd[:10] for gd in game_dates],
            "start_time": [gd[11:19] for gd in game_dates],
            "home": [_clean_team(t) for t in home_teams],
            "away": [_clean_team(t) for t in away_teams],
            "box_id": id_found,
            "game_id": id_found,  # BoxID == GameID in current bigballR (M:1407-1408).
            "home_score": home_scores,
            "away_score": away_scores,
            "attendance": attendance,
            "neutral_site": neutral_site,
            # Wins/losses parse from the RAW team string, before cleanup (M:1387-1394).
            "home_wins": [_extract_int(_WINS_RE, t) for t in home_teams],
            "home_losses": [_extract_int(_LOSSES_RE, t) for t in home_teams],
            "away_wins": [_extract_int(_WINS_RE, t) for t in away_teams],
            "away_losses": [_extract_int(_LOSSES_RE, t) for t in away_teams],
        },
        schema=SCOREBOARD_SCHEMA,
    )


def _resolve_conference_id(conference: str) -> int:
    """Fold a conference name to its stats.ncaa.org id (M:1216-1259).

    Normalization strips ALL non-``[0-9A-Za-z=.]`` characters then lowercases
    (deliberate fix of R's first-char-only ``sub`` — module docstring).
    ``"All"`` resolves to 0, the scoreboard's every-conference filter.

    Raises:
        ValueError: *conference* names no known conference. R falls back to 0
            ("all conferences") instead, which silently returned an unfiltered
            scoreboard for any unlisted label.
    """
    cid = NCAA_BB_CONFERENCE_IDS.get(_CONF_NORM_RE.sub("", conference).lower())
    if cid is None:
        valid = ", ".join(repr(labels[0]) for labels in _NCAA_BB_CONFERENCE_LABELS.values())
        raise ValueError(f"Unknown conference {conference!r}; expected one of {valid}, or pass conference_id=")
    return cid


def _season_id_for_date(d: date_cls, league: str, fetch_html: Callable[[str], str] | None = None) -> int:
    """Resolve the D-I ``season_divisions`` id for the season *d* falls in.

    NCAA's academic year turns over on July 1, so a date belongs to academic year ``d.year + 1``
    from July on and ``d.year`` before. The id comes from the shared table, or one live lookup
    for a season opened after the package was built (see
    :func:`~sportsdataverse.scrape.ncaa.seasons.ncaa_season_division_id`).

    Raises:
        ValueError: ``"Season Not Available"`` -- stats.ncaa.org lists no such season (deliberate fix
            of R's type-unstable string return, M:1210-1212).
    """
    academic_year = d.year + 1 if d.month >= 7 else d.year
    try:
        return ncaa_season_division_id(league, academic_year=academic_year, fetch_html=fetch_html)
    except SeasonNotFoundError as exc:  # this module's documented contract is ValueError
        raise ValueError(f"Season Not Available: {exc} (date {d.isoformat()})") from exc


def _ncaa_bb_date_games(
    date: str | None,
    *,
    conference: str,
    conference_id: int | None,
    fetcher: NcaaFetcher | None,
    league: str,
) -> pl.DataFrame:
    """Shared fetch-and-parse core behind the MBB/WBB date-games scrapers.

    Args:
        date: ``"MM/DD/YYYY"``; ``None`` -> yesterday (R's default,
            ``format(Sys.Date() - 1, "%m/%d/%Y")``, M:1120).
        conference: Conference name, resolved via
            :func:`_resolve_conference_id` (raises on an unknown name).
            ``"All"`` -> 0.
        conference_id: Explicit id override (R's ``conference.ID``; wins over
            *conference* when given, M:1261-1263).
        fetcher: Injectable :class:`~sportsdataverse.mbb.mbb_ncaa_fetch
            .NcaaFetcher`. ``None`` -> ``NcaaFetcher.with_browser()`` — the
            scoreboard page is JS-rendered behind Akamai bm-verify, so the
            browser transport is the working default (the R equivalent is
            ``use_chromote=TRUE``).
        league: ``"mbb"`` or ``"wbb"`` — selects the season-id table (the ONE
            league knob; spec_wbigballr_divergence.md §2.2).

    Returns:
        The :data:`SCOREBOARD_SCHEMA` frame from
        :func:`parse_ncaa_bb_scoreboard`.
    """
    if date is None:
        date = (datetime.now().date() - timedelta(days=1)).strftime("%m/%d/%Y")
    d = datetime.strptime(date, "%m/%d/%Y").date()
    cid = conference_id if conference_id is not None else _resolve_conference_id(conference)

    def _fetch(f: NcaaFetcher) -> tuple[int, str]:
        # One session serves both the (rare) live season-id lookup and the scoreboard itself.
        # force=True on the lookup: it runs only for an unknown season, so a cached page predates it.
        sid = _season_id_for_date(d, league, lambda p: f.fetch_html(p, force=True))
        # R: gsub("[/]", "%2F", date) into the query string (M:1266-1278).
        path = (
            f"season_divisions/{sid}/scoreboards?game_date={date.replace('/', '%2F')}&conference_id={cid}&commit=Submit"
        )
        return sid, f.fetch_html(path)

    if fetcher is None:
        from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher

        # Closed on return: a lingering browser blocks every later Playwright fetcher in the process.
        with NcaaFetcher.with_browser() as browser_fetcher:
            sid, html = _fetch(browser_fetcher)
    else:
        sid, html = _fetch(fetcher)
    return parse_ncaa_bb_scoreboard(html, date, season_id=sid)


@overload
def ncaa_mbb_date_games(
    date: str | None = ...,
    *,
    conference: str = ...,
    conference_id: int | None = ...,
    fetcher: NcaaFetcher | None = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def ncaa_mbb_date_games(
    date: str | None = ...,
    *,
    conference: str = ...,
    conference_id: int | None = ...,
    fetcher: NcaaFetcher | None = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def ncaa_mbb_date_games(
    date: str | None = None,
    *,
    conference: str = "All",
    conference_id: int | None = None,
    fetcher: NcaaFetcher | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Discover every NCAA MBB game played on a date (bigballR ``get_date_games``).

    Fetches ``stats.ncaa.org/season_divisions/{sid}/scoreboards`` for the
    date's season and returns one row per game with the ``/contests/{id}``
    game id needed by the play-by-play / box-score scrapers. Port of bigballR
    ``get_date_games`` (all_functions.R:1119-1427).

    Args:
        date: ``"MM/DD/YYYY"``. Defaults to yesterday (R default).
        conference: Conference name filter (e.g. ``"ACC"``, ``"Big Ten"``,
            ``"Metro"`` / ``"MAAC"``); case/punctuation-insensitive, and both
            the current stats.ncaa.org label and bigballR's abbreviation work.
            Default ``"All"`` (every conference). Unknown names raise.
        conference_id: Explicit stats.ncaa.org conference id; overrides
            *conference* when given (R's ``conference.ID``).
        fetcher: Injectable :class:`~sportsdataverse.mbb.mbb_ncaa_fetch
            .NcaaFetcher` (tests pass an offline fake). ``None`` uses
            ``NcaaFetcher.with_browser()`` — the page is JS-rendered behind
            Akamai bm-verify, so the browser transport is the live default.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per game with columns ``date, start_time, home, away, box_id,
        game_id, home_score, away_score, attendance, neutral_site, home_wins,
        home_losses, away_wins, away_losses`` (:data:`SCOREBOARD_SCHEMA`).
        Scores stay Utf8 — they hold ``"Canceled"`` / ``"Ppd"`` for unplayed
        games; ``game_id`` is null for games without a box score.

    Raises:
        ValueError: The date's season has no known ``season_divisions`` id
            (R returns the string ``"Season Not Available"`` — deliberate
            fix), *conference* is not a known conference (R falls back to all
            conferences), the date is not ``MM/DD/YYYY``, the fetched page has
            no games table, or the game-id link count mismatches the schedule.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_scoreboard import ncaa_mbb_date_games
            games = ncaa_mbb_date_games("11/11/2025")
            print(games.shape)

        Useful parameter combination::

            acc_pd = ncaa_mbb_date_games("02/01/2025", conference="ACC",
                                         return_as_pandas=True)

        Pipeline next step (one line)::

            games.filter(pl.col("game_id").is_not_null())["game_id"].to_list()

    See Also:
        * `hoopR <https://hoopR.sportsdataverse.org>`_ -- R men's basketball companion package
        * `wehoop <https://wehoop.sportsdataverse.org>`_ -- R women's basketball companion package
    """
    df = _ncaa_bb_date_games(
        date,
        conference=conference,
        conference_id=conference_id,
        fetcher=fetcher,
        league="mbb",
    )
    if return_as_pandas:
        return _as_pandas(df)
    return df
