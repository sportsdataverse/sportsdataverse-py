"""Runtime getter + parser for the generated KenPom wrappers (:mod:`sportsdataverse.mbb.kenpom`).

`kenpom.com <https://kenpom.com>`_ is Ken Pomeroy's men's college-basketball
ratings site. Every table this module reaches is **subscriber-only**: the pages
are served over plain HTTP with no API, and the gate is a session cookie minted
by a username/password login. The shared login/proxy/HTML layer lives in
:mod:`sportsdataverse._subscription_http`; this module supplies only the
KenPom-specific description of it plus the two callables the generated wrappers
import (``_get`` and ``parse_kenpom_page``).

This is the Python port of hoopR's ``kp_*()`` family (``R/kp_*.R`` +
``login()`` / ``.kp_get_page()`` in ``R/utils.R``), with three deliberate
divergences:

* **One wrapper per URL, all tables returned.** hoopR ships four functions
  (``kp_team_schedule``, ``kp_team_players``, ``kp_team_depth_chart``,
  ``kp_team_lineups``) that each fetch the *same* ``team.php`` page and keep a
  different table off it -- four logins and four fetches for one page. Here
  ``kenpom_team(team=, y=)`` fetches once and returns every table on the page
  keyed by its HTML ``id``. Same for ``player-expanded.php`` (hoopR's
  ``kp_minutes_matrix`` + ``kp_team_player_stats``).
* **No hardcoded header vectors.** hoopR carries ~44 ``header_cols <- c(...)``
  literals, several of them year-conditional, because ``rvest::html_table()``
  flattens KenPom's two-row ``<thead>`` into an unusable single row.
  :func:`sportsdataverse._subscription_http.html_tables` derives the same names
  from the ``MultiIndex`` ``pandas.read_html`` builds, so a KenPom column
  addition widens the frame instead of silently shifting every column.
* **The depth chart is recovered from a ``<script>`` tag, not a ``<table>``.**
  KenPom retired the static ``#dc-table`` depth-chart table (hoopR issue
  sportsdataverse/hoopR#152); ``team.php`` now renders it client-side from a
  ``const players = [...]`` JSON array. :func:`_depth_chart_table` extracts
  that array directly, since :func:`~sportsdataverse._subscription_http.html_tables`
  only ever sees ``<table>`` elements (``<script>`` contents are stripped
  before parsing so they can't contaminate a real table's cell text). Mirrors
  hoopR's ``kp_team_depth_chart()``, minus its hardcoded column list; the
  result is merged into ``kenpom_team()``'s returned dict under the
  ``"depth_chart"`` key.

Credentials come from ``KENPOM_EMAIL`` / ``KENPOM_PW`` (hoopR's ``KP_USER`` /
``KP_PW`` are also accepted, so an existing R environment works unchanged), or
from ``email=`` / ``password=`` on any call. Proxy from ``proxy=``,
``SDV_PY_KENPOM_PROXY``, or ``SDV_PY_PROXY``.
"""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas, _zero_padded
from sportsdataverse._parser_common import _json_normalize
from sportsdataverse._subscription_http import (
    SubscriptionSite,
    get_html,
    has_credentials,
    html_tables,
)
from sportsdataverse._subscription_http import login as _login
from sportsdataverse.dl_utils import underscore

if TYPE_CHECKING:  # pragma: no cover -- annotation-only imports
    import pandas as pd
    import requests

__all__ = [
    "KENPOM",
    "_get",
    "kenpom_login",
    "has_kenpom_login",
    "parse_kenpom_page",
    "parse_kenpom_win_probability",
]

KENPOM = SubscriptionSite(
    name="KenPom",
    base_url="https://kenpom.com",
    login_url="https://kenpom.com/index.php",
    user_field="email",
    password_field="password",
    # KENPOM_* first; KP_USER / KP_PW are hoopR's names, honored for R parity.
    email_env=("KENPOM_EMAIL", "KP_USER", "SDV_PY_KENPOM_EMAIL"),
    password_env=("KENPOM_PW", "KP_PW", "SDV_PY_KENPOM_PW"),
    proxy_env="SDV_PY_KENPOM_PROXY",
    extra_form={"submit": "Login"},
    default_action="handlers/login_handler.php",
    signup_url="https://kenpom.com/register.php",
    # the renewal page a logged-in, expired account gets for every member page (seen 2026-12-15)
    lapsed_marker=r"available to active subscribers only",
)


def kenpom_login(
    email: str | None = None,
    password: str | None = None,
    *,
    proxy: Any = None,
) -> requests.Session:
    """Log into kenpom.com and return the authenticated session.

    The Python counterpart of hoopR's ``login()``. Calling this directly is
    optional -- every wrapper logs in on demand and reuses a cached session --
    but it is the fastest way to verify credentials or a proxy before a long
    pull, and the returned session can be passed to a wrapper as ``session=``.

    Args:
        email: KenPom account e-mail. Falls back to ``KENPOM_EMAIL`` /
            ``KP_USER`` / ``SDV_PY_KENPOM_EMAIL``.
        password: KenPom password. Falls back to ``KENPOM_PW`` / ``KP_PW`` /
            ``SDV_PY_KENPOM_PW``.
        proxy: Proxy URL ``str`` or ``requests`` ``proxies=`` ``dict``. Falls
            back to ``SDV_PY_KENPOM_PROXY`` then ``SDV_PY_PROXY``.

    Returns:
        An authenticated :class:`requests.Session` carrying the subscription
        cookie and the resolved proxy.

    Raises:
        RuntimeError: When credentials cannot be resolved, or KenPom rejects them.

    Example:
        Verify a subscription + proxy before a backfill::

            from sportsdataverse.mbb import kenpom_login

            session = kenpom_login(proxy="http://user:pw@proxy.example:8080")
    """
    return _login(KENPOM, email, password, proxy=proxy)


def has_kenpom_login() -> bool:
    """Whether KenPom credentials are set in the environment.

    The Python counterpart of hoopR's ``has_kp_user_and_pw()``; gates a live
    test without attempting a login.

    Returns:
        ``True`` when both an e-mail and a password resolve from the environment.

    Example:
        Skip a live test cleanly::

            import pytest
            from sportsdataverse.mbb import has_kenpom_login

            pytestmark = pytest.mark.skipif(not has_kenpom_login(), reason="no KenPom login")
    """
    return has_credentials(KENPOM)


def _get(
    url: str,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    **kwargs: Any,
) -> str:
    """GET an authenticated kenpom.com page and return its raw HTML.

    The getter the generated wrappers in :mod:`sportsdataverse.mbb.kenpom` call.
    Auth and proxy kwargs are consumed here; everything else is forwarded to
    :func:`sportsdataverse.dl_utils.download`.

    Args:
        url: Fully-qualified kenpom.com URL built by the wrapper.
        params: Query-string parameters; ``None`` values are dropped.
        headers: Extra request headers merged over the defaults. KenPom's auth is
            the session cookie, not a header, so this is rarely needed -- the
            generated wrappers expose it because the family is marked ``auth: true``.
        **kwargs: ``email``, ``password``, ``proxy`` and ``session`` steer auth;
            the rest (``timeout``, ``num_retries``, ...) reach ``download``.

    Returns:
        The page HTML as ``str``.

    Raises:
        RuntimeError: When credentials cannot be resolved or are rejected.
        NoDataError: kenpom.com answered 404.
        ValueError: kenpom.com answered 400 / 422 -- the request is wrong.
        AssetFetchError: Any other non-2xx or a connection failure after retries, or
            an empty 200 -- an error page is never returned as HTML to parse. Also the
            login page a dead or replaced session gets (A-M19; the cached session is dropped,
            so the next call logs in again), and the subscribers-only notice a logged-in
            account gets once its subscription has lapsed (the session is kept, since a fresh
            login gets the same page: renew the subscription or use another account).

    Example:
        Fetch the 2025 ratings page (needs a live subscription)::

            from sportsdataverse.mbb.kenpom_runtime import _get

            html = _get("https://kenpom.com/index.php", {"y": 2025})
    """
    return get_html(KENPOM, url, params, headers=headers, **kwargs)


def _drop_repeated_headers(frame: pl.DataFrame) -> pl.DataFrame:
    """Drop KenPom's in-table header repeats and blank separator rows.

    KenPom re-renders its header row every ~40 data rows so a long table stays
    readable while scrolling. Those repeats land in the body as data (the 2025
    ratings page yields 382 rows for 364 teams: 18 junk rows). hoopR removes them
    with ``filter(!is.na(as.numeric(SOS.OppO)))`` -- a hardcoded column. This finds
    the anchor generically: the first column that parses as a number for at least
    half the rows, then keeps only rows where it parses.

    Args:
        frame: A parsed KenPom table.

    Returns:
        The frame without header-repeat or all-null rows.
    """
    for col in frame.columns:
        if frame.schema[col] != pl.Utf8 or col == "jersey":  # a jersey is text, never the anchor
            continue
        parsed = frame[col].str.strip_chars().str.replace(r"^\+", "").cast(pl.Float64, strict=False)
        if len(frame) and parsed.is_not_null().sum() / len(frame) >= 0.5:
            return frame.filter(parsed.is_not_null())
    return frame.filter(~pl.all_horizontal(pl.all().is_null()))


#: A value, and its national rank when the cell has one: ``16.0<br><span class="seed">294</span>`` reads "16.0 294".
_RANKED_VALUE_RE = r"^([+-]?\d+(?:\.\d+)?)(?:\s+(\d{1,3}))?$"


def _split_position_ranks(frame: pl.DataFrame) -> pl.DataFrame:
    """Split the rank off each value of a game plan position table, into a ``<column>_rk`` column.

    The three position tables of ``gameplan.php`` hold the team's row, with a national rank under each value,
    and a ``D-I Avg`` row without ranks. Left joined, the team's row does not parse as numbers, so
    :func:`_drop_repeated_headers` took it for a repeated header and dropped it.

    Args:
        frame: A parsed KenPom table.

    Returns:
        The frame with a text ``<column>_rk`` after each value column, null in the ``D-I Avg`` row. Any other
        table comes back unchanged.
    """
    label, *values = frame.columns or [""]
    if not values or frame.schema[label] != pl.Utf8 or not (frame[label] == "D-I Avg").any():
        return frame
    if not all(frame.schema[c] == pl.Utf8 and frame[c].str.contains(_RANKED_VALUE_RE).all() for c in values):
        return frame
    parts = [frame[c].str.extract(_RANKED_VALUE_RE, i).alias(n) for c in values for i, n in ((1, c), (2, f"{c}_rk"))]
    return pl.DataFrame([frame[label], *parts])


def _split_ncaa_seed(frame: pl.DataFrame) -> pl.DataFrame:
    """Split the NCAA tournament seed off KenPom's team label into its own column.

    KenPom appends a tournament seed (and sometimes a ``*`` marker) to the team
    name, so the flagship ratings table reads ``"Duke 1"``, not ``"Duke"`` -- which
    silently breaks every join on team name. hoopR strips it the same way.

    Args:
        frame: A parsed KenPom table, with or without a ``team`` column.

    Returns:
        The frame with a cleaned ``team`` and an added Int64 ``ncaa_seed``
        (null for unseeded teams). Returned unchanged when there is no ``team``.
    """
    if "team" not in frame.columns or frame.schema["team"] != pl.Utf8:
        return frame
    return frame.with_columns(
        frame["team"].str.extract(r"\s(\d{1,2})\s*\**\s*$", 1).cast(pl.Int64, strict=False).alias("ncaa_seed"),
        frame["team"].str.replace(r"\s*\d{1,2}\s*\**\s*$", "").str.strip_chars().alias("team"),
    )


#: Columns that hold a jersey, a label and never a number: an HTML table's, and the depth chart's.
_JERSEY_COLUMNS = ("jersey", "number")


def _jersey_column(table: Any) -> dict[int, str]:
    """KenPom's jersey column in a ``<table>``, as ``{position: "jersey"}`` (R48b-7).

    A box score heads it ``<th class="number">``. A team roster table (``team.php``,
    ``player-expanded.php``) leaves the first two headers blank (jersey, player) before
    ``Ht`` and links the player in the second cell; ``player.php`` shares that header but its
    first cell is the season, so the player link is what tells them apart. A jersey is a
    label, so it is text on every page: ``"00"`` is not ``"0"``, and a season of pages stacks
    without a String / Float64 clash.
    """
    row = table.find("tr")
    cells = row.find_all(["th", "td"]) if row else []
    numbered = [j for j, cell in enumerate(cells) if "number" in (cell.get("class") or [])]
    if numbered:
        return dict.fromkeys(numbered, "jersey")
    if [cell.get_text(strip=True) for cell in cells[:3]] != ["", "", "Ht"]:
        return {}
    for body_row in table.find_all("tr")[1:]:
        tds = body_row.find_all("td", recursive=False)
        if len(tds) > 1 and tds[1].find("a", href=re.compile(r"(^|/)player\.php")):
            return {0: "jersey"}
    return {}


def _cast_numerics(frame: pl.DataFrame) -> pl.DataFrame:
    """Cast every fully-numeric text column to Int64 or Float64.

    KenPom serves everything as text, and signed values carry a leading ``+``
    (``"+9.46"``) that a bare cast rejects. A column converts only when EVERY
    non-null value parses, so ``w_l`` (``"35-4"``), ``conf`` and ``team`` stay text,
    and never when a value is zero-padded (jersey ``"00"`` would collide with ``"0"``)
    or the column is a jersey (:data:`_JERSEY_COLUMNS`).

    Args:
        frame: A parsed KenPom table.

    Returns:
        The frame with numeric-looking columns typed.
    """
    # box pages write a pair with a non-breaking hyphen ("4\u20112"), every other page with "-"
    out = frame = frame.with_columns(pl.col(pl.Utf8).str.replace_all("\u2011", "-", literal=True))
    for col in frame.columns:
        if frame.schema[col] != pl.Utf8 or col in _JERSEY_COLUMNS or _zero_padded(frame[col]):
            continue
        cleaned = frame[col].str.strip_chars().str.replace(r"^\+", "")
        parsed = cleaned.cast(pl.Float64, strict=False)
        # every non-null string had to parse, and the column must not be all-null
        if parsed.is_null().sum() != frame[col].is_null().sum() or parsed.is_not_null().sum() == 0:
            continue
        integral = parsed.drop_nulls().eq(parsed.drop_nulls().round(0)).all()
        out = out.with_columns((parsed.cast(pl.Int64) if integral else parsed).alias(col))
    return out


_WP_VAR_RE = {name: re.compile(rf"var {name}\s*=\s*([\[{{].*?[\]}}])\s*;", re.DOTALL) for name in ("dataset", "runs")}
_WP_DATA_RE = re.compile(r"var data\s*=\s*\{(.*?)\}\s*makeWP", re.DOTALL)
# one ``key:value`` pair of a JS object literal: a bare or quoted key, then a single- or double-quoted
# string (its own quote ``\``-escaped) or a bare token (number / identifier) value
_JS_PAIR_RE = re.compile(r"""['"]?(\w+)['"]?\s*:\s*('(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|[^,}\s]+)""")
_JS_MISSING = ("null", "undefined", "NaN")
# hoopR kp_winprob() names, after its janitor::clean_names()
_WP_DATASET_NAMES = {
    "Pd": "period",
    "WP": "wp",
    "TL": "time_left",
    "VS": "visitor_score",
    "HS": "home_score",
    "VSc": "visitor_scoring",
    "HSc": "home_scoring",
    "P": "possession_team",
    "PN": "possession_number",
}
_WP_RUNS_NAMES = {"Start": "start", "End": "end", "V": "visitor", "H": "home"}
_WP_GAME_NAMES = {
    "gid": "game_id",
    "year": "year",
    "dateOfGame": "full_date",
    "ymd": "date",
    "gameTime": "game_time",
    "venue": "venue",
    "city": "city",
    "team1": "team1",
    "score1": "team1score",
    "rank1": "team1_rk",
    "team2": "team2",
    "score2": "team2score",
    "rank2": "team2_rk",
    "srank_dominance": "dominance_season_rk",
    "srank_tension": "tension_season_rk",
    "srank_excitement": "excitement_season_rk",
    "srank_favchg": "lead_changes_season_rk",
    "srank_minWP": "minimum_wp_season_rk",
    "rank_dominance": "dominance_rk",
    "rank_tension": "tension_rk",
    "rank_excitement": "excitement_rk",
    "rank_favchg": "lead_changes_rk",
    "rank_minWP": "minimum_wp_rk",
    "dominance": "dominance",
    "tension": "tension",
    "excitement": "excitement",
    "favchg": "favchg",
    "minWP": "min_wp",
}
# The win-probability frames have fixed dtypes, the returns table's: typing each game by its own values made an
# empty ``runs`` all text and a ``minWP`` of '0.0000' an integer. A column in neither set is Int64.
_WP_TEXT = frozenset({"possession_team", "full_date", "date", "game_time", "venue", "city", "team1", "team2"})
_WP_FLOAT = frozenset({"wp", "time_left", "dominance", "tension", "excitement", "min_wp", "start", "end"})


def _js_object(body: str) -> dict[str, str | None]:
    """The ``key -> value`` text of one JS object literal body (quotes stripped, ``\\'`` unescaped, null -> None)."""
    out: dict[str, str | None] = {}
    for key, value in _JS_PAIR_RE.findall(body):
        if value[0] in "'\"":
            out[key] = re.sub(r"\\(.)", r"\1", value[1:-1])
        else:
            out[key] = None if value in _JS_MISSING else value
    return out


def _js_records(literal: str, names: dict[str, str]) -> pl.DataFrame:
    """A JS array of flat object literals -> a text frame with hoopR's column names, in ``names`` order."""
    rows = [_js_object(body) for body in re.findall(r"\{(.*?)\}", literal, re.DOTALL)]
    return pl.DataFrame(
        [{new: row.get(old) for old, new in names.items()} for row in rows],
        schema=dict.fromkeys(names.values(), pl.Utf8),
    )


def _wp_typed(frame: pl.DataFrame) -> pl.DataFrame:
    """Cast a text win-probability frame to its fixed dtypes; a value that does not parse is null."""
    numbers = [c for c in frame.columns if c not in _WP_TEXT]
    # via Float64 so "7.0" is 7, not null
    parsed = frame.with_columns(
        pl.col(numbers).cast(pl.Utf8).str.strip_chars().str.replace(r"^\+", "").cast(pl.Float64, strict=False)
    )
    return parsed.with_columns(pl.col([c for c in numbers if c not in _WP_FLOAT]).cast(pl.Int64, strict=False))


def _wp_frames(raw: str) -> dict[str, pl.DataFrame]:
    """The win-probability page's three typed frames, or ``{}`` when its script declares no game or dataset."""
    data = _WP_DATA_RE.search(raw or "")
    dataset = _WP_VAR_RE["dataset"].search(raw or "")
    if data is None or dataset is None:
        return {}
    game = _js_object(data.group(1))
    game_data = pl.DataFrame(
        [{new: game.get(old) for old, new in _WP_GAME_NAMES.items()}],
        schema=dict.fromkeys(_WP_GAME_NAMES.values(), pl.Utf8),
    )
    keys = [pl.lit(game.get("gid")).alias("game_id"), pl.lit(game.get("year")).alias("year")]
    runs = _WP_VAR_RE["runs"].search(raw)
    tidied = {
        "winprob_dataset": _js_records(dataset.group(1), _WP_DATASET_NAMES).with_columns(keys),
        "game_data": game_data,
        "runs": _js_records(runs.group(1) if runs else "[]", _WP_RUNS_NAMES).with_columns(keys),
    }
    tidied = {k: _wp_typed(v) for k, v in tidied.items()}
    return tidied


def parse_kenpom_win_probability(
    raw: str,
    *,
    return_as_pandas: bool = False,
) -> dict[str, pl.DataFrame | pd.DataFrame]:
    """Parse KenPom's ``winprob.php`` page, which draws its chart from an embedded script.

    The page has no data table: a ``<script>`` declares ``var dataset=[...]`` (one row per
    possession change or score), ``var runs=[...]`` (the scoring runs) and ``var data={...}`` (the game
    and its rankings). The port of hoopR's ``kp_winprob()``, with the same three keys and
    column names; every frame also carries ``game_id`` and ``year`` so the three join.

    Args:
        raw: The page HTML from :func:`_get`.
        return_as_pandas: Return ``pandas.DataFrame`` values instead of polars.

    Returns:
        ``{"winprob_dataset", "game_data", "runs"}``. The dtypes are fixed, so the frames of
        one game join on ``game_id`` / ``year`` and the same frame of many games stacks, also
        for a game with no scoring run (an empty ``runs``). Empty when the page carries no
        win-probability script (a bad game id).

        ``winprob_dataset``, one row per possession change or score:

        | col_name          | type    | description                                                   |
        |-------------------|---------|---------------------------------------------------------------|
        | period            | Int64   | Period (1 and 2 are the halves).                              |
        | wp                | Float64 | Visitor's win probability, 0 to 1.                            |
        | time_left         | Float64 | Minutes left, counting down from 40 at the tip.               |
        | visitor_score     | Int64   | Visitor's score.                                              |
        | home_score        | Int64   | Home team's score.                                            |
        | visitor_scoring   | Int64   | 1 when the visitor scored on this row, else 0.                |
        | home_scoring      | Int64   | 1 when the home team scored on this row, else 0.              |
        | possession_team   | Utf8    | Team of the possession: "V" visitor, "H" home, "" at the tip. |
        | possession_number | Int64   | That team's possession count.                                 |
        | game_id           | Int64   | KenPom game id.                                               |
        | year              | Int64   | Season (4-digit ending year).                                 |

        ``game_data``, one row:

        | col_name               | type    | description                                         |
        |------------------------|---------|-----------------------------------------------------|
        | game_id                | Int64   | KenPom game id.                                     |
        | year                   | Int64   | Season (4-digit ending year).                       |
        | full_date              | Utf8    | Long date (Saturday, February 1, 2025).             |
        | date                   | Utf8    | ISO date.                                           |
        | game_time              | Utf8    | Tip time as shown on the page.                      |
        | venue                  | Utf8    | Arena.                                              |
        | city                   | Utf8    | City and state.                                     |
        | team1                  | Utf8    | Visitor.                                            |
        | team1score             | Int64   | Visitor's final score.                              |
        | team1_rk               | Int64   | Visitor's KenPom rank on the page.                  |
        | team2                  | Utf8    | Home team.                                          |
        | team2score             | Int64   | Home team's final score.                            |
        | team2_rk               | Int64   | Home team's KenPom rank on the page.                |
        | dominance_season_rk    | Int64   | Season rank of the game's dominance.                |
        | tension_season_rk      | Int64   | Season rank of the game's tension.                  |
        | excitement_season_rk   | Int64   | Season rank of the game's excitement.               |
        | lead_changes_season_rk | Int64   | Season rank of the game's lead changes.             |
        | minimum_wp_season_rk   | Int64   | Season rank of the game's minimum WP.               |
        | dominance_rk           | Int64   | Overall rank of the game's dominance, as served.    |
        | tension_rk             | Int64   | Overall rank of the game's tension, as served.      |
        | excitement_rk          | Int64   | Overall rank of the game's excitement, as served.   |
        | lead_changes_rk        | Int64   | Overall rank of the game's lead changes, as served. |
        | minimum_wp_rk          | Int64   | Overall rank of the game's minimum WP, as served.   |
        | dominance              | Float64 | KenPom's dominance score.                           |
        | tension                | Float64 | KenPom's tension score.                             |
        | excitement             | Float64 | KenPom's excitement score.                          |
        | favchg                 | Int64   | Times the win-probability favorite changed.         |
        | min_wp                 | Float64 | The winner's lowest win probability.                |

        ``runs``, one row per scoring run:

        | col_name | type    | description                             |
        |----------|---------|-----------------------------------------|
        | start    | Float64 | Minutes left when the run started.      |
        | end      | Float64 | Minutes left when the run ended.        |
        | visitor  | Int64   | Points the visitor scored in the run.   |
        | home     | Int64   | Points the home team scored in the run. |
        | game_id  | Int64   | KenPom game id.                         |
        | year     | Int64   | Season (4-digit ending year).           |

    Example:
        A completed game (needs a live subscription)::

            from sportsdataverse.mbb import kenpom_win_probability

            wp = kenpom_win_probability(game_id=3577, year=2025)
            wp["winprob_dataset"].select("period", "time_left", "wp").tail()

    See Also:
        :func:`parse_kenpom_page`: the parser for every KenPom page that serves HTML tables.
        hoopR's ``kp_winprob()``: https://hoopR.sportsdataverse.org
    """
    tidied = _wp_frames(raw)
    if return_as_pandas:
        return {k: _as_pandas(v) for k, v in tidied.items()}
    return tidied


_DEPTH_CHART_RE = re.compile(r"const players\s*=\s*(\[.*?\]);", re.DOTALL)


def _depth_chart_table(raw: str) -> pl.DataFrame | None:
    """Extract KenPom's client-rendered depth-chart table from ``team.php``.

    See the module docstring's third divergence for why this can't just be
    another entry in :func:`~sportsdataverse._subscription_http.html_tables`'s
    output -- the data isn't in a ``<table>`` at all.

    Args:
        raw: The page HTML from :func:`_get`.

    Returns:
        A polars DataFrame (one row per rostered player), or ``None`` when the
        page carries no matching script -- an unauthenticated page, a
        page/parser this doesn't apply to, or a further site change.
    """

    match = _DEPTH_CHART_RE.search(raw or "")
    if match is None:
        return None
    try:
        records = json.loads(match.group(1))
    except json.JSONDecodeError:
        return None
    if not records:
        return pl.DataFrame()
    for record in records:  # the jersey is text ("00" is not 0), also if KenPom ever serves it unquoted
        if record.get("Number") is not None:
            record["Number"] = str(record["Number"])
    frame = _json_normalize(records)
    frame.columns = [underscore(c) for c in frame.columns]
    out = pl.from_pandas(frame)
    return out.with_columns(pl.col("number").cast(pl.Utf8)) if "number" in out.columns else out


# The unlabeled text cells of a schedule (overtime, tournament and MVP markers, the starter's bullet). A team or
# player with none has an all-null column, which has no value to take a type from.
_SCHEDULE_TEXT = frozenset({"6", "10", "result_rk", "site_rk_rk", "st"})


def _schedule_markers_as_text(key: str, frame: pl.DataFrame) -> pl.DataFrame:
    """A schedule whose empty marker columns are text, so one team's games stack with another's."""
    if not key.startswith("schedule_table"):
        return frame
    # Some HTML parsers retain the bare entity in captured overtime cells.
    # Do not change team names or interpret a real overtime marker as missing.
    markers = [
        c
        for c in frame.columns
        if c in _SCHEDULE_TEXT and (frame.schema[c] == pl.String or frame[c].null_count() == frame.height)
    ]
    return (
        frame.with_columns(pl.col(c).cast(pl.String).replace(["&nbsp", "&nbsp;"], None) for c in markers)
        if markers
        else frame
    )


def parse_kenpom_page(
    raw: str,
    *,
    return_as_pandas: bool = False,
) -> dict[str, pl.DataFrame | pd.DataFrame]:
    """Parse a KenPom page into one cleaned DataFrame per HTML table.

    Keys are the table's HTML ``id`` (KenPom's real data tables all carry one --
    ``ratings_table``, ``player_table``, ``schedule_table``, ...), snake-cased.
    ``min_rows=2`` drops the small nav/legend tables KenPom renders alongside
    the data. On ``team.php`` an additional ``"depth_chart"`` key is added when
    present, recovered from an embedded script tag rather than a table -- see
    :func:`_depth_chart_table`.

    Args:
        raw: The page HTML from :func:`_get`.
        return_as_pandas: Return ``pandas.DataFrame`` values instead of polars.

    Returns:
        ``{table_key: DataFrame}``. Empty when the page carried no data table --
        which for a live fetch means the season/team argument found nothing.

    Example:
        Season ratings (needs a live subscription)::

            from sportsdataverse.mbb import kenpom_ratings

            tables = kenpom_ratings(y=2025)
            tables["ratings_table"].head()
    """
    # the jersey is text on every page ("00" is not 0, A-M18 / R48b-7)
    tables = html_tables(raw, min_rows=2, text_columns=_jersey_column)
    tidied = {
        k: _schedule_markers_as_text(
            k, _cast_numerics(_split_ncaa_seed(_drop_repeated_headers(_split_position_ranks(v))))
        )
        for k, v in tables.items()
    }
    depth_chart = _depth_chart_table(raw)
    if depth_chart is not None:
        tidied["depth_chart"] = _cast_numerics(depth_chart)
    if return_as_pandas:
        return {k: _as_pandas(v) for k, v in tidied.items()}
    return tidied
