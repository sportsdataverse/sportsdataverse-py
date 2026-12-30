"""Generate nba_stats/wnba_stats/nbagl_stats endpoint YAML + returns-schemas.

Endpoints and params come from the enriched canonical catalog (Plans 1-2). Column
names and types come from what ``parse_nba_stats_result_sets`` emits on the
committed real capture of each endpoint (``capture_path``), so a table never names a
column the parser does not produce. Idempotent: same inputs -> byte-identical output.

Run: python tools/codegen/gen_nba_stats.py
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse.nba.nba_stats_parsers import _ROW_LIST_SETS, _result_sets, _to_frame

if TYPE_CHECKING or __package__:
    from tools.codegen.gen_soccer_common import rewrite_schema_dir, write_yaml
else:  # Direct invocation puts the generator directory on sys.path.
    from gen_soccer_common import rewrite_schema_dir, write_yaml

ROOT = Path(__file__).resolve().parents[2]
# The docs site (build_docs_index.DOCS_URL; importing it here would pull in the whole docs build).
_DOCS_URL = "https://py.sportsdataverse.org/docs/"
CAT = json.loads((ROOT / "tools/codegen/inputs/nba_canonical_catalog.json").read_text(encoding="utf-8"))
_CAT_BY_SLUG = {e["slug"]: e for e in CAT["endpoints"] if e["family"] == "stats"}

STEMS = {
    "nba_stats": {"host": "https://stats.nba.com", "league": "nba", "league_id": "00", "default_league": "00"},
    "wnba_stats": {"host": "https://stats.wnba.com", "league": "wnba", "league_id": "10", "default_league": "10"},
    # The G League on the NBA host (LeagueID=20). No R package wraps it, so its param defaults are
    # hoopR's (``_league_default``) with the NBA entity ids swapped for G League ones (_GLEAGUE_IDS).
    "nbagl_stats": {"host": "https://stats.nba.com", "league": "nbagl", "league_id": "20", "default_league": "20"},
}
# catalog column type -> R-style returns-schema type
_DTYPE = {
    "integer": "integer",
    "number": "numeric",
    "string": "character",
    "boolean": "logical",
    "unknown": "character",
}
# only endpoints with committed live captures and no upstream deprecation marker
# are codegen-ready (drop untested/barren/dead/deprecated).
_APPLICABLE = ("live",)

# Each endpoint's schema is derived from one committed real capture: by default the
# 2026-08 sweep sample vendored by ``vendor_captures.py``. These use the earlier
# pilot capture instead -- the sweep sample is empty (video) or was taken with
# non-default params (homepagev2 PlayerOrTeam=Player; the wrapper default is Team).
CAPTURE_OVERRIDES = {
    ("nba_stats", "videodetailsasset"): "tests/nba/fixtures/cap_videodetailsasset_nba.json",
    ("nba_stats", "videoevents"): "tests/nba/fixtures/cap_videoevents_nba.json",
    ("nba_stats", "videoeventsasset"): "tests/nba/fixtures/cap_videoeventsasset_nba.json",
    ("wnba_stats", "homepagev2"): "tests/nba/fixtures/cap_homepagev2_wnba.json",
    # nba.com's "Inside the Game" endpoints, probed after the sweep (2026-12-07), so the sweep has no sample
    **{
        ("nba_stats", slug): f"tests/nba/fixtures/cap_{slug}_nba.json"
        for slug in (
            "dunkscoreleaders",
            "gravityleaders",
            "handlescore",
            "leverageleaders",
            "shotqualityleaders",
            "zonedefenseteamleaders",
        )
    },
    **{
        ("wnba_stats", slug): f"tests/nba/fixtures/cap_{slug}_wnba.json"
        for slug in ("gravityleaders", "shotqualityleaders")
    },
}
_POLARS_TO_R = {"Int64": "integer", "Float64": "numeric", "Boolean": "logical"}


# What propagates out of nba_stats_runtime._get: the shared error vocabulary
# (_codegen_runtime._json_text / _transport_errors) plus a missing curl_cffi.
_STATS_RAISES = [
    "ImportError: ``curl_cffi`` is not installed. stats.nba.com/stats.wnba.com "
    "TLS-fingerprint-block plain ``requests``, so the live transport requires it "
    "(``pip install curl_cffi``, or ``pip install sportsdataverse[all]``).",
    "NoDataError: The host answered HTTP 404.",
    "ValueError: The host answered HTTP 400 / 422 (it rejected a parameter value).",
    "AssetFetchError: Any other non-2xx (401 / 403 / 429 / 5xx; a missing required "
    "``Season`` draws an empty HTTP 500), a blank or non-JSON 2xx body, or a "
    "connection failure (timeout, reset), once ``SDV_PY_NBA_STATS_RETRIES`` retries "
    "are exhausted.",
]
_SIBLING = {
    "nba_stats": ("wnba_stats", "wnba", "10"),
    "wnba_stats": ("nba_stats", "nba", "00"),
    "nbagl_stats": ("nba_stats", "nba", "00"),
}
_R_COMPANION = {
    "nba_stats": ("hoopR", "https://hoopR.sportsdataverse.org", "R sister package for the NBA stats API"),
    "wnba_stats": ("wehoop", "https://wehoop.sportsdataverse.org", "R sister package for the WNBA stats API"),
    # No R package wraps the G League stats API; hoopR's nba_* wrappers take the same LeagueID.
    "nbagl_stats": ("hoopR", "https://hoopR.sportsdataverse.org", "R package for the NBA stats API (pass LeagueID 20)"),
}
# Endpoints that opt into the extended docstring contract (Raises + See Also +
# an import-bearing Example). Declared PER ENDPOINT: the family-level
# ``docstring:`` block would rewrite all ~112 wrappers in this family.
_DOCSTRING_ENDPOINTS = ("drafthistory",)
# Curated example args for those endpoints, so the Example block is a real,
# copy-pasteable call rather than the whole draft history.
_EXAMPLE_ARGS: dict[str, dict[str, str]] = {
    "drafthistory": {"season_year_nullable": "2024"},
}
# Parsed-return phrase override for endpoints whose parser returns a dict of
# frames rather than a single DataFrame (video envelope: {Meta:{videoUrls},playlist}).
_VIDEO_PARSED_DOC = (
    "A dict of two DataFrames keyed ``videoUrls`` (clip URLs, durations, "
    "thumbnails) and ``playlist`` (per-event game metadata)"
)
_PARSED_DOC_ENDPOINTS = {
    "videodetailsasset": _VIDEO_PARSED_DOC,
    "videoevents": _VIDEO_PARSED_DOC,
    "videoeventsasset": _VIDEO_PARSED_DOC,
}
# nba.com "Inside the Game" endpoints (probed live 2026-12-07 from a residential IP): a summary naming the history
# boundary, and docstring notes. None uses resultSets: each answers {params, <key>: [{row}, ...]}, which
# parse_nba_stats_result_sets reads as one result set named after the key (nba_stats_parsers._ROW_LIST_SETS).
_NO_HISTORY = (
    "stats.nba.com answers {before} and earlier seasons, and the G League (``league_id='20'``), with an empty "
    "HTTP 500, raised as ``AssetFetchError``."
)
_ALL_TYPES = "Season types ``Regular Season``, ``Playoffs``, ``PlayIn`` and ``IST`` (the NBA Cup) all answer (2025-26)."
_ITG_DOCS: dict[str, dict[str, tuple]] = {
    "nba_stats": {
        "shotqualityleaders": (
            "Shot quality (shot difficulty) leaders, one row per qualified shooter; 2025-26 onward.",
            [
                "Rows come from the payload's ``shots`` list (result set ``Shots``): average shot quality, FG% above "
                "expected, defender distance, hand height and pressure, each with a ``_rank``.",
                "Qualified rows only: stats.nba.com applies a minimum server-side and no query parameter lifts it (a team filter keeps the same cut). Read off the returned minima on 2026-12-07: FGA >= 455 for the full 2025-26 season (125 players), FGA >= 124 about 24 games into 2026-27.",
                _NO_HISTORY.format(before="2024-25"),
                "WNBA rows (2025 and 2026, regular season and playoffs): ``wnba_stats_shotqualityleaders``.",
                _ALL_TYPES,
            ],
        ),
        "gravityleaders": (
            "Gravity leaders, one row per qualified player; 2025-26 onward.",
            [
                "Rows come from the payload's ``leaders`` list (result set ``Leaders``): gravity score on and off "
                "the ball, perimeter and interior, with games, minutes, points, rebounds and assists.",
                "Qualified rows only: stats.nba.com applies a minimum server-side and no query parameter lifts it (a team filter keeps the same cut). Read off the returned minima on 2026-12-07: GP >= 55 and 8.4 minutes a game for the full 2025-26 season (234 players), GP >= 14 early in 2026-27.",
                _NO_HISTORY.format(before="2024-25"),
                "WNBA rows (2025 and 2026, regular season and playoffs): ``wnba_stats_gravityleaders``.",
                _ALL_TYPES,
            ],
        ),
        "leverageleaders": (
            "Leverage leaders, one row per qualified player; 2025-26 onward.",
            [
                "Rows come from the payload's ``leaders`` list (result set ``Leaders``): offense, defense and full "
                "leverage with its shooting, turnover, rebound, creation and on-ball defense components.",
                "Qualified rows only: stats.nba.com applies a minimum server-side and no query parameter lifts it (a team filter keeps the same cut). Read off the returned minima on 2026-12-07: GP >= 57 and 8.5 minutes a game for the full 2025-26 season (234 players), GP >= 15 early in 2026-27.",
                _NO_HISTORY.format(before="2024-25") + " The WNBA (``league_id='10'``) answers HTTP 500 too.",
                _ALL_TYPES,
            ],
        ),
        "zonedefenseteamleaders": (
            "Team zone defense, one row per team; 2025-26 onward.",
            [
                "Rows come from the payload's ``teamZoneDefense`` list (result set ``TeamZoneDefense``): zone "
                "possessions, points per zone possession, and zone vs no-zone shot mix, turnovers, rebounds and FG%.",
                "No qualifier: every team that played (30 in the 2025-26 regular season, 16 in its playoffs).",
                _NO_HISTORY.format(before="2024-25") + " The WNBA (``league_id='10'``) answers HTTP 500 too.",
                "Season types ``Regular Season``, ``Playoffs`` and ``PlayIn`` answer (2025-26); ``IST`` is HTTP 500.",
            ],
        ),
        "iststandings": (
            "NBA Cup group standings, one row per team with its group games side by side; 2023-24 onward.",
            [
                "Rows come from the payload's ``teams`` list (result set ``Standings``, as in ``nba_api``). Each team's "
                "four group games are spread over numbered columns, ``game_id1`` to ``outcome4``.",
            ],
        ),
        "handlescore": (
            "Handle scores, one row per handle (a ball-handling possession segment) scoring 60 or more; 2025-26 onward.",
            [
                "Rows come from the payload's ``handleScores`` list (result set ``HandleScores``). The endpoint "
                "ignores team, player and game filters, so one call returns the whole season (2,456 rows, about "
                "6.7 MB, for the 2025-26 regular season). ``video_data`` is the clip metadata object as a JSON string.",
                "Only handles with ``handle_score`` >= 60 are returned (a server-side cut no parameter lifts): 1 to 7 per game.",
                _NO_HISTORY.format(before="2024-25") + " The WNBA (``league_id='10'``) answers HTTP 500 too.",
                "Season types ``Regular Season`` and ``Playoffs`` answer (2025-26); ``PlayIn`` and ``IST`` are HTTP 500.",
            ],
        ),
        "dunkscoreleaders": (
            "Dunk scores, one row per dunk; 2024-25 onward.",
            [
                "Rows come from the payload's ``dunks`` list (result set ``Dunks``): the dunk's score, its jump, "
                "power, style and defensive-contest parts, passer and shooter, and the play's game and clock.",
                "No qualifier: every dunk (11,533 in the 2025-26 regular season).",
                _NO_HISTORY.format(before="2023-24") + " The WNBA (``league_id='10'``) answers HTTP 500 too.",
                "``team_id_nullable``, ``player_id_nullable`` and ``game_id_nullable`` filter the season's dunks.",
                _ALL_TYPES,
            ],
        ),
    },
    "wnba_stats": {
        slug: (
            f"{title}, one row per {grain}; 2025 onward.",
            [
                f"Rows come from the payload's ``{key}`` list (result set ``{_ROW_LIST_SETS[key]}``), the columns of "
                f"``nba_stats_{slug}``.",
                "stats.wnba.com answers 2024 and earlier seasons with an empty HTTP 500, raised as ``AssetFetchError``. "
                "Measured 2026-12-07: 2025 and 2026 answer, regular season and playoffs.",
                f"Qualified players only: a server-side minimum, as on the NBA wrapper, that no query parameter lifts ({rows} players for the full 2025 regular season).",
            ],
        )
        for slug, title, grain, key, rows in (
            ("shotqualityleaders", "Shot quality (shot difficulty) leaders", "qualified shooter", "shots", 61),
            ("gravityleaders", "Gravity leaders", "qualified player", "leaders", 62),
        )
    },
}
# the family's _SEASON_EXAMPLE (2024-25 / 2024) is an HTTP 500 here
_ITG_SEASON_EXAMPLE = {"nba_stats": "2025-26", "wnba_stats": "2025"}
_ITG_SEASON_DOCS = {
    "nba_stats": (
        "Season label, e.g. ``2025-26``. Defaults by a calendar cutoff, not by rows: the new season from November "
        "(through late October the previous one); with ``Playoffs`` or ``PlayIn``, from May of the season's second "
        "year. Seasons before the first one in the summary answer HTTP 500.",
        "Season type label: ``Regular Season`` (the default), ``Playoffs``, ``PlayIn`` or ``IST`` (the NBA Cup).",
    ),
    "wnba_stats": (
        "Season, a year, e.g. ``2025``. Defaults by a calendar cutoff, not by rows: the current year from June "
        "(before June the previous year); with ``Playoffs``, from October (so in September, the previous year). "
        "2024 and earlier answer HTTP 500.",
        "Season type label, ``Regular Season`` (the default) or ``Playoffs``.",
    ),
}
# season types an endpoint answers HTTP 500 to, said on the parameter (the reference renders no Notes)
_ITG_SEASON_TYPE_DOCS = {
    ("nba_stats", "zonedefenseteamleaders"): (
        "Season type label: ``Regular Season`` (the default), ``Playoffs`` or ``PlayIn``; ``IST`` answers HTTP 500."
    ),
    ("nba_stats", "handlescore"): (
        "Season type label: ``Regular Season`` (the default) or ``Playoffs``; ``PlayIn`` and ``IST`` answer HTTP 500."
    ),
}
_ITG_PARAM_DOCS = {
    "Section": "``group`` (the default) for the group tables or ``wildcard`` for the wild-card race.",
    "TeamID": "Team filter; ``0`` (the default) for every team.",
    "PlayerID": "Player filter; leave it ``None`` for every player (an empty string is HTTP 400).",
    "GameID": "Game filter, a 10-digit game id; leave it ``None`` for every game.",
    "type": (
        "``defense`` (the default) or ``offense``: the team's zone possessions on defense or on offense. "
        "The API's ``type`` parameter, echoed back as ``typeGrouping`` and kept as the ``type_grouping`` column."
    ),
}


def capture_path(stem: str, slug: str) -> Path:
    """The committed real capture an endpoint's returns-schema is derived from."""
    return ROOT / CAPTURE_OVERRIDES.get((stem, slug), f"tests/fixtures/{stem}/endpoints/{slug}.json")


def parsed_sets(stem: str, slug: str) -> dict[str, pl.DataFrame]:
    """``{result-set name: frame}`` exactly as ``parse_nba_stats_result_sets`` builds it."""
    raw = json.loads(capture_path(stem, slug).read_text(encoding="utf-8"))
    return {rs.get("name", f"set_{i}"): _to_frame(rs) for i, rs in enumerate(_result_sets(raw))}


def observed_type(df: pl.DataFrame, col: str) -> str | None:
    """R-style type of ``col`` as parsed; ``None`` when the capture carries no signal
    (zero rows -- the parser types an empty set all-Utf8 -- or an all-null column the parser
    does not type itself, as it does the play roles)."""
    if df.height == 0 or df.schema[col] == pl.Null:
        return None
    return _POLARS_TO_R.get(str(df.schema[col]), "character")


def _alnum(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", name.lower())


def _column_type(slug: str, section: str, col: str, df: pl.DataFrame, sibling: pl.DataFrame | None) -> str:
    """Parsed type; else the other league's capture; else the catalog column whose
    name matches ignoring case/punctuation (``fg3m`` == ``fg3_m``); else character."""
    t = observed_type(df, col)
    if t is None and sibling is not None and col in sibling.columns:
        t = observed_type(sibling, col)
    if t is None:
        cat = {_alnum(c["name"]): c["type"] for c in _CAT_BY_SLUG[slug]["result_sets"].get(section, [])}
        t = _DTYPE[cat[_alnum(col)]] if _alnum(col) in cat else "character"
    return t


def _schema(stem: str, slug: str, sets: dict[str, pl.DataFrame], sibling: dict[str, pl.DataFrame]) -> dict[str, Any]:
    blocks = [
        {
            "section": name,
            "columns": [
                {"name": c, "type": _column_type(slug, name, c, df, sibling.get(name)), "description": ""}
                for c in df.columns
            ],
        }
        for name, df in sets.items()
    ]
    rel = capture_path(stem, slug).relative_to(ROOT).as_posix()
    if not any(b["columns"] for b in blocks):
        body = json.loads(capture_path(stem, slug).read_text(encoding="utf-8"))
        if isinstance(body, dict) and not ({"resultSets", "resultSet"} & set(body)):
            reason = (
                f"the committed capture {rel} is not a resultSets envelope (top-level keys: "
                f"{', '.join(sorted(body)[:6])}), which parse_nba_stats_result_sets does not read, so the parsed "
                "output is empty; use return_parsed=False for the raw payload"
            )
        else:
            reason = (
                f"the committed capture {rel} holds no rows, so parse_nba_stats_result_sets emits no columns; "
                "a capture with rows needs a residential IP (stats.nba.com / stats.wnba.com hang on datacenter "
                "IPs) and SDV_PY_NBA_STATS_LIVE=1"
            )
        return {"schema": slug, "kind": "dataframe", "columns": [], "unverified": reason}
    if len(blocks) == 1:
        return {"schema": slug, "kind": "dataframe", "columns": blocks[0]["columns"]}
    return {"schema": slug, "kind": "frames", "frames": blocks}


def _docstring_extras(slug: str, stem: str, sets: dict[str, pl.DataFrame]) -> dict[str, Any]:
    """Per-endpoint ``docstring:`` extras consumed by ``generate._build_docstring``."""
    if slug in _PARSED_DOC_ENDPOINTS:
        return {"parsed_doc": _PARSED_DOC_ENDPOINTS[slug]}
    if slug in _ITG_DOCS.get(stem, {}):
        return {"notes": list(_ITG_DOCS[stem][slug][1])}
    if len(sets) > 1:  # the parser returns {result-set name: frame}, not one frame
        names = ", ".join(f"``{n}``" for n in sets)
        return {"parsed_doc": f"A dict of DataFrames keyed by result-set name ({names})"}
    if slug not in _DOCSTRING_ENDPOINTS:
        return {}
    sib_stem, sib_league, sib_league_id = _SIBLING[stem]
    r_name, r_url, r_note = _R_COMPANION[stem]
    return {
        "example_import": True,
        # sportsdataverse.{nba,wnba} does NOT re-export these wrappers -- they are
        # reachable only through their own module, so the Example imports from there.
        "example_import_from": f"sportsdataverse.{STEMS[stem]['league']}.{stem}",
        "raises": list(_STATS_RAISES),
        "see_also": [
            {
                "name": f"{sib_stem}_{slug}",
                # the sibling's own heading: anchorForward.ts forwards it to the family page that holds it
                "url": f"{_DOCS_URL}{sib_league}/reference/{sib_stem}#{sib_stem}_{slug}",
                "note": f"the {sib_league.upper()} sibling wrapper (same resultSets "
                f"envelope, LeagueID={sib_league_id})",
            },
            {"name": r_name, "url": r_url, "note": r_note},
            {"name": "nba_api", "url": "https://github.com/swar/nba_api", "note": "Python alternative client"},
        ],
    }


def _stats_eps(league_id: str) -> list[dict]:
    return sorted(
        (
            e
            for e in CAT["endpoints"]
            if e["family"] == "stats"
            and e["league_applicability"].get(league_id) in _APPLICABLE
            # A capture-confirmed-live endpoint ships regardless of source
            # opinions (hoopR/nba_api/wehoop "deprecated" flags are opinions,
            # not liveness -- the 2026-08 probe sweep found e.g. playbyplayv2,
            # boxscoresummaryv3, homepagev2 live under those flags). Only
            # source-deprecated endpoints the sweep did NOT confirm live drop.
            and not (
                e.get("deprecation", {}).get("capture") != "live"
                and any(status == "deprecated" for status in e.get("deprecation", {}).values())
            )
        ),
        key=lambda e: e["slug"],
    )


# RULE: a Season / SeasonYear param gets the latest season that has data, at call time, via the
# runtime ``season_latest_with_data`` transform (the per-league, per-endpoint and playoff rollover
# months live in ``nba_stats_runtime._FIRST_ROWS``) iff hoopR (nba_stats) / wehoop (wnba_stats)
# gives that endpoint's season a default season in its R signature, i.e. a call such as
# ``year_to_season(most_recent_nba_season() - 1)`` / ``most_recent_wnba_season()``. An R default of
# "" / NULL (no call in the catalog) keeps the API's own default. An endpoint the league's package
# does not wrap borrows the other package's call (see ``_endpoint_entry``). There is no exemption
# list: an audit of hoopR + wehoop on 2026-10-05 found a season-call default for every endpoint a
# 2026-10-05 sweep had exempted for answering without a season (wehoop's deprecated
# homepageleaders / homepagev2 / leaderstiles included), and the three it does not wrap
# (leaguedashptdefend, scheduleleaguev2, scheduleleaguev2int) are per-season. Without a season
# those 55 answered with EVERY season summed (leaguedashteamstats: SuperSonics and Bullets rows,
# GP up to 2,395), and drafthistory / the finders with all of history, as hoopR / wehoop never ask.
# Re-check when the catalog grows: tests/nba/test_nba_stats_season_defaults.py::
# test_live_defaults_return_rows covers a sample live.
_SEASON_KEYS = ("Season", "SeasonYear")
# The one season call the catalog lost: it credits scheduleleaguev2 to nba_api only, but hoopR's
# nbagl_schedule() calls it with season = year_to_season(most_recent_nba_season() - 1). wehoop does
# not wrap it (wnba_schedule() reads the CDN), so the WNBA wrapper borrows the call like any other.
_SEASON_CALL_NOT_IN_CATALOG = {"scheduleleaguev2": "=year_to_season(most_recent_nba_season() - 1)"}
# Python names the Inside the Game wrappers shipped with (0.2.0); the catalog spells these query keys plainly.
_ITG_PARAM_NAMES = {
    "TeamID": "team_id_nullable",
    "PlayerID": "player_id_nullable",
    "GameID": "game_id_nullable",
    "type": "type_grouping",
}
# Shipped parameters the catalog does not list: dropping one would break a caller that passes it.
_SHIPPED_PARAMS = {"leverageleaders": [{"name": "team_id", "query_key": "TeamID", "type": "str", "default": "0"}]}
# The documented example call passes a fixed season: the default itself depends on today's date,
# and a docs page rendered from it would drift (and fail generate.py --check) at every rollover.
_SEASON_EXAMPLE = {"nba_stats": "2024-25", "wnba_stats": "2024", "nbagl_stats": "2024-25"}
# playernextngames lists games not played yet, so it answers a finished season with 0 rows: its example
# passes the season it was measured in (2026-12-24). Still a fixed string, for the same reason.
_SEASON_EXAMPLE_OVERRIDES = {("nba_stats", "playernextngames"): "2026-27"}
# Measured 2026-12-24 on leaguedashteamstats, 2026-27: 30 teams for "" and Group, 8 for Knockout, 5 for one group.
_IST_ROUND_DOC = (
    "NBA Cup games only, by round: ``Group``, ``East Group A`` to ``C``, ``West Group A`` to ``C``, ``Knockout`` or "
    "``Championship``. Empty (the default) for every game."
)
# hoopR defaults that fail once a season is sent. Measured 2026-10-05: playerdashptshots with
# PlayerID 2544, Season 2025-26 and hoopR's TeamID "0" answered HTTP 500 (twice); with the player's
# own team, the Lakers, 27 rows. ponytail: tied to the default player's team; re-pick if he moves.
_DEFAULT_OVERRIDES = {
    # Measured 2026-12-24: 51 games left in 2026-27 for this player.
    ("nba_stats", "playernextngames", "PlayerID"): "1628378",
    ("nba_stats", "playerdashptshots", "TeamID"): "1610612747",
    # G League defaults that must agree with each other: cumestatsteam's default GameIDs (2022500137) is OSC vs
    # CPS, so its TeamID is OSC, not the sweep's Stockton; scoreboardv3's hoopR date (2023-03-26) falls in a G
    # League off week, so it takes the sweep capture's date (2025-01-15, 2 games, nbagl_stats/scoreboardv3.json).
    ("nbagl_stats", "cumestatsteam", "TeamID"): "1612709925",
    ("nbagl_stats", "scoreboardv3", "GameDate"): "2025-01-15",
    # leagueseasonmatchups does NOT read TeamID "0" as all teams (matchupsrollup does): measured
    # 2026-11-19, NBA 2026-27 answered 0 rows with "0" on both and 38,644 rows with "" on both.
    **{
        (stem, "leagueseasonmatchups", key): ""
        for stem in ("nba_stats", "wnba_stats")
        for key in ("DefTeamID", "OffTeamID")
    },
    # dunkscoreleaders answers PlayerID="" with HTTP 400 {"playerId":["The value '' is invalid."]} (2026-12-07);
    # sent no PlayerID it answers every dunk of the season
    ("nba_stats", "dunkscoreleaders", "PlayerID"): None,
}
# playernextngames asks for the season still to be played, not the latest one with results.
_NEXT_GAMES_SEASON_DOC = {
    "nba_stats": (
        "Season label, e.g. ``2026-27``. Defaults at call time to the season still to be played: the new one from "
        "August. A finished season answers no rows."
    ),
    "wnba_stats": (
        "Season year, e.g. ``2026``. Defaults at call time to the season still to be played: the calendar year. "
        "A finished season answers no rows."
    ),
}
_SEASON_DOC = {
    # Never name the date helpers here: generate.py treats a whole-word mention on a reference
    # row as "already documented" and drops the helper's own section from the docs.
    "nba_stats": (
        "Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a "
        "season's first games, so it can lag the newest rows by a few weeks. An NBA season tips off in "
        "late October and becomes the default in November (``2025-26`` through October 2026, "
        "``2026-27`` from November 2026); a G League season (regular season from late December) in "
        "January; a Summer League (played in July, which stats.nba.com labels ``2026-27`` in 2026) in "
        "August; a draft combine (May) in June; a draft (``drafthistory``, a year; late June) in July. "
        "With season type ``Playoffs`` / ``PlayIn`` (or ``commonplayoffseries``) the NBA and the G "
        "League roll over in May, after their playoffs start; with ``All Star`` the NBA rolls over in "
        "March, after the February game (the G League has no All-Star rows and keeps its own rule). A "
        "month table cannot follow a lockout or pandemic calendar (1998-99, 2011-12, 2020-21): pass a "
        "season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed."
    ),
    "wnba_stats": (
        "Season year, e.g. ``2024``. Defaults at call time by a calendar cutoff, the month after a "
        "season's first games, so it can lag the newest rows by a few weeks. A WNBA season tips off in "
        "mid-May and becomes the default in June (``2025`` through May 2026, ``2026`` from June 2026); "
        "a draft (``drafthistory``, mid-April) in May. With season type ``Playoffs`` (or "
        "``commonplayoffseries``) the WNBA rolls over in October, after its mid-September playoffs "
        "start; with ``All Star`` in August, after the July game. A month table cannot follow a "
        "lockout or pandemic calendar: pass a season then. Without one stats.wnba.com answers an "
        "empty HTTP 500 or every season summed."
    ),
    "nbagl_stats": (
        "Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a "
        "season's first games, so it can lag the newest rows by a few weeks. A G League regular season "
        "starts in late December and becomes the default in January (``2025-26`` from January 2026); "
        "a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it "
        "rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A "
        "month table cannot follow a lockout or pandemic calendar: pass a season then. Without one "
        "stats.nba.com answers an empty HTTP 500 or every season summed."
    ),
}


# Inline, so the ESPN registry's ``season_type`` ("1=preseason, 2=regular season, 3=postseason") is
# not inherited by name: stats.nba.com takes labels and answers SeasonType=3 with HTTP 400
# {"SeasonType":["Invalid parameters"]} (measured 2026-10-05 on teamestimatedmetrics).
_SEASON_TYPE_DOC = {
    "nba_stats": (
        "Season type, a label: ``Regular Season``, ``Pre Season``, ``Playoffs``, ``PlayIn`` or "
        "``All Star`` (each endpoint takes a subset). Not ESPN's numeric code: ``3`` is HTTP 400. "
        "A default season follows it: ``Playoffs`` / ``PlayIn`` roll over in May (NBA, G League), "
        "``All Star`` in March (NBA)."
    ),
    "wnba_stats": (
        "Season type, a label: ``Regular Season``, ``Pre Season``, ``Playoffs`` or ``All Star`` (each "
        "endpoint takes a subset). Not ESPN's numeric code: ``3`` is HTTP 400. A default season "
        "follows it: ``Playoffs`` rolls over in October, ``All Star`` in August."
    ),
    "nbagl_stats": (
        "Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a "
        "subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A "
        "default season follows it: ``Playoffs`` rolls over in May."
    ),
}


_LEAGUE_SPECIFIC = re.compile(r"(?i)(id(s|list)?\d*|season(year)?)$")
# G League entities for the params whose hoopR default is an NBA entity: the GameID / PlayerID / TeamID
# the 2026-08 capture sweep took the committed G League captures with (the
# maintainers' capture tool's SAMPLE_VALUES["20"]: a 2025 G League game, Jahmir Young, a G League
# franchise), and for VsPlayerID a player in that game's box score (Alex Morales,
# tests/fixtures/nbagl_stats/endpoints/boxscoretraditionalv2.json). A param missing here (GROUP_ID)
# gets no default: the caller passes one.
_GLEAGUE_IDS = {
    "GameID": "2022500137",
    "GameIDs": "2022500137",
    "PlayerID": "1642443",
    "TeamID": "1612709914",
    "VsPlayerID": "1631457",
}


def _nba_entity_default(p: dict) -> bool:
    """hoopR's default for ``p`` is an NBA entity id (a game, player, team or lineup), not a neutral value or a
    season: the G League must not inherit it."""
    nba = _league_default(p, "00")
    return (
        isinstance(nba, str)
        and nba not in ("", "0")
        and not nba.startswith("=")
        and p["query_key"] not in _SEASON_KEYS
        and _LEAGUE_SPECIFIC.search(p["query_key"]) is not None
    )


def _league_default(p: dict, league: str) -> Any:
    """This stem's own R default: hoopR's for nba_stats (``"00"``), wehoop's for wnba_stats (``"10"``).

    The catalog's legacy ``default`` let wehoop's value overwrite hoopR's, so on its own it can name
    the OTHER league's entity (nba teaminfocommon defaulted to a WNBA team and 500s). It is used only
    when neither package set a value for this league and it did not come from the other league.
    A call default arrives as ``"=<R expression>"``. No R package wraps the G League (``"20"``): it
    takes hoopR's default, except that an NBA entity id becomes the G League one in ``_GLEAGUE_IDS``.
    """
    if league == "20":
        nba = _league_default(p, "00")
        return _GLEAGUE_IDS.get(p["query_key"]) if _nba_entity_default(p) else nba
    per_league = p.get("league_defaults") or {}
    if league in per_league:
        return per_league[league]
    other = "10" if league == "00" else "00"
    legacy = p.get("default")
    # Only an entity id or a season is league-specific; '' / '0' / 'Totals' are neutral.
    leaked = (
        other in per_league
        and legacy == per_league[other]
        and legacy not in ("", "0")
        and _LEAGUE_SPECIFIC.search(p["query_key"]) is not None
    )
    # Measured 2026-10-05: no default beats a stand-in; wnba playerdashptshotdefend answers 1,326
    # league-wide rows without a PlayerID and HTTP 500 for wehoop's usual example player.
    return None if leaked else legacy


def _clean_default(name: str, query_key: str, default: Any) -> Any:
    """Nullable entity-id filters must default to UNFILTERED, never to an entity.

    The catalog's defaults are mined from hoopR/wehoop roxygen examples, and for
    the league-wide log/detail endpoints those examples pin a specific entity:
    ``teamgamelogs.team_id_nullable`` defaulted to a G-League team id, so every
    NBA call silently filtered a league-wide endpoint to a team from ANOTHER
    league and returned a valid zero-row envelope -- while the same default on
    WNBA (where the id exists) silently narrowed the "league" dataset to one
    team. A default that changes which league answers is a bug, not an example.

    The API's own convention (from its 400 error text) is "pass 0 for all
    teams"; player filters accept empty. Only NULLABLE filters are touched --
    entity-KEYED endpoints (teamgamelog, playerprofilev2, the dashboards) keep
    their example defaults, since they cannot answer without an entity at all.
    """
    if "nullable" in name and ("team_id" in name or "player_id" in name):
        return "0" if "team_id" in name else ""
    return default


def _endpoint_entry(
    ep: dict, stem: str, default_league: str, parser_name: str, sets: dict[str, pl.DataFrame]
) -> dict[str, Any]:
    extra: list[dict[str, Any]] = []
    has_league = False
    itg = ep["slug"] in _ITG_DOCS.get(stem, {})
    params = ep["params"] + _SHIPPED_PARAMS.get(ep["slug"], [])
    if itg:  # TeamID came first among the id filters when these shipped, and callers may pass it by position
        params = sorted(params, key=lambda p: p["query_key"] in ("PlayerID", "GameID"))
    for p in params:
        if p.get("leagues") and default_league not in p["leagues"]:
            continue  # a filter only some leagues read (ISTRound, the NBA Cup round)
        if p["query_key"] == "LeagueID":
            # normalize the routing param to a clean, uniform python name + pin the stem default
            extra.append({"name": "league_id", "query_key": "LeagueID", "type": "str", "default": default_league})
            has_league = True
        else:
            default = _league_default(p, default_league)
            if default is None and p["query_key"] in _SEASON_KEYS:
                # one package wraps the endpoint without a season default; the other's season call
                # still says the API wants one (wnba playerdashptshotdefend: only hoopR has it)
                per_league = p.get("league_defaults") or {}
                default = next(
                    (v for _, v in sorted(per_league.items()) if str(v).startswith("=")),
                    # nba.com's own pages carry no R default, and the API answers HTTP 500 without a season
                    "=" if itg else _SEASON_CALL_NOT_IN_CATALOG.get(ep["slug"]),
                )
            param: dict[str, Any] = {
                # the catalog spells GameID ``gameid`` on boxscoresummaryv3/boxscorehustlev2;
                # every per-game wrapper takes ``game_id`` (#640)
                "name": "game_id" if p["name"] == "gameid" else p["name"],
                "query_key": p["query_key"],
                "type": "str",
            }
            if itg:
                param["name"] = _ITG_PARAM_NAMES.get(p["query_key"], param["name"])
            if isinstance(default, str) and default.startswith("="):
                if p["query_key"] in _SEASON_KEYS:
                    # the latest season with rows, re-dated per league/endpoint by the runtime
                    param["transform"] = "season_latest_with_data"
                    param["description"] = (
                        _NEXT_GAMES_SEASON_DOC if ep["slug"] == "playernextngames" else _SEASON_DOC
                    )[stem]
                default = None  # an R call has no literal; the transform (if any) resolves it per call
            if p["query_key"] == "SeasonType":
                param["description"] = _SEASON_TYPE_DOC[stem]
            if p["query_key"] == "ISTRound":
                param["description"] = _IST_ROUND_DOC
            if itg:
                if p["query_key"] in _ITG_PARAM_DOCS:
                    param["description"] = _ITG_PARAM_DOCS[p["query_key"]]
                elif p["query_key"] == "Season" and ep["slug"] == "iststandings":
                    param["description"] = _SEASON_DOC[stem]
                elif p["query_key"] in ("Season", "SeasonType"):
                    season_type = p["query_key"] == "SeasonType"
                    description_default = _ITG_SEASON_DOCS[stem][season_type]
                    param["description"] = (
                        _ITG_SEASON_TYPE_DOCS.get((stem, ep["slug"]), description_default)
                        if season_type
                        else description_default
                    )
            param["default"] = _DEFAULT_OVERRIDES.get(
                (stem, ep["slug"], p["query_key"]), _clean_default(param["name"], p["query_key"], default)
            )
            if default_league == "20" and param["default"] is None and _nba_entity_default(p):
                # hoopR names an NBA entity here and the sweep has no G League one (GROUP_ID): required, so a
                # call without it raises TypeError instead of sending no id and getting empty sets back
                param["required"] = True
                param["description"] = f"{p['query_key']}: required; there is no G League default for it."
            extra.append(param)
    example_args: dict[str, Any] = {"league_id": default_league} if has_league else {}
    example_args.update(
        {
            p["name"]: _SEASON_EXAMPLE_OVERRIDES.get((stem, ep["slug"]), _SEASON_EXAMPLE[stem])
            for p in extra
            if p.get("transform") == "season_latest_with_data"
        }
    )
    example_args.update(_EXAMPLE_ARGS.get(ep["slug"], {}))
    if ep["slug"] in _ITG_DOCS.get(stem, {}):
        example_args["season"] = _ITG_SEASON_EXAMPLE[stem]
    entry: dict[str, Any] = {
        "short": ep["slug"],
        "summary": _ITG_DOCS[stem][ep["slug"]][0]
        if ep["slug"] in _ITG_DOCS.get(stem, {})
        else f"GET /stats/{ep['slug']}",
        "path": f"/stats/{ep['slug']}",
        "extra_params": extra,
        "parser": parser_name,
        "returns_schema": f"native/{stem}/{ep['slug']}",
        "example_args": example_args,
    }
    extras = _docstring_extras(ep["slug"], stem, sets)
    if extras:
        entry["docstring"] = extras
    return entry


def main() -> None:
    eps = {stem: _stats_eps(cfg["league_id"]) for stem, cfg in STEMS.items()}
    sets = {stem: {e["slug"]: parsed_sets(stem, e["slug"]) for e in eps[stem]} for stem in STEMS}
    for stem, cfg in STEMS.items():
        parser_name = f"parse_{cfg['league']}_stats_result_sets"
        doc = {
            "api": stem,
            "host": cfg["host"],
            "name_pattern": f"{stem}_{{short}}",
            "module": stem,
            "parser_module": f"{cfg['league']}.{stem}_parsers",
            "getter_module": f"sportsdataverse.{cfg['league']}.{stem}_runtime",
            "endpoints": [
                _endpoint_entry(e, stem, cfg["default_league"], parser_name, sets[stem][e["slug"]]) for e in eps[stem]
            ],
        }
        write_yaml(ROOT / f"tools/codegen/endpoints/{stem}.yaml", doc)
        schema_dir = ROOT / f"tools/codegen/schemas/native/{stem}"
        rewrite_schema_dir(schema_dir)
        sibling = sets[_SIBLING[stem][0]]
        for slug, ep_sets in sets[stem].items():
            write_yaml(schema_dir / f"{slug}.yaml", _schema(stem, slug, ep_sets, sibling.get(slug, {})))
        print(f"{stem}: {len(eps[stem])} endpoints")


if __name__ == "__main__":
    main()
