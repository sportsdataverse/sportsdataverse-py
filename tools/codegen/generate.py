"""Codegen CLI: render concrete ESPN league modules from YAML (build / --check)."""

from __future__ import annotations

import argparse
import dataclasses
import functools
import json
import os
import posixpath
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import yaml

# Make ``tools`` importable when run as a script (`python tools/codegen/generate.py`),
# where sys.path[0] is this file's dir rather than the repo root. Imported as
# ``tools.codegen.generate`` the root is already importable, so sys.path is left alone.
if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from tools.codegen import render, render_notebooks, spec  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
ENDPOINTS = ROOT / "tools" / "codegen" / "endpoints"
# Scratch root for the ``--check`` gates' per-run temp dirs (gitignored). It sits inside the
# repo so ruff discovers the repo's format config; nothing is committed under it (A-L1).
OUT = ROOT / "tools" / "codegen" / "_generated"
LIVE = ROOT / "sportsdataverse"

ESPN_APIS = ["espn_site_v2", "espn_web_v3", "espn_core_v2", "espn_fitt_v3", "espn_cdn"]

# Invoke ruff via the *current interpreter's* environment (``python -m ruff``)
# rather than a bare ``ruff`` on PATH. A bare ``ruff`` can resolve to a stale
# global install (e.g. a system 0.3.x) that ignores ``[tool.ruff.format]
# line-ending = "lf"`` and rewrites generated files with native CRLF on Windows
# -- which then trips ``--check`` against the all-LF committed blobs. ``-m ruff``
# pins to the venv's ruff, matching the pre-commit hook + CI byte-for-byte.
_RUFF = [sys.executable, "-m", "ruff"]

_PATH_TOKEN = re.compile(r"\{(\w+)\}")


def _path_token_first(s: str) -> str:
    m = _PATH_TOKEN.search(s)
    return m.group(1) if m else ""


def _quote_path_tokens(path: str) -> str:
    """Each runtime ``{token}`` of a wrapper's URL f-string as ``{_path_seg(token)}`` (A-N2).

    ``_path_seg`` percent-quotes the value, so ``team_id="13/roster"`` stays one segment.
    """
    return _PATH_TOKEN.sub(lambda m: "{_path_seg(" + m.group(1) + ")}", path)


def _sub_slugs(path: str, sport: str, league: str) -> str:
    """Substitute only the {sport}/{league} slugs, leaving path-param tokens intact.

    (``str.format`` would raise KeyError on the remaining ``{athlete_id}`` etc.)
    A flat API passes ``""`` for both: its ``{league}`` (PFF ``/v2/{league}/...``) is
    then an ordinary path param, so an unknown slug leaves the token in place.
    """
    if sport:
        path = path.replace("{sport}", sport)
    if league:
        path = path.replace("{league}", league)
    return path


def _now_toggle(ep: spec.Endpoint) -> str:
    """The path param whose ``None`` selects ``ep.now_variant``.

    The explicit ``now_toggle``, else the first None-default optional path param,
    else the last path param (back-compat).
    """
    if ep.now_toggle is not None:
        return ep.now_toggle
    none_default = [p.python_name for p in ep.path_params if not p.required and p.default is None]
    return none_default[0] if none_default else ep.path_params[-1].python_name


def _transform(name: str, module: str = "sportsdataverse._codegen_runtime"):
    """The runtime callable a ``transform:`` names, from the family's getter module.

    A family with its own runtime (``getter_module:``, e.g. nba_stats' ``season_latest_with_data``)
    imports its transforms from there, so the replay must too; anything else is shared."""
    import importlib

    from sportsdataverse import _codegen_runtime

    found = getattr(importlib.import_module(module), name, None)
    # ponytail: nfl_api_runtime._bool_str is a copy of the shared bool_str.
    found = found or getattr(_codegen_runtime, {"_bool_str": "bool_str"}.get(name, name), None)
    if found is None:
        raise ValueError(f"runtime name {name!r} is in neither {module} nor sportsdataverse._codegen_runtime")
    return found


def _apply_transform(p: spec.Param, value: object, vals: dict, getter_module: str) -> object:
    """What the wrapper computes for ``p`` from ``value`` (see :meth:`spec.Param.transform_call`)."""
    if p.transform_offset is not None:
        return None if value is None else int(value) + p.transform_offset
    return _transform(p.transform, getter_module)(value, *[vals[w] for w in p.transform_with])


def _example_request(
    host_url: str,
    ep: spec.Endpoint,
    sport: str,
    league: str,
    getter_module: str = "sportsdataverse._codegen_runtime",
    route_getter_module: str | None = None,
) -> str:
    """The URL the generated wrapper requests when called with ``ep.example_args``.

    Replays the wrapper body (see ``espn_league_module.py.jinja`` / ``api_module.py.jinja``
    and :meth:`_EndpointView._build_path_expr`): argument defaults, ``default_from``,
    ``transform``, ``[optional segments]`` and ``now_variant``, then every non-None
    query param in ``_params`` order -- passed through the getter module's own
    ``_build_query`` when it has one (SIHF folds its filters into ``searchQuery`` /
    ``filterBy`` / ``filterQuery`` before requesting). Empty URL when the example omits a
    required argument, since that call raises before it requests anything.

    A body endpoint (``body: form|json``) keeps only its ``in: query`` params and ``fixed_in_query``
    keys in the URL; :func:`_example_body` builds the rest.

    ``getter_module`` supplies the transforms; ``route_getter_module`` (the route's own ``getter:``
    module, default the same) supplies the ``_build_query`` rewrite.
    """
    import importlib

    params = [*ep.path_params, *ep.query_params]
    if any(p.required and p.default_from is None and p.python_name not in ep.example_args for p in params):
        return ""
    vals = {p.python_name: ep.example_args.get(p.python_name, p.default) for p in params}
    qs = {**ep.url_fixed, **({ep.league_query: league} if ep.league_query else {})}
    for p in ep.query_params:
        if p.in_body:
            continue
        v = vals[p.python_name]
        qs[p.api] = _apply_transform(p, v, vals, getter_module) if p.has_transform else v
    for p in ep.path_params:  # same statement order as _build_path_expr
        if p.default_from and vals[p.python_name] is None:
            vals[p.python_name] = vals[p.default_from]
        if p.has_transform:
            vals[p.python_name] = _apply_transform(p, vals[p.python_name], vals, getter_module)
    path = ep.path
    if "[" in path:
        head, rest = path.split("[", 1)
        seg, tail = rest.split("]", 1)
        path = head + (seg if vals[_path_token_first(seg)] is not None else "") + tail
    elif ep.now_variant and vals[_now_toggle(ep)] is None:
        path = ep.now_variant
    path = _PATH_TOKEN.sub(lambda m: str(vals.get(m.group(1), m.group(0))), _sub_slugs(path, sport, league))
    qs = {k: v for k, v in qs.items() if v is not None}  # _get strips None params
    build = getattr(importlib.import_module(route_getter_module or getter_module), "_build_query", None)
    if build is not None:  # the runtime rewrites the query before it requests (sihf_runtime)
        built = build(qs)
        qs = built[0] if isinstance(built, tuple) else built
    return f"{host_url}{path}" + (f"?{urlencode(qs, doseq=True)}" if qs else "")


def _route_getter(ep: spec.Endpoint, api: spec.FlatApi) -> tuple[str, str, tuple[str, str, str] | None]:
    """``(module, call name, import)`` of the getter a flat route's wrapper calls.

    No ``getter:`` -> the family's ``_get``. A bare name comes from the family ``getter_module`` (it joins
    the module's runtime import). ``pkg.module:fn`` is imported as ``_<fn>_<module leaf>`` -- the third
    item is ``(module, fn, alias)`` for that import line, ``None`` for the other two.
    """
    if not ep.getter:
        return api.getter_module, "_get", None
    if ":" not in ep.getter:
        return api.getter_module, ep.getter, None
    module, fn = ep.getter.split(":", 1)
    alias = f"_{fn.lstrip('_')}_{module.rsplit('.', 1)[-1]}"
    return module, alias, (module, fn, alias)


def _example_url(
    host_url: str, ep: spec.Endpoint, sport: str, league: str, getter_module: str = "sportsdataverse._codegen_runtime"
) -> str:
    """The URL the generated wrapper requests when called with ``ep.example_args`` (see :func:`_example_request`)."""
    return _example_request(host_url, ep, sport, league, getter_module)


def _example_body(ep: spec.Endpoint, getter_module: str) -> dict:
    """The body :func:`_example_url` leaves out: ``in_body`` params + ``fixed_params`` of a body endpoint,
    passed through the endpoint's ``body_builder`` when it declares one (as the wrapper does).
    Only top-level None values are dropped; a builder owns None handling inside what it nests."""
    body = {**ep.body_fixed}
    vals = {p.python_name: ep.example_args.get(p.python_name, p.default) for p in (*ep.path_params, *ep.query_params)}
    for p in ep.query_params:
        if p.in_body:
            v = vals[p.python_name]
            body[p.api] = _apply_transform(p, v, vals, getter_module) if p.has_transform else v
            if p.wire_transform and body[p.api] is not None:  # what the runtime really sends
                body[p.api] = _transform(p.wire_transform, getter_module)(body[p.api])
    if ep.body_builder:
        body = _transform(ep.body_builder, getter_module)(body)
    return {k: v for k, v in body.items() if v is not None}


def _example_curl(url: str, body: dict, kind: str) -> str:
    """A curl-style POST of ``body`` to ``url`` (JSON, or form fields)."""
    if kind == "json":
        return f"curl -X POST '{url}' -H 'Content-Type: application/json' -d '{json.dumps(body)}'"
    return f"curl -X POST '{url}' -d '{urlencode(body, doseq=True)}'"


def _example_call(ep: spec.Endpoint, fn_name: str, league: str = "") -> str:
    """``fn(k=v, ...)`` for the example args; ``league`` leads in league-param mode (a required arg)."""
    example = {"league": league, **ep.example_args} if league else ep.example_args
    args = ", ".join(f"{k}={v!r}" for k, v in example.items())
    return f"{fn_name}({args})"


def _returns_dict(schema_doc: dict) -> bool:
    """True when a ``kind: frames`` schema describes a returned dict of frames. A schema
    with ``frames_by`` (one table per value of a REQUEST parameter) is ONE DataFrame."""
    return schema_doc.get("kind") == "frames" and not schema_doc.get("frames_by")


# Getters that raise the package error vocabulary (sportsdataverse/errors.py): a 404 is
# ``NoDataError``, a 400/422 is ``ValueError``, any other failed fetch is ``AssetFetchError``
# -- never ``{}``. Every generated wrapper on one of them names all three in ``Raises:``. Absent on purpose:
# nflpro raises its own types. tests/codegen/test_runtime_errors.py holds the evidence: a runtime whose
# vocabulary matrix has no known-failing row must be listed here (A-L13: nba_stats / wnba_stats raised
# the vocabulary for months while 237 of their 239 wrappers documented no ``Raises:``).
_VOCAB_GETTERS = frozenset(
    {
        "sportsdataverse._codegen_runtime",
        "sportsdataverse.basketball.euroleague.euroleague_runtime",
        "sportsdataverse.providers.espn_fantasy.espn_fantasy_runtime",
        "sportsdataverse.hockey.euro_hockey_runtime",
        "sportsdataverse.basketball.basketball_runtime",
        "sportsdataverse.basketball.fiba_hub.fiba_runtime",
        "sportsdataverse.basketball.genius.genius_runtime",
        "sportsdataverse.basketball.atrium.atrium_runtime",
        "sportsdataverse.basketball.nbl_au.nbl_rosetta_runtime",
        "sportsdataverse.lacrosse.pll_runtime",
        "sportsdataverse.basketball.feb.feb_runtime",
        "sportsdataverse.basketball.scb.scb_runtime",
        "sportsdataverse.basketball.lba.lba_runtime",
        "sportsdataverse.basketball.acb.acb_runtime",
        "sportsdataverse.basketball.ibba.ibba_runtime",
        "sportsdataverse.basketball.ibba.ibba_segev_runtime",
        "sportsdataverse.basketball.kzs.kzs_runtime",
        "sportsdataverse.basketball.lkl.lkl_runtime",
        "sportsdataverse.basketball.aba.aba_runtime",
        "sportsdataverse.basketball.bnxt.bnxt_runtime",
        "sportsdataverse.basketball.dbl.sportality_runtime",
        "sportsdataverse.basketball.vtb.vtb_infobasket_runtime",
        "sportsdataverse.basketball.vtb.vtb_league_runtime",
        "sportsdataverse.basketball.wjbl.wjbl_runtime",
        "sportsdataverse.basketball.kbl.kbl_runtime",
        "sportsdataverse.basketball.bleague.bleague_runtime",
        "sportsdataverse.basketball.cba.cba_runtime",
        "sportsdataverse.basketball.tbf.tbf_runtime",
        "sportsdataverse.basketball.tpbl.tpbl_runtime",
        "sportsdataverse.basketball.plg.pleague_runtime",
        "sportsdataverse.basketball.plg.pleague_preciser_runtime",
        "sportsdataverse.basketball.cebl.cebl_runtime",
        "sportsdataverse.basketball.easl.easl_runtime",
        "sportsdataverse.hockey.sihf.sihf_runtime",
        "sportsdataverse.hockey.esports_runtime",
        "sportsdataverse.hockey.elh.elh_runtime",
        "sportsdataverse.hockey.ha.ha_runtime",
        "sportsdataverse.hockey.khl.khl_runtime",
        "sportsdataverse.hockey.khl.khl_webcaster_runtime",
        "sportsdataverse.hockey.liiga.liiga_runtime",
        "sportsdataverse.hockey.magnus.magnus_runtime",
        "sportsdataverse.hockey.nl.nationalleague_runtime",
        "sportsdataverse.hockey.shl.shl_runtime",
        "sportsdataverse.hockey.vhl.vhl_runtime",
        "sportsdataverse.providers.thesportsdb.thesportsdb_runtime",
        "sportsdataverse.wnba.wnba_stats_runtime",
        "sportsdataverse.soccer.football_data_runtime",
        "sportsdataverse.soccer.uefa_runtime",
        "sportsdataverse.cfb.on3_runtime",
        "sportsdataverse.cfb.sports247_runtime",
        "sportsdataverse.cfb.sports247_site_pages_runtime",
        "sportsdataverse.mbb.kenpom_runtime",
        "sportsdataverse.mbb.torvik_runtime",
        "sportsdataverse.mlb.mlb_statcast_runtime",
        "sportsdataverse.nba.nba_stats_runtime",
        "sportsdataverse.nbagl.nbagl_stats_runtime",
        "sportsdataverse.nfl.nfl_api_runtime",
        "sportsdataverse.nfl.pff_api_runtime",
        "sportsdataverse.nfl.pff_runtime",
        "sportsdataverse.soccer.mls.mls_api_runtime",
        "sportsdataverse.soccer.nwsl.nwsl_api_runtime",
        "sportsdataverse.wnba.wnba_stats_runtime",
        "sportsdataverse.providers.yahoo.yahoo_shangrila_runtime",
        # 4.1b
        "sportsdataverse.nfl.nflpro_runtime",
        # 4.4
        "sportsdataverse.providers.cbs.cbs_napi_runtime",
        "sportsdataverse.golf.pgatour_runtime",
        "sportsdataverse.odds.kalshi_runtime",
    }
)
# (error name, aliases a YAML ``raises:`` line may already use for it, line to add)
# Errors a getter raises beyond the vocabulary, named in ``Raises:`` the same way (skipped when the YAML
# ``raises:`` already names them). R901-7: the stats.nba.com / stats.wnba.com runtime imports curl_cffi lazily.
_GETTER_RAISES: dict[str, tuple] = {
    m: (
        (
            ("ImportError",),
            "ImportError: ``curl_cffi`` is not installed -- stats.nba.com / stats.wnba.com block plain "
            "``requests``, so the transport needs it (``pip install curl_cffi`` or ``sportsdataverse[all]``).",
        ),
    )
    # the three stats.nba.com stems; built, not spelled out, so the vocab-getters list above stays the only line
    # naming each runtime (the codegen-vocab-getters-nba-stats mutant must find its snippet exactly once)
    for m in (f"sportsdataverse.{lg}.{lg}_stats_runtime" for lg in ("nba", "wnba", "nbagl"))
}
_VOCAB_RAISES = (
    (
        ("NoDataError", "NoESPNDataError"),
        "NoDataError: The host answered 404 -- the requested resource does not exist.",
    ),
    (
        ("ValueError",),
        "ValueError: The host answered 400 / 422 -- the request is wrong; retrying cannot help.",
    ),
    (
        ("AssetFetchError",),
        "AssetFetchError: The fetch failed (a non-2xx answer or a connection failure after "
        "retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer "
        "is unknown, not empty.",
    ),
)


def _choices_note(p: spec.Param) -> str:
    """`` One of: 1, 2, 3.`` for a typed (non-string) ``choices:`` set; a string set is already in its description."""
    if not p.choices or p.type in ("str", ""):
        return ""
    return " One of: " + ", ".join(str(c) for c in p.choices) + "."


# Words a concatenated stats.nba.com slug is built from (``boxscoreadvancedv3`` = box score advanced v3).
_SLUG_WORDS = frozenset(
    "all time leaders leader grids assist tracker box score advanced defensive four factors hustle matchups misc "
    "player players track scoring summary traditional usage common info playoff series team roster years cume "
    "stats games game draft combine drill results non stationary shooting anthro spot history fantasy widget "
    "franchise w rank rotation homepage infographic fanduel tiles league dash lineups lineup opp pt shot bio "
    "clutch locations defend finder log logs viz on off details detail season standings rollup play by awards "
    "career college compare dashboard splits general last n opponent performance year over pass reb shots "
    "estimated metrics profile bar graph streak index vs picture schedule int scoreboard chart wide synergy "
    "types video events asset status v2 v3 depth charts power free agents prop bets plays talent hot zones statistics".split()
)


_SLUG_ACRONYMS = frozenset({"pt", "fpi", "qbr"})  # spelled upper-case: "Season QBR week", not "qbr"


def _humanize_slug(slug: str) -> str:
    """``"boxscoreadvancedv3"`` -> ``"Box score advanced v3"``, ``"coaches_history"`` -> ``"Coaches history"``.

    Each ``_``/``-`` part is split into the fewest :data:`_SLUG_WORDS` that spell it exactly; a part with no
    such split stays whole, so an unknown slug reads as itself rather than as a wrong guess."""

    def split(part: str) -> list[str]:
        best: list[list[str] | None] = [[]] + [None] * len(part)
        for end in range(1, len(part) + 1):
            for start in range(end):
                word, head = part[start:end], best[start]
                if head is not None and word in _SLUG_WORDS and (best[end] is None or len(head) + 1 < len(best[end])):
                    best[end] = [*head, word]
        return best[-1] or [part]

    words = [w for part in re.split(r"[_\-\s]+", slug.lower()) if part for w in split(part)]
    text = " ".join(w.upper() if w in _SLUG_ACRONYMS else w for w in words)
    return text[:1].upper() + text[1:]


def _ep_summary(ep: spec.Endpoint, doc_extras: dict | None = None) -> str:
    """The one-line summary a wrapper's docstring and its reference row lead with.

    A family generated from an OpenAPI spec or a catalog without prose names the request instead
    (``GET /stats/boxscoreadvancedv3``), which the docstring's ``Endpoint:`` line already says; such a
    summary reads as the endpoint's humanized short name ("Box score advanced v3."). A deprecated
    wrapper's summary leads with the ``summary_lead`` that :func:`_deprecation` puts in its doc extras."""
    summary = ep.summary or ""
    if not summary.strip() or re.fullmatch(r"(?:GET|POST|PUT|DELETE) /\S*", summary.strip()):
        summary = f"{_humanize_slug(ep.short)}."
    lead = str((doc_extras or {}).get("summary_lead") or "")  # set by _deprecation
    return " ".join(p for p in (lead, summary) if p)


def _note_for_sport(note: object, sport: str) -> str | None:
    """The text of one docstring note as the wrapper for ``sport`` shows it, or None to leave it out.

    A note is a string, shown for every league, or ``{text, sports}``, shown only for the leagues
    of those ESPN sports, so a caveat about one sport stays out of every other sport's docstring.
    :func:`spec._docstring` checked the note's shape at load; a sport no league has (a typo) is refused
    here, since it would hide the note from every league.
    """
    if isinstance(note, str):
        return note
    unknown = sorted(set(note["sports"]) - _espn_sports())  # type: ignore[index]
    if unknown:
        raise spec.SpecError(f"a docstring note names sports no league in leagues.yaml has: {unknown}")
    return note["text"] if sport in note["sports"] else None  # type: ignore[index]


@functools.lru_cache(maxsize=1)
def _espn_sports() -> frozenset[str]:
    """Every ESPN sport leagues.yaml lists (``soccer``, ``basketball``, ...)."""
    return frozenset(lg.sport for lg in spec.load_leagues(ENDPOINTS / "leagues.yaml").leagues)


def _build_docstring(
    ep: spec.Endpoint,
    sport: str,
    league: str,
    host_url: str,
    example_url: str,
    example_call: str,
    flat: bool = False,
    auth: bool = False,
    league_param: bool = False,
    doc_extras: dict | None = None,
    import_from: str = "",
    returns_frames: bool = False,
    vocab_raises: bool = False,
    getter_raises: tuple = (),
    curl_example: str = "",
    league_doc: str = "",
    see_also_fns: tuple[tuple[str, str], ...] = (),
) -> str:
    """Build a function docstring as a 4-space-indented block (precise indentation).

    Shared renderer (Python, not a Jinja macro) so every generated family emits the
    same docstring contract without Jinja whitespace-control fragility. ``flat`` omits
    the sport/league binding line for the non-sport/league NHL/MLB APIs. ``auth``
    documents the extra ``headers`` arg the template adds for token-authed families
    (NFL.com), keeping the public ``Args`` block complete.

    ``doc_extras`` carries the optional per-family ``docstring:`` block from the
    endpoint YAML (``raw_doc`` / ``raises`` / ``see_also`` / ``notes`` / ``example_import``).
    It is opt-in so families that don't declare it render byte-identically to
    before; new families declare it to meet the repo's Google-style contract
    (``Args`` / ``Returns`` / ``Raises`` + a runnable ``Example`` + ``See Also``).
    ``import_from`` is the importable module the Example's import line names.
    ``returns_frames`` marks a ``kind: frames`` returns schema (a dict of frames) whose
    endpoint YAML sets no ``parsed_doc``, so the generic phrases say "dict", not "DataFrame".
    ``vocab_raises`` (the family's getter is in :data:`_VOCAB_GETTERS`) adds the
    ``NoDataError`` / ``ValueError`` / ``AssetFetchError`` lines, merged with any ``raises:``
    line naming the same error (see :func:`_raises_lines`); ``getter_raises`` (:data:`_GETTER_RAISES`)
    adds the getter's other errors the same way.

    ``league_doc`` is a ``league_param`` family's ``league`` entry of ``Args`` (:func:`_league_arg_doc`; the
    reference page's ``league`` row reads the same string). ``see_also_fns`` is ``((wrapper name, note), ...)``: the
    sibling wrappers of the same module,
    rendered as ``:func:`` lines of ``See Also`` ahead of any ``see_also`` link the YAML declares.
    """
    extras = doc_extras or {}
    raw_doc = str(extras.get("raw_doc") or "")
    # ``parsed_doc`` overrides the generic parsed-return phrase for endpoints whose
    # parser returns something other than a single DataFrame (e.g. the video
    # endpoints' dict of ``videoUrls``/``playlist`` frames).
    parsed_doc = str(extras.get("parsed_doc") or "")
    lines = [_ep_summary(ep, extras), ""]
    if not flat:
        if league_param:
            lines.append(f"Bound to sport={sport!r}; ``league`` is a required argument.")
        else:
            lines.append(f"Bound to sport={sport!r}, league={league!r}.")
        lines.append("")
    lines.append(f"Endpoint: ``{ep.method.upper()} {host_url}{ep.path}``")
    if example_url:
        lines.append(f"Example URL: {example_url}")
    if curl_example:
        lines.append(f"Example request: ``{curl_example}``")
    lines.append("")

    def _arg_doc(p: spec.Param, generic: str) -> str:
        # Collapse any embedded newline -- a raw one would land as an unindented
        # continuation line and corrupt the docstring's Args block.
        return ((p.description or generic).replace("\n", " ").strip() + _choices_note(p)).strip()

    lines.append("Args:")
    if league_param:
        if not league_doc:  # an empty entry would ship ``league:`` with no description
            raise ValueError("a league_param wrapper needs league_doc: its league argument's Args entry")
        lines.append(f"    league: {league_doc}")
    for p in ep.path_params:
        lines.append(f"    {p.python_name}: {_arg_doc(p, f'{p.api} path parameter.')}")
    for p in ep.query_params:
        in_body = p.in_body if ep.body != "query" else ep.method == "post"
        q_kind = "body field" if in_body else "query parameter"
        lines.append(f"    {p.python_name}: {_arg_doc(p, f'{p.api} {q_kind}.')}")
    if auth:
        # Families differ in how their headers are minted and whether an
        # unauthenticated token is even usable, so the default text is only a
        # default: `docstring.headers_doc` overrides it per API. NFL Pro in
        # particular must NOT promise an anonymous token -- it 401s there.
        lines.append(
            "    headers: "
            + (
                str(extras.get("headers_doc") or "")
                or "optional pre-minted auth headers dict (e.g. from "
                "nfl_headers_gen()) to reuse across calls; a fresh anonymous "
                "token is minted when omitted."
            )
        )
    if ep.parser:
        is_dict = bool(parsed_doc) or returns_frames
        parsed_kind = "dict of polars DataFrames" if is_dict else "polars DataFrame"
        lines.append(
            f"    return_parsed: parse the payload through {ep.parser} -> {parsed_kind} "
            f"(default True). Pass return_parsed=False for {raw_doc or 'the raw JSON Dict'}."
        )
        if is_dict:
            lines.append(
                "    return_as_pandas: with return_parsed, return a dict of pandas "
                "DataFrames (same keys) instead of polars."
            )
        else:
            lines.append("    return_as_pandas: with return_parsed, return a pandas DataFrame instead of polars.")
    if extras.get("_family_opted_in", bool(extras)):
        # Only families that opted into the extended docstring contract document
        # **kwargs -- adding it unconditionally would rewrite ~1,800 already-shipped
        # generated docstrings for no behavioral gain. A deprecation notice alone is not opting in.
        lines.append("    **kwargs: Forwarded to the underlying HTTP getter.")
    lines.append("")
    lines.append("Returns:")
    if ep.parser:
        lines.append(
            f"    {parsed_doc or ('A dict of polars/pandas DataFrames' if returns_frames else 'A polars/pandas DataFrame')} by default; "
            f"{raw_doc or 'the raw JSON ``Dict``'} when ``return_parsed=False``."
        )
    else:
        lines.append(f"    {raw_doc.capitalize() if raw_doc else 'The raw JSON ``Dict``'}.")
    raises = _raises_lines(extras, vocab_raises, getter_raises)
    if vocab_raises and not flat:  # an ESPN wrapper checks its inputs before the request (A-M17, A-N2, A-N3)
        checks = []
        if any(p.transform == "bool_str" for p in ep.query_params):
            checks.append("a flag is a string other than 'true'/'false'/'1'/'0'")
        if ep.path_params or league_param:
            checks.append("a path value is a collection")
        if checks:
            raises = [
                f"{r} Also raised before any request when {' or '.join(checks)}." if r.startswith("ValueError:") else r
                for r in raises
            ]
        raises.append(
            "TypeError: A keyword argument the wrapper does not take (a misspelled query parameter, say), "
            "raised before any request."
        )
    if raises:
        lines.append("")
        lines.append("Raises:")
        lines += [f"    {r}" for r in raises]
    lines.append("")
    lines.append("Example:")
    lines.append("    Quick start::")
    lines.append("")
    # ``example_import_from`` overrides the default league-package import path for
    # families the league package does NOT re-export (the wrapper lives only in its
    # own module) -- without it the Example's import line is not runnable.
    example_module = str(extras.get("example_import_from") or import_from)
    if extras.get("example_import") and example_module:
        lines.append(f"        from {example_module} import {example_call.split('(', 1)[0]}")
    lines.append(f"        {example_call}")
    see_also = list(extras.get("see_also") or [])
    if see_also or see_also_fns:
        lines.append("")
        lines.append("    See Also:")
        lines += [f"        * :func:`{fn}` - {note}" for fn, note in see_also_fns]
        lines += [f"        * `{s['name']}`_ - {s['note']}" for s in see_also]
    if see_also:
        lines.append("")
        lines += [f"    .. _{s['name']}: {s['url']}" for s in see_also]
    # Trailing on purpose: docstring_parser has no Notes section, and the reference
    # renderer's _clean_example stops at the "Notes:" sentinel, so the example stays clean.
    notes = [n for n in (_note_for_sport(n, sport) for n in extras.get("notes") or []) if n]
    if notes:
        lines.append("")
        lines.append("Notes:")
        lines += [f"    * {n}" for n in notes]
    # YAML text lands inside a ``"""`` literal: a backslash would be read as an escape (``\d`` is a
    # SyntaxWarning) and a ``"""`` would close the docstring early (A-L40). Escape both, so the
    # runtime ``__doc__`` reads exactly what the YAML says.
    lines = [_docstring_escape(ln) for ln in lines]
    lines[0] = '"""' + lines[0]
    lines.append('"""')
    return "\n".join(("    " + ln) if ln else "" for ln in lines)


def _docstring_escape(text: str) -> str:
    """``text`` made safe inside a ``\"\"\"`` string literal: backslashes doubled, and every quote of a run of
    three or more escaped (escaping only the first of ``\"\"\"\"`` leaves three bare quotes that close it)."""
    return re.sub(r'"{3,}', lambda m: '\\"' * len(m.group()), text.replace("\\", "\\\\"))


def _raises_lines(extras: dict, vocab_raises: bool, getter_raises: tuple = ()) -> list[str]:
    """The ``Raises:`` lines of a generated wrapper: the YAML ``raises:`` merged with the vocabulary.

    A vocabulary error the YAML also names keeps both: the standard meaning, then the YAML
    qualifier, in one line (see :func:`_merge_raises`). ``getter_raises`` (:data:`_GETTER_RAISES`)
    merges the getter's other errors the same way."""
    rows = [_raises_row(str(r)) for r in extras.get("raises") or []]
    for names, line in (_VOCAB_RAISES if vocab_raises else ()) + tuple(getter_raises):
        at = next((i for i, r in enumerate(rows) if r["exc"].rsplit(".", 1)[-1] in names), len(rows))
        rows.insert(at, _raises_row(line))
    return [f"{r['exc']}: {r['description']}" for r in _merge_raises(rows)]


def _raises_row(line: str) -> dict:
    exc, _, desc = line.partition(":")
    return {"exc": exc.strip(), "description": " ".join(desc.split())}


# A sentence break: end punctuation, then a capital / code span / paren (``e.g. 401`` stays whole).
_SENTENCE_BREAK = re.compile(r"(?<=[.!?])\s+(?=[A-Z`(])")


#: Alias class name -> the class it is (``errors.NoESPNDataError is errors.NoDataError``), from ``_VOCAB_RAISES``.
_RAISES_ALIAS = {alias: names[0] for names, _line in _VOCAB_RAISES for alias in names[1:]}


def _merge_raises(rows: list[dict]) -> list[dict]:
    """One row per exception (keyed on the bare class name, an alias on its class), texts joined, repeats dropped.

    Each text gets a leading capital; a ``None`` entry (a docstring saying what happens
    instead of raising) is not an exception and is skipped."""
    merged: dict[str, dict] = {}
    for r in rows:
        exc = r["exc"].strip()
        if not exc or exc == "None":
            continue
        desc = r["description"].strip()
        bare = exc.rsplit(".", 1)[-1]
        key = _RAISES_ALIAS.get(bare, bare)
        row = merged.setdefault(key, {"exc": exc, "parts": []})
        if bare != key:  # an alias (NoESPNDataError) names the class more specifically than the vocabulary line
            row["exc"] = exc
        parts = row["parts"]
        for s in _SENTENCE_BREAK.split(desc[:1].upper() + desc[1:]):
            if s and s not in parts:
                parts.append(s)
    out = []
    for m in merged.values():
        text = m["parts"][0] if m["parts"] else ""
        for s in m["parts"][1:]:
            text += ("" if text[-1] in ".!?" else ".") + " " + s
        out.append({"exc": m["exc"], "description": text})
    return out


def _league_arg_doc(example_league: str, slug_doc: str) -> str:
    """The ``league`` argument's description in a ``league_param`` family: the docstring's ``Args`` entry and the
    reference page's parameter row both read it, so the two never drift."""
    return f"ESPN league slug, e.g. {example_league!r} (required; no default). {slug_doc}".rstrip()


def _see_also_md(fns: tuple[tuple[str, str], ...], links: list[dict], page_of: dict[str, str]) -> list[dict[str, str]]:
    """``[{link, note}]``: the reference block's ``See Also`` list, in the docstring's order.

    ``fns`` are the ``:func:`` rows (sibling wrappers); one on a reference page (``page_of`` maps its name to
    the page's slug in the same ``reference/`` directory) links that page's heading, which is the name
    itself, and one on no page stays plain code, never a broken link. :func:`_relink_see_also` moves the
    link to the family page that holds the heading once the pages are split. ``links`` are the YAML's
    ``see_also`` rows (``{name, url, note}``), rendered as external links."""
    rows = []
    for fn, note in fns:
        page = page_of.get(fn)
        rows.append({"link": f"[`{fn}`]({page}.md#{fn})" if page else f"`{fn}`", "note": note})
    rows += [{"link": f"[{s['name']}]({s['url']})", "note": s.get("note") or ""} for s in links]
    return [{"link": r["link"], "note": _normalize_rst(" ".join(str(r["note"]).split()))} for r in rows]


def _raises_rows(lines: list[str]) -> list[dict]:
    """``[{exc, description}]`` table rows (pipe-escaped markdown) from ``"Exc: description"`` lines."""
    rows = []
    for line in lines:
        exc, _, desc = line.partition(":")
        rows.append({"exc": exc.strip(), "description": _normalize_rst(" ".join(desc.split())).replace("|", "\\|")})
    return rows


@functools.lru_cache(maxsize=None)
def _docstring_param_descs(league_prefix: str, fn_name: str) -> dict[str, str]:
    """``{python_name: description}`` from the live wrapper's parsed docstring.

    Resolves the wrapper function from ``sportsdataverse.{league_prefix}`` (or
    directly from ``sportsdataverse.{league_prefix}`` for flat-API wrappers) and
    delegates to :func:`_doc_view` to extract the per-param descriptions.

    Returns an empty dict when the league package does not exist yet or the function is not
    defined there (stub / not yet wired); any other import failure raises (A-L11).  Results are cached per
    ``(league_prefix, fn_name)`` so repeated endpoint views inside the same
    codegen run share one import + parse.
    """
    mod = _import_league_package(league_prefix) if league_prefix else None
    fn = getattr(mod, fn_name, None) if mod is not None else None
    if fn is None or not callable(fn):
        return {}
    try:
        view = _doc_view(fn)
    except (TypeError, ValueError):  # inspect.signature has no signature for this callable
        return {}
    return {p["name"]: p["description"] for p in view["params"]}


def _param_rows(ep: spec.Endpoint, league_prefix: str = "", fn_name: str = "") -> list[dict]:
    """Merge path + query params into nba_api-style doc rows.

    ``required`` mirrors the spec; ``nullable`` is its inverse (an optional param
    may be omitted/``None``). Path params come first, matching the signature order
    used by the generated wrapper.

    Description resolution priority (highest wins):
    1. ``description`` field on the param definition (parameters.yaml or extra_params/path_params).
    2. The live wrapper's parsed docstring Args section (via :func:`_docstring_param_descs`).
    3. Empty string (silent fallback).

    Pipe characters in descriptions are escaped so they don't break the markdown
    table renderer. ``where`` is ``path`` / ``query`` / ``body``: the reference block of a
    body endpoint (``body: form|json``) shows it as an ``In`` column.
    """
    doc_descs: dict[str, str] = {}
    if league_prefix and fn_name:
        doc_descs = _docstring_param_descs(league_prefix, fn_name)
    rows: list[dict] = []
    for p in (*ep.path_params, *ep.query_params):
        # Prefer the authored spec description; fall back to the parsed docstring.
        raw_desc = (p.description or doc_descs.get(p.python_name, "")) + _choices_note(p)
        # Escape pipe chars and collapse newlines so the description is safe
        # inside a single markdown table cell.
        desc = raw_desc.replace("|", "\\|").replace("\n", " ").strip()
        rows.append(
            {
                "api": p.api,
                "python": p.python_name,
                "pattern": p.pattern,
                "required": p.required,
                "nullable": not p.required,
                "description": desc,
                "where": "body" if p.in_body else ("query" if p.is_query else "path"),
            },
        )
    return rows


# ---------------------------------------------------------------------------
# Render-time column-description fill from the mined SDV R-package dictionary.
#
# A prior codegen step mined per-column descriptions from the SDV R packages
# (cfbfastR / hoopR / wehoop / baseballr / fastRhockey) plus the nflverse data
# dictionaries (nflreadr CSVs + nflfastR variable list) into
# r_column_descriptions.yaml, shape:
#   {package: {col_name: description}, ...}
# At RENDER time (NOT capture) we backfill any blank return-table description
# cell from this dictionary, keyed by column name and league-aware package. A
# stored (hand-curated) description is never overwritten. Unmatched columns stay
# blank. This is purely cosmetic doc enrichment -- no schema YAML is mutated.
# ---------------------------------------------------------------------------

_R_DICT_FILE = ROOT / "tools" / "codegen" / "r_column_descriptions.yaml"

# The hand-written HockeyTech junior/minor league modules under
# ``sportsdataverse.hockey.*`` (PWHL is separate — it lives at the top level with a
# richer loader surface). SINGLE SOURCE OF TRUTH: every codegen list that enumerates
# these leagues references this, so promoting a league (a hockeytech/_leagues.py entry
# + a hockey/<lg>/ module) only needs it added HERE — no per-list drift.
_HOCKEYTECH_MODULE_LEAGUES = [
    "ahl",
    "ohl",
    "whl",
    "qmjhl",
    "echl",
    "sphl",
    "chl",
    "ushl",
    "bchl",
    "ajhl",
    "sjhl",
    "ojhl",
    "cchl",
    "gojhl",
    "mhl",
    "nojhl",
    "vijhl",
    "kijhl",
    "mjhl",
]


# League prefix -> R package whose column docs describe its columns. nfl maps to
# nflreadr (canonical nflverse dictionaries); nflfastR's variable list is its
# sibling (``_R_SIBLING_PACKAGES``). A league absent here gets no R fallback.
_LEAGUE_R_PACKAGE = {
    "cfb": "cfbfastR",
    "nba": "hoopR",
    "mbb": "hoopR",
    "wnba": "wehoop",
    "wbb": "wehoop",
    "mlb": "baseballr",
    "nhl": "fastRhockey",
    "nfl": "nflreadr",
    # NCAA hoops loaders (``load_ncaa_*``, men's and women's): hoopR, then its sibling wehoop.
    "ncaa": "hoopR",
    # Hockey: the HockeyTech league families, PWHL/PHF and the NHL all read fastRhockey.
    **{lg: "fastRhockey" for lg in ("pwhl", "phf", *_HOCKEYTECH_MODULE_LEAGUES)},
    # ... and so does the shared HockeyTech core (its subpackage page's enrich_pbp table).
    "hockeytech": "fastRhockey",
}

# The European hockey league homes (the 2026-10 intake): one docs/registry prefix
# each, nested under ``hockey/`` through _NESTED_HOMES below. Ordered as the docs list them.
_EURO_HOCKEY_HOMES = ("del", "icehl", "eihl", "metal", "elh", "liiga", "shl", "ha", "nl", "magnus", "khl", "vhl")

# The international basketball homes (the 2026-10 intake): one docs/registry prefix each, nested under
# ``basketball/`` through _NESTED_HOMES below. Ordered as the docs list them. A prefix is the short snake_case name
# of a provider family, not always a league: ``genius``/``atrium`` serve many competitions, ``scb`` serves BBL and
# DBBL, ``fiba_hub``/``nbl_au`` avoid the ESPN ``fiba``/``nbl`` prefixes (function names keep ``fiba_*``/``nbl_*``), ``bnxt`` is the Sportpress family, ``dbl`` the Sportality one, ``plg`` the P. LEAGUE+ pair.
_BASKETBALL_HOMES = (
    "fiba_hub",
    "genius",
    "atrium",
    "nbl_au",
    "feb",
    "scb",
    "lba",
    "acb",
    "ibba",
    "wjbl",
    "vtb",
    "kbl",
    "bleague",
    "kzs",
    "lkl",
    "tbf",
    "cebl",
    "aba",
    "easl",
    "bnxt",
    "tpbl",
    "plg",
    "cba",
    "dbl",
)

# Package homes that are not ESPN leagues: they carry flat-API families but no ESPN league, no
# loaders and no R counterpart. Ordered, because _doc_leagues() appends them in this order.
_NONLEAGUE_HOMES = (
    "odds",
    "cbs",
    "yahoo",
    "fox",
    "euroleague",
    "f1",
    "espn_content",
    "espn_fantasy",
    "thesportsdb",
    "sihf",
    *_EURO_HOCKEY_HOMES,
    *_BASKETBALL_HOMES,
)

# Homes that live inside a sport-group container from their first release, so they have no
# top-level alias in ``sportsdataverse._MOVED`` and no ``group`` in leagues.yaml (the ESPN
# registry). SIHF and the European leagues sit beside the HockeyTech families under ``hockey/``
# without being among them. Key = docs/registry prefix, value = package path under
# ``sportsdataverse``. They differ only for DEL: ``del`` is a Python keyword
# (``import sportsdataverse.hockey.del`` is a SyntaxError), so its package is ``hockey.del_``.
_NESTED_HOMES = {
    "sihf": "hockey.sihf",
    **{h: f"hockey.{h}" for h in _EURO_HOCKEY_HOMES},
    **{h: f"basketball.{h}" for h in _BASKETBALL_HOMES},
    "del": "hockey.del_",
    # a cross-sport provider born under providers/ (no top-level alias)
    "espn_fantasy": "providers.espn_fantasy",
    # moved from the top level (old paths alias through sportsdataverse._MOVED)
    "euroleague": "basketball.euroleague",
    **{h: f"providers.{h}" for h in ("cbs", "fox", "yahoo", "espn_content", "thesportsdb")},
}


def _home_module(prefix: str) -> str:
    """The import path the docs and Examples name for ``prefix``: its home, never a deprecated alias.

    ``_league_module`` resolves a moved name (``mls`` -> ``soccer.mls``, ``ahl`` -> ``hockey.ahl``)
    and a nested home, so no page title, module line or Example names an import path that warns
    (A-L42: 21 Examples and 146 pages named ``sportsdataverse.<moved>``)."""
    return f"sportsdataverse.{_league_module(prefix)}"


# Flat-API families with NO R counterpart. Their columns never passed through an R package,
# so ``r_column_descriptions.yaml`` has nothing true to say about them -- and asked anyway,
# the cross-sport ``_merged`` union back-fills confident nonsense. Measured on the wave-2
# intake pages before this opt-out existed: "Full team display name (e.g. 'Las Vegas Aces')"
# on a Bundesliga ``team_name``, "League identifier ('10' = WNBA)" on an OpenLigaDB
# ``league_id``, and ESPN's "home / away / overUnder" on a Polymarket CLOB ``side``, which is
# buy/sell. 134 cells across six pages. The junior-hockey leagues dodge the same trap by
# being mapped to fastRhockey above; these have no package to map to, so they opt out here.
# A blank cell is honest. A wrong one is worse than blank AND invisible to the description
# ratchet, which counts it as covered.
_NO_R_DICT_FAMILIES = frozenset(
    {
        "espn_content",
        "espn_fantasy",
        "thesportsdb",
        "football_data",
        "openligadb",
        "polymarket",
        "kalshi",
        "sihf_api_web",
        # European hockey: fastRhockey has no mirror yet (Phase C will add one).
        "del_esports",
        "icehl_esports",
        "eihl_esports",
        "metal_esports",
        "elh",
        "liiga",
        "shl",
        "ha",
        "nationalleague",
        "magnus",
        "khl_rest",
        "khl_webcaster",
        "vhl",
        # International basketball: no hoopR / wehoop mirror yet (Phase C will add them).
        "fiba_gdap",
        "fiba_gamepage",
        "genius",
        "atrium",
        "nbl_rosetta",
        "feb",
        "scb",
        "legabasket",
        "acb",
        "ibba",
        "ibba_segev",
        "wjbl",
        "vtb_infobasket",
        "vtb_league",
        "kbl",
        "bleague",
        "kzs",
        "lkl",
        "tbf",
        "cebl",
        "aba",
        "easl",
        "sportpress",
        "tpbl",
        "pleague",
        "pleague_preciser",
        "cba",
        "sportality",
    },
)


def _doc_display_name(prefix: str) -> str:
    """The name a league/home shows in its page title, H1, description and ``_category_.json``.

    The curated :data:`_LEAGUE_LABELS` entry when there is one (``nbasl_lv`` -> "NBA Summer League
    (Las Vegas)", ``thesportsdb`` -> "TheSportsDB"), else the upper-cased prefix (``nfl`` -> "NFL").
    It is the same label ``leagues.json`` gives the sidebar and the home grid, so a page title never
    reads as a raw prefix such as ``NBASL_LV`` beside a curated sidebar entry.
    """
    return _LEAGUE_LABELS.get(prefix, prefix.upper())


def _r_dict_applies(key: str | None) -> bool:
    """False when ``key`` names a family whose columns have no R-package counterpart.

    Args:
        key: either a returns-schema id (``native/kalshi/markets``) or a wrapper name
            (``kalshi_markets``) -- the two shapes the return-table renderers hold.

    Returns:
        True unless the key belongs to a family in :data:`_NO_R_DICT_FAMILIES`.
    """
    s = key or ""
    if s.startswith("native/"):
        parts = s.split("/")
        return len(parts) < 2 or parts[1] not in _NO_R_DICT_FAMILIES
    return not any(s.startswith(f"{fam}_") for fam in _NO_R_DICT_FAMILIES)


@functools.lru_cache(maxsize=1)
def _r_col_descs() -> dict:
    """``{package: {col_name: description}}`` mined SDV R-package column docs.

    Cached loader of ``r_column_descriptions.yaml`` (committed + deterministic).
    Empty dict if the file is absent so the render-time fill is a silent no-op."""
    if not _R_DICT_FILE.exists():
        return {}

    return _yaml_file(_R_DICT_FILE)


#: Ordered R packages whose column docs may back a league's blanks -- the packages of
#: THAT sport only: hoopR then wehoop for a men's basketball league (the reverse for a
#: women's one), nflreadr then nflfastR for the NFL. cfbfastR and the NFL packages are
#: both football but are NOT siblings: SP+ text on an NFL Pro rating is wrong. There is
#: NO cross-sport fallback -- the retired ``_merged`` union put baseballr's "Inning
#: number." on a basketball jersey number -- so a league with no package (and the shared
#: ``league=None`` page) resolves through manual_column_descriptions.yaml only.
_R_SIBLING_PACKAGES = {
    "hoopR": ("hoopR", "wehoop"),
    "wehoop": ("wehoop", "hoopR"),
    "nflreadr": ("nflreadr", "nflfastR"),
}

#: A mined R entry that describes a function ARGUMENT, not a column (wehoop's ``rank``:
#: "Whether to include statistical ranks in the returned table."): never used.
_R_ARGUMENT_TEXT = re.compile(r"^Whether to (?:include|return) .* table\.?$", re.I)


@functools.lru_cache(maxsize=1)
def _no_r_fallback_schemas() -> frozenset:
    """Bare ``returns_schema`` names of every endpoint of a family that declares ``no_r_fallback: true``.

    The flag marks flat families whose tables are player / team AGGREGATES while their sport's R dicts
    describe play-by-play ("Binary indicator for if the play ended in a sack" on a season total), and
    On3 recruiting tables that render under ``cfb`` but are not cfbfastR's (SP+ on a recruit rating):
    no R fallback at all, manual text only."""

    names: dict = {}  # bare schema name -> {family stem: flagged}
    for stem, _prefix in FLAT_APIS:
        p = ENDPOINTS / f"{stem}.yaml"
        if not p.exists():
            continue
        doc = _yaml_file(p)
        for ep in doc.get("endpoints") or []:
            rs = ep.get("returns_schema")
            if rs:
                names.setdefault(rs.rsplit("/", 1)[-1], {})[stem] = bool(doc.get("no_r_fallback", False))
    # The lookup key is the BARE name (what the renderer has), so a name another family also
    # returns (sleeper's ``drafts`` vs on3's) stays ambiguous and keeps its R fallback.
    return frozenset(n for n, fams in names.items() if all(fams.values()))


#: Misspellings inherited from upstream R-package roxygen (nflfastR et al.).
#: r_column_descriptions.yaml is REBUILT from those sources, so hand-editing it
#: gets clobbered — correct at read time instead, one place for every render.
_R_DESC_TYPO_FIXES = (
    ("probabiity", "probability"),
    ("indentifier", "identifier"),
    ("identifcation", "identification"),
    ("wheter", "whether"),
)


def _fix_desc_typos(text: str) -> str:
    for bad, good in _R_DESC_TYPO_FIXES:
        if bad in text:
            text = text.replace(bad, good)
    return text


#: R wrappers gate some columns behind an argument sdv-py does not have (hoopR/wehoop
#: ``team_detail = TRUE``, ``athlete_detail``, ``position_detail``); the Python parsers always
#: return those columns, so the condition is dropped from the mined text.
_R_ONLY_ARG = re.compile(r";\s*`[a-z_]+ = (?:TRUE|FALSE)` only(?=\.?$)")


def _r_col_desc(league: str | None, col: str, schema: str | None = None) -> str:
    """Mined description for ``col`` from the R packages of ``league``'s OWN sport.

    Resolution: the league's package, then its same-sport sibling (:data:`_R_SIBLING_PACKAGES`),
    then ``""``. ``league=None`` or a league with no package gets nothing, and so does a
    ``schema`` of a ``no_r_fallback`` family (:func:`_no_r_fallback_schemas`). R argument text
    (:data:`_R_ARGUMENT_TEXT`) is skipped, never returned."""
    if not col or (schema and schema in _no_r_fallback_schemas()):
        return ""
    pkg = _LEAGUE_R_PACKAGE.get(league or "")
    for p in _R_SIBLING_PACKAGES.get(pkg or "", (pkg,) if pkg else ()):
        val = (_r_col_descs().get(p) or {}).get(col) or ""
        if val and not _R_ARGUMENT_TEXT.match(val):
            return _R_ONLY_ARG.sub("", _fix_desc_typos(val))
    return ""


_MANUAL_DESC_FILE = ROOT / "tools" / "codegen" / "manual_column_descriptions.yaml"


@functools.lru_cache(maxsize=None)
def _manual_col_descs() -> dict:
    """``{schema: {col: desc}, _global: {col: desc}}`` hand-curated column
    descriptions (committed, deterministic). Empty dict when the file is absent."""

    if not _MANUAL_DESC_FILE.exists():
        return {}
    return _yaml_file(_MANUAL_DESC_FILE)


# A pass-through transformer returns its input frame plus a few columns, so the input's schema
# describes its returns table. Keyed ``league/schema`` (``get_fg_wp`` exists in cfb AND nfl):
# ``(source schema, columns NOT to inherit)``. A source may inherit in turn; the chain is followed.
_DESC_INHERITS: dict[str, tuple[str, frozenset[str]]] = {
    **{
        f"cfb/{s}": ("load_cfb_pbp", frozenset())
        for s in ("add_play_type_canonical", "add_era_columns", "normalize_pbp_columns", "get_2pt_probs", "get_fg_wp")
    },
    # NFL and CFB play-by-play come out of the same ESPN football construction pipeline. Three
    # load_cfb_pbp descriptions name college-only models, and the CFB play-text features (shotgun,
    # out_of_bounds, ...) describe the college vendor text and its FBS rates, so they are not inherited.
    "nfl/build_nfl_season": (
        "load_cfb_pbp",
        frozenset(
            {
                "opportunity_run",
                "prob_2pt",
                "xp_wp",
                "shotgun",
                "no_huddle",
                "out_of_bounds",
                "penalty_from_yardline",
                "int_spot_yardline",
                "replay_or_challenge",
                "replay_or_challenge_result",
                "holder_player_name",
                "long_snapper_player_name",
                "text_tackler_1_player_name",
                "text_tackler_2_player_name",
                "text_penalty_player_name",
                # the college matcher's rules (cfb_player_ids)
                "passer_player_id",
                "passer_player_name",
                "rusher_player_id",
                "receiver_player_id",
                "sack_player_id",
                "interception_player_id",
                "punter_player_id",
            }
        ),
    ),
    # The NFL processor's own columns are described once, under build_nfl_season; the frames that pass
    # its output through reach them (and, through it, load_cfb_pbp's) by the chain.
    **{f"nfl/{s}": ("build_nfl_season", frozenset()) for s in ("calculate_epa", "calculate_wpa", "split_pat_rows")},
    # nfl_model_pbp passes the Shield build's columns through (nfl-data's model_pbp stage), so the
    # columns it adds over nflfastR's set are described once, under shield_nfl_pbp (NM-0293).
    "nfl/load_nfl_model_pbp": ("shield_nfl_pbp", frozenset()),
    # The golf scoreboard is the leaderboard's field with fewer columns (parse_golf_scoreboard).
    "golf/scoreboard": ("leaderboard", frozenset()),
    # A Polymarket US single-market lookup answers one /v1/markets row.
    # Their own `id` line: the listing's mentions its unfiltered page.
    **{f"odds/{s}": ("us_markets", frozenset({"id"})) for s in ("us_market_by_id", "us_market_by_slug")},
    # espn_<lg>_pbp returns the load_<lg>_pbp release frame plus the processor's role columns
    # (_espn_basketball_roles.ROLE_COLUMNS), which are described under espn_<lg>_pbp itself.
    **{f"{lg}/espn_{lg}_pbp": (f"load_{lg}_pbp", frozenset()) for lg in ("nba", "wnba", "mbb", "wbb")},
    # The stats.ncaa.org basketball pbp frames share parse_ncaa_bb_game_pbp's qualifier columns, described once
    # under ncaa_mbb_game_pbp; the bigballR columns stay on the hoopR / wehoop descriptions.
    **{
        f"{lg}/ncaa_{lg}_{s}": ("ncaa_mbb_game_pbp", frozenset())
        for lg in ("mbb", "wbb")
        for s in ("game_pbp", "play_by_play", "join_pbp_shots")
        if (lg, s) != ("mbb", "game_pbp")
    },
    # The win-expectancy harness: every oracle builder and the frames that append to an oracle share its contract,
    # and the scorers share result_rows'. The vintage tables differ (units, what is fitted), so each has its own.
    **{
        f"wexp/{s}": ("nfl_market_oracle_from_schedule", frozenset())
        for s in ("build_nfl_market_oracle", "build_cfb_market_oracle", "cfb_market_oracle_from_lines")
    },
    **{f"wexp/{s}": ("nfl_market_oracle_from_schedule", frozenset()) for s in ("elo_ratings", "baseline_probs")},
    **{f"wexp/{s}": ("result_rows", frozenset()) for s in ("score_baselines", "score_probs")},
    # baseballr's parsed ESPN box scores: the college twins return the MLB functions' frames (college
    # ESPN sends a subset of the MLB stat columns).
    "college_baseball/espn_college_baseball_team_box": ("espn_mlb_team_box", frozenset()),
    "college_baseball/espn_college_baseball_player_box": ("espn_mlb_player_box", frozenset()),
}


def _manual_col_desc(schema: str | None, col: str, league: str | None = None) -> str:
    """Hand-curated description for ``col``: schema-keyed, then each schema up its
    :data:`_DESC_INHERITS` chain (league-scoped), then ``_global``."""
    if not col:
        return ""
    d = _manual_col_descs()
    for _ in range(len(_DESC_INHERITS) + 1):  # bounded: a cyclic entry cannot hang the build
        if not schema:
            break
        v = (d.get(schema) or {}).get(col)
        if v:
            return v
        src = _DESC_INHERITS.get(f"{league}/{schema}")
        if not src or col in src[1]:
            break
        schema = src[0]
    return (d.get("_global") or {}).get(col, "") or ""


def _table_cell_desc(
    stored: str,
    league: str | None,
    col: str,
    schema: str | None = None,
    *,
    r_dict_key: str | None = None,
) -> str:
    """A return-table description cell: stored value if non-empty, else the
    hand-curated manual dict (schema-keyed), else the R-dict fill -- and the R-dict
    fill is skipped entirely for a family with no R counterpart (see
    :func:`_r_dict_applies`).

    Never overwrites a non-empty (captured) stored description. The result is
    pipe/newline-escaped so it is safe inside a single markdown table cell.
    reST markup (double-backtick literals, Sphinx roles) is normalized to
    standard markdown inline code."""
    if (stored or "").strip():
        raw = stored
    else:
        raw = _manual_col_desc(schema, col, league)
        # ``r_dict_key`` defaults to ``schema`` because the autodoc and loader callers pass a
        # wrapper / loader name there; the reference-table caller passes the bare short, so it
        # hands the full ``native/<family>/<short>`` id in explicitly. ``_r_col_desc`` then
        # scopes the fill to the league's own sport and skips the aggregate families.
        if not raw and _r_dict_applies(r_dict_key if r_dict_key is not None else schema):
            raw = _r_col_desc(league, col, schema)
    normalized = _normalize_rst((raw or "").replace("\n", " ").strip())
    return normalized.replace("|", "\\|")


# ---------------------------------------------------------------------------
# Python <-> R function parity (per-league index table).
#
# The sdv-py wrappers mirror the sister R packages' names, so most Python
# functions have a same-named R function. We link each Python function to its
# equivalent R function's pkgdown reference -- but only when that R function
# actually exists (mined into r_exports.yaml, CI-offline-safe), so the link can't
# 404. r_parity_aliases.yaml supplies curated equivalents where the names diverge
# (e.g. nfl load_nfl_* -> nflreadr load_*, mlb_api_* -> baseballr mlb_*).
# ---------------------------------------------------------------------------

_R_EXPORTS_FILE = ROOT / "tools" / "codegen" / "r_exports.yaml"
_R_PARITY_ALIASES_FILE = ROOT / "tools" / "codegen" / "r_parity_aliases.yaml"
_HIGHLIGHTS_FILE = ROOT / "tools" / "codegen" / "highlights.yaml"
_COMPANIONS_FILE = ROOT / "tools" / "codegen" / "companions.yaml"

# League prefix -> R package for parity (pwhl is also fastRhockey; otherwise the
# same mapping used for column descriptions). fastRhockey 1.1 also exports the SIHF,
# European-league and ESPN college-hockey (mch/wch) wrappers under sdv-py's names.
# The international basketball homes that only one of hoopR/wehoop ports map to that
# package; the homes both export (fiba_hub, genius, atrium, nbl_au, feb, scb, tbf) are
# split men's/women's and need a per-function package, so they get no rows yet.
_R_PARITY_PACKAGE = {
    **_LEAGUE_R_PACKAGE,
    "pwhl": "fastRhockey",
    **{lg: "fastRhockey" for lg in ("sihf", *_EURO_HOCKEY_HOMES, "mch", "wch")},
    **{
        lg: "hoopR"
        for lg in (
            "euroleague",
            "lba",
            "acb",
            "ibba",
            "vtb",
            "kbl",
            "bleague",
            "kzs",
            "lkl",
            "cebl",
            "aba",
            "easl",
            "bnxt",
            "tpbl",
            "plg",
            "cba",
            "dbl",
        )
    },
    "wjbl": "wehoop",
    "college_baseball": "baseballr",
}

# R package -> pkgdown reference base URL (one <fn>.html per function topic).
_R_PKGDOWN_BASE = {
    "cfbfastR": "https://cfbfastR.sportsdataverse.org/reference",
    "hoopR": "https://hoopR.sportsdataverse.org/reference",
    "wehoop": "https://wehoop.sportsdataverse.org/reference",
    "baseballr": "https://billpetti.github.io/baseballr/reference",
    "fastRhockey": "https://fastRhockey.sportsdataverse.org/reference",
    "nflreadr": "https://nflreadr.nflverse.com/reference",
    "nflfastR": "https://www.nflfastr.com/reference",
}

# Level-2 endpoint/loader function header: ``## fn`` (the plain name; "## Automation status" has a space, so it never matches).
_DOC_L2_FN = re.compile(r"(?m)^## ([A-Za-z_][A-Za-z0-9_]*)\s*$")


@functools.lru_cache(maxsize=1)
def _r_exports() -> dict:
    """``{package: [exported fn, ...]}`` mined from the R NAMESPACE files.

    Cached loader of the committed ``r_exports.yaml``; empty dict if absent so the
    parity table is a silent no-op rather than a hard failure on a fresh checkout."""
    if not _R_EXPORTS_FILE.exists():
        return {}

    return _yaml_file(_R_EXPORTS_FILE)


@functools.lru_cache(maxsize=1)
def _highlights_map() -> dict:
    """``{league_prefix: [curated function names]}`` from the committed ``highlights.yaml``.

    Hand-maintained "start here" picks pulled out of a league's Additional bucket
    into their own top-billed Highlights section -- see the file's own header
    comment and :func:`_autodoc_family`. Empty dict if absent/for an unlisted
    league, so a league with no curated list just keeps today's behavior."""
    if not _HIGHLIGHTS_FILE.exists():
        return {}

    return _yaml_file(_HIGHLIGHTS_FILE)


@functools.lru_cache(maxsize=1)
def _companions_map() -> dict:
    """``{league_prefix: [{name, url, note}]}`` from the committed ``companions.yaml``.

    Hand-maintained companion packages rendered as the ``## See also`` block of a
    league's index page -- see the file's own header comment. Empty dict if absent,
    so a league with no entry renders exactly as before."""
    if not _COMPANIONS_FILE.exists():
        return {}

    return _yaml_file(_COMPANIONS_FILE)


def _companions_for(prefix: str) -> list[dict]:
    """The ``companions.yaml`` entries for *prefix* (``[]`` when it has none)."""
    return list(_companions_map().get(prefix) or [])


def _highlighted_names(league: str | None, names: list[str]) -> set[str]:
    """Curated names from :func:`_highlights_map` that are actually in *names*.

    ``None`` (the package-level global scope) always yields an empty set -- the
    pilot is per-league only. Intersecting against *names* means a stale or
    misspelled entry in ``highlights.yaml`` is silently inert rather than
    surfacing a name that doesn't exist / already moved to a generated page.
    """
    if league is None:
        return set()
    return set(_highlights_map().get(league, [])) & set(names)


@functools.lru_cache(maxsize=1)
def _r_parity_aliases() -> dict:
    """``{league: {python_fn: r_fn}}`` curated cross-name equivalents (committed)."""
    if not _R_PARITY_ALIASES_FILE.exists():
        return {}

    return _yaml_file(_R_PARITY_ALIASES_FILE)


def _r_parity_rows(prefix: str, ref_pages: dict, autodoc_names: list[str], moved: dict | None = None) -> list[dict]:
    """``[{py, py_url, r, r_url}]`` linking each league function to its R equivalent.

    ``ref_pages`` is ``{slug: rendered_markdown}`` for the league's reference pages
    (used to find each endpoint/loader function's anchor); ``autodoc_names`` are the
    hand-written functions documented on ``reference/additional``; ``moved`` maps a function
    that the family split moved to its ``<page>/<family>`` path. A row is emitted
    only when an R equivalent exists (curated alias first, else same-named export),
    so every link resolves. Sorted by Python function name."""
    pkg = _R_PARITY_PACKAGE.get(prefix)
    base = _R_PKGDOWN_BASE.get(pkg or "")
    if not pkg or not base:
        return []
    r_exports = set(_r_exports().get(pkg, []))
    aliases = _r_parity_aliases().get(prefix, {})

    # function name -> reference-page slug (for the Python doc link anchor)
    name_slug: dict[str, str] = {}
    for slug, content in ref_pages.items():
        for m in _DOC_L2_FN.finditer(content):
            name_slug.setdefault(m.group(1), slug)
    for name in autodoc_names:
        name_slug.setdefault(name, "additional")

    rows = []
    for name in sorted(name_slug):
        r_fn = aliases.get(name) or (name if name in r_exports else None)
        if not r_fn:
            continue
        rows.append(
            {
                "py": name,
                "py_url": f"reference/{(moved or {}).get(name, name_slug[name])}#{name}",
                "r": r_fn,
                "r_url": f"{base}/{r_fn}.html",
            },
        )
    return rows


@functools.lru_cache(maxsize=None)
def _schema_doc(schema_name: str | None, league: str | None = None) -> dict:
    """The parsed ``returns_schema`` YAML (``{}`` when none is registered/found).

    Resolution order:
    1. ``schemas/{schema_name}/{league}.yaml`` -- per-league file (when ``league`` is given).
    2. ``schemas/{schema_name}.yaml`` -- generic fallback.
    """
    if not schema_name:
        return {}

    base = ROOT / "tools" / "codegen" / "schemas"
    p = (base / schema_name / f"{league}.yaml") if league else None
    if not (p and p.exists()):
        p = base / f"{schema_name}.yaml"  # fallback: generic
    if not p.exists():
        return {}
    return _schema_file(p)


@functools.lru_cache(maxsize=None)
def _schema_file(path: Path) -> dict:
    """``path`` parsed once: ~40 leagues fall back to the same generic schema, so ``_schema_doc``'s
    ``(name, league)`` key alone parsed it once per league (A-36). Callers only read the result."""
    return _yaml_file(path)


def _documented_table(ep: spec.Endpoint, league_key: str) -> str:
    """The returns table an empty parse of ``ep`` carries in ``league_key``'s wrapper (task 5.1, R978-1).

    The table the league's reference page shows (``_schema_doc``: ``<schema>/<league>`` first, then
    ``<schema>``), passed as ``documented_table=`` to a parser that takes one (``_documented_empty``, or a
    summary dispatcher). Empty when the parser takes none or the table has no columns."""
    import importlib
    import inspect

    modules = ["sportsdataverse._common_espn_parsers", *_SPORT_PARSER_MODULE.values()]
    found = (getattr(importlib.import_module(m), ep.parser or "", None) for m in modules)
    fn = next((f for f in found if f is not None), None)
    takes = fn is not None and (
        getattr(fn, "__documented_empty__", None) or "documented_table" in inspect.signature(fn).parameters
    )
    doc = _schema_doc(ep.returns_schema, league_key)
    if not (takes and (doc.get("columns") or any(f.get("columns") for f in doc.get("frames") or []))):
        return ""
    per_league = ROOT / "tools" / "codegen" / "schemas" / str(ep.returns_schema) / f"{league_key}.yaml"
    return f"{ep.returns_schema}/{league_key}" if per_league.exists() else str(ep.returns_schema)


# Returns-table type cells are stored in R's vocabulary (the schemas mirror the SDV R packages' @return
# tables, and a re-capture rewrites them), but a Python reader expects the polars dtype. The mapping is
# applied at RENDER time only, so ``schemas/**`` keep their stored names; a real polars dtype
# (``Int32``, ``Datetime(...)``) is not in the map and passes through unchanged.
_R_TO_POLARS_TYPE = {
    "character": "String",
    "Utf8": "String",
    "integer": "Int64",
    "numeric": "Float64",
    "number": "Float64",
    "double": "Float64",
    "logical": "Boolean",
    "list": "List",
    "data.frame": "List(Struct)",
    "struct": "Struct",
    "date": "Date",
    "datetime": "Datetime",
}


def _doc_dtype(stored: object) -> str:
    """The polars dtype a returns-table cell shows for a stored ``type`` (``character`` -> ``String``).

    A union such as ``integer / character`` maps each side; an unknown name passes through."""
    t = str(stored or "").strip()
    if " / " in t:
        return " / ".join(_doc_dtype(x) for x in t.split(" / "))
    return _R_TO_POLARS_TYPE.get(t, t)


@functools.lru_cache(maxsize=None)
def _return_table(schema_name: str | None, league: str | None = None) -> str:
    """Markdown ``@return`` table(s) for a ``returns_schema`` (resolved by ``_schema_doc``).

    Handles both on-disk shapes: ``kind: dataframe`` (top-level ``columns``) renders
    one table; ``kind: frames`` (``frames: [{section, columns}]``) renders one bolded
    table per non-empty sub-frame. Empty sub-frames (zero columns) are silently skipped
    so sport-specific sections that are vacant for another sport produce no noise.
    Empty string when no schema is registered/found or all columns are absent.
    """
    d = _schema_doc(schema_name, league)
    if not d:
        return ""

    def cell(c: dict, section: str) -> str:
        stored, name = c.get("description", ""), c.get("name", "")
        # A frame's column reads its ``<section>.<col>`` manual key first, as the autodoc path and
        # extract_residual_columns._uncovered do: a drive's ``plays`` and a play's are different.
        keyed = section and _table_cell_desc(
            stored, league, f"{section}.{name}", d.get("schema"), r_dict_key=schema_name
        )
        return keyed or _table_cell_desc(stored, league, name, d.get("schema"), r_dict_key=schema_name)

    def tbl(cols, section: str = "") -> str:
        head = "| col_name | type | description |\n|---|---|---|\n"
        return head + "".join(
            f"| `{c['name']}` | {_doc_dtype(c.get('type', ''))} | {cell(c, section)} |\n" for c in cols
        )

    if d.get("kind") == "frames":
        blocks = [blk for blk in d.get("frames", []) if blk.get("columns")]
        return "\n".join(f"**{blk['section']}**\n\n{tbl(blk['columns'], blk['section'])}" for blk in blocks)
    cols = d.get("columns", [])
    return tbl(cols) if cols else ""


def _choice_check(p: spec.Param, unset_ok: str) -> str:
    """The ``if ...: raise ValueError`` lines checking ``p``'s ``choices:`` before the request.

    A typed set compares typed: an ``int`` choice rejects ``True`` (``True == 1``) and a ``date`` choice
    accepts the ISO string or a ``datetime.date`` (compared by ``str``); a string set is the plain
    ``not in`` test. ``unset_ok`` is the None guard of an optional param defaulting to None."""
    name, choices = p.python_name, tuple(p.choices)
    if p.type == "int":
        test = f"{unset_ok}(isinstance({name}, bool) or {name} not in {choices!r})"
    elif p.type == "date":
        test = f"{unset_ok}str({name}) not in {choices!r}"
    else:
        test = f"{unset_ok}{name} not in {choices!r}"
    return f"if {test}:\n        raise ValueError(" + f'f"{name} must be one of {choices!r}; got {{{name}!r}}")'


class _EndpointView:
    """Template-facing view of an Endpoint with computed render fields.

    Path handling has three shapes:
    - **No path params**: ``url_literal`` is a plain ``"https://..."`` string literal.
    - **Simple path params** (just ``{token}`` substitution): ``url_literal`` is an
      ``f"https://...{token}"`` literal; ``has_dynamic_path`` stays False.
    - **Dynamic** (``optional_segment`` / ``now_variant`` / ``default_from`` / ``transform``):
      ``has_dynamic_path`` is True, ``path_build_expr`` holds multi-line statements that
      assign ``__url``, and ``url_literal`` is the bare name ``__url``.
    """

    def __init__(
        self,
        ep: spec.Endpoint,
        fn_name: str,
        ep_host: str,
        league: spec.League,
        flat: bool = False,
        auth: bool = False,
        raw_types: list[str] | None = None,
        doc_extras: dict | None = None,
        getter_module: str = "sportsdataverse._codegen_runtime",
        schema_league: str | None = None,
        route_getter: tuple[str, str] | None = None,
        see_also_fns: tuple[tuple[str, str], ...] = (),
    ):
        # ``schema_league`` keys the per-league returns-schema lookup (``_schema_doc``);
        # a sport-specific parser override documents its sport's schema, not the prefix's.
        schema_key = schema_league or league.prefix
        self.schema_league = schema_key
        # A league-specific example (spec.Endpoint.league_example_args) replaces the default.
        if league.prefix in ep.league_example_args:
            ep = dataclasses.replace(ep, example_args=ep.league_example_args[league.prefix])
        # Raw (``return_parsed=False``) payload types: JSON-only unless the family's
        # getter is content-type aware (Torvik CSV data files -> ``Dict | str``).
        rt = list(raw_types or ["Dict"])
        self.raw_hint = ", ".join(rt)  # spliced INTO the parser Union[...]
        self.raw_annotation = rt[0] if len(rt) == 1 else f"Union[{self.raw_hint}]"
        # markdown flavor of the same prose for the docs reference block
        self.raw_doc_md = str((doc_extras or {}).get("raw_doc") or "").replace("``", "`")
        self.parsed_doc_md = str((doc_extras or {}).get("parsed_doc") or "").replace("``", "`")
        self.fn_name = fn_name
        self.short = ep.short
        self.summary = _normalize_rst(_ep_summary(ep, doc_extras))
        self.query_params = ep.query_params
        self.fixed_params = ep.fixed_params
        # ``league_query``: the league slug travels as a query param (the path has no ``{league}``).
        self.league_query = ep.league_query or ""
        self.league_query_value = "league" if league.league_param else repr(league.league)
        self.path_params = ep.path_params
        self.parser = ep.parser
        # Filled by _flat_views for a ``parser_columns`` family: the documented column names.
        self.parser_columns: list[str] | None = None
        self.path = ep.path
        self.host_url = ep_host
        self.example_args = ep.example_args

        # signature order: required path (no default_from) -> required query ->
        # optional path -> optional query.
        req_path = [p for p in ep.path_params if p.required and p.default_from is None]
        opt_path = [p for p in ep.path_params if not p.required or p.default_from is not None]
        req_q = [p for p in ep.query_params if p.required]
        opt_q = [p for p in ep.query_params if not p.required]
        ordered = req_path + req_q + opt_path + opt_q
        # ``kw_only`` params render after ``*`` (see spec.Param.kw_only) so they
        # never displace ``headers`` / later positional args of an existing wrapper.
        self.signature_params = [p for p in ordered if not p.kw_only]
        self.kw_only_params = [p for p in ordered if p.kw_only]

        # A closed value set (``choices:``) is checked BEFORE the request: a path-token
        # typo would otherwise reach the host and surface as a misleading NoDataError.
        # An optional param defaulting to None skips the check when left unset.
        def _unset_ok(p: spec.Param) -> str:
            return f"{p.python_name} is not None and " if not p.required and p.default is None else ""

        self.choice_checks = [_choice_check(p, _unset_ok(p)) for p in ordered if p.choices]

        self.league_param = league.league_param
        # In param mode, keep {league} as a runtime f-string token (sport still baked).
        lg_slug = "{league}" if league.league_param else league.league
        bare = ep.path.replace("[", "").replace("]", "")
        url = f"{ep_host}{_sub_slugs(bare, league.sport, lg_slug)}"
        self.url_fstring = url

        needs_build = (
            ep.now_variant is not None
            or any(p.optional_segment for p in ep.path_params)
            or any(p.default_from for p in ep.path_params)
            or any(p.has_transform for p in ep.path_params)
        )
        self.has_dynamic_path = needs_build
        # ESPN wrappers quote every runtime path token (A-N2); the flat families keep their own contract.
        quote_path = not flat
        if needs_build:
            self.path_build_expr = self._build_path_expr(ep, ep_host, league, quote_path)
            self.url_literal = "__url"
        else:
            self.path_build_expr = ""
            # f-string whenever a runtime token is present: an endpoint path param OR
            # (param mode) the {league} token.
            needs_fstring = bool(ep.path_params) or (league.league_param and "{league}" in url)
            literal = _quote_path_tokens(url) if quote_path else url
            self.url_literal = ('f"' + literal + '"') if needs_fstring else ('"' + url + '"')

        # The route's own getter (``getter:``) as (module, call name); default the family's ``_get``.
        route_module, self.getter_name = route_getter or (getter_module, "_get")
        # a league-param family's example may name its own league (a college-only route): the URL follows it
        example_league = str(ep.example_args.get("league", league.league)) if league.league_param else league.league
        self.example_url = _example_request(ep_host, ep, league.sport, example_league, getter_module, route_module)
        # A body endpoint (``body: form|json``) has no fetchable URL: the query string carries only the
        # ``in: query`` params and the rest travels in the body, so show a curl request instead.
        self.body_kind = ep.body
        self.url_params = ep.url_params
        self.body_params = ep.body_params
        self.url_fixed = ep.url_fixed
        self.body_fixed = ep.body_fixed
        self.body_builder = ep.body_builder or ""
        self.curl_example = ""
        if ep.body != "query":
            if self.example_url:
                self.curl_example = _example_curl(self.example_url, _example_body(ep, getter_module), ep.body)
            self.example_url = ""
        self.example_call = _example_call(ep, fn_name, league.league if league.league_param else "")
        # One string for the docstring's ``league`` Args entry and the reference page's ``league`` row.
        league_doc = _league_arg_doc(example_league, league.slug_doc) if league.league_param else ""
        self.docstring = _build_docstring(
            ep,
            league.sport,
            league.league,
            ep_host,
            self.example_url,
            self.example_call,
            flat=flat,
            auth=auth,
            league_param=league.league_param,
            doc_extras=doc_extras,
            import_from=_home_module(league.prefix) if league.prefix else "",
            returns_frames=_returns_dict(_schema_doc(ep.returns_schema, schema_key)),
            vocab_raises=route_module in _VOCAB_GETTERS,
            getter_raises=_GETTER_RAISES.get(route_module, ()),
            curl_example=self.curl_example,
            league_doc=league_doc,
            see_also_fns=see_also_fns,
        )

        # ---- docs-rendering fields (consumed by _reference_block.jinja) ----
        # Every attribute below is read under StrictUndefined, so all must exist.
        self.endpoint_url = f"{ep_host}{_sub_slugs(ep.path, league.sport, league.league)}"
        self.http_method = ep.method.upper()
        self.valid_url = self.example_url  # empty for a body endpoint (a GET would 405): its docs show the curl request
        self.param_rows = _param_rows(ep, league.prefix, fn_name)
        if league.league_param:  # the docstring's first ``Args`` entry; not a spec param, so _param_rows omits it
            # the docstring's ``e.g. 'eng.1'`` (a repr) reads as code on the page
            doc = _normalize_rst(league_doc).replace(f"e.g. {example_league!r}", f"e.g. `{example_league}`", 1)
            api = ep.league_query or "league"  # the query key the slug travels under, else the path's ``{league}``
            row = {"api": api, "python": "league", "pattern": "", "required": True, "nullable": False}
            row.update(description=doc.replace("|", "\\|"), where="query" if ep.league_query else "path")
            self.param_rows.insert(0, row)
        # ``See Also``: the docstring's rows. A sibling links its reference page only once
        # :func:`render_reference_page` knows which page documents it (``see_also_pages``); a link the
        # whole flat family shares heads the page instead of repeating on every block (``see_also_shared``).
        self._see_also_fns = see_also_fns
        self._see_also_links = list((doc_extras or {}).get("see_also") or [])
        self.see_also_pages: dict[str, str] = {}
        self.see_also_shared: list[dict] = []
        self.raises_rows = _raises_rows(
            _raises_lines(doc_extras or {}, route_module in _VOCAB_GETTERS, _GETTER_RAISES.get(route_module, ()))
        )
        self._returns_schema = ep.returns_schema  # read by the lazy ``return_table``
        schema_doc = _schema_doc(ep.returns_schema, schema_key)
        self.return_frames = schema_doc.get("kind") == "frames"
        self.documented_table = "" if flat else _documented_table(ep, schema_key)
        self.returns_dict = _returns_dict(schema_doc)
        # The parsed return the signature names follows the docstring: a dict of frames when the
        # docstring says one (a ``parsed_doc`` or a dict-of-frames schema), else one frame (R858-4).
        parsed = (
            "Dict[str, pl.DataFrame], Dict[str, pd.DataFrame]"
            if (self.parsed_doc_md or self.returns_dict)
            else "pl.DataFrame, pd.DataFrame"
        )
        self.parsed_annotation = f"Union[{parsed}, {self.raw_hint}]"
        self.frames_by = str(schema_doc.get("frames_by") or "")
        self.unverified = str(schema_doc.get("unverified") or "")
        self.returns_prose = _normalize_rst(ep.summary or "")
        self.api_name = ""  # set by _espn_league_views for per-API docs filtering
        # the league's ``deprecated_apis`` reason, when it deprecates this wrapper (the reference page says so)
        self.league_deprecation = ""

    @functools.cached_property
    def return_table(self) -> str:
        """The markdown returns table(s). Docs-only, so built on first read: a code-only render never
        pays for it (it was ~29 of the ~86 s of ``_render_all``)."""
        return _return_table(self._returns_schema, self.schema_league)

    @property
    def see_also_rows(self) -> list[dict[str, str]]:
        """The reference block's ``See Also`` list (see :func:`_see_also_md`)."""
        links = [s for s in self._see_also_links if s not in self.see_also_shared]
        return _see_also_md(self._see_also_fns, links, self.see_also_pages)

    @staticmethod
    def _build_path_expr(ep: spec.Endpoint, ep_host: str, league: spec.League, quote_path: bool = False) -> str:
        """Emit Python statements (newline+4-space joined) that assign ``__url``."""
        sport = league.sport
        lg = "{league}" if league.league_param else league.league

        def _sub(path: str) -> str:
            out = _sub_slugs(path, sport, lg)
            return _quote_path_tokens(out) if quote_path else out

        lines: list[str] = []
        for p in ep.path_params:
            if p.default_from:
                lines.append(
                    f"{p.python_name} = {p.python_name} if {p.python_name} is not None else {p.default_from}",
                )
            if p.has_transform:
                lines.append(f"{p.python_name} = {p.transform_call(p.python_name)}")
        if "[" in ep.path:
            head, rest = ep.path.split("[", 1)
            seg, tail = rest.split("]", 1)  # seg e.g. "/{stat_type}" or "/groups/{group_id}"; tail may be ""
            seg_param = _path_token_first(seg)
            head_f = _sub(head)
            seg_f = _sub(seg)
            tail_f = _sub(tail)
            lines.append(f'__seg = f"{seg_f}" if {seg_param} is not None else ""')
            url_expr = f'f"{ep_host}{head_f}" + __seg'
            if tail_f:
                url_expr += f' + f"{tail_f}"'
            lines.append(f"__url = {url_expr}")
        elif ep.now_variant:
            toggle = _now_toggle(ep)
            now_f = ep_host + _sub(ep.now_variant)
            full_f = ep_host + _sub(ep.path)
            # Emit the now-variant as an f-string only when it still has path-param
            # placeholders to interpolate (e.g. /club-schedule-season/{team}/now);
            # placeholder-free now-variants (e.g. /score/now) stay plain literals so
            # ruff F541 doesn't strip the prefix.
            now_literal = f'f"{now_f}"' if "{" in now_f else f'"{now_f}"'
            lines.append(f'__url = {now_literal} if {toggle} is None else f"{full_f}"')
        else:
            full_f = _sub(ep.path)
            lines.append(f'__url = f"{ep_host}{full_f}"')
        return "\n    ".join(lines)


def _ruff_format(*paths: Path) -> None:
    """``ruff format`` the given files / directories; raise when ruff fails (A-L9).

    ruff exits non-zero when a rendered file is not valid Python (or ruff itself is missing).
    Ignoring that wrote the file unformatted and let ``--check`` compare invalid output with
    invalid output, so the error surfaced only later as an import failure.
    """
    proc = subprocess.run([*_RUFF, "format", *map(str, paths)], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"ruff format failed (exit {proc.returncode}): {(proc.stderr or proc.stdout).strip()}")


def _ruff_format_dir(path: Path) -> None:
    """Format every ``.py`` under ``path`` with ruff *file-based*, so the repo's
    ``[tool.ruff.format]`` config (line-length=120, etc.) is discovered and applied --
    byte-for-byte identical to the pre-commit ruff hook. (Stdin formatting ignores the
    per-directory config and diverges from the hook.) Raises when ruff fails.
    """
    _ruff_format(path)


_ESPN_RENAME_FILE = ROOT / "tools" / "codegen" / "espn_rename_map.yaml"


def _load_espn_renames() -> dict:
    """Approved generated-name -> R-aligned-name overrides (espn_rename_map.yaml)."""
    if not _ESPN_RENAME_FILE.exists():
        return {}

    return yaml.safe_load(_ESPN_RENAME_FILE.read_text(encoding="utf-8")).get("rename", {}) or {}


def _load_espn_drops() -> set:
    """Generated full names NOT to emit (a hand-written sibling exposes the same endpoint)."""
    if not _ESPN_RENAME_FILE.exists():
        return set()

    return set(yaml.safe_load(_ESPN_RENAME_FILE.read_text(encoding="utf-8")).get("drop", []) or [])


_CONVENTION_TOKENS: dict[str, str] = {
    "athlete": "player",
    "athletes": "players",
    "event": "game",
    "events": "games",
}


def _convention_rename(short: str) -> str:
    """Universal ESPN-endpoint -> R-curated structural rename (all leagues).

    Aligns the raw ESPN endpoint taxonomy to the cfbfastR/hoopR/wehoop convention:
    an athlete is a player, an event is a game, a competitor is a game's team, a
    competition is a game competition. Applied to EVERY league.

    Two combined (token-merging) mappings run first, because they can't be
    expressed as a per-token swap:

    * ``event_competitor[s][...]`` -> ``game_team[s][...]`` (a competitor is the
      game's team)
    * ``event_competition`` -> ``game_competition`` and ``event_competition_X``
      -> ``game_X`` (the competition object / its flattened sub-resources)

    Everything else is a per-underscore-token swap (``athlete``->``player``,
    ``event``->``game``, plus plurals), so embedded / trailing / plural forms all
    convert: ``athlete_vs_athlete`` -> ``player_vs_player``, ``athletes_index`` ->
    ``players_index``, ``season_athletes`` -> ``season_players``, bare ``event`` ->
    ``game``, ``events`` -> ``games``, ``season_week_events`` ->
    ``season_week_games``. Compound tokens like ``eventlog`` are not bare tokens,
    so they are preserved (``athlete_eventlog`` -> ``player_eventlog``).
    """
    if short.startswith("event_competitor"):
        short = "game_team" + short[len("event_competitor") :]
    elif short.startswith("event_competition_"):
        short = "game_" + short[len("event_competition_") :]
    elif short == "event_competition":
        short = "game_competition"
    return "_".join(_CONVENTION_TOKENS.get(tok, tok) for tok in short.split("_"))


# Endpoints whose convention name should be version-qualified (rather than dropped)
# when it collides with an existing/hand-written bare sibling. The web-common-v3
# /athletes/{id}/stats is the comprehensive "v3" payload, so it sits as
# ``player_stats_v3`` alongside a bare ``player_stats`` -- but only WHEN that bare
# name is taken. When no bare sibling exists (most leagues) it keeps the bare
# ``player_stats`` name, so a lone endpoint is never left orphaned as ``*_v3``.
#
# The same rule renames a generated wrapper whose bare name a hand-written function already
# holds at package level (B-M31): ``sportsdataverse.cfb.espn_cfb_calendar`` runs the
# hand-written calendar, so the site-v2 wrapper becomes ``espn_cfb_calendar_site`` (the
# ``_site`` qualifier ``teams_site`` already uses). Only the shadowed leagues rename; a league
# with no hand-written sibling keeps the bare name. The old ext-module import keeps working
# for one release through the module's ``__getattr__`` and warns (``_RENAMED``).
_ESPN_COLLISION_VERSIONED: dict[str, str] = {
    "athlete_stats": "player_stats_v3",
    "calendar": "calendar_site",
    "draft": "draft_site",
    "standings": "standings_site",
    "team_roster": "team_roster_site",
}

# Per-sport parser-name overrides: when rendering a league of sport S, endpoint short K
# has its baked parser swapped to the sport-specific parser.  The parser is imported
# from the sport's own parser module (see _SPORT_PARSER_MODULE) to avoid a circular
# import through sportsdataverse._common_espn_parsers.
_SPORT_PARSER_OVERRIDES: dict[str, dict[str, str]] = {
    "soccer": {
        "scoreboard": "parse_soccer_scoreboard",
        "standings": "parse_soccer_standings",
        "summary": "parse_soccer_summary",
        "teams_site": "parse_soccer_teams",
        "team_roster": "parse_soccer_team_roster",
    },
    "cricket": {
        "scoreboard": "parse_cricket_scoreboard",
        "standings": "parse_cricket_standings",
        "summary": "parse_cricket_summary",
    },
    "golf": {
        "scoreboard": "parse_golf_scoreboard",
        "leaderboard": "parse_golf_leaderboard",
    },
}

# Maps sport slug -> dotted import path for that sport's parser module.
# Used by _league_module_source to emit a second import line for sport-specific parsers.
_SPORT_PARSER_MODULE: dict[str, str] = {
    "soccer": "sportsdataverse.soccer.soccer_espn_parsers",
    "cricket": "sportsdataverse.cricket.cricket_espn_parsers",
    "golf": "sportsdataverse.golf.golf_espn_parsers",
}


def _versioned_on_collision(short: str, prefix: str) -> str | None:
    """Version-qualified ``espn_<prefix>_*`` name for ``short`` on collision, else None."""
    suffix = _ESPN_COLLISION_VERSIONED.get(short)
    return f"espn_{prefix}_{suffix}" if suffix else None


def _import_league_package(prefix: str):
    """``sportsdataverse.<league module>``, or ``None`` only when that package does not exist yet.

    Bootstrapping a new league is the one import failure that means "no names here". Any other
    failure (a syntax error mid-edit, a missing optional dependency, a module the package imports
    that is gone) re-raises: an empty answer would quietly change public names (undo the B-M31
    renames, R903-3) or drop documented parameters on a local regen (A-L11).
    """
    import importlib

    target = f"sportsdataverse.{_league_module(prefix)}"
    try:
        return importlib.import_module(target)
    except ModuleNotFoundError as e:
        if e.name and (target == e.name or target.startswith(f"{e.name}.")):
            return None
        raise


def _handwritten_espn_names(prefix: str) -> set[str]:
    """``espn_<prefix>_*`` public names NOT provided by the generated *_espn_ext module.

    Resolves each public name on the package and keeps those whose ``__module__`` is
    a sibling (or unknown, e.g. decorated/partial) -- robust to decorators that the
    per-module ``vars()`` scan misses (e.g. cached ``espn_cfb_teams``)."""
    pkg = _import_league_package(prefix)
    if pkg is None:
        return set()
    out: set[str] = set()
    for n in dir(pkg):
        if not n.startswith(f"espn_{prefix}_"):
            continue
        mod = getattr(getattr(pkg, n, None), "__module__", "") or ""
        if not mod.endswith("_espn_ext"):
            out.add(n)
    return out


def _espn_league_views(league: spec.League, apis, hosts) -> list[_EndpointView]:
    """Resolve every in-scope ESPN endpoint for a league to its final wrapper name.

    Single source of truth for the generated name of each endpoint, shared by the
    module renderer (:func:`_league_module_source`) and the docs renderer
    (:func:`render_reference_page`) so a doc page can never disagree with the emitted
    wrapper. Each returned view is tagged with ``.api_name`` (the source API) for
    per-API docs filtering.

    Pass 1 collects in-scope endpoints + their base (pre-rename) names. Pass 2 applies
    the R-alignment renames with a collision guard (version-qualify the newer endpoint
    so one stays bare; record a skip only when even the versioned name is taken).
    """
    renames = _load_espn_renames()
    drops = _load_espn_drops()
    handwritten = _handwritten_espn_names(league.prefix)
    overrides = _SPORT_PARSER_OVERRIDES.get(league.sport, {})
    unknown = set(league.deprecated_apis) - {api.api for api in apis}
    if unknown:
        raise spec.SpecError(f"leagues.yaml {league.prefix}: deprecated_apis names no ESPN API: {sorted(unknown)}")
    collected = []  # (ep, ep_host, base, api_name)
    for api in apis:
        host_url = hosts[api.host]
        for ep in api.endpoints:
            if not league.emits(ep):
                continue
            base = api.name_pattern.format(prefix=league.prefix, short=ep.short)
            if base in drops:
                continue  # a hand-written sibling already exposes this exact endpoint
            ep_host = hosts[ep.host] if ep.host else host_url
            collected.append((ep, ep_host, base, api.api))
    base_names = {b for _, _, b, _ in collected}

    views: list[_EndpointView] = []
    pending: list[tuple] = []
    used: set[str] = set()
    for ep, ep_host, base, api_name in collected:
        fn_name = base
        # static override wins; else the universal structural convention
        new = renames.get(base) or f"espn_{league.prefix}_{_convention_rename(ep.short)}"
        if new != base:
            if new in base_names or new in handwritten or new in used:
                versioned = _versioned_on_collision(ep.short, league.prefix)
                # A collision with no free versioned name keeps the base name (the rename is held back).
                if versioned and versioned not in base_names and versioned not in handwritten and versioned not in used:
                    fn_name = versioned
            else:
                fn_name = new
        renamed_from = None
        if fn_name in handwritten:
            # B-M31: the package name runs a hand-written function, so this wrapper was reachable
            # only through ``*_espn_ext``. Version-qualify it; the old ext import is deprecated.
            versioned = _versioned_on_collision(ep.short, league.prefix)
            if versioned and versioned not in base_names and versioned not in handwritten and versioned not in used:
                renamed_from, fn_name = fn_name, versioned
        used.add(fn_name)
        # The sport parser override is applied BEFORE the view is built: the view renders
        # the docstring and the returns table from ``ep``, so a later swap left 68 soccer and
        # cricket wrappers documenting ``parse_scoreboard`` (and the generic tables) while
        # calling ``parse_soccer_*`` / ``parse_cricket_*`` (A-M21).
        schema_league = None
        if ep.short in overrides:
            ep = dataclasses.replace(ep, parser=overrides[ep.short])
            schema_league = league.sport
        ep = _with_league_defaults(ep, league.prefix)
        doc_extras = ep.docstring
        if renamed_from:  # say why two functions exist (R903-5)
            doc_extras = dict(ep.docstring or {})
            doc_extras["notes"] = [
                *(doc_extras.get("notes") or []),
                f"``sportsdataverse.{_league_module(league.prefix)}.{renamed_from}`` is a different, hand-written "
                f"function. This generated ESPN wrapper used that name inside ``{league.prefix}_espn_ext``; "
                "importing it from there under the old name is deprecated.",
            ]
        pending.append((ep, fn_name, ep_host, doc_extras, schema_league, api_name, renamed_from))
    # A deprecated endpoint names its replacement by short; only now is every wrapper name known.
    by_short = {ep.short: fn_name for ep, fn_name, *_ in pending}
    # wrappers of an API the league deprecates whole: never named as another wrapper's replacement
    dead = {fn_name: league.deprecated_apis[api] for _, fn_name, *_, api, _ in pending if api in league.deprecated_apis}
    # wrappers that warn, for whatever reason: never named as a sibling in ``See Also``
    bad = {fn for ep, fn, *_, api, _ in pending if ep.deprecated or api in league.deprecated_apis}
    for ep, fn_name, ep_host, doc_extras, schema_league, api_name, renamed_from in pending:
        league_note = league.deprecated_apis.get(api_name)
        deprecation, doc_extras = _deprecation(ep, by_short, doc_extras, league_note, dead)
        see_also = _see_also_fns(ep, deprecation, by_short, bad)
        view = _EndpointView(
            ep, fn_name, ep_host, league, doc_extras=doc_extras, schema_league=schema_league, see_also_fns=see_also
        )
        view.api_name = api_name
        view.renamed_from = renamed_from
        view.deprecation = deprecation
        if league_note:
            view.league_deprecation = (
                f"`{fn_name}` warns when called and is removed in {LOADER_DEPRECATION_REMOVED_IN}. "
                + league.deprecated_apis[api_name]
            )
        views.append(view)
    return views


def _see_also_fns(
    ep: spec.Endpoint, deprecation: dict | None, by_short: dict[str, str], deprecated_fns: set[str]
) -> tuple[tuple[str, str], ...]:
    """The ``See Also`` rows ``((wrapper name, note), ...)`` of one wrapper: its siblings in the league's module.

    The rule, the same for every wrapper: a deprecated wrapper names its replacement (when the league has
    one that is not itself deprecated, see :func:`_deprecation`) and nothing else; any other wrapper names the
    siblings its endpoint declares in ``related`` (the same resource served by another ESPN API, or its
    league-wide / per-athlete counterpart; ``spec.validate_league_keys`` enforces that a pair lists each other).
    ``by_short`` maps every endpoint short the league emits to its final wrapper name, so a sibling the league
    does not emit is dropped, as is a deprecated one: no row ever names a function the module lacks."""
    if deprecation is not None:
        replacement = deprecation["replacement"]
        return ((str(replacement), "its replacement; this wrapper is deprecated."),) if replacement else ()
    return tuple(
        (by_short[short], note)
        for short, note in ep.related.items()
        if short in by_short and by_short[short] not in deprecated_fns
    )


def _with_league_defaults(ep: spec.Endpoint, prefix: str) -> spec.Endpoint:
    """``ep`` with this league's ``league_defaults`` swapped into its query- and path-param defaults."""
    defaults = ep.league_defaults.get(prefix)
    if not defaults:
        return ep

    def swap(params):
        return [
            dataclasses.replace(p, default=defaults[p.python_name]) if p.python_name in defaults else p for p in params
        ]

    return dataclasses.replace(ep, query_params=swap(ep.query_params), path_params=swap(ep.path_params))


def _deprecation(
    ep: spec.Endpoint,
    by_short: dict,
    doc_extras: dict | None,
    league_note: str | None = None,
    dead: dict | None = None,
) -> tuple[dict | None, dict | None]:
    """The ``warn_deprecated`` arguments of a deprecated endpoint, plus its docstring notes with the notice first.

    ``by_short`` maps every endpoint short in the league to its final wrapper name, so the
    replacement is named as this league spells it (``espn_nba_team``). ``league_note`` is the
    league's ``deprecated_apis`` reason for the endpoint's API: it deprecates the endpoint whether
    or not the YAML does, and comes first in the note. ``dead`` maps the wrappers of such an API to
    that reason: one is never named as a replacement, since it is deprecated too."""
    if not ep.deprecated and not league_note:
        return None, doc_extras
    replacement = by_short.get(str(ep.deprecated.get("replacement") or "")) or None
    parts = [league_note]
    if replacement and replacement in (dead or {}):
        if not league_note:  # say why there is no replacement, before an endpoint note that may point at it
            parts.append(f"Its replacement ``{replacement}`` is deprecated for this league too, so there is none here.")
        replacement = None
    parts.append(" ".join(str(ep.deprecated.get("note") or "").split()))
    note = " ".join(p for p in parts if p) or None
    extras = dict(doc_extras or {})
    extras.setdefault("_family_opted_in", bool(doc_extras))  # the notice must not flip the **kwargs contract
    # The one-line summary leads with it too: the reference index rows, the docs index and the llms
    # function listings read only that line, so without it a deprecated wrapper looks current there.
    extras["summary_lead"] = f"Deprecated, removed in {LOADER_DEPRECATION_REMOVED_IN}" + (
        f"; use ``{replacement}`` instead." if replacement else "."
    )
    extras["notes"] = [
        f"Deprecated: removed in {LOADER_DEPRECATION_REMOVED_IN}"
        + (f"; use ``{replacement}`` instead." if replacement else ".")
        + (f" {note}" if note else ""),
        *(extras.get("notes") or []),
    ]
    return {"replacement": replacement, "extra": note.replace("``", "") if note else None}, extras


def _documented_espn_views(league: spec.League, apis, hosts) -> list[_EndpointView]:
    """The ESPN views whose package-level name runs the generated wrapper: what the docs describe.

    Where a hand-written function holds the same name (``espn_cfb_calendar``, ``espn_wbb_standings``,
    ...), ``sportsdataverse.<lg>.<name>`` resolves to it, so documenting the generated wrapper's
    signature and table under that name documents a function the name never runs (B-M31). The
    autodoc page documents the hand-written one instead; the generated wrapper keeps its name in
    the ``*_espn_ext`` module (renaming it is an owner decision)."""
    shadowed = _handwritten_espn_names(league.prefix)
    return [v for v in _espn_league_views(league, apis, hosts) if v.fn_name not in shadowed]


def _league_module_source(league: spec.League, apis, hosts) -> str:
    """Render the (unformatted) module source; ruff formatting happens at write time."""
    views = _espn_league_views(league, apis, hosts)
    all_parser_names = {v.parser for v in views if v.parser}
    # Split parsers: sport-specific ones are imported from their own module (to avoid a
    # circular import through _common_espn_parsers); the rest come from _common_espn_parsers.
    sport_override_names = set((_SPORT_PARSER_OVERRIDES.get(league.sport) or {}).values())
    sport_parser_imports = sorted(all_parser_names & sport_override_names)
    common_parser_imports = sorted(all_parser_names - sport_override_names)
    sport_parser_module = _SPORT_PARSER_MODULE.get(league.sport, "") if sport_parser_imports else ""
    transforms: set[str] = set()
    for v in views:
        for p in (*v.path_params, *v.query_params):
            if p.transform:
                transforms.add(p.transform)  # a bare ``offset:`` has no name, so imports nothing
    uses_path_seg = any("_path_seg(" in f"{v.url_literal}{v.path_build_expr}" for v in views)
    runtime_imports = ["_check_kwargs", "_get"] + (["_path_seg"] if uses_path_seg else []) + sorted(transforms)
    template = render.ENV.get_template("espn_league_module.py.jinja")
    return template.render(
        prefix=league.prefix,
        sport=league.sport,
        league=league.league,
        endpoints=views,
        parser_imports=common_parser_imports,
        sport_parser_imports=sport_parser_imports,
        sport_parser_module=sport_parser_module,
        runtime_imports=runtime_imports,
        renamed={v.renamed_from: v.fn_name for v in views if v.renamed_from},
        removed_in=LOADER_DEPRECATION_REMOVED_IN,
    )


_FLAT_STUB_LEAGUE = spec.League(prefix="", sport="", league="", scopes=[])


def reserved_names(prefix: str, exclude_modules: tuple[str, ...] = ()) -> set[str]:
    """Public names already defined in ``sportsdataverse.{prefix}`` (hand-written
    composites, loaders, and submodule attributes) that a generated flat-API
    function must not shadow. Returns an empty set if the package can't import.

    ``exclude_modules`` drops names whose ``__module__`` ends with one of the
    given module names -- used so a flat module being regenerated does not treat
    its own (about-to-be-replaced) names as reserved (the bootstrapping case)."""
    mod = _import_league_package(prefix)
    if mod is None:
        return set()
    out: set[str] = set()
    for n in dir(mod):
        if n.startswith("_"):
            continue
        if exclude_modules:
            m = getattr(getattr(mod, n, None), "__module__", "") or ""
            if any(m.endswith(ex) for ex in exclude_modules):
                continue
        out.add(n)
    return out


def resolve_name(prefix: str, short: str, reserved: set, qualifier: str) -> str:
    """Clean ``{prefix}_{short}`` unless reserved, else ``{prefix}_{qualifier}_{short}``."""
    clean = f"{prefix}_{short}"
    if clean not in reserved:
        return clean
    return f"{prefix}_{qualifier}_{short}"


def _flat_views(api: spec.FlatApi, league_prefix: str = "") -> list[_EndpointView]:
    """Resolve a flat API's endpoints to their final wrapper names + views.

    Shared by the module renderer (:func:`render_flat_module`) and the docs renderer
    (:func:`render_reference_page`). When ``api.qualifier`` is set, each function gets
    a clean ``{prefix}_{short}`` name, qualified to ``{prefix}_{qualifier}_{short}``
    only on collision with a hand-written composite or another generated name.

    ``league_prefix`` is the *importable* league prefix under ``sportsdataverse``
    (e.g. ``"mlb"`` for the MLB Stats API).  When provided, docstring-based
    descriptions are resolved for each wrapper; when omitted the name-pattern
    prefix (``api.prefix``, which may be ``"mlb_api"`` etc.) is used as a
    best-effort fallback.
    """
    reserved = reserved_names(api.prefix, exclude_modules=(api.module,)) if api.qualifier else set()
    used: set[str] = set()
    views: list[_EndpointView] = []
    # Build a stub League that carries the real importable prefix so _EndpointView
    # can look up docstring descriptions via _docstring_param_descs.
    effective_prefix = league_prefix or api.prefix
    stub_league = spec.League(prefix=effective_prefix, sport="", league="", scopes=[])
    by_short: dict[str, str] = {}
    for ep in api.endpoints:
        if api.qualifier:
            fn_name = resolve_name(api.prefix, ep.short, reserved | used, api.qualifier)
        else:
            fn_name = api.name_pattern.format(short=ep.short)
        used.add(fn_name)
        by_short[ep.short] = fn_name
    for ep in api.endpoints:
        fn_name = by_short[ep.short]
        # a dead route warns on every call and its docstring says so, as the ESPN wrappers do
        # (spec.load_flat_api validated the block)
        deprecation, doc_extras = _deprecation(ep, by_short, ep.docstring or api.docstring)
        ep_host = ep.host or api.host
        route_module, route_name, _ = _route_getter(ep, api)
        view = _EndpointView(
            ep,
            fn_name,
            ep_host,
            stub_league,
            flat=True,
            auth=api.auth,
            raw_types=api.raw_types,
            getter_module=api.getter_module,
            route_getter=(route_module, route_name),
            # Per-endpoint extras win over the family block, so a large family
            # can document one wrapper without rewriting all of its siblings.
            doc_extras=doc_extras,
        )
        view.deprecation = deprecation
        if api.parser_columns:
            view.parser_columns = [str(c["name"]) for c in _schema_doc(ep.returns_schema).get("columns") or []]
        view.documented_table = _flat_documented_table(api, ep)
        views.append(view)
    return views


def _flat_documented_table(api: spec.FlatApi, ep: spec.Endpoint) -> str:
    """The returns table a flat wrapper passes as ``documented_table=``: its ``returns_schema`` when the parser is
    decorated with ``_documented_empty`` or takes ``documented_table`` (``parse_nba_stats_result_sets``) and the
    table has columns, else ``""`` (the parser keeps its own empty)."""
    import importlib
    import inspect

    if api.parser_columns or not (ep.parser and api.parser_module and ep.returns_schema):
        return ""  # a ``parser_columns`` family passes ``columns=`` instead (the template takes that branch first)
    fn = getattr(importlib.import_module(f"sportsdataverse.{api.parser_module}"), ep.parser, None)
    takes = fn is not None and (
        getattr(fn, "__documented_empty__", None) or "documented_table" in inspect.signature(fn).parameters
    )
    if not takes or not _schema_doc(ep.returns_schema).get("columns"):
        return ""
    return str(ep.returns_schema)


def _flat_documented_tables() -> set[str]:
    """Every ``documented_table`` a flat wrapper passes, for :func:`render_returns_schemas`."""
    out: set[str] = set()
    for stem, _prefix in FLAT_APIS:
        y = ENDPOINTS / f"{stem}.yaml"
        if y.exists():
            api = spec.load_flat_api(y, {})
            out.update(t for ep in api.endpoints if (t := _flat_documented_table(api, ep)))
    return out


def render_flat_module(api: spec.FlatApi, league_prefix: str = "") -> str:
    """Render a flat (non-sport/league) API module (NHL api-web/edge/..., MLB stats)."""
    views = _flat_views(api, league_prefix=league_prefix)
    parser_imports = {v.parser for v in views if v.parser}
    transforms: set[str] = set()
    for v in views:
        for p in (*v.path_params, *v.query_params):
            if p.transform:
                transforms.add(p.transform)  # a bare ``offset:`` has no name, so imports nothing
    # Also count transforms that appear in dynamic path build expressions
    # (e.g. format_nhl_season used in path_build_expr assignments).
    for v in views:
        if v.path_build_expr:
            for rt in api.runtime_imports:
                if rt != "_get" and rt in v.path_build_expr:
                    transforms.add(rt)
        if v.body_builder:
            transforms.add(v.body_builder)
    # The family getters the routes call (``_get`` first), then the transforms and body builders actually
    # used, split by the module that defines them. A route's ``pkg.module:fn`` getter is its own import line.
    routes = [_route_getter(ep, api) for ep in api.endpoints]
    getters = {name for _, name, imp in routes if imp is None}
    runtime_imports, shared_imports = _split_runtime_imports(
        [*sorted(getters, key=lambda n: (n != "_get", n)), *sorted(transforms)], api.getter_module
    )
    getter_imports = sorted({imp for _, _, imp in routes if imp is not None})
    template = render.ENV.get_template("api_module.py.jinja")
    return template.render(
        api=api.api,
        host=api.host,
        module=api.module,
        parser_module=api.parser_module,
        endpoints=views,
        parser_imports=sorted(parser_imports),
        runtime_imports=runtime_imports,
        shared_imports=shared_imports,
        getter_imports=getter_imports,
        passthrough_query=api.passthrough_query,
        getter_module=api.getter_module,
        auth=api.auth,
        parser_columns=api.parser_columns,
        removed_in=LOADER_DEPRECATION_REMOVED_IN,
    )


def _split_runtime_imports(names: list[str], getter_module: str) -> tuple[list[str], list[str]]:
    """``(from getter_module, from _codegen_runtime)`` import names, as :func:`_transform` resolves them.

    A transform or ``body_builder`` the family's getter module lacks resolves from the shared
    runtime, so the generated module must import it from there; an ``import ... as`` alias covers
    :func:`_transform`'s renamed fallback. A name neither module defines fails here, at generate
    time, not when the generated module is imported."""
    import importlib

    from sportsdataverse import _codegen_runtime

    own = importlib.import_module(getter_module)
    local, shared = [], []
    for name in dict.fromkeys(names):
        if hasattr(own, name):
            local.append(name)
            continue
        alias = {"_bool_str": "bool_str"}.get(name, name)
        if not hasattr(_codegen_runtime, alias):
            raise ValueError(
                f"runtime name {name!r} is in neither {getter_module} nor sportsdataverse._codegen_runtime"
            )
        shared.append(name if alias == name else f"{alias} as {name}")
    return local, shared


def _assert_declared_types_are_strings(schemas: dict) -> None:
    """Fail loudly when a declared dtype came back as None instead of a string.

    polars' all-null dtype is literally ``Null``, and YAML parses a BARE ``Null``
    as the null literal -- so a schema re-derived from an all-null column writes
    ``type: Null`` and reads back as ``None``, which then blows up much later in
    ``_build_loader_docstring`` with an opaque ``len(None)``. Quoting it (``'Null'``)
    is the fix; this turns the delayed crash into an actionable message naming the
    exact loader and column.
    """
    bad = [
        f"{fn}.{c.get('name')}"
        for fn, cols in (schemas or {}).items()
        for c in (cols or [])
        if isinstance(c, dict) and c.get("type") is None
    ]
    if bad:
        raise SystemExit("loader_schemas.yaml has null dtypes (quote them as 'Null'): " + ", ".join(bad[:10]))


@functools.lru_cache(maxsize=1)
def _loader_schemas() -> dict:
    """``{fn: [{name, type}, ...]}`` introspected from the release parquet footers
    (tools/codegen/schemas/loader_schemas.yaml). Empty dict if absent."""
    p = ENDPOINTS.parent / "schemas" / "loader_schemas.yaml"
    if not p.exists():
        return {}

    schemas = _yaml_file(p)
    # Validate at the single chokepoint, not at one call site: _build_loader_docstring
    # reads this dict directly and indexes c["type"], so guarding only the docs table
    # would leave the crash the guard exists to prevent still reachable.
    _assert_declared_types_are_strings(schemas)
    return schemas


# Release named in every generated loader deprecation. Per sportsdataverse
# ._deprecation policy a deprecated API survives >= 2 minor releases. It said 0.1.0
# while 0.1.x shipped with the shims still in place; 0.2.0 is the release that carries
# the re-dated warning, so 0.4.0 is the first release that may drop them.
# tests/test_deprecation.py fails if this falls behind the package version again.
LOADER_DEPRECATION_REMOVED_IN = "0.4.0"


def _build_loader_docstring(ld: spec.Loader) -> str:
    """4-space-indented docstring block for a generated dataset loader.

    Renders an ``@return``-style column table (name + polars dtype) when a
    schema was introspected for ``ld.fn``, so the generated docstrings carry the
    same column documentation the hand-written loaders lacked."""
    lines = [f'"""Load {ld.tag} (sportsdataverse-data release).', ""]
    if ld.deprecated_for:
        lines[0] = f'"""Deprecated alias for ``{ld.deprecated_for}``.'
        lines.append(f"Forwards to :func:`{ld.deprecated_for}`, which reads the ``{ld.tag}``")
        lines.append("release -- a superset of the retired tag this loader used to read.")
        lines.append(f"Will be removed in {LOADER_DEPRECATION_REMOVED_IN}; migrate callers to")
        lines.append(f"``{ld.deprecated_for}``. The ``seasons`` argument is unchanged.")
        lines.append("")
    if ld.base == "raw_data":  # committed to a repo tree, not a release (no such tag exists)
        lines.append(f"Source: https://github.com/sportsdataverse/{ld.url.split('/', 1)[0]}")
    else:
        lines.append(f"Source: https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/{ld.tag}")
    if ld.dataset_page:
        lines.append(f"Dataset page: {_dataset_page_url(ld.dataset_page)}")
    lines.append("")
    lines.append("Args:")
    rng = f" (>= {ld.min_season})" if ld.min_season else ""
    # Driven off the URL token so the documented convention cannot drift from the
    # asset path it describes. No token at all means ONE asset for the whole
    # dataset (e.g. a career table), so the loader takes no ``seasons``.
    token = spec.SEASON_TOKEN.search(ld.url)
    single = _loader_is_single(ld)
    if not single:
        lines.append(f"    seasons: an int or iterable of seasons{rng}.")
    if token and token.group(1):
        # Example year comes from the loader's own floor, not a hard-coded 1996:
        # load_nba_stats_lineups starts at 2007 and RAISES SeasonNotFoundError
        # below it, so a fixed example told users to make a call that errors.
        ex = ld.min_season or 1996
        lines.append(f"        Pass the season's START year (e.g. ``{ex}`` for the")
        lines.append(f"        {ex}-{str(ex + 1)[-2:]} season); the published asset is keyed by the")
        lines.append("        END year and the loader translates internally.")
    lines.append("    return_as_pandas: return a pandas DataFrame instead of polars.")
    if ld.season_types:
        choices = ", ".join(f"``{t!r}``" for t in (spec.DEFAULT_SEASON_TYPE, *ld.season_types))
        lines.append(f"    season_type: one of {choices} (keyword only). ``{spec.DEFAULT_SEASON_TYPE!r}``")
        lines.append(f"        (default) reads ``{ld.url.rsplit('/', 1)[-1]}``; each other season type reads")
        lines.append("        its own asset:")
        for name, url in ld.season_types.items():
            lines.append(f"        ``{name!r}`` -> ``{url.rsplit('/', 1)[-1]}``.")
        lines.append("        A season whose asset for that type is not published yet is skipped")
        lines.append("        with a warning, like any other missing season.")
    lines.append("")
    lines.append("Returns:")
    if single:
        lines.append("    A polars (or pandas) DataFrame; an absent asset yields an empty frame")
        lines.append("    with a warning rather than raising (404-safe).")
    else:
        lines.append("    A polars (or pandas) DataFrame; seasons with no published asset are")
        lines.append("    skipped with a warning rather than raising (404-safe).")
    # Same token, same reason as the Args note: when the asset year is shifted, the
    # frame carries the ASSET's stamp, so the `season` column does NOT equal the
    # `seasons` argument. Documented rather than restamped -- rewriting the column
    # would make the frame disagree with the file it was read from, and downstream
    # partitioners key off this value.
    if token and token.group(1) and any(c["name"] == "season" for c in _loader_schemas().get(ld.fn) or []):
        off = int(token.group(1))
        lines.append("")
        lines.append("    .. warning:: The ``season`` COLUMN carries the END year -- it is the")
        lines.append("       published asset's own stamp and is **not** the ``seasons`` argument")
        lines.append(f"       you passed. ``{ld.fn}(seasons=2024)`` returns rows whose")
        lines.append(f"       ``season`` reads ``{2024 + off}`` (the 2024-25 season).")
        # Concrete sibling names are league-specific, so only name them for the
        # league whose siblings were actually verified. The codegen is
        # league-agnostic and must not assert NBA table names over a future
        # {season + N} loader in some other league.
        if ld.league == "nba":
            lines.append("       Every ``nba_stats`` loader stamps the END year as of the")
            lines.append("       2026-08-13 republish, so they agree with each other and with")
            lines.append("       the ``nba`` (ESPN) schema. Football (``cfb``, ``nfl``) still")
            lines.append("       names a season by its STARTING year, so normalize before")
            lines.append("       joining on ``season`` across those.")
        else:
            lines.append("       Unshifted sibling loaders in this league stamp the START year")
            lines.append("       for that same real season, so do not join on ``season`` across")
            lines.append("       the two groups without normalizing first.")
    cols = _loader_schemas().get(ld.fn) or []
    if cols:
        width = max([len("col_name")] + [len(c["name"]) for c in cols])
        twidth = max([len("type")] + [len(c["type"]) for c in cols])
        lines.append("")
        lines.append(f"    |{'col_name'.ljust(width)} |{'type'.ljust(twidth)} |")
        lines.append(f"    |:{'-' * width}|:{'-' * twidth}|")
        for c in cols:
            lines.append(f"    |{c['name'].ljust(width)} |{c['type'].ljust(twidth)} |")
    lines.append("")
    if ld.notes:
        # Before Raises/Example so it is visible in help() without scrolling. A
        # coverage caveat that sits below the example is a caveat nobody reads.
        lines.append("Note:")
        for para in ld.notes.strip().split("\n"):
            lines.append(f"    {para}".rstrip())
        lines.append("")
    if (ld.min_season or ld.season_types) and not single:
        lines.append("Raises:")
        if ld.min_season:
            lines.append(f"    SeasonNotFoundError: if a requested season is below {ld.min_season}.")
        if ld.season_types:
            lines.append("    ValueError: if ``season_type`` is not one of the choices above.")
            lines.append("    TypeError: if ``season_type`` is passed by position (it is keyword-only).")
        lines.append("")
    lines.append("Example:")
    lines.append("    Quick start::")
    lines.append("")
    lines.append(f"        {_loader_example_call(ld)}")
    if ld.see_also:
        lines.append("")
        lines.append("    See Also:")
        lines += [f"        * `{s['name']}`_ - {s['note']}" for s in ld.see_also]
        lines.append("")
        lines += [f"    .. _{s['name']}: {s['url']}" for s in ld.see_also]
    lines.append('"""')
    return "\n".join(("    " + ln) if ln else "" for ln in lines)


def _dataset_page_url(page: str) -> str:
    """``<repo>/<dataset>`` -> the producer repo's ``docs/datasets/<dataset>.md`` page on GitHub."""
    repo, dataset = page.split("/")
    return f"https://github.com/sportsdataverse/{repo}/blob/main/docs/datasets/{dataset}.md"


def _loader_is_single(ld: spec.Loader) -> bool:
    """True when the manifest url carries no ``{season}`` token: one asset for the
    whole dataset, so the loader takes no ``seasons`` argument."""
    return spec.SEASON_TOKEN.search(ld.url) is None


def _loader_example_call(ld: spec.Loader) -> str:
    """The one-line quick-start call shared by the docstring and the loaders page."""
    if _loader_is_single(ld):
        return f"{ld.fn}()"
    return f"{ld.fn}(seasons={ld.example_args.get('seasons', 2024)!r})"


class _LoaderView:
    """Template-facing view of a Loader (absolute URL + docstring)."""

    def __init__(self, ld: spec.Loader, bases: dict):
        self.fn = ld.fn
        self.tag = ld.tag
        self.min_season = ld.min_season
        self.example_args = ld.example_args
        self.stub = ld.stub
        self.stub_message = ld.stub_message
        self.deprecated_for = ld.deprecated_for
        self.removed_in = LOADER_DEPRECATION_REMOVED_IN
        self.abs_url = "" if ld.stub else f"{bases[ld.base]}{ld.url}"
        self.docstring = _build_loader_docstring(ld)
        self.id_int64 = ld.id_int64
        self.id_int32 = ld.id_int32
        self.column_aliases = ld.column_aliases
        self.post_hook = tuple(ld.post_hook.split(":")) if ld.post_hook else None
        self.play_id_from_id = ld.play_id_from_id
        # (season_type, absolute url) for every non-default season type; the default reads abs_url.
        self.season_types = [(name, f"{bases[ld.base]}{url}") for name, url in ld.season_types.items()]
        self.season_type_choices = (spec.DEFAULT_SEASON_TYPE, *ld.season_types)
        self.single = _loader_is_single(ld)
        has_table = ld.fn in _loader_schemas()
        self.empty = f'_empty_from_schema("loader_schemas:{ld.fn}")' if has_table else "pl.DataFrame()"


def render_loader_module(league: str, loaders, bases: dict) -> str:
    """Render a league's 404-safe dataset-loader module."""
    views = [_LoaderView(ld, bases) for ld in loaders]
    template = render.ENV.get_template("load_module.py.jinja")
    return template.render(league=league, loaders=views)


# Leagues whose {league}_loaders.py is GENERATED from releases.yaml. All season-loop
# loaders are generated; season-less loaders + module helpers that the loader template
# can't express are preserved hand-written in {league}_loaders_extra.py residuals
# (cfb: load_cfb_betting_lines + get_cfb_teams; nhl: nhl_teams).
_GENERATED_LOADER_LEAGUES = {"cfb", "mbb", "mlb", "nba", "nhl", "pwhl", "wbb", "wnba"}


def _render_loaders_all() -> dict[str, str]:
    """{league: src} for each generated-loader league with manifest entries."""
    rel = _releases_cfg()
    out: dict[str, str] = {}
    for lg in sorted(_GENERATED_LOADER_LEAGUES):
        loaders = [ld for ld in rel.loaders if ld.league == lg]
        if loaders:
            out[lg] = render_loader_module(lg, loaders, rel.bases)
    return out


# Documented type label -> the polars dtype an empty frame carries (task 5.1). The R-style labels are what
# ``_friendly_type`` writes for a parser's Int64 / Float64 / String / Boolean columns.
_EMPTY_DTYPES = {
    "character": "String",
    "String": "String",
    "Utf8": "String",
    "integer": "Int64",
    "Int64": "Int64",
    "Int32": "Int32",
    "UInt32": "UInt32",
    "double": "Float64",
    "numeric": "Float64",
    "Float64": "Float64",
    "Float32": "Float32",
    "logical": "Boolean",
    "Boolean": "Boolean",
    "date": "Date",
    "Date": "Date",
    "datetime": "Datetime",
    "Null": "Null",
}
_EMPTY_SCHEMA_CALL = re.compile(r"""_(?:empty_from_schema|documented_empty|pin_documented)\(\s*["']([\w./:-]+)["']""")


def _empty_polars_dtype(label: str):
    """The polars dtype one documented type label stands for; raise on a label no empty frame can carry."""
    import polars as pl

    m = re.fullmatch(r"Datetime\(time_unit='(\w+)', time_zone=(?:'([\w/]+)'|None)\)", label)
    if m:
        return pl.Datetime(m.group(1), m.group(2))  # group 2 is None for a naive datetime
    m = re.fullmatch(r"List\((\w+)\)", label)
    if m:
        return pl.List(_empty_polars_dtype(m.group(1)))
    if label not in _EMPTY_DTYPES:
        raise SystemExit(f"returns schema type {label!r} has no empty-frame dtype (add it to _EMPTY_DTYPES)")
    return pl.Datetime("us") if label == "datetime" else getattr(pl, _EMPTY_DTYPES[label])


def _empty_dtype(label: str) -> str:
    """The polars constructor source for one documented type label."""
    import polars as pl

    def source(dt) -> str:
        if isinstance(dt, pl.Datetime):
            return f"pl.Datetime({dt.time_unit!r}" + (f", {dt.time_zone!r})" if dt.time_zone else ")")
        if isinstance(dt, pl.List):
            return f"pl.List({source(dt.inner)})"
        return f"pl.{dt}"

    return source(_empty_polars_dtype(label))


def _schema_yaml(path: str) -> dict:
    return _yaml_file(ENDPOINTS.parent / "schemas" / f"{path}.yaml")


def _schema_kind(path: str) -> str:
    return str(_schema_yaml(path).get("kind") or "")


def _schema_frames(path: str) -> list[dict]:
    return list(_schema_yaml(path).get("frames") or [])


def _documented_columns(name: str) -> list[dict]:
    """The columns of a returns table named ``<path under schemas/>[:<frames section or loader>]``."""
    path, _, key = name.partition(":")
    if path == "loader_schemas":
        return _loader_schemas()[key]
    doc = yaml.safe_load((ENDPOINTS.parent / "schemas" / f"{path}.yaml").read_text(encoding="utf-8"))
    if key:
        return next(f for f in doc["frames"] if f["section"] == key).get("columns") or []
    return doc.get("columns") or []


def _league_documented_tables() -> set[str]:
    """Every ``documented_table`` a league wrapper can pass (R978-1): the scope rules of
    :func:`_espn_league_views` without building the views (a superset is harmless; a table is only data)."""
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    apis = [spec.load_espn_api(ENDPOINTS / f"{a}.yaml", params) for a in ESPN_APIS]
    out: set[str] = set()
    for lg in spec.load_leagues(ENDPOINTS / "leagues.yaml").leagues:
        overrides = _SPORT_PARSER_OVERRIDES.get(lg.sport, {})
        for api in apis:
            for ep in api.endpoints:
                if not lg.emits(ep):
                    continue
                if ep.short in overrides:  # the sport parser documents the sport's table, as in the views
                    out.add(_documented_table(dataclasses.replace(ep, parser=overrides[ep.short]), lg.sport))
                else:
                    out.add(_documented_table(ep, lg.prefix))
    out.discard("")
    return out


def render_returns_schemas() -> str:
    """``sportsdataverse/_returns_schemas.py``: every returns table an empty result is built from (task 5.1).

    Holds each generated loader's ``loader_schemas.yaml`` entry plus every name a hand-written module passes
    to ``_empty_from_schema`` / ``_documented_empty`` / ``_pin_documented`` (found by scanning the package) and
    every league wrapper's ``documented_table`` (each section of a ``frames`` table), so the wheel carries the
    tables ``tools/`` keeps out of it."""
    names = {f"loader_schemas:{ld.fn}" for ld in _releases_cfg().loaders if ld.league in _GENERATED_LOADER_LEAGUES}
    names &= {f"loader_schemas:{fn}" for fn in _loader_schemas()}
    for py in sorted(LIVE.rglob("*.py")):
        if py.name != "_returns_schemas.py" and not py.name.endswith("_espn_ext.py"):
            names.update(_EMPTY_SCHEMA_CALL.findall(py.read_text(encoding="utf-8")))
    names.update(_league_documented_tables())
    names.update(_flat_documented_tables())
    for name in [n for n in names if ":" not in n and _schema_kind(n) == "frames"]:
        # a frames table is read one section at a time (``summary/mbb:plays``)
        names.remove(name)
        names.update(f"{name}:{f['section']}" for f in _schema_frames(name))
    lines = [
        "# GENERATED by tools/codegen/generate.py -- DO NOT EDIT.",
        "# Source: tools/codegen/schemas/** (the returns tables)",
        '"""The documented returns tables an empty result carries (read by ``_codegen_runtime._empty_from_schema``)."""',
        "",
        "from __future__ import annotations",
        "",
        "import polars as pl",
        "",
        "SCHEMAS: dict[str, dict[str, pl.DataType]] = {",
    ]
    for name in sorted(names):
        cols = ", ".join(f"{c['name']!r}: {_empty_dtype(str(c['type']))}" for c in _documented_columns(name))
        lines.append(f"    {name!r}: {{{cols}}},")
    lines.append("}")
    return "\n".join(lines) + "\n"


def build_loaders_live() -> list[Path]:
    """Write generated {league}_loaders.py modules + wire each league __init__."""
    written = []
    for lg, src in _render_loaders_all().items():
        pkg = LIVE / lg
        pkg.mkdir(parents=True, exist_ok=True)
        dest = pkg / f"{lg}_loaders.py"
        dest.write_text(src, encoding="utf-8", newline="\n")
        init = pkg / "__init__.py"
        line = f"from sportsdataverse.{lg}.{lg}_loaders import *\n"
        if not init.exists():
            init.write_text(
                f'"""sportsdataverse.{lg} -- {lg.upper()} data loaders."""\n\nfrom __future__ import annotations\n\n'
                + line,
                encoding="utf-8",
                newline="\n",
            )
        elif line not in init.read_text(encoding="utf-8"):
            init.write_text(init.read_text(encoding="utf-8").rstrip() + "\n" + line, encoding="utf-8", newline="\n")
        written.append(dest)
    dest = LIVE / "_returns_schemas.py"
    dest.write_text(render_returns_schemas(), encoding="utf-8", newline="\n")
    written.append(dest)
    _ruff_format(*written)
    return sorted(written)


def _differs(live: Path, expected: str) -> bool:
    """True when ``live`` is missing or its BYTES differ from ``expected`` encoded as UTF-8.

    Bytes, not text: ``read_text`` folds CRLF into LF, so a generated file committed with CRLF
    line endings compared equal and passed ``--check`` while differing from what codegen writes
    (every writer here writes LF)."""
    return not live.exists() or live.read_bytes() != expected.encode("utf-8")


def _yaml_file(path: Path) -> Any:
    """``path`` parsed as YAML; an empty file reads as ``{}``. libyaml's loader when built (A-36)."""
    return yaml.load(path.read_text(encoding="utf-8"), Loader=spec.YAML_LOADER) or {}


def _write_schema_yaml(dest: Path, doc: dict) -> None:
    """Write a returns-schema ``doc`` the one way every schema writer here does (key order kept, LF)."""
    dest.write_text(yaml.safe_dump(doc, sort_keys=False, width=120), encoding="utf-8", newline="\n")


def _check_tmp(prefix: str) -> Path:
    """A fresh temp dir inside ``OUT`` for one ``--check`` gate run.

    Inside ``OUT`` so ruff discovers the repo config; unique per run, so two concurrent
    ``--check`` runs never delete each other's files (a fixed name was rmtree'd on entry).
    """
    OUT.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=prefix, dir=OUT))


def _stale_vs_render(prefix: str, rendered: dict[str, str], live: dict[str, Path]) -> list[str]:
    """The ``live`` files that differ from (or are missing beside) a ruff-formatted render of ``rendered``.

    ``rendered`` maps a file name to its source; ``live`` maps the same names to the committed paths
    they are compared against. The render goes to a fresh :func:`_check_tmp` dir, removed afterwards.
    """
    tmp = _check_tmp(prefix)
    try:
        for name, src in rendered.items():
            (tmp / name).write_text(src, encoding="utf-8", newline="\n")
        _ruff_format_dir(tmp)
        return [
            str(path.relative_to(ROOT))
            for name, path in live.items()
            if _differs(path, (tmp / name).read_text(encoding="utf-8"))
        ]
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def _loaders_stale() -> list[str]:
    """Live generated {league}_loaders.py files that differ from a fresh render."""
    loaders = _render_loaders_all()
    rendered = {f"{lg}_loaders.py": src for lg, src in loaders.items()}
    rendered["_returns_schemas.py"] = render_returns_schemas()
    live = {f"{lg}_loaders.py": LIVE / lg / f"{lg}_loaders.py" for lg in loaders}
    live["_returns_schemas.py"] = LIVE / "_returns_schemas.py"
    return _stale_vs_render("_check_loaders_", rendered, live)


# Legacy / display-name release tags that are not data-loader datasets (old ESPN
# display tags carry spaces). cfbfastR_cfb_pbp WAS excluded here as the
# pre-cutover CFB pbp tag, but 0.0.73 gave it a real loader + releases.yaml
# entry — keeping the exclusion made the audit report its own manifest entry
# as an orphan pointing at a "dead" (actually filtered-out) release.
def _is_loader_tag(tag: str) -> bool:
    return " " not in tag and not tag.startswith("ESPN ")


def gh_release_tags(repo: str = "sportsdataverse/sportsdataverse-data", limit: int = 10000) -> list[str]:
    """Live release tags for ``repo`` via the ``gh`` CLI (network).

    Defined here so the audit has no dependency outside this module.
    Raises ``subprocess.CalledProcessError`` if ``gh`` is missing/unauthenticated."""
    out = subprocess.run(
        ["gh", "release", "list", "-R", repo, "--limit", str(limit)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return _parse_release_tags(out)


def _parse_release_tags(text: str) -> list[str]:
    """Parse ``gh release list`` tab output -> sorted unique release **tags**.

    The columns are ``TITLE\\tTYPE\\tTAG\\tPUBLISHED``, so the tag is the
    second-to-last field. Reading the FIRST field grabs the *title* instead, which
    silently diverges whenever a release has a human-friendly title (e.g. title
    "ESPN NBA Draft" vs tag ``espn_nba_draft``) — making the audit falsely report
    that loader's tag as a dead release.
    """
    tags: set[str] = set()
    for line in text.splitlines():
        parts = line.split("\t")
        # gh release list columns: TITLE \t TYPE \t TAG \t PUBLISHED. Require the
        # full 4-column shape and read the explicit TAG column (index 2), so a
        # blank/truncated row can't misclassify TITLE or TYPE as a tag.
        if len(parts) >= 4 and parts[2].strip():
            tags.add(parts[2].strip())
    return sorted(tags)


# returns_schema name -> (parser callable, "frames" | "dataframe").
# parse_summary returns a {section: frame} dict; the rest return one frame.
def _return_schema_parsers():
    from sportsdataverse import _common_espn_parsers as P

    return {
        "scoreboard": (P.parse_scoreboard, "dataframe"),
        "teams": (P.parse_teams, "dataframe"),
        "team_roster": (P.parse_team_roster, "dataframe"),
        "standings": (P.parse_standings, "dataframe"),
        "leaders": (P.parse_leaders, "dataframe"),
        "summary": (P.parse_summary, "frames"),
        # deeper-tree endpoints (stable per-parser shapes; captured fixtures)
        "team_schedule": (P.parse_team_schedule, "dataframe"),
        "news": (P.parse_news, "dataframe"),
        "injuries": (P.parse_injuries, "dataframe"),
        # stat columns named from each sport's `names` / NFL-only `needs`: one schema per captured league
        "athlete_stats": (P.parse_athlete_stats, "dataframe"),
        "season_draft": (P.parse_draft, "dataframe"),
        # optional injury keys differ by league (NFL/MLB add details_detail, MLB has no comments): one per capture
        "athlete_injuries": (P.parse_items, "dataframe"),
    }


# Curated schemas whose GENERIC ``schemas/<name>.yaml`` (the table the leagues without their own
# capture fall back to) is written from one league's capture alongside the per-league files.
_GENERIC_FROM_LEAGUE = {"athlete_injuries": "nba"}


def _espn_parser(name: str):
    """An ESPN parser by function name (``parse_items``), or the one ``ENDPOINT_PARSERS`` maps a short to."""
    from sportsdataverse import _common_espn_parsers as P

    return getattr(P, name, None) or P.ENDPOINT_PARSERS[name]


def _auto_espn_schemas() -> dict:
    """``{short: parser}`` for every ESPN endpoint whose ``returns_schema`` is its own short and that
    the curated :func:`_return_schema_parsers` does not cover.

    ``--schemas`` writes each one's GENERIC ``schemas/<short>.yaml`` from its one captured league
    (``tools/codegen/capture_fixtures.py`` captures a representative league per endpoint): the
    parser fixes the shape, so every league page can fall back to it."""
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    curated = _return_schema_parsers()
    out = {}
    for api in ESPN_APIS:
        for ep in spec.load_espn_api(ENDPOINTS / f"{api}.yaml", params).endpoints:
            if ep.returns_schema == ep.short and ep.short not in curated:
                # The parser the generated wrapper actually calls (the YAML's ``parser:``).
                out[ep.short] = _espn_parser(ep.parser or ep.short)
    return out


def _write_auto_espn_schemas(fix_dir: Path, schema_dir: Path) -> int:
    """Write ``schema_dir/<short>.yaml`` for each :func:`_auto_espn_schemas` endpoint with a capture.

    Returns:
        int: How many schemas were written. An endpoint with no capture, or whose capture parses to
        no columns, writes nothing (an empty table would claim the endpoint returns nothing)."""
    import json

    written = 0
    leagues = _espn_capture_leagues()
    for name, parser in sorted(_auto_espn_schemas().items()):
        fx = next((p for lg in leagues if (p := _espn_capture(name, lg, fix_dir)).exists()), None)
        if fx is None:
            continue
        result = parser(json.loads(fx.read_text(encoding="utf-8")))
        descs = _desc_lookup(name)
        if isinstance(result, dict):
            frames = [{"section": sec, "columns": _cols_from_frame(df, descs)} for sec, df in result.items()]
            if not any(f["columns"] for f in frames):
                continue  # an empty frames table would claim the endpoint returns nothing
            doc = {"schema": name, "kind": "frames", "frames": frames}
        else:
            cols = _cols_from_frame(result, descs)
            if not cols:
                continue
            doc = {"schema": name, "kind": "dataframe", "columns": cols}
        schema_dir.mkdir(parents=True, exist_ok=True)
        _write_schema_yaml(schema_dir / f"{name}.yaml", doc)
        written += 1
    return written


def _desc_lookup(schema_name: str) -> dict:
    """{column_name: description} from the hand-curated generic schema, used to
    annotate the introspected per-league columns (which carry only name+type)."""

    p = ROOT / "tools" / "codegen" / "schemas" / f"{schema_name}.yaml"
    if not p.exists():
        return {}
    d = _yaml_file(p)
    out = {}
    if d.get("kind") == "frames":
        for blk in d.get("frames", []):
            for c in blk.get("columns", []):
                out[c["name"]] = c.get("description", "")
    else:
        for c in d.get("columns", []):
            out[c["name"]] = c.get("description", "")
    return out


def _pl_to_doc_type(pl_type: str) -> str:
    """The house doc type (``integer``, ``date``, ``list``...) for a polars or pandas dtype string.

    Containers first: ``List(Int64)`` is a ``list`` and ``Struct({...})`` a ``struct``, not an inner
    field's ``integer``. ``Datetime`` before ``Date`` (one contains the other). ``Duration`` and
    ``Time`` fall through to ``character``.
    """
    s = pl_type.lower()
    if s.startswith(("list", "array")):
        return "list"
    if s.startswith("struct"):
        return "struct"
    if s.startswith("datetime"):
        return "datetime"
    if s.startswith("date"):
        return "date"
    if s.startswith(("enum", "categorical", "category")):
        return "character"  # before the substring tests: "points" / "print" contain "int"
    if s.startswith("decimal"):
        return "double"
    if "int" in s:
        return "integer"
    if "float" in s:
        return "double"
    if "bool" in s:
        return "logical"
    return "character"


def _cols_from_frame(df, descs: dict) -> list:
    return [
        {"name": n, "type": _pl_to_doc_type(str(t)), "description": descs.get(n, "")}
        for n, t in zip(df.columns, df.dtypes)
    ]


_LEAGUES = ["nba", "wnba", "mbb", "wbb", "cfb", "nfl", "mlb", "nhl"]
_FIX = ROOT / "tests" / "fixtures" / "espn"


def _espn_capture_leagues() -> list[str]:
    """The league prefixes whose ``<name>_<league>.json`` ESPN captures ``--schemas`` reads, in lookup order."""
    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    return _LEAGUES + [lg.prefix for lg in cfg.leagues if lg.prefix not in _LEAGUES]


def _espn_capture(name: str, league: str, fix_dir: Path = _FIX) -> Path:
    """The per-league ESPN capture of endpoint or schema ``name``: ``tests/fixtures/espn/<name>_<league>.json``."""
    return fix_dir / f"{name}_{league}.json"


def _sport_capture(sport: str, league: str, schema_key: str) -> Path:
    """A soccer/cricket ``site-v2`` capture: ``tests/fixtures/espn/<sport>/<league>/site-v2/<schema_key>.json``."""
    return _FIX / sport / league / "site-v2" / f"{schema_key}.json"


# Sport-specific ESPN parsers (soccer/cricket) emit different column shapes than
# the generic cross-league parsers, so they get their own per-prefix schema files
# introspected from the nested tests/fixtures/espn/{sport}/{league}/site-v2/ captures
# (unioned across captured leagues). Column descriptions are NOT written here -- like
# every captured schema they carry name+type only and are filled at render time from
# manual_column_descriptions.yaml (keyed by the `schema:` field). See the
# returns-table-descriptions design.

# (sport, prefix, [leagues], {endpoint(schema_key): (parser_attr, kind)})
_SPORT_SPECIFIC_SCHEMAS = [
    (
        "soccer",
        "soccer",
        ["eng.1", "usa.1", "uefa.champions"],
        {
            "scoreboard": ("parse_soccer_scoreboard", "dataframe"),
            "standings": ("parse_soccer_standings", "dataframe"),
            "teams": ("parse_soccer_teams", "dataframe"),
            "team_roster": ("parse_soccer_team_roster", "dataframe"),
            "summary": ("parse_soccer_summary", "frames"),
        },
        "sportsdataverse.soccer.soccer_espn_parsers",
    ),
    (
        "cricket",
        "cricket",
        ["8048"],
        {
            "scoreboard": ("parse_cricket_scoreboard", "dataframe"),
            "standings": ("parse_cricket_standings", "dataframe"),
            "summary": ("parse_cricket_summary", "frames"),
        },
        "sportsdataverse.cricket.cricket_espn_parsers",
    ),
]


def _refresh_sport_specific_return_schemas() -> int:
    """Emit per-prefix schemas for the soccer/cricket sport-specific parsers (see :func:`_sport_specific_schema_docs`)."""
    written = 0
    for path, doc in _sport_specific_schema_docs():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            yaml.safe_dump(doc, sort_keys=False, width=120, allow_unicode=True), encoding="utf-8", newline="\n"
        )
        written += 1
    return written


def _sport_specific_schema_docs() -> list[tuple[Path, dict]]:
    """``(schema path, schema doc)`` for each soccer/cricket sport-specific parser, unioning columns/sections
    across the captured leagues so the schema is representative (e.g. uefa.champions adds the summary
    `shootout` section). Split from the writer so a test can compare it with the committed schemas."""
    import importlib
    import json

    def cols(df) -> list:
        return [{"name": n, "type": _pl_to_doc_type(str(t)), "description": ""} for n, t in zip(df.columns, df.dtypes)]

    out: list[tuple[Path, dict]] = []
    for sport, prefix, leagues, endpoints, modpath in _SPORT_SPECIFIC_SCHEMAS:
        pmod = importlib.import_module(modpath)
        for schema_key, (parser_attr, kind) in endpoints.items():
            parser = getattr(pmod, parser_attr)
            payloads = []
            for lg in leagues:
                fx = _sport_capture(sport, lg, schema_key)
                if fx.exists():
                    payloads.append(json.loads(fx.read_text(encoding="utf-8")))
            if not payloads:
                continue
            if kind == "frames":
                sections: dict = {}  # section -> {col_name: col_dict}
                for p in payloads:
                    for sec, df in parser(p).items():
                        bucket = sections.setdefault(sec, {})
                        for c in cols(df):
                            bucket.setdefault(c["name"], c)
                doc = {
                    "schema": schema_key,
                    "kind": "frames",
                    "frames": [{"section": s, "columns": list(c.values())} for s, c in sections.items()],
                }
            else:
                seen: dict = {}
                for p in payloads:
                    for c in cols(parser(p)):
                        seen.setdefault(c["name"], c)
                doc = {"schema": schema_key, "kind": "dataframe", "columns": list(seen.values())}
            out.append((ROOT / "tools" / "codegen" / "schemas" / schema_key / f"{prefix}.yaml", doc))
    return out


def _write_native_schemas(nat: dict) -> tuple[int, list[str]]:
    """Introspect each flat-API parser on its captured fixture -> ``schemas/native/<api>/<short>.yaml``.

    ``nat`` is ``native_fixture_map.yaml``: ``{api: {fixture file: short}}``. A value may also be
    a list of shorts, for one capture that several endpoints parse (the SIHF game page feeds six
    parsers). Returns ``(schemas written, failures)``: a parser that crashes on its own committed
    capture is a failure ``--schemas`` exits 1 on, never a quiet skip that leaves a stale schema
    behind (A-N14)."""
    import importlib
    import json

    written, failed = 0, []
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    for api, files in nat.items():
        fa = spec.load_flat_api(ENDPOINTS / f"{api}.yaml", params)
        by_short = {e.short: e for e in fa.endpoints}
        pmod = importlib.import_module(f"sportsdataverse.{fa.parser_module}")
        for fname, shorts in files.items():
            for short in [shorts] if isinstance(shorts, str) else shorts:
                ep = by_short.get(short)
                if ep is None or not ep.parser:
                    continue
                outdir = ROOT / "tools" / "codegen" / "schemas" / "native" / api
                key = f"{fa.schema_prefix}{short}"  # what manual_column_descriptions.yaml is keyed by
                try:
                    payload = json.loads((ROOT / "tests" / "fixtures" / api / fname).read_text("utf-8"))
                    df = getattr(pmod, ep.parser)(payload)
                    if isinstance(df, dict):  # one frame per section (a KenPom page parses to {table_id: frame})
                        doc = {
                            "schema": key,
                            "kind": "frames",
                            "frames": [{"section": sec, "columns": _cols_from_frame(f, {})} for sec, f in df.items()],
                        }
                    else:
                        doc = {"schema": key, "kind": "dataframe", "columns": _cols_from_frame(df, {})}
                except Exception as e:  # noqa: BLE001 -- any parser crash is collected; --schemas exits 1 on it
                    failed.append(f"{api}/{short} ({fname}): {type(e).__name__}: {e}")
                    continue
                outdir.mkdir(parents=True, exist_ok=True)
                _write_schema_yaml(outdir / f"{short}.yaml", doc)
                written += 1
    return written, failed


def refresh_return_schemas() -> int:
    """Run each parser on every per-league captured fixture and emit per-league
    column schemas under schemas/{name}/{league}.yaml. Descriptions are merged
    from the hand-curated generic schemas/{name}.yaml by column name."""
    import json

    written = skipped = 0
    for name, (parser, kind) in _return_schema_parsers().items():
        descs = _desc_lookup(name)
        outdir = ROOT / "tools" / "codegen" / "schemas" / name
        for league in _LEAGUES:
            fx = _espn_capture(name, league)
            if not fx.exists():
                skipped += 1
                continue
            payload = json.loads(fx.read_text(encoding="utf-8"))
            outdir.mkdir(parents=True, exist_ok=True)
            if kind == "frames":
                frames = parser(payload)  # {section: df}
                doc = {
                    "schema": name,
                    "kind": "frames",
                    "frames": [{"section": sec, "columns": _cols_from_frame(df, descs)} for sec, df in frames.items()],
                }
            else:
                df = parser(payload)
                cols = _cols_from_frame(df, descs)
                # Skip 0-column captures: an empty per-league schema file would
                # shadow (and suppress) the generic schemas/{name}.yaml fallback,
                # leaving the league with NO return table. No file => generic applies.
                if not cols:
                    skipped += 1
                    continue
                doc = {"schema": name, "kind": "dataframe", "columns": cols}
            _write_schema_yaml(outdir / f"{league}.yaml", doc)
            written += 1
            if _GENERIC_FROM_LEAGUE.get(name) == league:
                _write_schema_yaml(outdir.parent / f"{name}.yaml", doc)
                written += 1

    written += _write_auto_espn_schemas(_FIX, ROOT / "tools" / "codegen" / "schemas")

    # --- natives ---
    nat = yaml.safe_load((ROOT / "tools" / "codegen" / "native_fixture_map.yaml").read_text("utf-8")) or {}
    native_written, native_failed = _write_native_schemas(nat)
    written += native_written

    # --- sport-specific ESPN parsers (soccer/cricket) ---
    sport_written = _refresh_sport_specific_return_schemas()
    written += sport_written

    print(f"return schemas: {written} written ({sport_written} sport-specific), {skipped} skipped (no fixture)")
    for failure in native_failed:
        print(f"  native parser failed on its capture: {failure}", file=sys.stderr)
    return 1 if native_failed else 0


def _remote_parquet_schema(url: str):
    """Footer-only schema of a remote parquet, read through an fsspec HTTP file.

    Never ``pl.read_parquet_schema(url)``: polars 2.0's own HTTP reader fetches the footer
    with a suffix range (``Range: bytes=-N``), which GitHub's release-asset CDN answers
    with 501. fsspec asks for bounded ranges, which it serves, and polars still reads only
    the footer (0.3s on the 59 MB play_by_play_2025.parquet). fsspec[http] arrives with the
    dev extras (kloppy[http]).
    """
    import fsspec
    import polars as pl

    with fsspec.open(url, "rb") as fh:
        return pl.read_parquet_schema(fh)


def refresh_loader_schemas() -> int:
    """Re-introspect every non-stub loader's release parquet footer and rewrite
    tools/codegen/schemas/loader_schemas.yaml (network; reads metadata only)."""

    rel = _releases_cfg()
    prev = _loader_schemas()  # a loader whose footers could not be read keeps its committed schema
    out: dict = {}
    failed, errors = [], []
    for ld in rel.loaders:
        if ld.stub:
            continue
        # RICHEST recent season wins (most columns; a tie goes to the newer one).
        # Long-history loaders (cfb_pbp floor 2004, nba_stats floor 1996) have
        # sparse early-era schemas, and a newest season still in progress is
        # partial too (Sept 2026: cfb_game_rosters 2026 had 73 cols vs 77 for
        # 2025) -- capturing either shrinks the column inventory, orphaning
        # manual descriptions and dropping columns from the docs. Seasons are
        # NOT unioned: test_declared_schema_matches_the_published_parquet
        # asserts the declared schema equals ONE published season's columns, so
        # a union would document a shape no single asset has. min_season is the
        # last resort; a season that is not published (404) is skipped. Any other failed
        # read (403, rate limit, 5xx, a dead connection) is unknown, not absent: the
        # loader keeps its committed schema and the run exits 1 (A-L11).
        seasons = [2026, 2025, 2024, 2023, 2022, ld.min_season or 2024]
        got = None
        for s in dict.fromkeys(seasons):
            try:
                sch = _remote_parquet_schema(spec.fill_season(f"{rel.bases[ld.base]}{ld.url}", s))
            except FileNotFoundError:  # fsspec's HTTP 404: this season is not published
                continue
            except Exception as e:  # noqa: BLE001 -- any failed read is reported and the run exits 1
                errors.append(f"{ld.fn} {s}: {type(e).__name__}: {e}")
                got = None
                break
            if got is None or len(sch) > len(got):
                got = [{"name": k, "type": str(v)} for k, v in sch.items()]
        # id_int64 columns are cast at the loader boundary AFTER read, so the
        # declared type is Int64 regardless of the parquet footer (enforced by
        # tests/codegen/test_id_casts.py; a raw re-capture must not regress it).
        if got is not None:
            for entry in got:
                if entry["name"] in ld.id_int64:
                    entry["type"] = "Int64"
                elif entry["name"] in ld.id_int32:
                    entry["type"] = "Int32"
            # column_aliases: the loader emits both names of a renamed column (new first), so a
            # re-capture of a footer that ships only one of them must document both.
            kinds = {e["name"]: e["type"] for e in got}
            live = {n: o for n, o in ld.column_aliases.items() if n in kinds or o in kinds}
            if live:
                drop = set(live) | set(live.values())
                got = (
                    [e for e in got if e["name"] not in drop]
                    + [{"name": n, "type": kinds.get(n) or kinds[o]} for n, o in live.items()]
                    + [{"name": o, "type": kinds.get(o) or kinds[n]} for n, o in live.items()]
                )
            # post_hook columns are added after read; document them when the footer lacks them.
            have = {e["name"] for e in got}
            got += [{"name": n, "type": t} for n, t in ld.post_hook_columns.items() if n not in have]
            # play_id_from_id: the loader derives play_id from id, so a footer without it still documents it
            names = [e["name"] for e in got]
            if ld.play_id_from_id and "id" in names and "play_id" not in names:
                got.insert(names.index("id") + 1, {"name": "play_id", "type": "Int64"})
        if got is None:
            failed.append(ld.fn)
            if ld.fn in prev:
                out[ld.fn] = prev[ld.fn]
        else:
            out[ld.fn] = got
    dest = ENDPOINTS.parent / "schemas" / "loader_schemas.yaml"
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(yaml.safe_dump(out, sort_keys=True, width=120), encoding="utf-8", newline="\n")
    _loader_schemas.cache_clear()
    print(f"loader schemas: {len(out)} introspected" + (f"; {len(failed)} failed: {failed}" if failed else ""))
    for error in errors:
        print(f"  footer read failed: {error}", file=sys.stderr)
    return 1 if errors else 0


def audit_releases() -> int:
    """Compare the releases.yaml manifest against the LIVE sportsdataverse-data
    release list (network, via ``gh``). Reports release tags with no loader
    (gaps) and manifest tags no longer published (orphans). Informational drift
    gate -- meant for a CI job, not the offline ``--check``."""
    rel = _releases_cfg()
    # Only loaders that pull from the sportsdataverse-data *releases* host are
    # comparable to the live release list. ``raw_data``-based loaders (e.g. cfb/nhl
    # read raw.githubusercontent.com/sportsdataverse/<repo>) carry the source repo
    # name as their "tag" (cfbfastR-data, fastRhockey-data), not a release tag, so
    # they must be excluded from both sides of the comparison to avoid bogus orphans.
    manifest = {ld.tag for ld in rel.loaders if ld.base == "sdv_releases"}
    try:
        live = {t for t in gh_release_tags() if _is_loader_tag(t)}
    except (subprocess.CalledProcessError, FileNotFoundError) as e:  # gh failed, or is not installed
        print(f"--audit-releases: could not query gh release list ({e})", file=sys.stderr)
        return 2
    missing = sorted(live - manifest)
    orphan = sorted(manifest - live)
    # "missing" (a published release with no loader yet) is purely informational --
    # adding a loader is a deliberate choice, and many tags intentionally never get
    # one (no season-partitioned parquet). "orphan" (a manifest tag no longer
    # published) is real drift: a loader now points at a dead release. Only the
    # latter is treated as a failure; the former is reported for awareness.
    if missing:
        print(f"release manifest: {len(missing)} published tag(s) without a loader (informational):", file=sys.stderr)
        print("  " + ", ".join(missing), file=sys.stderr)
    if orphan:
        print(
            f"release manifest drift: {len(orphan)} orphan manifest tag(s) (loader -> dead release):", file=sys.stderr
        )
        print("  " + ", ".join(orphan), file=sys.stderr)
        return 1
    print(f"release manifest OK ({len(manifest)} loader tags; {len(missing)} unmapped published tags, no orphans)")
    return 0


_PARSED_LEAGUES = ("nba", "wnba", "mbb", "wbb", "cfb", "nfl", "mlb", "nhl")


def _league_public_callables(league: str):
    """Public sdv callables exported by ``sportsdataverse.{league}``.

    Skips re-exported third-party names (pandas/polars/typing) by requiring
    ``__module__`` to live under ``sportsdataverse``."""
    import importlib

    mod = importlib.import_module(f"sportsdataverse.{_league_module(league)}")
    out = []
    for name in sorted(dir(mod)):
        if name.startswith("_"):
            continue
        attr = getattr(mod, name)
        if not callable(attr):
            continue
        if not getattr(attr, "__module__", "").startswith("sportsdataverse"):
            continue
        out.append((name, attr))
    return out


def render_parsed_module(league: str) -> str:
    """Render the concrete ``sportsdataverse/parsed/{league}.py`` mirror.

    Functions whose signature accepts ``return_parsed`` get a thin wrapper that
    defaults it to True; every other public callable passes through unchanged.
    Replaces the runtime ``types.ModuleType`` builder with a real file."""
    import inspect

    parser_fns, passthrough_fns = [], []
    for name, fn in _league_public_callables(league):
        try:
            has_rp = "return_parsed" in inspect.signature(fn).parameters
        except (TypeError, ValueError):
            has_rp = False
        (parser_fns if has_rp else passthrough_fns).append(name)
    parser_fns.sort()
    passthrough_fns.sort()
    template = render.ENV.get_template("parsed_module.py.jinja")
    return template.render(
        league=league,
        parser_fns=parser_fns,
        passthrough_fns=passthrough_fns,
        all_fns=sorted(parser_fns + passthrough_fns),
    )


def _render_parsed_all() -> dict[str, str]:
    return {f"{lg}.py": render_parsed_module(lg) for lg in _PARSED_LEAGUES}


def build_parsed_live() -> list[Path]:
    """Write the 8 concrete ``parsed/{league}.py`` modules into the live package."""
    written = []
    pdir = LIVE / "parsed"
    for name, src in _render_parsed_all().items():
        dest = pdir / name
        dest.write_text(src, encoding="utf-8", newline="\n")
        written.append(dest)
    if written:
        _ruff_format(*written)
    return sorted(written)


@functools.cache
def _league_group() -> dict[str, str]:
    """League prefix -> sport-group container, for leagues that nest (soccer, football). Read from
    leagues.yaml (on first use, not at import) so it cannot drift from the ESPN side's layout."""
    return {lg.prefix: lg.group for lg in spec.load_leagues(ENDPOINTS / "leagues.yaml").leagues if lg.group}


# Flat (non-sport/league) API families: (yaml_stem, league_prefix). Only those
# whose YAML exists under tools/codegen/endpoints/ are generated, so the NHL/MLB
# native cutover can land family-by-family.
FLAT_APIS = [
    ("nhl_api_web", "nhl"),
    ("nhl_edge", "nhl"),
    ("nhl_stats_rest", "nhl"),
    ("nhl_records", "nhl"),
    ("mlb_api", "mlb"),
    ("mlb_statcast", "mlb"),
    ("nfl_api", "nfl"),
    ("nflpro", "nfl"),
    ("nba_stats", "nba"),
    ("wnba_stats", "wnba"),
    ("nbagl_stats", "nbagl"),
    ("on3", "cfb"),
    ("sports247", "cfb"),
    ("sports247_site_pages", "cfb"),
    ("pff", "nfl"),
    ("pff_api", "nfl"),
    ("torvik", "mbb"),
    ("bart_wbb", "wbb"),
    ("kenpom", "mbb"),
    ("asa", "soccer"),
    ("mls_api", "mls"),
    ("nwsl_api", "nwsl"),
    ("cbs_napi", "cbs"),
    ("yahoo_shangrila", "yahoo"),
    ("fox_api", "fox"),
    # wave-1 intake families (euroleague, fotmob, uefa, fifa, sleeper)
    ("euroleague", "euroleague"),
    ("fotmob", "soccer"),
    ("uefa", "soccer"),
    ("fifa", "soccer"),
    ("sleeper", "nfl"),
    ("f1", "f1"),  # Jolpica F1 (Ergast-compatible)
    ("pgatour", "golf"),  # PGA TOUR GraphQL (orchestrator.pgatour.com), runtime only
    ("pll", "lacrosse"),  # Premier Lacrosse League stats API (stats.premierlacrosseleague.com), runtime only
    # wave-2 intake families (espn-content, thesportsdb, football-data.co.uk, openligadb,
    # polymarket, kalshi)
    ("espn_content", "espn_content"),
    ("espn_fantasy", "espn_fantasy"),  # ESPN Fantasy read API (public data only)
    ("thesportsdb", "thesportsdb"),
    ("football_data", "soccer"),
    ("openligadb", "soccer"),
    ("polymarket", "odds"),
    ("kalshi", "odds"),
    # Swiss Ice Hockey Federation statistics API (data.sihf.ch), every SIHF league
    ("sihf_api_web", "sihf"),
    # European hockey leagues (esports.hokejovyzapis.cz, hokej.cz, Liiga, SHL, HockeyAllsvenskan,
    # National League, Ligue Magnus, KHL, VHL), homed under hockey/<lg>/
    ("del_esports", "del"),
    ("icehl_esports", "icehl"),
    ("eihl_esports", "eihl"),
    ("metal_esports", "metal"),
    ("elh", "elh"),
    ("liiga", "liiga"),
    ("shl", "shl"),
    ("ha", "ha"),
    ("nationalleague", "nl"),
    ("magnus", "magnus"),
    ("khl_rest", "khl"),
    ("khl_webcaster", "khl"),
    ("vhl", "vhl"),
    # International basketball (FEB, SCB, Genius Sports LiveStats, Atrium embed, NBL Rosetta, FIBA, LBA, ACB, IBBA,
    # WJBL, VTB, KBL, B.LEAGUE, KZS, LKL, TBF, CEBL, ABA Liga, EASL, Sportpress, TPBL, P. LEAGUE+, CBA, Sportality),
    # homed under basketball/<lg>/
    ("fiba_gdap", "fiba_hub"),
    ("fiba_gamepage", "fiba_hub"),
    ("genius", "genius"),
    ("atrium", "atrium"),
    ("nbl_rosetta", "nbl_au"),
    ("feb", "feb"),
    ("scb", "scb"),
    ("legabasket", "lba"),
    ("acb", "acb"),
    ("ibba", "ibba"),
    ("ibba_segev", "ibba"),
    ("wjbl", "wjbl"),
    ("vtb_infobasket", "vtb"),
    ("vtb_league", "vtb"),
    ("kbl", "kbl"),
    ("bleague", "bleague"),
    ("kzs", "kzs"),
    ("lkl", "lkl"),
    ("tbf", "tbf"),
    ("cebl", "cebl"),
    ("aba", "aba"),
    ("easl", "easl"),
    ("sportpress", "bnxt"),
    ("tpbl", "tpbl"),
    ("pleague", "plg"),
    ("pleague_preciser", "plg"),
    ("cba", "cba"),
    ("sportality", "dbl"),
]


def _render_flat_all() -> dict[str, tuple[str, str]]:
    """{module_name: (league_prefix, src)} for each flat-API YAML that exists."""
    out: dict[str, tuple[str, str]] = {}
    for stem, prefix in FLAT_APIS:
        y = ENDPOINTS / f"{stem}.yaml"
        if not y.exists():
            continue
        api = spec.load_flat_api(y, {})
        out[api.module] = (prefix, render_flat_module(api, league_prefix=prefix))
    return out


def _flat_dest(prefix: str, module: str) -> Path:
    """Destination path for a generated flat-API module.

    Most leagues sit directly under the package (``sportsdataverse/nfl/``), but a
    league carrying a ``group`` in ``leagues.yaml`` is nested inside its sport-group
    container the same way its ESPN extension is (``sportsdataverse/soccer/mls/``).
    Without this, a flat family registered for ``mls`` would land in a second,
    parallel ``sportsdataverse/mls/`` package and split the league in two.

    Args:
        prefix: League prefix from :data:`FLAT_APIS`.
        module: Rendered module name (the YAML's ``module:`` key).

    Returns:
        Absolute path the module should be written to.
    """
    if prefix in _NESTED_HOMES:
        return LIVE.joinpath(*_NESTED_HOMES[prefix].split("."), f"{module}.py")
    group = _league_group().get(prefix, "")
    base = LIVE / group / prefix if group else LIVE / prefix
    return base / f"{module}.py"


def build_flat_live() -> list[Path]:
    """Write generated flat-API modules (NHL native, MLB stats) into the live package."""
    written = []
    for module, (prefix, src) in _render_flat_all().items():
        dest = _flat_dest(prefix, module)
        dest.write_text(src, encoding="utf-8", newline="\n")
        written.append(dest)
    if written:
        _ruff_format(*written)
    return sorted(written)


def _flat_stale() -> list[str]:
    """Live flat-API modules that differ from a fresh render."""
    flat = _render_flat_all()
    rendered = {f"{module}.py": src for module, (_prefix, src) in flat.items()}
    live = {f"{module}.py": _flat_dest(prefix, module) for module, (prefix, _src) in flat.items()}
    return _stale_vs_render("_check_flat_", rendered, live)


def _parsed_stale() -> list[str]:
    """Live ``parsed/{league}.py`` files that differ from a fresh render."""
    rendered = _render_parsed_all()
    return _stale_vs_render("_check_parsed_", rendered, {name: LIVE / "parsed" / name for name in rendered})


def _render_all() -> dict[str, str]:
    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    apis = [spec.load_espn_api(ENDPOINTS / f"{a}.yaml", params) for a in ESPN_APIS]
    spec.validate_league_keys(apis, cfg)
    spec.validate_league_endpoints(apis, cfg)
    return {f"{lg.prefix}_espn_ext.py": _league_module_source(lg, apis, cfg.hosts) for lg in cfg.leagues}


def _ensure_init_import(pkg_dir: Path, prefix: str, dotted: str) -> None:
    """Idempotently make ``pkg_dir/__init__.py`` re-export the generated ext.

    ``dotted`` is the import path of the ext module, e.g.
    ``sportsdataverse.soccer.epl.epl_espn_ext`` (nested) or
    ``sportsdataverse.nba.nba_espn_ext`` (flat).
    """
    init = pkg_dir / "__init__.py"
    text = init.read_text(encoding="utf-8") if init.exists() else ""
    line = f"from {dotted} import *\n"
    if line.strip() in text:
        return
    init.write_text((text.rstrip() + "\n" + line).lstrip("\n"), encoding="utf-8", newline="\n")


def _flat_modules_for_prefix(prefix: str) -> list[str]:
    """Generated flat-API module names registered against ``prefix``, sorted.

    Args:
        prefix: A league or sport-group prefix from :data:`FLAT_APIS`.

    Returns:
        Module names (the YAML ``module:`` key) whose family is homed at ``prefix``.
        Empty when the prefix has no flat family or its YAML is absent.
    """
    out: list[str] = []
    for stem, fprefix in FLAT_APIS:
        if fprefix != prefix:
            continue
        y = ENDPOINTS / f"{stem}.yaml"
        if y.exists():
            out.append(spec.load_flat_api(y, {}).module)
    return sorted(out)


# Hand-written modules (no endpoint YAML, so FLAT_APIS cannot drive them) that a
# sport-group container re-exports beside its flat families. The container
# ``__init__.py`` is generated, so a module listed here is the ONLY way its public
# names reach ``sportsdataverse.<group>`` and the top-level package.
_CONTAINER_HANDWRITTEN: dict[str, list[str]] = {
    # kloppy event data (the optional ``soccer`` extra), the bundled ESPN <-> reep team crosswalk, the
    # Transfermarkt dataset loaders and the game story
    "soccer": [
        "soccer_events",
        "spadl",
        "xthreat",
        "soccer_reep_crosswalk",
        "soccer_transfermarkt",
        "soccer_game_story",
    ],
}


def _container_init_body(group: str, members: list[str], has_ext: bool) -> str:
    """Return the deterministic body for a sport-group container ``__init__.py``.

    Args:
        group:    Sport-group name (e.g. ``"soccer"``, ``"football"``).
        members:  Sorted list of sub-league prefixes that live under this group.
        has_ext:  True when a ``{group}_espn_ext.py`` also lives in the container
                  (currently only ``soccer`` doubles as a top-level league).

    Returns:
        Source text for the container ``__init__.py``.
    """
    lines: list[str] = ["from __future__ import annotations", ""]
    if has_ext:
        lines.append(f"from sportsdataverse.{group}.{group}_espn_ext import *  # noqa: F401,F403")
        lines.append("")
    # Flat-API families registered directly against the container prefix (e.g. `asa`
    # at `soccer`) live beside the sub-league packages, not inside one. Their generated
    # docstrings say `from sportsdataverse.<group> import <fn>`, so the container has to
    # re-export them or that documented import is a lie. Driven off FLAT_APIS so a new
    # family cannot drift out of sync.
    flat_modules = _flat_modules_for_prefix(group)
    if flat_modules:
        lines.append(f"# Flat-API families homed directly at ``sportsdataverse.{group}``.")
        for module in flat_modules:
            lines.append(f"from sportsdataverse.{group}.{module} import *  # noqa: F401,F403")
            parsers = LIVE / group / f"{module}_parsers.py"
            if parsers.exists():
                lines.append(f"from sportsdataverse.{group}.{module}_parsers import *  # noqa: F401,F403")
        lines.append("")
    handwritten = _CONTAINER_HANDWRITTEN.get(group, [])
    if handwritten:
        lines.append(f"# Hand-written modules homed directly at ``sportsdataverse.{group}``.")
        for module in handwritten:
            lines.append(f"from sportsdataverse.{group}.{module} import *  # noqa: F401,F403")
        lines.append("")
    lines.append(f"# Sub-league packages — imported so ``sportsdataverse.{group}.<leaf>`` is reachable")
    lines.append("# as an attribute on this container module (0.0.65+).")
    # Emit at most 4 members per import line to stay within line-length limits.
    chunk_size = 4
    for i in range(0, len(members), chunk_size):
        chunk = members[i : i + chunk_size]
        lines.append(f"from sportsdataverse.{group} import {', '.join(chunk)}  # noqa: F401,E402")
    lines.append("")
    return "\n".join(lines)


def _container_groups(groups_map: dict[str, str]) -> dict[str, list[str]]:
    """Build group → sorted-members mapping from the prefix→group dict.

    Includes the hand-written HockeyTech modules (``_HOCKEYTECH_MODULE_LEAGUES``)
    and the ``_NESTED_HOMES`` (sihf) under hockey.
    """
    _HOCKEYTECH = _HOCKEYTECH_MODULE_LEAGUES
    result: dict[str, list[str]] = {}
    for prefix, group in groups_map.items():
        if not group:
            continue
        result.setdefault(group, [])
        if prefix not in result[group]:
            result[group].append(prefix)
    # Add HockeyTech extras under hockey (they have no leagues.yaml entry).
    for ht in _HOCKEYTECH:
        result.setdefault("hockey", [])
        if ht not in result["hockey"]:
            result["hockey"].append(ht)
    # And the homes nested from their first release (sihf, the European leagues), under their
    # container. The member is the PACKAGE name, not the prefix (DEL's prefix ``del`` is a keyword,
    # its package ``del_``). The container imports its direct child, which is the home itself only
    # one level down: ``a.b.home`` puts ``b`` under ``a`` (``b``'s own ``__init__`` reaches ``home``).
    for mod in _NESTED_HOMES.values():
        container, child = mod.split(".")[:2]
        members = result.setdefault(container, [])
        if child not in members:
            members.append(child)
    return {g: sorted(members) for g, members in result.items()}


def build_live() -> list[Path]:
    """Write the concrete generated modules into the live package + wire __init__."""
    groups = {lg.prefix: lg.group for lg in spec.load_leagues(ENDPOINTS / "leagues.yaml").leagues}
    written = []
    for name, src in _render_all().items():
        prefix = name[: -len("_espn_ext.py")]
        group = groups.get(prefix, "")
        if group:
            container = LIVE / group
            container.mkdir(parents=True, exist_ok=True)
            pkg_dir = container / prefix
            dotted = f"sportsdataverse.{group}.{prefix}.{prefix}_espn_ext"
        else:
            pkg_dir = LIVE / prefix
            dotted = f"sportsdataverse.{prefix}.{prefix}_espn_ext"
        pkg_dir.mkdir(parents=True, exist_ok=True)
        dest = pkg_dir / f"{prefix}_espn_ext.py"
        dest.write_text(src, encoding="utf-8", newline="\n")
        _ensure_init_import(pkg_dir, prefix, dotted)
        written.append(dest)
    # Write deterministic container __init__.py for each sport-group (replaces bare .touch()).
    for group, members in _container_groups(groups).items():
        container = LIVE / group
        container.mkdir(parents=True, exist_ok=True)
        has_ext = (container / f"{group}_espn_ext.py").exists()
        body = _container_init_body(group, members, has_ext)
        (container / "__init__.py").write_text(body, encoding="utf-8", newline="\n")
    if written:
        _ruff_format(*written)
    return sorted(written)


def _live_stale() -> list[str]:
    """Live ``{prefix}_espn_ext.py`` and container ``__init__.py`` files that differ from a fresh render."""
    rendered = _render_all()
    groups = {lg.prefix: lg.group for lg in spec.load_leagues(ENDPOINTS / "leagues.yaml").leagues}
    live = {}
    for name in rendered:
        prefix = name[: -len("_espn_ext.py")]
        group = groups.get(prefix, "")
        live[name] = (LIVE / group / prefix if group else LIVE / prefix) / f"{prefix}_espn_ext.py"
    stale = _stale_vs_render("_check_live_", rendered, live)
    # Also check each container __init__.py against its expected body.
    for group, members in _container_groups(groups).items():
        container = LIVE / group
        has_ext = (container / f"{group}_espn_ext.py").exists()
        expected = _container_init_body(group, members, has_ext)
        live_init = container / "__init__.py"
        if _differs(live_init, expected):
            stale.append(str(live_init.relative_to(ROOT)))
    return stale


# ===========================================================================
# Docs-coverage gate (every user-facing function must reach the rendered docs)
#
# `generate.py --coverage` enumerates the public, callable, in-package functions
# each league exports, then proves each name's exact text appears somewhere in the
# rendered markdown corpus. It is enforcement + measurement: `--coverage` is the
# verbose human report, and `_coverage_gaps()` is wired into `--check`, which fails
# on any undocumented in-scope function (allowlist for cross-cutting internals).
# ===========================================================================

# Non-league subpackages: each is one generated page, ``reference/subpackages/<scope>.md`` (the sidebar lists
# that directory), and no league directory, leagues.json row or discover.py entry. Its in-scope names are
# checked against that page alone. ``{scope: (page title, one-paragraph intro)}``.
_SUBPACKAGE_DOCS_DIR = "reference/subpackages"
_SUBPACKAGE_HOMES: dict[str, tuple[str, str]] = {
    "hockeytech": (
        "HockeyTech core",
        "The shared HockeyTech / LeagueStat client behind the PWHL and the 19 minor and junior league families"
        " (`sportsdataverse.hockey.<league>`): the request chokepoint, the league registry, season-id"
        " resolution and the play-by-play enrichment (game meta, coordinates, clock, shot geometry, on-ice skaters)"
        " every family's `<league>_pbp` applies.",
    ),
    "registry": (
        "Metric registry",
        "The metric registry: one YAML file of metric definitions, resolved to its effective form and"
        " rendered to TypeScript for the web apps. The [metric registry guide](../../architecture/metric-registry.md)"
        " explains the schema.",
    ),
    "schemas": (
        "Raw-payload schemas",
        "The bundled raw-payload schemas (`sportsdataverse/schemas/raw/*.yaml`) and the validator that checks a"
        " captured payload against one before it is stored.",
    ),
    "validation": (
        "Validation",
        "The per-game validation gate: invariant rules over a game's play-by-play and box score, the findings"
        " they raise, and the report `validate_game` returns.",
    ),
    "venues": (
        "Venues and weather",
        "Cross-sport venue helpers. The weather fetchers return observed weather (METARs at US airports, ERA5"
        " reanalysis elsewhere) and NWS Model Output Statistics forecasts as they were issued: a forecast row is"
        " kept only when its run's estimated publish time is before the `issued_before` cutoff. Every weather row"
        " names its `source`; `sportsdataverse.venues.weather.ATTRIBUTION` holds the credit to ship with each.",
    ),
    "wexp": (
        "Win expectancy (wexp)",
        "The pregame win-expectancy harness for the NFL and college football: market oracles (vig-removed closing"
        " probabilities), baselines, rating engines (Elo, ridge, Glickman-Stern), a vintage-keyed feature store that"
        " joins each game to the vintage for its week, the walk-forward backtest, scoring, and post-game deserved-win"
        " estimates.",
    ),
}

# The 8 documented sport leagues. (pwhl is loader-only and has no module of its
# own to import; its load_pwhl_* loaders surface at the package top level and are
# checked as package-level/global names against the whole docs corpus.)
_COVERAGE_LEAGUES = [
    "nba",
    "wnba",
    "mbb",
    "wbb",
    "cfb",
    "nfl",
    "mlb",
    "nhl",
    "pwhl",
    *_HOCKEYTECH_MODULE_LEAGUES,  # ahl/ohl/whl/qmjhl + the promoted junior/minor leagues
    "odds",
    "euroleague",
    "f1",
    "espn_content",
    "espn_fantasy",
    "thesportsdb",
    "sihf",
    *_EURO_HOCKEY_HOMES,
    *_BASKETBALL_HOMES,
    # Joined in 0.1.5: each has hand-written modules, so until now the gates never
    # saw their functions and they had no Additional page.
    "soccer",
    "mch",
    "ufl",
    "college_baseball",
    "cbs",
    "yahoo",
    "fox",
    # Joined in 0.2.0 (A-32): every public name already has a reference block on its own league pages.
    "golf",
    "lacrosse",
    *_SUBPACKAGE_HOMES,
]

# Top-level ``sportsdataverse`` subpackages the coverage, sources and returns gates do NOT enumerate as a
# scope, each with the reason. A subpackage in neither this map nor ``_COVERAGE_LEAGUES`` (directly, or
# through a nested home such as ``hockey.ahl``) fails ``--check`` (A-32): ``wexp`` sat outside every gate.
_COVERAGE_EXEMPT_SUBPACKAGES: dict[str, str] = {
    "analytics": "exports no public callable in its own namespace",
    "parsed": "deprecated generated alias modules; importing them warns",
    "scrape": "capture and persist layers; exports no public callable in its own namespace",
    "cricket": "re-exported at the top level and gated as package-level names; some are documented on other league pages",
    "nbagl": "re-exported at the top level and gated as package-level names; some are documented on other league pages",
}


def _unscoped_subpackages() -> list[str]:
    """Public top-level subpackages neither in ``_COVERAGE_LEAGUES`` nor in ``_COVERAGE_EXEMPT_SUBPACKAGES``."""
    import pkgutil

    import sportsdataverse

    scoped = {_league_module(lg).split(".")[0] for lg in _COVERAGE_LEAGUES}
    return sorted(
        m.name
        for m in pkgutil.iter_modules(sportsdataverse.__path__)
        if m.ispkg
        and not m.name.startswith("_")
        and m.name not in scoped
        and m.name not in _COVERAGE_EXEMPT_SUBPACKAGES
    )


# Mapping from doc/coverage prefix to actual Python module path for leagues
# whose module moved under a sport-group container (Task 5+).
# All other leagues default to f"sportsdataverse.{prefix}".
@functools.cache
def _league_module(prefix: str) -> str:
    """A league's module path under ``sportsdataverse``: the nested home for a name that moved
    (``epl`` -> ``soccer.epl``, ``ahl`` -> ``hockey.ahl``), so codegen never imports the old
    top-level alias and trips its DeprecationWarning. ``sportsdataverse._MOVED`` is the one list
    of moved names; ``_NESTED_HOMES`` holds the homes that were nested from the start (``sihf``)."""
    from sportsdataverse import _MOVED

    return _MOVED.get(prefix) or _NESTED_HOMES.get(prefix, prefix)


_COVERAGE_ALLOWLIST_FILE = ROOT / "tools" / "codegen" / "coverage_allowlist.yaml"


def _coverage_in_scope(name: str, obj) -> bool:
    """True when ``name``/``obj`` is a user-facing function that must reach the docs.

    A name is IN SCOPE iff ALL of:
      * it is not private (no leading ``_``);
      * ``obj`` is callable;
      * ``obj.__module__`` is rooted in ``sportsdataverse`` (this excludes
        re-exported third-party / typing names like ``Any``, ``Literal``,
        ``lru_cache``, ``download``, ``DMatrix``, ``Booster``, ``datetime``,
        ``reduce``, ``StringIO`` -- their module is ``typing``/``functools``/...);
      * it is not an internal ``helper_*`` function; and
      * it is not a ``parse_*`` parser (parsers are covered generically by the
        shared parsers page, so they are out of scope for this gate).
    """
    if name.startswith("_"):
        return False
    if not callable(obj):
        return False
    if not getattr(obj, "__module__", "").startswith("sportsdataverse"):
        return False
    if name.startswith("helper_"):
        return False
    if name.startswith("parse_"):
        return False
    return True


def _coverage_scope_names() -> tuple[dict[str, set[str]], set[str]]:
    """Enumerate in-scope user-facing names per league + the package-level (global) set.

    Returns ``(per_league, global_names)`` where ``per_league`` maps each league
    prefix to its in-scope name set (introspected from ``sportsdataverse.{league}``),
    and ``global_names`` is the set of top-level (``import sportsdataverse``) in-scope
    names NOT already attributed to any league module -- e.g. ``find_team``,
    ``find_athlete``, ``find_event``, ``list_functions``, ``function_count``,
    ``clear_team_cache``, the cache-config getters, and the loader-only ``load_pwhl_*``
    functions."""
    import importlib

    per_league: dict[str, set[str]] = {}
    all_league: set[str] = set()
    for lg in _COVERAGE_LEAGUES:
        mod_path = _league_module(lg)
        mod = importlib.import_module(f"sportsdataverse.{mod_path}")
        names = {n for n in dir(mod) if _coverage_in_scope(n, getattr(mod, n))}
        per_league[lg] = names
        all_league |= names

    top = importlib.import_module("sportsdataverse")
    top_names = {n for n in dir(top) if _coverage_in_scope(n, getattr(top, n))}
    global_names = top_names - all_league
    return per_league, global_names


@functools.lru_cache(maxsize=1)
def _coverage_allowlist() -> dict[str, set[str]]:
    """``{league|'global': {names...}}`` of intentionally-excluded names.

    Missing keys default to an empty set, so the gate works even before a key is
    added to the YAML. Read once (the autodoc render asks once per scope, ~217 times);
    callers only read the sets."""
    if not _COVERAGE_ALLOWLIST_FILE.exists():
        return {}

    d = _yaml_file(_COVERAGE_ALLOWLIST_FILE)
    return {k: set(v or []) for k, v in d.items()}


@functools.lru_cache(maxsize=None)
def _docs_corpus(league: str | None) -> str:
    """Concatenated rendered markdown for the coverage search.

    ``league`` selects ``docs/docs/{league}/**/*.md``; ``None`` selects the whole
    ``docs/docs/**/*.md`` corpus (for package-level names). Only the live
    ``docs/docs/`` tree is searched -- ``docs/versioned_docs/`` is deliberately
    excluded. Returns ``""`` when the directory does not exist. A :data:`_SUBPACKAGE_HOMES` scope selects
    its page, ``docs/docs/reference/subpackages/<scope>.md``, plus the family pages a split moved under
    ``<scope>/``."""
    if league in _SUBPACKAGE_HOMES:
        page = DOCS / _SUBPACKAGE_DOCS_DIR / f"{league}.md"
        split = sorted((DOCS / _SUBPACKAGE_DOCS_DIR / league).rglob("*.md"))
        return "\n".join(f.read_text(encoding="utf-8") for f in ([page] if page.exists() else []) + split)
    base = DOCS / league if league else DOCS
    if not base.exists():
        return ""
    return "\n".join(f.read_text(encoding="utf-8") for f in sorted(base.rglob("*.md")))


# A function's reference block opens with a heading that is exactly its name: ``## name``
# (reference, loader and autodoc pages) or ``### name {#name}`` (family split pages).
_REFERENCE_HEADING = re.compile(r"^#{2,6}[ \t]+`?([\w.]+)`?(?:[ \t]+\{#[^}\n]*\})?[ \t]*$", re.M)


@functools.lru_cache(maxsize=8)
def _corpus_headings(corpus: str) -> frozenset[str]:
    """Every name that heads a reference block in ``corpus``, computed once per corpus.

    A handful of corpora (one per league, the whole tree, the per-league render) are each
    queried thousands of times, so one scan per corpus replaces one regex pass per name.
    The cache is keyed on the string itself: Python caches a str's hash, so a hit on the
    same object costs nothing, and 8 entries bound the memory to 8 corpora."""
    return frozenset(_REFERENCE_HEADING.findall(corpus))


def _is_documented(name: str, corpus: str) -> bool:
    """True when ``name`` has a reference block (a heading that is exactly the name) in ``corpus``.

    A mention is not documentation (A-M3): a returns-table cell, a parity row, a companion
    note or a cross-reference naming ``load_pbp`` says nothing about where ``load_pbp`` is
    documented, and counting it left 21 public names with no reference block while the
    coverage gate stayed green. ``player_stats`` is not documented by a
    ``## player_stats_v3`` heading either: the heading must be the whole name."""
    return name in _corpus_headings(corpus)


def _coverage_gaps() -> list[tuple[str, list[str]]]:
    """Return ``[(league_label, [missing_names])]`` for any in-scope user-facing
    function that is neither documented in the rendered docs nor allowlisted.

    Used by the ``--check`` gate to fail the build when real documentation gaps
    are introduced. Returns an empty list when every function is accounted for."""
    per_league, global_names = _coverage_scope_names()
    allow = _coverage_allowlist()

    groups: list[tuple[str, set[str], str | None]] = [(lg, per_league[lg], lg) for lg in _COVERAGE_LEAGUES]
    groups.append(("global", global_names, None))

    gaps: list[tuple[str, list[str]]] = []
    for label, names, league_dir in groups:
        corpus = _docs_corpus(league_dir)
        allowed = allow.get(label, set())
        missing = sorted(names - {n for n in names if _is_documented(n, corpus)} - allowed)
        if missing:
            gaps.append((label, missing))
    return gaps


def _source_scope_objects() -> dict[tuple[str, str], str]:
    """``{(league_label, name): obj.__module__}`` for every in-scope public function.

    One import pass shared by the sources gate and its report, keyed the same way
    :func:`_coverage_gaps` groups: a league prefix, or ``"global"`` for the
    package-level names."""
    import importlib

    per_league, global_names = _coverage_scope_names()
    out: dict[tuple[str, str], str] = {}
    for lg in _COVERAGE_LEAGUES:
        mod = importlib.import_module(f"sportsdataverse.{_league_module(lg)}")
        for n in per_league[lg]:
            out[(lg, n)] = getattr(getattr(mod, n), "__module__", "")
    top = importlib.import_module("sportsdataverse")
    for n in global_names:
        out[("global", n)] = getattr(getattr(top, n), "__module__", "")
    return out


@functools.lru_cache(maxsize=1)
def _generated_origins() -> dict[str, tuple[str, str]]:
    """``{function name: (api name or flat stem, releases.yaml base)}`` for every GENERATED name.

    A generated wrapper or loader carries no hand-written module, so the registry
    deliberately has no ``modules:`` glob for it (one would shadow the provider that
    owns the family). Its source is the API it was generated from, which only the
    codegen model knows -- this is that lookup, and :func:`sources.resolve` treats it as
    authoritative (its first tier), ahead of every glob."""
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    out: dict[str, tuple[str, str]] = {}
    espn_apis = [spec.load_espn_api(ENDPOINTS / f"{a}.yaml", params) for a in ESPN_APIS]
    for league in cfg.leagues:
        for v in _espn_league_views(league, espn_apis, cfg.hosts):
            out[v.fn_name] = (v.api_name, "")
    for stem, prefix in FLAT_APIS:
        y = ENDPOINTS / f"{stem}.yaml"
        if not y.exists():
            continue
        for v in _flat_views(spec.load_flat_api(y, params), league_prefix=prefix):
            out[v.fn_name] = (stem, "")
    for ld in _releases_cfg().loaders:
        out[ld.fn] = ("", ld.base)
    return out


def _resolve_origin(name: str) -> dict[str, str]:
    """``{"api": ..., "base": ...}`` kwargs for :func:`sources.resolve`, empty for a hand-written name.

    Lets every caller resolve a name without caring whether it is generated: a generated
    wrapper/loader carries its API stem or release base, a hand-written one carries nothing
    and resolves by module glob."""
    api, base = _generated_origins().get(name, ("", ""))
    return {"api": api, "base": base}


def _source_gaps() -> list[tuple[str, str, str]]:
    """``[(league_label, name, reason)]`` for every public function that does NOT
    resolve to exactly one ``sources.yaml`` entry.

    Zero matches means the docs cannot say where the function's data comes from;
    two or more means the registry is self-contradictory and the page would pick a
    source arbitrarily. Both fail ``--check``; there is no allowlist."""
    from tools.codegen import sources

    gaps: list[tuple[str, str, str]] = []
    for (label, name), module in sorted(_source_scope_objects().items()):
        try:
            sources.resolve(name, module, **_resolve_origin(name))
        except (sources.UnknownSource, sources.AmbiguousSource) as e:
            gaps.append((label, name, str(e)))
    return gaps


_RETURNS_SECTION_RE = re.compile(r"(?m)^\s*(Returns|Yields)\s*:?\s*$")


def _documents_a_return(doc: str) -> bool:
    """True when ``doc`` carries a napoleon ``Returns:`` or ``Yields:`` section.

    A section HEADING, not the word: prose like "will return a frame" does not
    tell a caller the shape of what comes back, which is the whole point of the
    gate."""
    return bool(doc) and _RETURNS_SECTION_RE.search(doc) is not None


def _scope_callable(label: str, name: str):
    """The live object behind an in-scope ``(league_label, name)`` pair, or ``None``."""
    import importlib

    mod_path = "sportsdataverse" if label == "global" else f"sportsdataverse.{_league_module(label)}"
    return getattr(importlib.import_module(mod_path), name, None)


def _returns_gaps() -> list[tuple[str, str]]:
    """``[(league_label, name)]`` for every public callable with no documented return.

    Skips callables annotated ``-> None`` (there is nothing to document) and classes
    (calling one returns an instance; napoleon documents a class with ``Attributes:``).
    Everything else must have a ``Returns:`` or ``Yields:`` section -- there is no
    allowlist, because "what does this give me back" is the question the docs exist to
    answer."""
    import inspect

    gaps: list[tuple[str, str]] = []
    for (label, name), _module in sorted(_source_scope_objects().items()):
        obj = _scope_callable(label, name)
        if obj is None or inspect.isclass(obj):
            continue
        ann = getattr(obj, "__annotations__", {}) or {}
        if "return" in ann and ann["return"] in (None, type(None), "None"):
            continue
        if _documents_a_return(inspect.getdoc(obj) or ""):
            continue
        gaps.append((label, name))
    return gaps


def coverage_report() -> int:
    """Report user-facing functions that never reach the rendered docs corpus.

    For each league (per-league names searched against ``docs/docs/{league}``) plus
    the package-level ``global`` group (searched against the whole ``docs/docs``
    corpus), compute in_scope / documented / missing (= in_scope - documented -
    allowlist). Prints a per-group table, the TOTAL missing, and the missing names
    grouped per group. Returns 0 when nothing is missing, else 1."""
    per_league, global_names = _coverage_scope_names()
    allow = _coverage_allowlist()

    groups: list[tuple[str, set[str], str | None]] = [(lg, per_league[lg], lg) for lg in _COVERAGE_LEAGUES]
    groups.append(("global", global_names, None))

    rows: list[tuple[str, int, int, int]] = []
    missing_by_group: dict[str, list[str]] = {}
    total_missing = 0
    for label, names, league_dir in groups:
        corpus = _docs_corpus(league_dir)
        allowed = allow.get(label, set())
        documented = {n for n in names if _is_documented(n, corpus)}
        missing = sorted(names - documented - allowed)
        rows.append((label, len(names), len(documented), len(missing)))
        missing_by_group[label] = missing
        total_missing += len(missing)

    w = max(len("league"), *(len(r[0]) for r in rows))
    print("docs-coverage report (user-facing functions reaching the rendered docs):\n")
    print(f"  {'league'.ljust(w)} | in_scope | documented | missing")
    print(f"  {'-' * w}-|----------|------------|--------")
    for label, n_scope, n_doc, n_miss in rows:
        print(f"  {label.ljust(w)} | {n_scope:>8} | {n_doc:>10} | {n_miss:>7}")
    print(f"  {'-' * w}-|----------|------------|--------")
    print(f"  {'TOTAL'.ljust(w)} | {sum(r[1] for r in rows):>8} | {sum(r[2] for r in rows):>10} | {total_missing:>7}")

    if total_missing:
        print(f"\nMISSING ({total_missing} user-facing function(s) not in docs, not allowlisted):")
        for label, _names, _ in groups:
            miss = missing_by_group[label]
            if miss:
                print(f"\n  {label} ({len(miss)}):")
                for n in miss:
                    print(f"    {n}")
        return 1

    print("\ndocs-coverage: every in-scope user-facing function reaches the docs.")
    return 0


# ===========================================================================
# Docs generation (live Docusaurus tree -> docs/docs/{league})
#
# `generate.py --docs` regenerates the per-league reference subtree directly into
# the Docusaurus "Next" surface (docs/docs/), full-clobbering each generated dir.
# Package-wide conceptual pages (intro, quality-of-life, architecture/, parsers/)
# live OUTSIDE the generated league/reference dirs and are preserved untouched.
# The drift gate (`--check`) only orphan-checks the fully-generated subtrees.
# ===========================================================================

DOCS = ROOT / "docs" / "docs"

# Top-level docs/docs subdir that is fully owned by the generator (shared
# reference pages like parameters.md). League dirs are the other generated roots.
_DOCS_REFERENCE_DIR = "reference"

# ESPN API -> (reference-file slug, human label) for the per-API doc pages.
_ESPN_API_DOC = {
    "espn_site_v2": ("site", "ESPN site API (v2)"),
    "espn_web_v3": ("web", "ESPN web API (v3)"),
    "espn_core_v2": ("core", "ESPN core API (v2)"),
    "espn_fitt_v3": ("fitt", "ESPN FPI API (fitt v3)"),
    "espn_cdn": ("cdn", "ESPN CDN API (cdn.espn.com)"),
}

# Flat/native API module -> human label for the per-API doc pages. Parallels
# _ESPN_API_DOC; without it the label falls back to the raw module name with
# underscores->spaces ("nhl api web"), which reads poorly in the nav.
_FLAT_API_DOC = {
    "nhl_api_web": "NHL Web API",
    "nhl_edge": "NHL EDGE API",
    "nhl_stats_rest": "NHL Stats REST API",
    "nhl_records": "NHL Records API",
    "mlb_api": "MLB Stats API",
    "mlb_statcast": "MLB Statcast (Baseball Savant)",
    "nfl_api": "NFL.com API",
    "nflpro": "NFL Pro API (pro.nfl.com, NFL+ Premium account)",
    "nba_stats": "NBA Stats API (stats.nba.com)",
    "wnba_stats": "WNBA Stats API (stats.wnba.com)",
    "nbagl_stats": "G League Stats API (stats.nba.com, LeagueID=20)",
    "on3": "On3 Recruit Database (api.on3.com)",
    "sports247": "247Sports Recruit Database (ipa.247sports.com)",
    "sports247_site_pages": "247Sports Site Pages (247sports.com)",
    # keyed by the rendered module name the docs renderer looks up (``fa.module``), not the
    # FLAT_APIS stem: the ``pff`` stem renders module ``pff_core``.
    "pff_core": "PFF Premium Stats -- LEGACY (premium.pff.com, cookie auth; use the PFF Developer API)",
    "pff_api": "PFF Developer API (api.pff.com, API key)",
    "torvik": "Bart Torvik T-Rank (barttorvik.com)",
    "bart_wbb": "Bart Torvik Women's T-Rank (barttorvik.com/ncaaw)",
    "kenpom": "KenPom (kenpom.com, subscription)",
    "asa": "American Soccer Analysis (app.americansocceranalysis.com)",
    "mls_api": "MLS official web API (mlssoccer.com)",
    "nwsl_api": "NWSL official web API (StatsPerform SDP)",
    "cbs_napi": "CBS Sports NAPI (api.cbssports.com/napi)",
    "yahoo_shangrila": "Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com)",
    "fox_api": "Fox Sports API (api.foxsports.com)",
    "euroleague": "EuroLeague APIs (api-live.euroleague.net v2 + v3, live.euroleague.net/api)",
    "fotmob": "FotMob data API (fotmob.com, unofficial)",
    "uefa": "UEFA front-end APIs (comp/match/standings/matchstats.uefa.com)",
    "fifa": "FIFA public API v3 (api.fifa.com)",
    "sleeper": "Sleeper fantasy API v1 (api.sleeper.app)",
    "f1": "Jolpica F1 API (api.jolpi.ca, Ergast-compatible; CC BY-NC-SA 4.0, 500 requests/hour)",
    "pgatour": "PGA TOUR GraphQL API (orchestrator.pgatour.com; runtime only, public frontend key or $PGA_API_KEY)",
    "pll": "Premier Lacrosse League stats API (stats.premierlacrosseleague.com; runtime only, no key, the site's Referer)",
    "espn_content": "ESPN content API (content.core.api.espn.com/v1, news)",
    "espn_fantasy": "ESPN Fantasy API (lm-api-reads.fantasy.espn.com/apis/v3; public leagues, no cookies)",
    "thesportsdb": "TheSportsDB API v1 (thesportsdb.com; free test key by default, $THESPORTSDB_API_KEY to use your own)",
    "sihf_api_web": "SIHF statistics API (data.sihf.ch; National League, Swiss League and every SIHF league)",
    "del_esports": "DEL data feed (eSports hokejovyzapis S3 bucket, Germany)",
    "icehl_esports": "ICE Hockey League data feed (eSports hokejovyzapis S3 bucket, Austria)",
    "eihl_esports": "EIHL data feed (eSports hokejovyzapis S3 bucket, UK)",
    "metal_esports": "Metal Ligaen data feed (eSports hokejovyzapis S3 bucket, Denmark)",
    "elh": "Czech Extraliga (hokej.cz S3 bucket + eSports Media scoreboard)",
    "liiga": "Liiga API v2 (liiga.fi/api/v2, Finland)",
    "shl": "SHL site API (www.shl.se/api, Sweden)",
    "ha": "HockeyAllsvenskan site API (hockeyallsvenskan.se, Sweden)",
    "nationalleague": "National League app API (www.nationalleague.ch/api, Switzerland)",
    "magnus": "Ligue Magnus (liguemagnus.com admin-ajax JSON + game sheets, France)",
    "khl_rest": "KHL site REST (www.khl.ru/rest)",
    "khl_webcaster": "KHL webcaster mobile API (khl.api.webcaster.pro)",
    "vhl": "VHL (vhlru.ru server-rendered pages, parsed)",
    "fiba_gdap": "FIBA digital API (GDAP, digital-api.fiba.basketball)",
    "fiba_gamepage": "FIBA game pages (fiba.basketball, RSC payload parsed)",
    "genius": "Genius Sports LiveStats (fibalivestats.dcd.shared.geniussports.com, 20+ competitions)",
    "atrium": "Sportradar Atrium embed API (embed-api.eui.connect.sportradar.com)",
    "nbl_rosetta": "NBL / WNBL / NBL1 Rosetta proxy (prod.rosetta.nbl.com.au, Australia)",
    "feb": "FEB LiveStats API + baloncestoenvivo.feb.es (Spain)",
    "scb": "SCB basketball API (BBL and DBBL, Germany)",
    "legabasket": "Lega Basket Serie A site API (www.legabasket.it/api, Italy)",
    "acb": "ACB API (api2.acb.com, Spain)",
    "ibba": "IBBA ASMX web service (basket.co.il, Israel)",
    "ibba_segev": "Segev Stats live-stats API (stats.segevstats.com, Israel play-by-play)",
    "wjbl": "W League API (api.wjbl.01core.app, Japan women)",
    "vtb_infobasket": "VTB United League Infobasket (Russia)",
    "vtb_league": "VTB United League API (api.vtb-league.com)",
    "kbl": "KBL API (api.kbl.or.kr, Korea)",
    "bleague": "B.LEAGUE game contexts (S3) and pages (www.bleague.jp, Japan)",
    "kzs": "KZS FMS public API (Basketball Federation of Slovenia)",
    "lkl": "LKL site API (lkl.lt, Lithuania)",
    "tbf": "TBF app API (miniappapi.tbf.org.tr, Turkey: BSL, TBL, KBSL)",
    "cebl": "CEBL stats API (api.data.cebl.ca, Canada)",
    "aba": "ABA League sites (aba-liga.com, Adriatic: ABA League and ABA League 2)",
    "easl": "EASL sync server (easl.joshricha.com, third-party over Sportradar DataCore)",
    "sportpress": "BNXT League Sportpress API (bnxt.sportpress.info, Belgium and the Netherlands)",
    "tpbl": "TPBL API (api.tpbl.basketball, Taiwan)",
    "pleague": "P. LEAGUE+ site (pleagueofficial.com, Taiwan)",
    "pleague_preciser": "P. LEAGUE+ vendor API (api.preciser.io, Taiwan)",
    "cba": "CBA data API (data-server.cbaleague.com, China; encrypted bodies)",
    "sportality": "Basketligaen site API (www.basketligaen.dk/api, Denmark; Sportality)",
    "football_data": "Football-Data.co.uk CSV archive (football-data.co.uk)",
    "openligadb": "OpenLigaDB (api.openligadb.de, community German football)",
    "polymarket": "Polymarket read APIs (gamma-api, clob + the US gateway)",
    "kalshi": "Kalshi Trade API v2 market data (api.elections.kalshi.com)",
}

# Friendly label per releases.yaml base key, for the "Dataset loaders" row of a
# league index (so NFL reads "nflverse data releases", not "sportsdataverse-data
# releases"). Unknown keys fall back to the raw key.
_LOADER_BASE_LABEL = {
    "sdv_releases": "sportsdataverse-data releases",
    "raw_data": "sportsdataverse raw data",
    "nflverse": "nflverse data releases",
}


def _loader_base_label(prefix: str) -> str:
    """Human label for a league's dataset-loader source(s) (distinct bases joined)."""
    rel = _releases_cfg()
    bases = sorted({ld.base for ld in rel.loaders if ld.league == prefix})
    return " / ".join(_LOADER_BASE_LABEL.get(b, b) for b in bases) or "sportsdataverse-data releases"


def _loader_schema_table(fn: str, league: str | None = None) -> str:
    """Markdown column table for a loader from the introspected footer schemas.

    Carries a ``description`` column so loader returns tables match the endpoint
    ones. Descriptions resolve exactly like ``_return_table``'s: the hand-curated
    ``manual_column_descriptions.yaml`` (keyed by the loader's ``fn``, so a loader
    documents its columns under its own name), then the R-package column dict for
    the league. Columns with neither are left blank rather than invented.
    """
    cols = _loader_schemas().get(fn) or []
    if not cols:
        return ""
    head = "| col_name | type | description |\n|---|---|---|\n"
    return head + "".join(
        f"| `{c['name']}` | {_doc_dtype(c['type'])} | {_table_cell_desc('', league, c['name'], fn)} |\n" for c in cols
    )


def _release_page_url(bases: dict, base: str, url: str, tag: str) -> str:
    """Browsable page for a loader's source.

    GitHub-releases bases link the tag page of the repo the asset downloads from.
    ``raw.githubusercontent.com/<org>/`` bases (assets committed to a repo's tree,
    not a release) link that repo -- the first segment of ``url`` -- because no
    release tag of that name exists anywhere (``sportsdataverse-data`` has no
    ``cfbfastR-data`` tag; the old fallback 404'd). Anything else falls back to the
    historical sportsdataverse-data tag page.
    """
    base_dl = bases.get(base, "")
    if "/releases/download/" in base_dl:
        return base_dl.replace("/releases/download/", "/releases/tag/") + tag
    if base_dl.startswith("https://raw.githubusercontent.com/"):
        org = base_dl.rstrip("/").rsplit("/", 1)[-1]
        return f"https://github.com/{org}/{url.split('/', 1)[0]}"
    return f"https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/{tag}"


def _loader_doc_views(prefix: str) -> list[dict]:
    """Template-facing loader dicts for ``loaders_page.md.jinja`` (one per league loader).

    ``automation`` is normalized to always carry ``repo``/``workflow`` keys so the
    StrictUndefined template can test ``ld.automation.repo`` safely."""
    rel = _releases_cfg()
    out: list[dict] = []
    for ld in rel.loaders:
        if ld.league != prefix:
            continue
        auto = ld.automation or {}
        # Release-tag page URL: for GitHub-releases-hosted assets, derive it from
        # the SAME repo the asset download comes from (download -> tag) so an
        # nflverse-hosted loader links nflverse tags. Non-releases bases (e.g.
        # raw.githubusercontent) link the source repo (see _release_page_url).
        out.append(
            {
                "fn": ld.fn,
                "notes": ld.notes or "",
                "tag": ld.tag,
                "tag_url": _release_page_url(rel.bases, ld.base, ld.url, ld.tag),
                "dataset_page_url": _dataset_page_url(ld.dataset_page) if ld.dataset_page else "",
                "url": "" if ld.stub else f"{rel.bases[ld.base]}{ld.url}",
                "automation": {"repo": auto.get("repo", ""), "workflow": auto.get("workflow", "")},
                "return_table": (
                    _return_table(ld.returns_schema, prefix)
                    if ld.returns_schema
                    else _loader_schema_table(ld.fn, prefix)
                ),
                "example_seasons": (ld.example_args or {}).get("seasons", 2024),
                "single": _loader_is_single(ld),
                "see_also_rows": _see_also_md((), ld.see_also, {}),
            },
        )
    return out


@functools.lru_cache(maxsize=1)
def _releases_cfg():
    """``releases.yaml``, parsed once per process.

    Read by every league's loader views AND its sources table, so without the cache a
    full docs render re-parsed it over a hundred times."""
    return spec.load_releases(ENDPOINTS / "releases.yaml")


# Pure in ``prefix`` and now called twice per league (reference pages + the sources
# table). Callers only ever READ the returned dicts, so one cached list per league is
# safe and cuts a whole-tree render by minutes.
@functools.lru_cache(maxsize=None)
def _apis_for(prefix: str) -> list[dict]:
    """API descriptors (``name``/``slug``/``label``/``base``/``count``/``kind``) that
    have a reference page for ``prefix`` -- the in-scope ESPN APIs plus any flat API
    whose prefix matches. ``name`` is what :func:`render_reference_page` dispatches on
    (an ESPN API name, or a flat-API YAML stem)."""
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    out: list[dict] = []
    league = next((lg for lg in cfg.leagues if lg.prefix == prefix), None)
    if league is not None:
        espn_apis = [spec.load_espn_api(ENDPOINTS / f"{a}.yaml", params) for a in ESPN_APIS]
        views = _documented_espn_views(league, espn_apis, cfg.hosts)
        for api_obj, name in zip(espn_apis, ESPN_APIS):
            count = sum(1 for v in views if v.api_name == name)
            if count:
                slug, label = _ESPN_API_DOC[name]
                out.append(
                    {
                        "name": name,
                        "slug": slug,
                        "label": label,
                        "base": cfg.hosts[api_obj.host],
                        "count": count,
                        "kind": "espn",
                    },
                )
    for stem, fprefix in FLAT_APIS:
        if fprefix != prefix:
            continue
        y = ENDPOINTS / f"{stem}.yaml"
        if not y.exists():
            continue
        fa = spec.load_flat_api(y, params)
        out.append(
            {
                "name": stem,
                "slug": fa.module,
                "label": _FLAT_API_DOC.get(fa.module, fa.module.replace("_", " ")),
                "base": fa.host,
                # A multi-host family (polymarket's gamma / clob / gateway) sets ``host`` per endpoint;
                # the league index's host column lists those too, not just the family default.
                "hosts": [fa.host] + [ep.host for ep in fa.endpoints if ep.host],
                "count": len(fa.endpoints),
                "kind": "flat",
            },
        )
    return out


def render_reference_page(prefix: str, api: str, position: int = 1) -> str:
    """Render the per-API reference page (8-section block per function) as markdown.

    ``api`` is either an ESPN API name (``espn_site_v2``/``espn_web_v3``/
    ``espn_core_v2``) or a flat-API YAML stem (``nhl_api_web``/``mlb_api``/...).
    Names are resolved through the same view helpers the module codegen uses, so the
    page documents exactly the wrapper names that get emitted. ``position`` sets the
    page's ``sidebar_position`` so the league's Reference category orders Loaders
    first, then native APIs, then the ESPN APIs (site/web/core)."""
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    notes: list[str] = []
    see_also: list[dict[str, str]] = []
    if api in ESPN_APIS:
        cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
        league = next(lg for lg in cfg.leagues if lg.prefix == prefix)
        espn_apis = [spec.load_espn_api(ENDPOINTS / f"{a}.yaml", params) for a in ESPN_APIS]
        documented = _documented_espn_views(league, espn_apis, cfg.hosts)
        endpoints = [v for v in documented if v.api_name == api]
        _slug, label = _ESPN_API_DOC[api]
        # A ``See Also`` sibling links the page (in this same ``reference/`` directory) that documents it.
        page_of = {v.fn_name: _ESPN_API_DOC[v.api_name][0] for v in documented}
        for v in endpoints:
            v.see_also_pages = page_of
    else:
        fa = spec.load_flat_api(ENDPOINTS / f"{api}.yaml", params)
        endpoints = _flat_views(fa, league_prefix=prefix)
        label = _FLAT_API_DOC.get(fa.module, fa.module.replace("_", " "))
        # The family's docstring ``notes`` (license, owner rulings, sanctions flags) head the page too,
        # not only every wrapper's docstring: the reference blocks have no Notes section.
        notes = [" ".join(str(n).replace("``", "`").split()) for n in fa.docstring.get("notes") or []]
        # So do its family-level ``see_also`` links, once (and on each family page when the page is split): a
        # wrapper's block lists only links that are not the family's. A wrapper with its own ``docstring`` block
        # (``ep.docstring or api.docstring``) does not carry the family's links, hence "this API family".
        shared = list(fa.docstring.get("see_also") or [])
        see_also = _see_also_md((), shared, {})
        for v in endpoints:
            v.see_also_shared = shared
    template = render.ENV.get_template("reference_page.md.jinja")
    return template.render(
        prefix=prefix,
        module=_home_module(prefix),
        title=f"{_doc_display_name(prefix)} — {label}",
        label=label,
        sidebar_position=position,
        count=len(endpoints),
        endpoints=endpoints,
        notes=notes,
        see_also=see_also,
        see_also_header=_SHARED_SEE_ALSO_HEADER,
    )


# Example notebooks are rendered (executed, with outputs) to on-site Tutorial pages
# under docs/docs/tutorials/ by tools/codegen/render_notebooks.py. Each league index
# links the general quickstart plus its sport-specific tutorial. Links are relative
# to a league index page (docs/docs/<lg>/index.md) -> ../tutorials/<stem>.
_QUICKSTART_NB = ("01_quickstart", "Quickstart")
_LEAGUE_NOTEBOOKS: dict[str, tuple[str, str]] = {
    "cfb": ("02_cfb_intro", "CFB tutorial"),
    "nfl": ("03_nfl_intro", "NFL tutorial"),
    "nba": ("04_nba_intro", "NBA tutorial"),
    "wbb": ("05_wbb_intro", "WBB tutorial"),
    "wnba": ("08_wnba_intro", "WNBA tutorial"),
    "mbb": ("06_mbb_intro", "MBB tutorial"),
    "nhl": ("07_nhl_intro", "NHL tutorial"),
    "mlb": ("09_mlb_intro", "MLB tutorial"),
    "pwhl": ("10_pwhl_intro", "PWHL tutorial"),
    # AHL + the three CHL major-junior loops share one combined HockeyTech tutorial.
    "ahl": ("11_junior_hockey_intro", "Junior & minor hockey tutorial"),
    "ohl": ("11_junior_hockey_intro", "Junior & minor hockey tutorial"),
    "whl": ("11_junior_hockey_intro", "Junior & minor hockey tutorial"),
    "qmjhl": ("11_junior_hockey_intro", "Junior & minor hockey tutorial"),
    "odds": ("12_odds_intro", "Betting odds tutorial"),
    "espn_fantasy": ("20_espn_fantasy_intro", "ESPN Fantasy tutorial"),
}


def _notebooks_for(prefix: str) -> list[dict]:
    """``[{label, url}]`` of example tutorials for a league index page.

    Always the general quickstart first, then the league's sport-specific tutorial
    when one exists. ``url`` is a doc-relative link to the rendered on-site Tutorial
    page; ready for the ``league_index.md.jinja`` ``## Examples`` block."""
    entries = [_QUICKSTART_NB]
    sport = _LEAGUE_NOTEBOOKS.get(prefix)
    if sport is not None:
        entries.append(sport)
    return [{"label": label, "url": f"../tutorials/{stem}.md"} for stem, label in entries]


def _host_names(bases: list[str], home: str = "") -> list[str]:
    """Distinct hostnames from a provider's base URLs, falling back to its registry ``home``."""
    from urllib.parse import urlsplit

    seen = {urlsplit(b).netloc for b in bases if b}
    if not seen and home:
        seen = {urlsplit(home).netloc or home}
    return sorted(h for h in seen if h)


def _league_source_rows(
    prefix: str, *, autodoc_names: list[str] | None = None, moved: dict[str, str] | None = None
) -> list[dict]:
    """One row per provider PRESENT in ``prefix``, in ``sources.yaml`` registry order.

    A provider is present when the league has at least one reference page for one of
    its APIs, at least one dataset loader on one of its release bases, or at least
    one autodoc name whose module resolves to it. ``entries`` is what the row's
    section lists: one line per API / host / release base, with the function count
    and the page it links. A provider with nothing in this league is omitted
    entirely -- never a zero row and never an empty section.

    ``moved`` is :func:`_split_family_pages`' ``{function: "<page>/<family>"}``: when the
    Additional page is split, a provider's hand-written row links its family page, not the hub."""
    import importlib

    from tools.codegen import sources

    autodoc_names = autodoc_names or []
    rel = _releases_cfg()
    buckets: dict[str, list[dict]] = {}
    hosts: dict[str, list[str]] = {}
    for a in _apis_for(prefix):
        e = sources.by_api(a["name"])
        if e is None:
            continue
        buckets.setdefault(e.key, []).append(
            {"label": a["label"], "count": a["count"], "url": f"reference/{a['slug']}"},
        )
        hosts.setdefault(e.key, []).extend(a.get("hosts") or [a["base"]])
    loaders = _loader_doc_views(prefix)
    if loaders:
        by_base: dict[str, int] = {}
        for ld in rel.loaders:
            if ld.league == prefix:
                by_base[ld.base] = by_base.get(ld.base, 0) + 1
        for base, n in by_base.items():
            e = sources.by_base(base)
            if e is None:
                continue
            buckets.setdefault(e.key, []).append(
                {"label": _LOADER_BASE_LABEL.get(base, base), "count": n, "url": "reference/loaders"},
            )
            hosts.setdefault(e.key, []).append(rel.bases.get(base, ""))
    if autodoc_names:
        mod = importlib.import_module(f"sportsdataverse.{_league_module(prefix)}")
        hand: dict[str, int] = {}
        first: dict[str, str] = {}
        for n in autodoc_names:
            obj = getattr(mod, n, None)
            if obj is None:
                continue
            e = sources.resolve(n, getattr(obj, "__module__", ""), **_resolve_origin(n))
            if e.kind == "provider":
                hand[e.key] = hand.get(e.key, 0) + 1
                first.setdefault(e.key, n)
        for key, n in hand.items():
            page = (moved or {}).get(first[key], _AUTODOC_PAGE[:-3])
            buckets.setdefault(key, []).append(
                {"label": "Hand-written wrappers", "count": n, "url": f"reference/{page}"}
            )
    out: list[dict] = []
    for e in sources.providers():
        entries = buckets.get(e.key)
        if not entries:
            continue
        out.append(
            {
                "key": e.key,
                "label": e.label,
                "anchor": _slugify(e.label),
                "auth": e.auth or "none",
                # Hostnames, not full base URLs: ESPN alone spans five bases, and the row only
                # has to say WHOSE host this is -- the section below links each API by name. A
                # provider reached only through hand-written wrappers has no base, so its
                # registry `home` stands in rather than leaving the cell blank.
                "hosts": _host_names(hosts.get(e.key, []), e.home),
                "count": sum(x["count"] for x in entries),
                "entries": entries,
            },
        )
    return out


def _league_category_rows(prefix: str, autodoc_names: list[str], moved: dict[str, str] | None = None) -> list[dict]:
    """``[{key, label, anchor, functions}]`` for each helper category present in ``prefix``.

    Only the league's autodoc names can land in a category (every generated wrapper
    and loader belongs to a provider), so a league with no hand-written helpers gets
    an empty list and the template drops the whole "Tools and helpers" block. ``moved`` sends
    each link to the family page the split moved the function to (see :func:`_league_source_rows`)."""
    import importlib

    from tools.codegen import sources

    if not autodoc_names:
        return []
    mod = importlib.import_module(f"sportsdataverse.{_league_module(prefix)}")
    page = _AUTODOC_PAGE[:-3]
    by_key: dict[str, list[dict]] = {}
    for n in sorted(autodoc_names):
        obj = getattr(mod, n, None)
        if obj is None:
            continue
        e = sources.resolve(n, getattr(obj, "__module__", ""), **_resolve_origin(n))
        if e.kind == "category":
            by_key.setdefault(e.key, []).append({"name": n, "url": f"reference/{(moved or {}).get(n, page)}#{n}"})
    return [
        {"key": e.key, "label": e.label, "anchor": _slugify(e.label), "functions": by_key[e.key]}
        for e in sources.categories()
        if e.key in by_key
    ]


def render_league_index(
    prefix: str,
    *,
    has_additional: bool = False,
    additional_count: int = 0,
    has_highlights: bool = False,
    highlights_count: int = 0,
    r_parity: list[dict] | None = None,
    r_pkg: str | None = None,
    source_rows: list[dict] | None = None,
    category_rows: list[dict] | None = None,
) -> str:
    """Render a league's ``index.md`` (reference table + optional loaders link).

    ``has_additional`` / ``additional_count`` are supplied by :func:`_render_docs_all`
    (and :func:`_autodoc_names_by_scope`) after they compute the autodoc set for this
    league, so the index table can link the ``reference/additional`` page with an
    accurate function count. ``has_highlights`` / ``highlights_count`` are the curated
    subset of that same autodoc set (see :func:`_highlighted_names`) -- when non-zero,
    ``additional_count`` reports the REST (the autodoc set minus the highlighted names)
    so the two rows never double-count the same functions. ``r_parity`` / ``r_pkg``
    (also from :func:`_render_docs_all`) drive the Python<->R parity table."""
    loaders = _loader_doc_views(prefix)
    template = render.ENV.get_template("league_index.md.jinja")
    return template.render(
        prefix=prefix,
        module=_home_module(prefix),
        display_name=_doc_display_name(prefix),
        api_rows=_apis_for(prefix),
        has_loaders=bool(loaders),
        loader_count=len(loaders),
        loader_base=_loader_base_label(prefix),
        has_additional=has_additional,
        additional_count=additional_count,
        has_highlights=has_highlights,
        highlights_count=highlights_count,
        notebooks=_notebooks_for(prefix),
        companions=_companions_for(prefix),
        r_parity=r_parity or [],
        r_pkg=r_pkg,
        r_home=_R_PKGDOWN_BASE.get(r_pkg or "", "").removesuffix("/reference"),
        source_rows=source_rows or [],
        category_rows=category_rows or [],
    )


def render_loaders_page(prefix: str, position: int = 1) -> str:
    """Render a league's ``reference/loaders.md`` (diagram + automation table + blocks).

    ``position`` defaults low so Loaders sorts first in the league's Reference
    category (ahead of the native and ESPN API pages)."""
    template = render.ENV.get_template("loaders_page.md.jinja")
    return template.render(prefix=prefix, sidebar_position=position, loaders=_loader_doc_views(prefix))


def render_parameters_page() -> str:
    """Render the shared ``reference/parameters.md`` from parameters.yaml."""
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    template = render.ENV.get_template("parameter_reference.md.jinja")
    return template.render(params=list(params.values()))


# ===========================================================================
# Autodoc: hand-written public functions the endpoint-YAML codegen never covers.
#
# ~150 user-facing functions live in hand-written modules (mlb_statcast,
# mlb_api_extra, nfl_loaders, nhl_records_extra, the espn_* league wrappers,
# ...). They are NOT codegen endpoints, so the generated reference pages never
# document them; adding them to YAML would collide with the existing defs. This
# step renders the *coverage gap* (in-scope user-facing names NOT already
# documented by the other generated pages and NOT allowlisted) into a per-league
# ``reference/additional.md`` page, grouped by family, from live signatures +
# docstrings. It reuses the coverage scope predicate -- one source of truth for
# "user-facing".
# ===========================================================================

# The single autodoc page filename (excluded from the "already documented"
# corpus so the gap computation is not circular).
_AUTODOC_PAGE = "additional.md"
_AUTODOC_GLOBAL_PAGE = "python-helpers.md"

# Committed Returns-schema artifacts for autodoc (hand-written) functions:
# schemas/autodoc/{league}/{fn}.yaml (``league`` is a league prefix or
# ``global``). Captured by ``--autodoc-schemas`` (network), READ offline by the
# renderer -- exactly like loader_schemas.yaml. The example call args used during
# capture live in autodoc_example_args.yaml.
_AUTODOC_SCHEMA_DIR = ROOT / "tools" / "codegen" / "schemas" / "autodoc"
_AUTODOC_EXAMPLE_ARGS_FILE = ROOT / "tools" / "codegen" / "autodoc_example_args.yaml"


@functools.lru_cache(maxsize=1)
def _autodoc_example_args() -> dict:
    """``{league|'global': {fn: {kwargs}}}`` example call args for the capture step.

    Empty dict if the registry file is absent; a function with no entry falls
    back to a no-arg ``{}`` attempt during capture."""
    if not _AUTODOC_EXAMPLE_ARGS_FILE.exists():
        return {}

    d = _yaml_file(_AUTODOC_EXAMPLE_ARGS_FILE)
    return {k: (v or {}) for k, v in d.items()}


@functools.lru_cache(maxsize=None)
def _autodoc_return_columns(scope: str, fn: str) -> tuple:
    """``({name,type,description}, ...)`` from the committed autodoc schema, or ``()``.

    ``scope`` is a league prefix or ``"global"``. Read offline by the renderer;
    returns an empty tuple when no schema was captured for ``fn`` (prose
    fallback). A tuple (not list) so the result is hashable under lru_cache."""
    p = _AUTODOC_SCHEMA_DIR / scope / f"{fn}.yaml"
    if not p.exists():
        # A minted per-competition wrapper (basketball/_competitions.py) returns its base wrapper's
        # frame: its table is the base's native schema, not a second copy.
        pointer = getattr(_scope_callable(scope, fn), "__sdv_schema__", "")
        p = ROOT / "tools" / "codegen" / "schemas" / f"{pointer}.yaml" if pointer else p
    if not p.exists():
        return ()

    d = _schema_file(p)
    return tuple(d.get("columns", []) or [])


def _autodoc_return_frames(scope: str, fn: str) -> list:
    """``[{section, columns}]`` from a ``kind: frames`` autodoc schema (a function returning a dict of
    frames, one table per key), else ``[]``. A dict of frames documented as one flat table of
    ``key.column`` names described a frame the function never returns (B-M32)."""
    p = _AUTODOC_SCHEMA_DIR / scope / f"{fn}.yaml"
    if not p.exists():
        return []

    d = _schema_file(p)
    return list(d.get("frames") or []) if d.get("kind") == "frames" else []


def _autodoc_unverified(scope: str, fn: str) -> str:
    """The committed ``unverified:`` reason for an autodoc function with no capturable table, or ``""``."""
    p = _AUTODOC_SCHEMA_DIR / scope / f"{fn}.yaml"
    if not p.exists():
        return ""

    return str(_schema_file(p).get("unverified") or "")


# Modules whose name happens to end in "_parsers" but which are genuine
# user-facing NCAA HTML-parser modules (Phase 5e), not generic per-source
# dispatch-registry files -- exempted from the ``endswith("_parsers")`` leak
# heuristic below so their public functions/classes (``get_team_triples``,
# ``get_neutral_games``, ``ScheduleBuilders``, ...) get autodoc'd instead of
# silently vanishing from both the autodoc page AND the coverage allowlist.
_PARSER_SUFFIX_LEAK_EXCEPTIONS = frozenset(
    {
        "sportsdataverse.mbb.mbb_ncaa_team_parsers",
        "sportsdataverse.wbb.wbb_ncaa_team_parsers",
        # ``atrium_end_year`` is user-facing: every atrium wrapper's docstring tells callers to use it
        "sportsdataverse.basketball.atrium.atrium_parsers",
    },
)


# Modules that leak into a league's ``dir()`` via ``from ... import *`` but are
# NOT hand-written league functions: shared download/JSON utilities, the shared
# error types, and the generic per-source parsers (``parser_for_*``). These are
# genuine allowlist candidates, NOT autodoc material, so they are excluded from
# the autodoc set and remain visible to ``--coverage`` for a later allowlist task.
def _is_shared_leak(module: str) -> bool:
    if module in _PARSER_SUFFIX_LEAK_EXCEPTIONS:
        return False
    return module == "sportsdataverse.dl_utils" or module == "sportsdataverse.errors" or module.endswith("_parsers")


@functools.lru_cache(maxsize=1)
def _family_rank() -> dict[str, int]:
    """``{family label: order}`` -- the sources.yaml registry order, Highlights first.

    Replaces the hand-maintained ``_AUTODOC_FAMILY_ORDER``: a family IS a registry
    label now, so the registry's own order is the page order and the two can never
    drift."""
    from tools.codegen import sources

    return {"Highlights": -1, **{e.label: e.order for e in sources.load()}}


def _autodoc_family(name: str, highlighted: frozenset[str] = frozenset(), *, module: str = "") -> str:
    """Group heading for an autodoc function: its ``sources.yaml`` entry's label.

    ``highlighted`` (the per-league curated set from :func:`_highlighted_names`) is
    checked FIRST, so a hand-picked "start here" function is pulled out of its
    provider/category section into the top-billed Highlights one. Everything else
    resolves through the registry -- name-prefix guessing is gone, which is what
    produced the "Build" / "Calc" / "Nfl" / "Fox" / "Get" headings."""
    from tools.codegen import sources

    if name in highlighted:
        return "Highlights"
    return sources.resolve(name, module, **_resolve_origin(name)).label


def _stable_signature(obj):
    """``inspect.signature(obj)``, the same on every supported Python (PRE-1008 gate sweep).

    An ``Enum`` subclass's signature is ``EnumMeta.__call__``'s, which Python 3.12 changed from
    ``(value, names=None, *, module=None, ...)`` to ``(*values)``, so the rendered pages differed between the
    3.10 floor and 3.13. Every Enum renders the 3.12+ form.
    """
    import enum
    import inspect

    if isinstance(obj, type) and issubclass(obj, enum.Enum):
        return inspect.Signature([inspect.Parameter("values", inspect.Parameter.VAR_POSITIONAL)])
    return inspect.signature(obj)


def _autodoc_signature(obj) -> str:
    """``str(inspect.signature(obj))`` with a ``"(...)"`` fallback for un-introspectable objects."""
    try:
        return str(_stable_signature(obj))
    except (TypeError, ValueError):
        return "(...)"


def _ann_str(annotation) -> str:
    """Stringify a signature annotation cleanly for the autodoc Parameters table.

    Annotations may be live types (``int``, ``pl.DataFrame``) or strings (PEP 563
    ``from __future__ import annotations`` makes every annotation a string). Strip
    surrounding quotes and module qualifiers (``pl.DataFrame`` -> ``DataFrame``,
    ``sportsdataverse.errors.NoEspnDataError`` -> ``NoEspnDataError``) so the table
    stays readable. Subscripted generics (``list[int]``) and unions keep their
    bracketed/`|`-joined form but with each component qualifier stripped."""
    import re as _re

    if isinstance(annotation, str):
        text = annotation.strip().strip("'\"")
    else:
        # Prefer a __name__ for plain classes; fall back to repr for typing forms.
        text = getattr(annotation, "__name__", None) or str(annotation)
        # ``typing.Optional[int]`` etc. render with a ``typing.`` prefix via str().
        text = text.replace("typing.", "")
    # Drop dotted module qualifiers on each identifier-ish token, keeping the final
    # component (e.g. ``pl.DataFrame`` -> ``DataFrame``). Leaves brackets, commas,
    # ``|`` and spaces intact so generics/unions survive.
    text = _re.sub(r"\b(?:[A-Za-z_][\w]*\.)+([A-Za-z_]\w*)", r"\1", text)
    return text.strip()


_PROSE_SECTION_RE = re.compile(
    r"^(See Also|Notes?|Returns?|Raises?|Warnings?|Warning|Todo|References?)\s*:?\s*$",
    re.IGNORECASE,
)
_RST_DIRECTIVE_RE = re.compile(r"^\.\.\s+\S")

# Any docstring SECTION HEADER -- a line that is JUST the header word (optionally
# followed by ``:``). Used by :func:`_clean_long` to truncate the prose wall the
# moment a section starts, and by :func:`_fallback_doc_sections` to split the
# raw docstring into sections. Kept broad (every Google/NumPy/reST heading we
# know) so no section body ever leaks into the rendered prose.
_DOC_SECTION_NAMES = (
    "Args",
    "Arguments",
    "Parameters",
    "Param",
    "Returns",
    "Return",
    "Yields",
    "Yield",
    "Raises",
    "Example",
    "Examples",
    "See Also",
    "Note",
    "Notes",
    "References",
    "Reference",
    "Warning",
    "Warnings",
    "Attributes",
    "Todo",
)
_DOC_SECTION_HEADER_RE = re.compile(
    r"^\s*(?:" + "|".join(re.escape(n) for n in _DOC_SECTION_NAMES) + r")\s*:?\s*$",
    re.IGNORECASE,
)
# Section header that may carry trailing content on the same line (``Args: foo``).
# Only the subset of headers we actively extract in the lenient fallback.
_FALLBACK_HEADER_RE = re.compile(
    r"^\s*(Args|Arguments|Parameters|Param|Returns|Return|Yields|Yield|Raises"
    r"|Examples?|See Also|Notes?)\s*:\s*(.*)$",
    re.IGNORECASE,
)
# A Google-style ``name (type): desc`` or ``name: desc`` arg-line OPENER. The
# name must be a bare identifier (no spaces), which is what distinguishes a new
# entry from a wrapped continuation line.
_ARG_LINE_RE = re.compile(
    r"^(?P<name>\*{0,2}[A-Za-z_]\w*)\s*(?:\((?P<type>[^)]*)\))?\s*:\s*(?P<desc>.*)$",
)
# reST inline link: ``text <url>``_  -> capture text + url.
_RST_LINK_RE = re.compile(r"`([^`<]+?)\s*<([^>]+)>`_+")
# Bare reST trailing-underscore / role artifacts left after link stripping, e.g.
# a dangling `` `_ `` or `` ` ``-wrapped fragment with no target.
# Not the opening of a literal that starts with an underscore (``` ``_request`` ```).
_RST_BACKTICK_ARTIFACT_RE = re.compile(r"(?<!`)`_+(?!\w)")
# Sphinx cross-reference roles: :func:`X`, :class:`X`, etc. -> `X`
_RST_ROLE_RE = re.compile(r":(?:func|class|mod|meth|attr|data|ref|obj|exc):`([^`]+)`")
# reST double-backtick literals: ``X`` -> `X`
_RST_DBL_BACKTICK_RE = re.compile(r"``([^`]+)``")


def _strip_rst_links(text: str) -> str:
    """Convert reST inline links to plain markdown and drop stray reST artifacts.

    * `` `text <url>`_ `` -> ``[text](url)`` (markdown link).
    * Any remaining bare `` `_ `` / `` `__ `` trailing-underscore artifacts are
      removed so they do not render as literal backtick+underscore noise.

    Safe on text with no reST links (returns it unchanged); never raises."""
    if not text:
        return text
    out = _RST_LINK_RE.sub(lambda m: f"[{m.group(1).strip()}]({m.group(2).strip()})", text)
    out = _RST_BACKTICK_ARTIFACT_RE.sub("", out)
    return out


def _normalize_rst(text: str) -> str:
    """Normalize reST markup in docstring prose to standard markdown inline code.

    Applies in order (idempotent — running twice yields the same result):
    1. Sphinx cross-reference roles: ``:func:`X``` / ``:class:`X``` / etc.
       -> `` `X` `` (drop the ``:role:`` prefix, keep the backticked target).
    2. Double-backtick literals: ````X```` -> `` `X` ``.
    3. reST inline links: `` `text <url>`_ `` -> ``[text](url)``.
    4. Bare trailing-underscore artifacts: `` `_ `` -> removed.

    Safe on ``None`` / empty strings and on text that has already been
    normalized; never raises."""
    if not text:
        return text
    out = _RST_ROLE_RE.sub(r"`\1`", text)
    out = _RST_DBL_BACKTICK_RE.sub(r"`\1`", out)
    out = _RST_LINK_RE.sub(lambda m: f"[{m.group(1).strip()}]({m.group(2).strip()})", out)
    out = _RST_BACKTICK_ARTIFACT_RE.sub("", out)
    return out


def _returns_prose(ds_returns) -> str:
    """Reconstruct Returns prose from a ``docstring_parser`` DocstringReturns.

    ``docstring_parser`` splits a Google-style ``Returns:`` body on the first
    colon into ``(type_name, description)``. When the body is an inline code
    span like ``col: dtype, ...``, the colon INSIDE the span is mistaken for
    the type/description separator — leaving ``type_name`` a dangling ``col``
    fragment (with an unbalanced backtick) and ``description`` the remainder,
    which :func:`_normalize_rst` then cannot pair (emitting a stray trailing
    ``\\`\\``). Legit Google return types (``pl.DataFrame``, ``dict[str, X]``)
    never contain a backtick, so recombine ONLY in that mis-split case, then
    normalize reST -> markdown. Empty / ``None`` input yields ``""``.
    """
    if ds_returns is None or not getattr(ds_returns, "description", None):
        return ""
    desc = ds_returns.description
    tname = (getattr(ds_returns, "type_name", None) or "").strip()
    if "`" in tname:
        desc = f"{tname}: {desc}"
    return _normalize_rst(" ".join(desc.split()))


def _clean_long(text: str) -> str:
    """Defensive truncation of a docstring's long-description prose.

    ``docstring_parser`` occasionally fails to split a Google-style docstring
    (e.g. wrapped multi-line ``Args`` descriptions defeat the parser) and dumps
    the ENTIRE docstring -- Args/Returns/Example/See Also -- into
    ``long_description``. This helper truncates at the first line that is a
    section HEADER (:data:`_DOC_SECTION_HEADER_RE`) or a reST literal-block
    intro (a line ending in ``::``), so no section body ever leaks into the
    rendered prose wall. Returns the dedented, stripped prose before that point;
    reST links are normalized. Never raises."""
    if not text:
        return ""
    lines = text.splitlines()
    collected: list[str] = []
    for ln in lines:
        s = ln.strip()
        if _DOC_SECTION_HEADER_RE.match(ln):
            break
        if s.endswith("::"):  # reST literal-block intro (e.g. ``Quick start::``)
            break
        collected.append(ln)
    import textwrap

    block = textwrap.dedent("\n".join(collected)).strip()
    return _normalize_rst(block)


def _fallback_doc_sections(raw: str) -> dict:
    """Lenient Google-section extractor for docstrings the strict parser drops.

    When ``docstring_parser`` yields no params/returns/example but the raw
    docstring clearly has ``Args:``/``Returns:``/``Example(s):`` headers (the
    classic failure: a wrapped multi-line Arg description such as ``4 for
    all-star, 5 for off-season`` makes the strict Google parser raise), this
    recovers them by hand.

    Returns ``{"params": [...], "returns": str, "example": str}`` where each
    param is ``{"arg_name", "type_name", "description"}``. Continuation lines
    (lines that do NOT open a new ``name (...):`` / ``name:`` entry) are
    space-joined onto the previous param's description. Returns empty pieces when
    it finds no section; it is plain string work, so an exception here is a bug and
    propagates (A-L11) instead of silently dropping a page's Args/Returns."""
    out = {"params": [], "returns": "", "example": ""}
    if not raw:
        return out
    lines = raw.splitlines()
    # Group lines into sections keyed by header name. Anything before the
    # first header is preamble (short/long description) and ignored here.
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for ln in lines:
        m = _FALLBACK_HEADER_RE.match(ln)
        if m:
            current = m.group(1).strip().lower()
            sections.setdefault(current, [])
            trailing = m.group(2).strip()
            if trailing:
                sections[current].append("    " + trailing)
            continue
        if current is not None:
            sections[current].append(ln)

    def section(*keys: str) -> list[str]:
        for k in keys:
            if k in sections:
                return sections[k]
        return []

    # --- Args / Parameters ---------------------------------------------
    arg_lines = section("args", "arguments", "parameters", "param")
    params: list[dict] = []
    for raw_line in arg_lines:
        s = raw_line.strip()
        if not s:
            continue
        am = _ARG_LINE_RE.match(s)
        if am and (am.group("type") is not None or " " not in am.group("name")):
            # New entry. Guard: a continuation line like "4 for all-star: x"
            # would falsely match name="4"? No -- name must be an identifier
            # (\w starting with a letter/underscore), so leading-digit
            # continuations are treated as continuations below.
            params.append(
                {
                    "arg_name": am.group("name"),
                    "type_name": (am.group("type") or "").strip(),
                    "description": am.group("desc").strip(),
                },
            )
        elif params:
            # Continuation of the previous param's description.
            joined = (params[-1]["description"] + " " + s).strip()
            params[-1]["description"] = joined
        # else: stray line before any param -- ignore.
    for p in params:
        p["description"] = _normalize_rst(" ".join(p["description"].split()))
    out["params"] = params

    # --- Returns / Yields ----------------------------------------------
    ret_lines = section("returns", "return", "yields", "yield")
    if ret_lines:
        ret = textwrap_dedent_join(ret_lines)
        ret = " ".join(ret.split())
        # Strip a leading ``pl.DataFrame:`` / ``type:`` prefix if present.
        rm = re.match(r"^[A-Za-z_][\w.\[\], |]*\s*:\s*(.*)$", ret)
        if rm and rm.group(1):
            ret = rm.group(1).strip()
        out["returns"] = _normalize_rst(ret)

    # --- Example / Examples --------------------------------------------
    ex_lines = section("examples", "example")
    if ex_lines:
        out["example"] = textwrap_dedent_join(ex_lines).strip()
    return out


def textwrap_dedent_join(lines: list[str]) -> str:
    """Dedent a block of section lines and join into a single string."""
    import textwrap

    return textwrap.dedent("\n".join(lines))


def _clean_example(text: str) -> str:
    """Strip reST intro lines and trailing prose sections from a parsed example block.

    docstring_parser folds the entire ``Examples:`` section body into
    ``ds.examples[0].description``, which means the rendered text may contain:

    * A leading reST literal-block intro line (e.g. ``Quick start::``).
    * Trailing prose sections that docstring_parser did not split off
      (``See Also:``, ``Notes:``, RST ``.. _ref:`` footnotes, etc.).

    This helper:

    1. Skips leading blank lines then strips exactly ONE leading line whose
       stripped form ends with ``::`` (the reST literal-block marker).  Only
       a *single* intro is removed; if the first real content is already code
       it is kept intact.
    2. Collects lines until the first trailing-prose sentinel: a line whose
       stripped form matches a known prose section header (``See Also``,
       ``Notes``, ``Returns``, ``Raises``, ``Warnings``, ``Todo``,
       ``References`` -- optionally followed by ``:``) OR a bare RST
       ``.. directive`` line (``.. _ref:``, ``.. note::``, etc.).
    3. ``textwrap.dedent``-strips the collected block and ``.strip()``s it.
    4. Returns ``""`` when nothing real remains.
    """
    lines = text.splitlines()
    i = 0
    n = len(lines)

    # Step 1 — skip leading blank lines.
    while i < n and not lines[i].strip():
        i += 1

    # Step 2 — skip exactly ONE leading reST intro line (ends with "::").
    # A line is a "pure intro" when it is non-empty, ends with "::", and is
    # not itself indented code (indented lines are kept regardless).
    if i < n:
        stripped = lines[i].strip()
        if stripped.endswith("::") and stripped != "::":
            # Only skip when the line looks like prose, not code.  We treat a
            # line as prose when it has no leading whitespace (or very little)
            # AND it does not look like a Python statement.
            leading_spaces = len(lines[i]) - len(lines[i].lstrip())
            looks_like_code = leading_spaces >= 4 or stripped.startswith(("from ", "import ", ">>>"))
            if not looks_like_code:
                i += 1  # consume the intro line
                # Also skip the blank line(s) that follow the reST intro
                # so they don't defeat textwrap.dedent (blank lines have
                # zero leading spaces and would anchor the common indent to 0).
                while i < n and not lines[i].strip():
                    i += 1

    # Step 3 — collect lines until a prose-section sentinel.  Mid-block reST
    # literal-block intro lines (a prose line ending in ``::``, e.g.
    # ``Pull a specific date::``) are not code; left verbatim they render as a
    # broken statement inside the ```python``` fence.  Convert each to a ``# ``
    # comment so the example stays valid Python and reads as a labeled step.
    collected: list[str] = []
    for j in range(i, n):
        s = lines[j].strip()
        if _PROSE_SECTION_RE.match(s):
            break
        if _RST_DIRECTIVE_RE.match(lines[j]):
            break
        if s.endswith("::") and s != "::":
            leading_spaces = len(lines[j]) - len(lines[j].lstrip())
            looks_like_code = leading_spaces >= 4 or s.startswith(("from ", "import ", ">>>"))
            if not looks_like_code:
                # A reST literal-block intro can wrap across several prose lines,
                # only the LAST of which carries the ``::`` (e.g. "Construct a
                # fresh instance directly (rarely needed -- prefer\n``update_config``)::").
                # Absorb the preceding contiguous prose lines of that intro into
                # the label so they don't leak into the code fence as a broken
                # statement. Stop at a blank line, indented code (>=4), an
                # import/>>> line, or an already-emitted ``# `` label.
                parts = [s[:-2].rstrip().rstrip(":").strip()]
                while collected:
                    prev = collected[-1]
                    prev_s = prev.strip()
                    if not prev_s:
                        break
                    prev_indent = len(prev) - len(prev.lstrip())
                    if prev_indent >= 4 or prev_s.startswith(("from ", "import ", ">>>", "#")):
                        break
                    parts.insert(0, collected.pop().strip())
                label = " ".join(p for p in parts if p)
                pad = " " * leading_spaces
                collected.append(f"{pad}# {label}" if label else "")
                continue
        collected.append(_strip_rst_links(lines[j]))

    # Step 4 — dedent and strip.
    # textwrap.dedent uses the minimum common leading whitespace across ALL
    # non-blank lines.  When a collected block mixes 4-space-indented code with
    # 0-space section-header lines (``Section label::``), the common indent is
    # 0 and dedent is a no-op.  We instead compute the indent from the FIRST
    # non-blank collected line and strip that prefix from every line, which
    # matches what a human reader expects when the block starts with indented
    # code (after the intro was removed) but also contains 0-indent headers.
    stripped_lines = [ln for ln in collected if ln.strip()]
    if not stripped_lines:
        return ""
    first_indent = len(stripped_lines[0]) - len(stripped_lines[0].lstrip())
    if first_indent > 0:
        prefix = " " * first_indent
        collected = [ln[first_indent:] if ln.startswith(prefix) else ln for ln in collected]
    result = "\n".join(collected).strip()
    return result


# Default object.__init__ docstring -- carries no real constructor docs, so a
# class whose __init__ shows only this is treated as having no __init__ docstring.
_INIT_DOC_BOILERPLATE = "Initialize self."


def _parse_doc_params(raw: str) -> dict:
    """``{arg_name: {"description","type_name"}}`` parsed from a raw docstring.

    Strict ``docstring_parser`` first; the lenient ``_fallback_doc_sections``
    recovery only when the strict parse yields no params (wrapped multi-line
    Google ``Args`` defeat the strict parser)."""
    from docstring_parser import ParseError, parse

    raw = raw or ""
    try:
        ds = parse(raw)
    except ParseError:  # a malformed section: _fallback_doc_sections recovers it below
        ds = None
    out: dict[str, dict] = {}
    ds_params = list(ds.params) if ds is not None else []
    for p in ds_params:
        if p.arg_name:
            out[p.arg_name] = {"description": p.description or "", "type_name": p.type_name or ""}
    if not ds_params:
        for p in _fallback_doc_sections(raw)["params"]:
            out.setdefault(p["arg_name"], {"description": p["description"], "type_name": p["type_name"]})
    return out


def _method_signature(method) -> str:
    """``inspect.signature(method)`` as a call string with ``self``/``cls`` dropped."""
    import inspect

    try:
        sig = inspect.signature(method)
    except (ValueError, TypeError):
        return "(...)"
    params = [p for n, p in sig.parameters.items() if n not in ("self", "cls")]
    try:
        return str(sig.replace(parameters=params))
    except (ValueError, TypeError):
        return "(...)"


def _augment_class_view(cls, view: dict) -> None:
    """In-place: enrich a class autodoc ``view`` with constructor-doc backfill +
    a per-method doc-view list.

    A class commonly documents its constructor arguments on ``__init__`` rather
    than on the class object that ``inspect.getdoc`` reads (e.g. CFBPlayProcess),
    so blank constructor param cells are backfilled from ``__init__``. Each public
    (non-underscore) method gets its own :func:`_doc_view` so the template can
    render the method's signature, description, parameters, returns, and example."""
    import inspect

    init_raw = inspect.getdoc(cls.__init__) or ""
    if init_raw.startswith(_INIT_DOC_BOILERPLATE):
        init_raw = ""
    if init_raw:
        init_params = _parse_doc_params(init_raw)
        for p in view["params"]:
            if p["description"]:
                continue
            ip = init_params.get(p["name"])
            if ip and ip["description"]:
                p["description"] = _normalize_rst(" ".join(ip["description"].split()))
                if not p["type"] and ip["type_name"]:
                    p["type"] = ip["type_name"]

    methods = []
    for name, member in inspect.getmembers(cls, predicate=lambda m: inspect.isfunction(m) or inspect.ismethod(m)):
        if name.startswith("_"):
            continue
        methods.append({"name": name, "signature": _method_signature(member), **_doc_view(member)})
    methods.sort(key=lambda m: m["name"])
    view["methods"] = methods


def _doc_view(obj) -> dict:
    """Parsed docstring + signature for rich autodoc rendering of ``obj``.

    Robust to missing docstrings, classes, builtins, and un-introspectable
    callables: every field falls back to an empty value rather than raising. Param
    descriptions come from the docstring; param *types* prefer the live annotation
    (docstrings frequently omit them) and fall back to the docstring's declared
    type. ``self``/``cls`` and ``*args``/``**kwargs`` are dropped from the table.

    For a class, ``inspect.signature``/``getdoc`` resolve the constructor; the
    returned view is then enriched by :func:`_augment_class_view` with a
    ``methods`` list (one doc-view per public method). Non-class objects carry an
    empty ``methods`` list."""
    import inspect

    from docstring_parser import ParseError, parse

    raw = inspect.getdoc(obj) or ""
    try:
        ds = parse(raw)
    except ParseError:  # a malformed section: _fallback_doc_sections recovers it below
        ds = None

    # Lenient recovery for docstrings the strict parser drops (wrapped multi-line
    # Google ``Args`` defeat it: 0 params, whole body dumped into long_description).
    ds_params = list(ds.params) if ds is not None else []
    ds_returns = ds.returns if ds is not None else None
    ds_examples = ds.examples if ds is not None else []
    ds_short = ds.short_description if ds is not None else ""
    ds_long = ds.long_description if ds is not None else ""

    need_fallback = (
        not ds_params
        and (ds_returns is None or not ds_returns.description)
        and not (ds_examples and ds_examples[0].description)
    )
    fb = _fallback_doc_sections(raw) if need_fallback else {"params": [], "returns": "", "example": ""}

    # Param descriptions: prefer the strict parser; fall back to the lenient one.
    doc_params = {p.arg_name: p for p in ds_params}
    fb_params = {p["arg_name"]: p for p in fb["params"]}

    try:
        sig = _stable_signature(obj)
    except (ValueError, TypeError):
        sig = None
    params: list[dict] = []
    if sig is not None:
        for name, sp in sig.parameters.items():
            if name in ("self", "cls") or sp.kind in (sp.VAR_POSITIONAL, sp.VAR_KEYWORD):
                continue
            dp = doc_params.get(name)
            fbp = fb_params.get(name)
            ann = "" if sp.annotation is sp.empty else _ann_str(sp.annotation)
            default = "" if sp.default is sp.empty else repr(sp.default)
            desc = ""
            if dp is not None and dp.description:
                desc = " ".join((dp.description or "").split())
            elif fbp is not None and fbp["description"]:
                desc = " ".join(fbp["description"].split())
            doc_type = (dp.type_name if dp is not None and dp.type_name else "") or (
                fbp["type_name"] if fbp is not None and fbp["type_name"] else ""
            )
            params.append(
                {
                    "name": name,
                    "type": (doc_type or ann),
                    "default": default,
                    "description": _normalize_rst(desc),
                },
            )

    long = _clean_long(ds_long or "")
    returns = ""
    if ds_returns is not None and ds_returns.description:
        returns = _returns_prose(ds_returns)
    elif fb["returns"]:
        returns = fb["returns"]
    raw_example = ds_examples[0].description if ds_examples and ds_examples[0].description else ""
    if not raw_example and fb["example"]:
        raw_example = fb["example"]
    example = _clean_example(raw_example)
    # ponytail: strict-parser Raises only; a docstring the strict parser drops renders none
    raises = _merge_raises(
        [
            {"exc": r.type_name, "description": _normalize_rst(" ".join((r.description or "").split()))}
            for r in (ds.raises if ds is not None else [])
            if r.type_name
        ]
    )
    result = {
        "short": _normalize_rst((ds_short or "").strip()),
        "long": long,
        "params": params,
        "returns": returns,
        "raises": raises,
        "example": example,
        "methods": [],
    }
    if inspect.isclass(obj):
        _augment_class_view(obj, result)
    return result


_RELEASE_MENTION = re.compile(r"\[[^\]]*\]\(https?://[^)]*\)|https?://\S+|Release: \S+")


def _without_release_mentions(corpus: str) -> str:
    """``corpus`` without data-release tag mentions: a loader page names its release by the ESPN function's
    name (``Release: espn_cfb_teams``), which says nothing about the function being documented."""
    return _RELEASE_MENTION.sub("", corpus)


def _autodoc_names(league: str | None, corpus: str) -> list[str]:
    """In-scope user-facing names that the autodoc page should document for ``league``.

    The set is: in-scope names (per the shared coverage predicate) MINUS names
    already documented by the OTHER generated pages (``corpus`` -- the rendered
    markdown of every other in-scope page, EXCLUDING this league's autodoc page so
    the gap computation is not circular) MINUS the allowlist MINUS
    shared-utility/error/parser leaks (genuine allowlist candidates, handled by a
    later task). ``league=None`` is the package-level (global) set."""
    import importlib

    per_league, global_names = _coverage_scope_names()
    allow = _coverage_allowlist()
    if league is None:
        names = global_names
        mod = importlib.import_module("sportsdataverse")
        allowed = allow.get("global", set())
    elif league not in per_league:
        # Loader-only leagues (e.g. pwhl) have no module of their own and no
        # in-scope league names -- their loaders surface at the package top level
        # and are covered by the global autodoc/coverage path.
        return []
    else:
        names = per_league[league]
        mod_path = _league_module(league)
        mod = importlib.import_module(f"sportsdataverse.{mod_path}")
        allowed = allow.get(league, set())
    corpus = _without_release_mentions(corpus)
    out = []
    for n in names:
        if n in allowed:
            continue
        if _is_documented(n, corpus):
            continue
        obj = getattr(mod, n, None)
        if obj is None:
            continue
        if _is_shared_leak(getattr(obj, "__module__", "")):
            continue
        out.append(n)
    return sorted(out)


def _autodoc_groups(league: str | None, names: list[str]) -> list[dict]:
    """``[{family, functions:[{name, signature, short, long, params, returns, example}]}]``.

    Families ordered by :func:`_family_rank` (unknown families last,
    alphabetically); functions sorted alphabetically within each family. Each
    function carries the parsed-docstring view from :func:`_doc_view` so the
    template can render Parameters/Returns/Example sections."""
    import importlib

    _mod_path = _league_module(league) if league is not None else None
    mod = importlib.import_module("sportsdataverse" if _mod_path is None else f"sportsdataverse.{_mod_path}")
    scope = "global" if league is None else league
    highlighted = frozenset(_highlighted_names(league, names))
    by_family: dict[str, list[dict]] = {}
    for n in names:
        obj = getattr(mod, n)
        view = _doc_view(obj)
        # Pipe-escape param cells (table-rendered); short/long/returns are prose.
        for p in view["params"]:
            for k in ("type", "default", "description"):
                p[k] = p[k].replace("|", "\\|")
        for r in view["raises"]:
            r["description"] = r["description"].replace("|", "\\|")
        # Class methods (classes only): escape each method's param cells too.
        for m in view.get("methods", []):
            for p in m["params"]:
                for k in ("type", "default", "description"):
                    p[k] = p[k].replace("|", "\\|")
            for r in m["raises"]:
                r["description"] = r["description"].replace("|", "\\|")
        # Returns column table from the committed autodoc schema (offline read);
        # empty list -> the template falls back to the docstring Returns prose.
        # Blank description cells are backfilled from the mined SDV R-package dict
        # (league-aware; ``global`` scope has no R fallback, league=None);
        # a non-empty captured description is preserved.
        return_columns = [dict(c) for c in _autodoc_return_columns(scope, n)]
        return_frames = [
            {"section": f["section"], "columns": [dict(c) for c in f.get("columns") or []]}
            for f in _autodoc_return_frames(scope, n)
        ]
        cells = [("", c) for c in return_columns] + [(f["section"], c) for f in return_frames for c in f["columns"]]
        for section, c in cells:
            raw_name = str(c.get("name", ""))
            stored, desc_schema = str(c.get("description", "")), getattr(obj, "__sdv_base__", n)
            # a frame's column reads its ``<section>.<col>`` manual key first: a player's and an
            # official's ``person_id`` are described differently
            c["description"] = (
                section and _table_cell_desc(stored, league, f"{section}.{raw_name}", desc_schema)
            ) or _table_cell_desc(stored, league, raw_name, desc_schema)
            c["name"] = raw_name.replace("|", "\\|")
            c["type"] = _doc_dtype(c.get("type", "")).replace("|", "\\|")
        by_family.setdefault(_autodoc_family(n, highlighted, module=getattr(obj, "__module__", "")), []).append(
            {
                "name": n,
                "signature": _autodoc_signature(obj),
                "return_columns": return_columns,
                "return_frames": return_frames,
                "return_unverified": "" if return_columns or return_frames else _autodoc_unverified(scope, n),
                "minted": hasattr(obj, "__sdv_base__"),
                **view,
            },
        )

    rank = _family_rank()

    def fam_key(fam: str) -> tuple[int, str]:
        return (rank.get(fam, len(rank)), fam)

    groups = []
    for fam in sorted(by_family, key=fam_key):
        fns = sorted(by_family[fam], key=lambda f: f["name"])
        groups.append({"family": fam, "functions": fns})
    return groups


def render_autodoc_page(prefix: str | None, corpus: str) -> str | None:
    """Render a league's (or the package-level) ``additional.md`` autodoc page.

    ``prefix`` is a league prefix, or ``None`` for the package-level page.
    ``corpus`` is the rendered markdown of the OTHER in-scope pages (used to decide
    which names are already documented). Returns ``None`` (caller omits the page)
    when the autodoc set is empty."""
    names = _autodoc_names(prefix, corpus)
    if not names:
        return None
    groups = _autodoc_groups(prefix, names)
    sidebar_label = intro = None
    if prefix is None:
        title = "Package — additional Python functions"
        module = "sportsdataverse"
    elif prefix in _SUBPACKAGE_HOMES:
        title, intro = _SUBPACKAGE_HOMES[prefix]
        sidebar_label, module = title, f"sportsdataverse.{prefix}"
    else:
        title = f"{_doc_display_name(prefix)} — additional Python functions"
        module = _home_module(prefix)
    minted = any(fn.get("minted") for g in groups for fn in g["functions"])
    template = render.ENV.get_template("autodoc_page.md.jinja")
    return template.render(
        title=title,
        module=module,
        sidebar_position=50,
        sidebar_label=sidebar_label,
        intro=intro,
        groups=groups,
        minted=minted,
    )


def _autodoc_names_by_scope() -> dict[str | None, list[str]]:
    """``{league_prefix|None: [autodoc names]}`` -- the same in-scope autodoc set the
    docs generator documents on each ``additional.md`` / ``python-helpers.md`` page.

    Mirrors :func:`_render_docs_all`'s per-league corpus construction (the "already
    documented" judgment depends on the other rendered pages for that league), so the
    capture step (:func:`refresh_autodoc_schemas`) introspects EXACTLY the functions
    the autodoc pages render. ``None`` is the package-level (global) scope."""
    out: dict[str, str] = {}
    preserved = _preserved_docs_corpus()
    result: dict[str | None, list[str]] = {}
    for prefix in _doc_leagues():
        apis = _apis_for(prefix)
        loaders = _loader_doc_views(prefix)
        espn_n = flat_n = 0
        for a in apis:
            if a["kind"] == "espn":
                pos = 20 + espn_n
                espn_n += 1
            else:
                pos = 10 + flat_n
                flat_n += 1
            out[f"{prefix}/reference/{a['slug']}.md"] = render_reference_page(prefix, a["name"], pos)
        if loaders:
            out[f"{prefix}/reference/loaders.md"] = render_loaders_page(prefix, 1)
        # Compute autodoc names from the reference-pages corpus (without the index)
        # then store the index with the accurate additional-functions count.
        ref_corpus = "\n".join(c for rel, c in out.items() if rel.startswith(f"{prefix}/") and rel.endswith(".md"))
        names = _autodoc_names(prefix, ref_corpus)
        out[f"{prefix}/index.md"] = render_league_index(
            prefix,
            has_additional=bool(names),
            additional_count=len(names),
            source_rows=_league_source_rows(prefix, autodoc_names=names),
            category_rows=_league_category_rows(prefix, names),
        )
        result[prefix] = names
    for scope in _SUBPACKAGE_HOMES:
        # As _render_docs_all does: the page joins the corpus the global set is judged against.
        result[scope] = _autodoc_names(scope, "")
        page = render_autodoc_page(scope, "")
        if page is not None:
            out[f"{_SUBPACKAGE_DOCS_DIR}/{scope}.md"] = page
    out["reference/parameters.md"] = render_parameters_page()
    global_corpus = "\n".join(c for rel, c in out.items() if rel.endswith(".md")) + "\n" + preserved
    result[None] = _autodoc_names(None, global_corpus)
    return result


def _merge_autodoc_columns(committed: list, df) -> tuple:
    """Union a committed autodoc schema with one live capture of ``df``.

    One call is one moment: an off-season endpoint omits its in-season columns
    (``home_team_score``, ``tournament_id``) and ships all-null placeholders, so a
    single frame is never the whole schema. Committed columns keep their order
    and genuinely new ones append. A committed type survives when the fresh
    column is entirely null (a dtype inferred from no values is noise) or when it
    says ``list`` or ``date`` and a pandas capture reads the column as ``object``. A committed polars
    dtype (``Int32``) survives a capture the mapper folds to the same family
    (``integer``), so a pinned width is not widened back to ``Int64`` on render.
    Any other dtype change is real and wins.

    Returns ``(columns, new, retained, types_preserved)``; the counts make a thin
    capture visible in the summary line."""

    def all_null(name: str) -> bool:
        s = df[name]
        return (s.null_count() if hasattr(s, "null_count") else int(s.isna().sum())) == len(s)

    fresh = {c["name"]: c for c in _cols_from_frame(df, {})}
    out: list = []
    retained = types_kept = 0
    for c in committed:
        f = fresh.pop(c["name"], None)
        if f is None:
            out.append(c)
            retained += 1
            continue
        keep = (
            # The committed type in its polars form (``double`` -> ``Float64``, ``Int32`` as is), then folded the way
            # the fresh capture was: ``Int32`` matches ``integer``, but ``double`` never matches ``character``.
            f["type"] in (c["type"], _pl_to_doc_type(_doc_dtype(c["type"])))
            # a pandas list, dict or ``datetime.date`` column is dtype ``object``, which maps to ``character``
            or (c["type"] in ("list", "struct", "date") and f["type"] == "character")
            or all_null(c["name"])
        )
        if keep and f["type"] != c["type"]:
            types_kept += 1
        out.append(c if keep else {**c, "type": f["type"]})
    out.extend(fresh.values())
    return out, len(fresh), retained, types_kept


def _resolve_autodoc_arg(value, memo: dict):
    """An example argument, with ``{"$call": "<scope>.<fn>", "args": {...}, "key": ...}`` replaced
    by that call's result.

    Lets a function that takes a frame be captured on real data: another sportsdataverse
    function fetches the input. ``key`` picks one frame out of a dict result. Results are
    memoized on the reference, so one season load feeds every transformer that names it. A list
    is resolved item by item."""
    if isinstance(value, list):
        return [_resolve_autodoc_arg(item, memo) for item in value]
    if not (isinstance(value, dict) and "$call" in value):
        return value
    ref = json.dumps(value, sort_keys=True, default=str)
    if ref not in memo:
        scope, _, fn = str(value["$call"]).rpartition(".")
        args = {k: _resolve_autodoc_arg(v, memo) for k, v in (value.get("args") or {}).items()}
        out = _scope_callable(scope or "global", fn)(**args)
        memo[ref] = out[value["key"]] if "key" in value else out
    return memo[ref]


class _CallTimeout(BaseException):
    """Raised by :func:`_call_with_timeout`. A ``BaseException`` on purpose: the alarm raises it
    inside the call, and the HTTP layer (``dl_utils.download``) retries on any ``Exception``, which
    would swallow a plain ``TimeoutError`` and retry the stalled call with no alarm left."""


def _call_with_timeout(thunk, seconds: float):
    """``thunk()``, raising :class:`_CallTimeout` after ``seconds`` (0 = no limit).

    stats.nba.com stalls rather than failing on a datacenter IP; one such call must not
    hang the whole capture run. SIGALRM interrupts the call on the main thread; elsewhere
    (Windows, a worker thread) :func:`_call_in_thread` stops waiting for it."""
    import signal
    import threading

    if not seconds:
        return thunk()
    if not hasattr(signal, "SIGALRM") or threading.current_thread() is not threading.main_thread():
        return _call_in_thread(thunk, seconds)

    def _alarm(*_):
        raise _CallTimeout(f"no answer within {seconds:g}s (SDV_AUTODOC_CALL_TIMEOUT)")

    old = signal.signal(signal.SIGALRM, _alarm)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        return thunk()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old)


def _call_in_thread(thunk, seconds: float):
    """``thunk()`` on a daemon thread, raising :class:`_CallTimeout` if it has not returned in ``seconds`` (> 0).

    The fallback where SIGALRM cannot interrupt the call. Its exception, if any, is re-raised here. A call
    that times out is not stopped: it keeps running, and its result is dropped."""
    import threading

    box: list = []

    def run() -> None:
        try:
            box.append((True, thunk()))
        except BaseException as e:  # noqa: BLE001 -- handed back to the caller as is
            box.append((False, e))

    # ponytail: a stalled call is abandoned, not killed; it holds its thread and socket until it
    # returns or the process exits, and later calls run beside it (a second request to a host that
    # is stalling, a ``$call`` input it may still memoize). Fine for one capture run; a subprocess
    # per call if that bites.
    worker = threading.Thread(target=run, name="autodoc-call", daemon=True)
    worker.start()
    worker.join(seconds)
    if not box:
        raise _CallTimeout(f"no answer within {seconds:g}s (SDV_AUTODOC_CALL_TIMEOUT)")
    ok, value = box[0]
    if ok:
        return value
    raise value


def _returns_a_frame(annotation) -> bool:
    """True when a return annotation's top level is a DataFrame (alone or in a union).

    ``dict[str, pl.DataFrame]`` / ``list[pl.DataFrame]`` are containers of frames, not a frame:
    they get no single returns table. ``pl.DataFrame | dict`` (a ``raw=`` escape hatch) counts."""
    s = str(annotation or "").strip().strip("'\"")
    if s.startswith(("Union[", "Optional[", "typing.Union[", "typing.Optional[")):
        s, sep = s[s.index("[") + 1 : -1], ","
    else:
        sep = "|"
    members, depth, cur = [], 0, ""
    for ch in s:
        depth += ch == "["
        depth -= ch == "]"
        if ch == sep and depth == 0:
            members.append(cur)
            cur = ""
        else:
            cur += ch
    members.append(cur)
    return any("DataFrame" in m and "[" not in m.split("DataFrame")[0] for m in (x.strip() for x in members))


def _autodoc_dataframe_names() -> list[tuple[str, str]]:
    """``[(scope_key, fn)]`` for every autodoc function annotated to return a DataFrame.

    The capture's denominator: a function whose return annotation mentions
    ``DataFrame`` is expected to have a returns table, and one that does not (an
    int, a dict of frames, None) is not. Annotation strings are enough here --
    ``from __future__ import annotations`` makes every annotation a string, and
    this is a docs gate, not a type check."""
    out: list[tuple[str, str]] = []
    for scope, names in _autodoc_names_by_scope().items():
        scope_key = "global" if scope is None else scope
        for fn in names:
            obj = _scope_callable(scope_key, fn)
            if _returns_a_frame((getattr(obj, "__annotations__", {}) or {}).get("return")):
                out.append((scope_key, fn))
    return sorted(out)


def refresh_autodoc_schemas() -> int:
    """Call every in-scope autodoc DataFrame-returning function and capture its
    column schema to ``schemas/autodoc/{scope}/{fn}.yaml`` (network; best-effort).

    For each autodoc name (per :func:`_autodoc_names_by_scope`) the example call
    args are looked up in ``autodoc_example_args.yaml`` (else ``{}``), the live
    function is invoked, and -- when the result is a polars/pandas DataFrame with
    >0 columns -- a ``kind: dataframe`` schema is written as the UNION of the
    committed schema and the fresh frame (:func:`_merge_autodoc_columns`;
    descriptions left blank; there is no per-column authored source). A
    ``hand_authored: true`` schema is never written. Any failure (call error,
    non-DataFrame return, empty frame) is logged as a skip and the function falls
    back to its docstring Returns prose at render time. Pre-existing schemas for
    names that no longer capture are removed so the committed set never goes
    stale."""
    import importlib

    captured = skipped = cols_retained = types_preserved = hand_kept = 0
    skip_reasons: list[str] = []
    written_paths: set = set()
    # (scope_key, fn) for every name the autodoc set still resolves to a callable,
    # whether or not its capture succeeds -- the prune guard below keys off this.
    in_scope: set = set()
    args_by_scope = _autodoc_example_args()
    memo: dict = {}
    timeout = float(os.environ.get("SDV_AUTODOC_CALL_TIMEOUT", "120"))
    for scope, names in _autodoc_names_by_scope().items():
        scope_key = "global" if scope is None else scope
        mod = importlib.import_module(
            "sportsdataverse" if scope is None else f"sportsdataverse.{_league_module(scope)}"
        )
        scope_args = args_by_scope.get(scope_key, {})
        memo.clear()  # inputs are scope-local; don't hold every league's season loads at once
        for fn in names:
            obj = getattr(mod, fn, None)
            if obj is None or not callable(obj):
                continue
            in_scope.add((scope_key, fn))
            if hasattr(obj, "__sdv_schema__"):
                continue  # minted wrapper: its table is its base's native schema, never captured or called
            kwargs = scope_args.get(fn, {})
            annotated = _returns_a_frame((getattr(obj, "__annotations__", {}) or {}).get("return"))
            if not (annotated or fn in scope_args or (_AUTODOC_SCHEMA_DIR / scope_key / f"{fn}.yaml").exists()):
                continue  # not a frame function: never call it blind (it may write files or clear a cache)
            try:
                df = _call_with_timeout(
                    lambda obj=obj, kwargs=kwargs: obj(**{k: _resolve_autodoc_arg(v, memo) for k, v in kwargs.items()}),
                    timeout,
                )
            except (Exception, _CallTimeout) as e:  # noqa: BLE001 -- a live call of any public fn; every skip is reported
                msg = str(e).splitlines()[0][:120] if str(e) else type(e).__name__
                print(f"  autodoc skip {scope_key}.{fn}: {msg}")
                skip_reasons.append(f"{scope_key}.{fn}: {msg}")
                skipped += 1
                continue
            cols = getattr(df, "columns", None)
            ncols = (df.width if hasattr(df, "width") else len(cols)) if cols is not None else 0
            is_frame = hasattr(df, "columns") and hasattr(df, "dtypes") and not isinstance(df, dict)
            if not is_frame or ncols == 0:
                print(f"  autodoc skip {scope_key}.{fn}: not a non-empty DataFrame ({type(df).__name__})")
                skip_reasons.append(f"{scope_key}.{fn}: non-DataFrame ({type(df).__name__})")
                skipped += 1
                continue
            dest = _AUTODOC_SCHEMA_DIR / scope_key / f"{fn}.yaml"
            committed = _yaml_file(dest) if dest.exists() else {}
            if committed.get("hand_authored"):
                hand_kept += 1
                continue
            cols, new, retained, kept_types = _merge_autodoc_columns(committed.get("columns") or [], df)
            if retained or kept_types:
                print(f"  autodoc merge {scope_key}.{fn}: {new} new, {retained} retained, {kept_types} types preserved")
            cols_retained += retained
            types_preserved += kept_types
            doc = {"schema": fn, "kind": "dataframe", "columns": cols}
            dest.parent.mkdir(parents=True, exist_ok=True)
            _write_schema_yaml(dest, doc)
            written_paths.add(dest.resolve())
            captured += 1
    # Prune ONLY what is genuinely gone from the autodoc set. "Did not capture
    # this run" is NOT the same as "no longer exists": a rate limit, an
    # off-season endpoint, an unreachable host, or a required positional arg all
    # fail the call while the function stays documented. Deleting on that
    # condition silently drops a rendered Returns table on a transient failure,
    # which is what made this refresh unsafe to run -- and is why the committed
    # set drifted. A schema whose function is still in scope is kept as-is.
    pruned = kept_stale = 0
    if _AUTODOC_SCHEMA_DIR.exists():
        for f in _AUTODOC_SCHEMA_DIR.rglob("*.yaml"):
            if f.resolve() in written_paths:
                continue
            # Hand-authored schemas (functions the capture step cannot call:
            # frame-valued args or dict-of-frames returns) are kept, not pruned.
            if _yaml_file(f).get("hand_authored"):
                continue
            if (f.parent.name, f.stem) in in_scope:
                kept_stale += 1
                continue
            f.unlink()
            pruned += 1
    _autodoc_return_columns.cache_clear()
    _schema_file.cache_clear()  # the files just rewritten are read through it too
    print(
        f"autodoc schemas: {captured} captured, {skipped} skipped"
        + (f", {pruned} pruned" if pruned else "")
        + (f", {kept_stale} kept (in scope, capture failed)" if kept_stale else "")
        + (f", {cols_retained} columns retained (absent from capture)" if cols_retained else "")
        + (f", {types_preserved} types preserved (no type evidence)" if types_preserved else "")
        + (f", {hand_kept} hand_authored kept" if hand_kept else "")
    )
    if skip_reasons:
        print("  sample skips: " + "; ".join(skip_reasons[:5]))
    return 0


def render_category(label: str, position: int, collapsed: bool, link_doc: str | None = None) -> str:
    """Render a Docusaurus ``_category_.json`` sidebar descriptor.

    ``link_doc`` makes the category open that doc (a split page's overview, which sits next to the
    folder and keeps the old URL)."""
    template = render.ENV.get_template("category_json.jinja")
    return template.render(label=label, position=position, collapsed=collapsed, link_doc=link_doc)


def render_packages_page() -> str | None:
    """Render ``packages.mdx`` from a local packages.json snapshot (none is committed).

    Returns None when no snapshot exists (run ``fetch_packages.py`` to create one);
    the page is then simply omitted so the offline drift gate never needs the network."""
    import json

    p = ROOT / "tools" / "codegen" / "packages.json"
    if not p.exists():
        return None
    template = render.ENV.get_template("packages_page.mdx.jinja")
    return template.render(packages=json.loads(p.read_text(encoding="utf-8")))


def _doc_leagues() -> list[str]:
    """League prefixes to document: every ESPN league + loader-only leagues (pwhl) + HockeyTech junior leagues."""
    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    rel = _releases_cfg()
    prefixes = [lg.prefix for lg in cfg.leagues]
    extra = sorted({ld.league for ld in rel.loaders} - set(prefixes))
    # HockeyTech junior leagues have hand-written modules but no ESPN/loader entries.
    _HOCKEYTECH_EXTRA = _HOCKEYTECH_MODULE_LEAGUES
    # Cross-sport hand-written modules that get their own docs scope but have no
    # ESPN/loader entries (e.g. the The Odds API wrappers in sportsdataverse.odds).
    _NONLEAGUE_EXTRA = list(_NONLEAGUE_HOMES)
    known = set(prefixes) | set(extra)
    hockeytech = [lg for lg in _HOCKEYTECH_EXTRA if lg not in known]
    nonleague = [m for m in _NONLEAGUE_EXTRA if m not in known]
    return prefixes + extra + hockeytech + nonleague


def _preserved_docs_corpus() -> str:
    """Concatenated text of the on-disk docs pages the generator does NOT own.

    These are the conceptual pages outside the generated roots (``intro.md``,
    ``quality-of-life.md``, ``architecture/``, ``parsers/``, ...). They are stable
    across a generation run (never clobbered/rewritten), so reading them here is
    idempotent. The autodoc gap judgment unions this with the freshly-rendered
    generated pages so a name already covered by a conceptual page is not
    redundantly re-documented on an autodoc page.

    ``tutorials/`` is excluded: a rendered notebook shows a call, not a signature or a
    Returns table, so a helper a tutorial uses still needs its reference block."""
    if not DOCS.exists():
        return ""
    roots = _generated_docs_roots()
    parts = []
    for f in sorted(DOCS.rglob("*.md")):
        top = f.relative_to(DOCS).parts[0]
        if top in roots or top == "tutorials":
            continue
        parts.append(f.read_text(encoding="utf-8"))
    return "\n".join(parts)


# ===========================================================================
# Family pages (sub-project 3): a reference page whose markdown is over the size budget keeps its path
# and URL as an overview (every function, one line each, under its family) and its function blocks move to
# one page per family under reference/<page>/. The budget is a markdown proxy for 300 KB of built HTML:
# on the 2026-10-04 build every reference page measured html <= 40 KB + 3.22 x its markdown.
# ===========================================================================

_PAGE_MD_BUDGET = 70_000
# A family with one function, or under this many markdown bytes, joins "other" (no one-function pages).
_FAMILY_MIN_BYTES = 10_000
# Written next to the docs tree, served at /anchor-map.json: {old page URL: {anchor: family slug}}.
_ANCHOR_MAP_REL = "../static/anchor-map.json"
# Endpoint names with no word breaks (stats.nba.com slugs): the family is the first prefix that matches.
_GLUED_FAMILIES = (
    "boxscore",
    "leaguedash",
    "playerdash",
    "teamdash",
    "teamplayer",
    "draftcombine",
    "draft",
    "shotchart",
    "scoreboard",
    "schedule",
    "cumestats",
    "franchise",
    "common",
    "video",
    "league",
    "player",
    "team",
)
_FAMILY_LABELS = {
    "adv": "Advanced stats",
    "boxscore": "Box scores",
    "cumestats": "Cumulative stats",
    "draftcombine": "Draft combine",
    "leaguedash": "League dashboards",
    "ncaa": "NCAA (stats.ncaa.org)",
    "other": "Other",
    "pbp": "Play-by-play",
    "playerdash": "Player dashboards",
    "shotchart": "Shot charts",
    "teamdash": "Team dashboards",
    "teamplayer": "Team and player",
}
_FRONTMATTER = re.compile(r"\A---\n(.*?)\n---\n", re.S)
_FN_H2_LINE = re.compile(r"(?m)^## ([A-Za-z_]\w*)$")
_FN_H3_LINE = re.compile(r"(?m)^### ([A-Za-z_]\w*) \{#\1\}$")
_FAMILY_H2_LINE = re.compile(r"(?m)^## (.+)$")
_MD_LINK = re.compile(r"\[([^\]]*)\]\([^)]*\)")


def _slugify(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-") or "other"


def _name_families(names: list[str]) -> list[str]:
    """Family key per endpoint name: the first word after the words every name on the page shares
    (``espn_cfb_season_types`` -> ``season``); a name with no word after it is matched against
    :data:`_GLUED_FAMILIES` (``nba_stats_boxscoreadvancedv3`` -> ``boxscore``), else ``other``."""
    words = [n.split("_") for n in names]
    shared = 0
    while all(len(w) > shared + 1 for w in words) and len({w[shared] for w in words}) == 1:
        shared += 1
    keys = []
    for w in words:
        rest = w[shared:]
        if len(rest) > 1:
            keys.append(rest[0].lower())
        else:
            keys.append(next((p for p in _GLUED_FAMILIES if rest[0].startswith(p)), "other"))
    return keys


def _loader_families(names: list[str], prefix: str | None) -> list[str]:
    """``load_cfb_adv_passing`` -> ``adv``; a loader of another source (``load_ncaa_mfb_pbp``) -> ``ncaa``."""
    own = f"load_{prefix}_"
    return [n[len(own) :].split("_")[0] if n.startswith(own) else n.split("_")[1] for n in names]


def _pack_families(
    items: list[tuple[str, str, int]], *, rank: dict[str, int] | None = None
) -> list[tuple[str, str, int, list[str]]]:
    """``[(name, family key, markdown bytes)]`` in page order -> ``[(slug, label, part, [names])]``.

    Without ``rank`` (endpoint and loader pages, whose keys are bare words) a plural key folds into
    its singular (``teams`` -> ``team``), a family with one function or under
    :data:`_FAMILY_MIN_BYTES` joins ``other``, and families are ordered by label. A family over
    :data:`_PAGE_MD_BUDGET` continues on ``<slug>-2``, ``<slug>-3`` ... (a single function over the
    budget gets a page to itself).

    ``rank`` (``{label: order}``, from :func:`_family_rank`) is for autodoc pages, whose keys are
    ``sources.yaml`` labels: families keep their label verbatim, are never folded into ``other`` (a
    small source is still a source), and follow registry order, so the page's sections match the
    league index's source table. ``other`` is always last."""
    if rank is None:
        keys = {k for _, k, _ in items}
        fold = {k: k[:-1] if k.endswith("s") and k[:-1] in keys else k for k in keys}
        items = [(n, fold[k], s) for n, k, s in items]
        count: dict[str, int] = {}
        size: dict[str, int] = {}
        for _, k, s in items:
            count[k] = count.get(k, 0) + 1
            size[k] = size.get(k, 0) + s
        small = {k for k in count if count[k] < 2 or size[k] < _FAMILY_MIN_BYTES}
        if len(small) < len(count):
            items = [(n, "other" if k in small else k, s) for n, k, s in items]
    families: dict[str, list[tuple[str, int]]] = {}
    for n, k, s in items:
        families.setdefault(k, []).append((n, s))
    # An autodoc key IS already a registry label ("nflverse data releases"), so it is used verbatim --
    # title-casing it would rewrite brand names ("Nflverse"). Endpoint/loader keys are bare words
    # ("boxscore") and still get their label or a capitalized fallback.
    label = {k: k if rank is not None else _FAMILY_LABELS.get(k, k[:1].upper() + k[1:]) for k in families}
    order = {k: (rank.get(label[k], len(rank)) if rank is not None else 0) for k in families}
    pages = []
    for k in sorted(families, key=lambda k: (k == "other", order[k], label[k].lower())):
        part: list[str] = []
        used, n_part = 0, 1
        for n, s in families[k]:
            if part and used + s > _PAGE_MD_BUDGET:
                pages.append((_slugify(k) + ("" if n_part == 1 else f"-{n_part}"), label[k], n_part, part))
                part, used, n_part = [], 0, n_part + 1
            part.append(n)
            used += s
        # A family's last page never holds one function alone when the page before can spare one
        # and the two still fit the budget (a single function over the budget keeps its own page).
        if n_part > 1 and len(part) == 1 and len(pages[-1][3]) > 2:
            prev = pages[-1][3]
            moved = dict(families[k])[prev[-1]]
            if used + moved <= _PAGE_MD_BUDGET:
                part.insert(0, prev.pop())
        pages.append((_slugify(k) + ("" if n_part == 1 else f"-{n_part}"), label[k], n_part, part))
    return pages


_HEADING_LINE = re.compile(r"^#{1,6} (.+?)(?: \{#([^}\s]+)\})?\s*$")
# A function's sub-heading ids, which the anchor map leaves to the client to strip (anchorForward.ts).
_SUB_HEADING_SUFFIX = re.compile(r"-(returns|example|see-also)$")


def _github_slug(text: str) -> str:
    """Docusaurus's heading id for ``text`` (github-slugger: lower-case, punctuation dropped, spaces to ``-``)."""
    return re.sub(r"[^\w\- ]", "", text.lower()).replace(" ", "-")


def _heading_ids(text: str) -> list[tuple[int, str]]:
    """``[(offset, id)]`` for every heading of ``text`` outside code fences, as Docusaurus numbers them:
    an explicit ``{#id}`` wins, a repeated slug gets ``-1``, ``-2`` ..."""
    ids: list[tuple[int, str]] = []
    seen: dict[str, int] = {}
    fenced = False
    offset = 0
    for line in text.split("\n"):
        if line.lstrip().startswith(("```", "~~~")):
            fenced = not fenced
        elif not fenced and (m := _HEADING_LINE.match(line)):
            base = m.group(2) or _github_slug(m.group(1))
            n = seen.get(base, -1) + 1
            seen[base] = n
            ids.append((offset, base if m.group(2) or n == 0 else f"{base}-{n}"))
        offset += len(line) + 1
    return ids


def _shared_words(words: list[list[str]]) -> int:
    """How many leading words every name of ``words`` shares, always leaving each one a last word."""
    shared = 0
    while all(len(w) > shared + 1 for w in words) and len({w[shared] for w in words}) == 1:
        shared += 1
    return shared


def _name_tail(name: str, base: str, shared: int) -> str:
    """The name's words after the family word (else after the ``shared`` leading words every function on the
    page has), at most two, joined: ``pff_api_facet_passing_concept_x`` -> ``passing_concept``."""
    words = name.split("_")
    at = next((i for i, w in enumerate(words) if w.lower() in (base, base + "s")), None)
    rest = words[at + 1 :] if at is not None else []
    if not rest or len(rest[0]) < 2:  # nothing after the family word, or a stray letter (``_r``)
        rest = words[shared:] or words
    return "_".join(rest[:2])


def _range_label(label: str, first: str, last: str) -> str:
    return f"{label}: {first}" if first == last else f"{label}: {first}–{last}"


def _page_label(label: str, slug: str, names: list[str], shared: int, taken: set[str]) -> str:
    """Sidebar label of one page of a family that spans several pages: ``Facet: offense`` (or
    ``Facet: offense–passing``) from the name token after the family word that its functions share; when that
    is missing, a single letter, or already taken, the first and last name tail (``Facet: passing_concept–
    passing_pressure``). Never a page number."""
    base = re.sub(r"-\d+$", "", slug)
    following = []
    for n in names:
        words = n.split("_")
        at = next((i for i, w in enumerate(words) if w.lower() in (base, base + "s")), None)
        if at is None or at + 1 >= len(words) or len(words[at + 1]) < 2:
            following = []
            break
        following.append(words[at + 1].lower())
    if following:
        shown = _range_label(label, following[0], following[-1])
        if shown not in taken:
            return shown
    shown = _range_label(label, _name_tail(names[0], base, shared), _name_tail(names[-1], base, shared))
    return shown if shown not in taken else f"{shown} ({names[0]})"


def _summary_line(block: str) -> str:
    """The first prose line of a function block, links reduced to their text, at most 160 characters."""
    for line in block.split("\n")[1:]:
        line = line.strip()
        if not line or line.startswith(("`", "|", "#", ":::", "**", ">")):
            continue
        line = _MD_LINK.sub(r"\1", line).replace("|", "\\|")
        if len(line) > 160:
            line = line[:160].rsplit(" ", 1)[0] + " …"
            if line.count("`") % 2:
                line += "`"
        return line
    return ""


def _family_pages(rel: str, content: str, prefix: str | None) -> tuple[str, dict[str, str], dict[str, str]] | None:
    """Split one reference page: ``(overview, {slug: family page}, {anchor: slug})``, or None when it holds
    fewer than two functions. A function's anchor is its heading id: the name itself on an autodoc page
    (``{#name}``), the lower-cased name elsewhere."""
    front = _FRONTMATTER.match(content)
    assert front is not None, rel
    meta = dict(line.split(": ", 1) for line in front.group(1).split("\n") if ": " in line)
    body = content[front.end() :]
    page = rel.rsplit("/", 1)[1][:-3]
    blocks: dict[str, str] = {}
    spans: dict[str, tuple[int, int]] = {}  # function -> its block's offsets in ``body``
    section_of: dict[int, str] = {}  # autodoc family heading offset -> its first function
    keys: list[str] = []
    autodoc = page in (_AUTODOC_PAGE[:-3], _AUTODOC_GLOBAL_PAGE[:-3]) or rel.startswith(f"{_SUBPACKAGE_DOCS_DIR}/")
    if autodoc:
        sections = list(_FAMILY_H2_LINE.finditer(body))
        preamble = body[: sections[0].start()] if sections else body
        for i, sec in enumerate(sections):
            text = body[sec.start() : sections[i + 1].start() if i + 1 < len(sections) else len(body)]
            heads = list(_FN_H3_LINE.finditer(text))
            for j, h in enumerate(heads):
                name = h.group(1)
                end = heads[j + 1].start() if j + 1 < len(heads) else len(text)
                blocks[name] = text[h.start() : end]
                spans[name] = (sec.start() + h.start(), sec.start() + end)
                section_of.setdefault(sec.start(), name)
                family = sec.group(1).strip()
                # The family heading IS the registry label now, so it is kept as-is. It used to be
                # re-keyed to name.split("_")[0] for an "Other" section, which is where the
                # "Build" / "Calc" / "Nfl" / "Get" headings came from.
                keys.append(family)
    else:
        heads = list(_FN_H2_LINE.finditer(body))
        preamble = body[: heads[0].start()] if heads else body
        for j, h in enumerate(heads):
            end = heads[j + 1].start() if j + 1 < len(heads) else len(body)
            blocks[h.group(1)] = body[h.start() : end]
            spans[h.group(1)] = (h.start(), end)
        names = list(blocks)
        keys = _loader_families(names, prefix) if page == "loaders" else _name_families(names)
    if len(blocks) < 2:  # nothing to split: one function over the budget stays as it is
        return None
    pages = _pack_families(
        [(n, k, len(blocks[n].encode())) for n, k in zip(blocks, keys)],
        rank=_family_rank() if autodoc else None,
    )
    title = meta.get("title", page).strip('"')
    toc = "toc_max_heading_level: 2\n" if "toc_max_heading_level" in meta else ""
    # A flat family's shared ``See also`` list heads every page of it, not only the overview.
    shared = _SHARED_SEE_ALSO.search(preamble)
    shared_md = shared.group(0).rstrip() + "\n\n" if shared else ""
    family_pages: dict[str, str] = {}
    fn_slug: dict[str, str] = {}
    rows: dict[str, list[str]] = {}
    pages_of: dict[str, int] = {}
    for _, label, _, _ in pages:
        pages_of[label] = pages_of.get(label, 0) + 1
    used_labels: set[str] = set()
    family_words: dict[str, list[list[str]]] = {}
    for _, label, _, names in pages:
        family_words.setdefault(label, []).extend(n.split("_") for n in names)
    for position, (slug, label, part, names) in enumerate(pages, start=1):
        # A family on several pages labels each by the name token its functions share after the family word
        # (``Facet: offense``), else by its first and last name tail; no page numbers.
        shown = (
            _page_label(label, slug, names, _shared_words(family_words[label]), used_labels)
            if pages_of[label] > 1
            else label
        )
        used_labels.add(shown)
        heading = f"{title} — {shown}"
        family_pages[slug] = (
            f"---\ntitle: {json.dumps(heading, ensure_ascii=False)}\n"
            f"sidebar_label: {json.dumps(shown, ensure_ascii=False)}\n"
            f"sidebar_position: {position}\n"
            f"description: {json.dumps(heading + ' — function reference in sdv-py, the SportsDataverse Python package.', ensure_ascii=False)}\n"
            f"{toc}---\n# {heading}\n\n{shared_md}" + "\n".join(blocks[n].rstrip() + "\n" for n in names)
        )
        for n in names:
            anchor = n if autodoc else n.lower()
            fn_slug[anchor] = slug
            rows.setdefault(label, []).append(f"| [{n}]({page}/{slug}.md#{anchor}) | {_summary_line(blocks[n])} |")
    # Every other heading id of the old page (a method, a family section folded into "Other") goes to the page
    # that holds it, unless the overview still has it; ``-returns`` / ``-example`` / ``-see-also`` ids the client
    # strips (docs/src/clientModules/anchorForward.ts).
    on_overview = {i for _, i in _heading_ids(preamble)} | {_github_slug(label) for label in rows}
    for at, hid in _heading_ids(body):
        if hid in on_overview or hid in fn_slug or _SUB_HEADING_SUFFIX.sub("", hid) in fn_slug:
            continue
        holder = next((n for n, (a, b) in spans.items() if a <= at < b), section_of.get(at))
        if holder is not None:
            fn_slug[hid] = next(sl for sl, _, _, ns in pages if holder in ns)
    overview = (
        front.group(0)
        + preamble.rstrip()
        + "\n\n"
        + "\n".join(
            f"## {label}\n\n| Function | Summary |\n|---|---|\n" + "\n".join(r) + "\n" for label, r in rows.items()
        )
    )
    return overview, family_pages, fn_slug


def _split_family_pages(
    out: dict[str, str], prefix: str | None, anchor_map: dict[str, dict[str, str]], ref_dir: str | None = None
) -> dict[str, str]:
    """Split each of ``prefix``'s reference pages over the budget in ``out``, in place.

    ``prefix`` None is the package-level ``reference/`` directory. Returns ``{function: "<page>/<slug>"}``
    for the functions that moved, and records them in ``anchor_map`` under the old page URL."""
    ref_dir = ref_dir or (f"{prefix}/reference/" if prefix else "reference/")
    moved: dict[str, str] = {}
    for rel in [r for r in out if r.startswith(ref_dir) and r.endswith(".md") and "/" not in r[len(ref_dir) :]]:
        split = _family_pages(rel, out[rel], prefix) if len(out[rel].encode()) > _PAGE_MD_BUDGET else None
        if split is None:
            continue
        overview, family_pages, fn_slug = split
        page = rel[len(ref_dir) : -3]
        out[rel] = overview
        meta = yaml.safe_load(_FRONTMATTER.match(overview).group(1)) or {}
        out[f"{rel[:-3]}/_category_.json"] = render_category(
            meta.get("sidebar_label", page), int(meta.get("sidebar_position", 1)), True, link_doc=rel[:-3]
        )
        for slug, text in family_pages.items():
            out[f"{rel[:-3]}/{slug}.md"] = text
        anchor_map[f"/docs/{rel[:-3]}"] = fn_slug
        moved.update({anchor: f"{page}/{slug}" for anchor, slug in fn_slug.items()})
    return moved


# A flat family's shared links, listed once under its reference page's title (reference_page.md.jinja).
_SHARED_SEE_ALSO_HEADER = "**See also** (this API family):"
_SHARED_SEE_ALSO = re.compile(rf"(?m)^{re.escape(_SHARED_SEE_ALSO_HEADER)}\n\n(?:- .*\n)+")
_SEE_ALSO_SECTION = re.compile(r"(?ms)^### See Also \{#[^}\s]+-see-also\}\n\n.*?(?=^#|\Z)")
# A ``See Also`` sibling as the reference block writes it: ``[`fn`](<page>.md#fn)``, ``<page>`` a sibling page.
_SEE_ALSO_FN_LINK = re.compile(r"\[`(\w+)`\]\(([a-z0-9_]+)\.md#(\w+)\)")
_REF_DIR = re.compile(r"^([a-z0-9_]+/reference)/")


def _relink_see_also(out: dict[str, str], anchor_map: dict[str, dict[str, str]]) -> None:
    """Point every ``See Also`` sibling link in ``out`` at the page that now holds its heading, in place.

    The reference block links ``<page>.md#<fn>`` from ``<page>``'s own directory. Once the pages are split, the
    linking block may sit one level down (``site/team.md``) and the target on a family page
    (``core/team.md``): ``anchor_map`` (``{old page URL: {anchor: family slug}}``) names it, as it does for the
    tutorial links :func:`render_notebooks.relinked_pages` rewrites. A target whose heading is on no page
    becomes plain code, so no ``See Also`` row is ever a broken link."""
    ids: dict[str, set[str]] = {}

    def has_heading(rel: str, anchor: str) -> bool:
        if rel not in out:
            return False
        if rel not in ids:
            ids[rel] = {i for _, i in _heading_ids(out[rel])}
        return anchor in ids[rel]

    for rel in sorted(out):
        m = _REF_DIR.match(rel)
        if not rel.endswith(".md") or m is None or "### See Also {#" not in out[rel]:
            continue
        ref_dir, here = m.group(1), posixpath.dirname(rel)

        def relink(link: re.Match, ref_dir: str = ref_dir, here: str = here) -> str:
            fn, page, anchor = link.groups()
            slug = anchor_map.get(f"/docs/{ref_dir}/{page}", {}).get(anchor)
            target = f"{ref_dir}/{page}/{slug}.md" if slug else f"{ref_dir}/{page}.md"
            if not has_heading(target, anchor):
                return f"`{fn}`"
            return f"[`{fn}`]({posixpath.relpath(target, here)}#{anchor})"

        out[rel] = _SEE_ALSO_SECTION.sub(lambda s: _SEE_ALSO_FN_LINK.sub(relink, s.group(0)), out[rel])


# ===========================================================================
# League registry (sub-project 3): one file, written with the docs, that the site reads for the sidebar,
# the home page's league grid and the per-league search indexes.
# ===========================================================================

# Relative to docs/docs, like _ANCHOR_MAP_REL: the file lands at docs/src/data/leagues.json.
_LEAGUES_JSON_REL = "../src/data/leagues.json"
# The two committed changelog pages rendered from the root CHANGELOG.md by tools/hooks/sync_docs_changelog.py
# (the pre-commit hook stays the fast path when only CHANGELOG.md changes); relative to docs/docs. The third,
# changelog-unreleased.md, is gitignored and rendered from changelog.d/ by docs-deploy.yml, so it is not here.
_CHANGELOG_PAGES_REL = "../src/pages/"
_SPORTS = (
    ("football", "Football"),
    ("basketball", "Basketball"),
    ("hockey", "Hockey"),
    ("baseball", "Baseball"),
    ("soccer", "Soccer"),
    ("other", "More sports & sources"),
)

# The sidebar sub-group of a league inside its sport (docs/sidebars.ts nests them, collapsed, after the
# headline leagues, which have no group). Built from the home lists, so a new HockeyTech, European or
# international basketball league lands in its group with no edit here.
_LEAGUE_GROUPS: dict[str, str] = {
    **dict.fromkeys(("ufl", "xfl", "cfl"), "Spring & Canadian"),
    **dict.fromkeys(("nbasl_lv", "nbasl_ut", "nbasl_ca", "nbasl_sac", "nbasl_orl", "nbasl_gs"), "NBA Summer League"),
    **dict.fromkeys(("nbl", "fiba", "olympics_mbk", "olympics_wbk"), "International (ESPN)"),
    **dict.fromkeys(("euroleague", *_BASKETBALL_HOMES), "International leagues"),
    **dict.fromkeys(("mch", "wch"), "College hockey"),
    **dict.fromkeys(_HOCKEYTECH_MODULE_LEAGUES, "Minor & junior (HockeyTech)"),
    **dict.fromkeys(("sihf", *_EURO_HOCKEY_HOMES), "Europe"),
    **dict.fromkeys(("college_baseball", "college_softball"), "College baseball & softball"),
    **dict.fromkeys(
        ("epl", "laliga", "bundesliga", "seriea", "ligue1", "mls", "ligamx", "ucl", "uel", "nwsl", "wwc", "wc"),
        "Leagues",
    ),
    "cricket": "Cricket",
    "lacrosse": "Lacrosse",
    "golf": "Golf",
    "f1": "Motorsport",
    "odds": "Betting & prediction markets",
    **dict.fromkeys(("cbs", "fox", "yahoo", "espn_content", "espn_fantasy", "thesportsdb"), "Cross-sport providers"),
}
# Sport of a documented league that leagues.yaml does not list (releases-only or hand-written modules).
_EXTRA_LEAGUE_SPORT = {
    "pwhl": "hockey",
    **{lg: "hockey" for lg in _HOCKEYTECH_MODULE_LEAGUES},
    # A nested home's sport is its container (``hockey.liiga`` -> hockey).
    **{home: mod.split(".")[0] for home, mod in _NESTED_HOMES.items()},
}
# Labels for prefixes that are not a league's own name; every other prefix is upper-cased (nfl -> NFL), so a
# bare code a reader cannot expand (MBB, MCH, WC) is spelled out here.
_LEAGUE_LABELS = {
    "cfb": "College football",
    "mbb": "Men's college basketball",
    "wbb": "Women's college basketball",
    "mch": "Men's college hockey",
    "wch": "Women's college hockey",
    "ucl": "UEFA Champions League",
    "uel": "UEFA Europa League",
    "wc": "FIFA World Cup",
    "wwc": "FIFA Women's World Cup",
    "bundesliga": "Bundesliga",
    "cbs": "CBS Sports",
    "college_baseball": "College baseball",
    "college_softball": "College softball",
    "cricket": "Cricket",
    "golf": "Golf",
    "lacrosse": "Lacrosse",
    "fox": "Fox Sports",
    "laliga": "LaLiga",
    "ligamx": "Liga MX",
    "ligue1": "Ligue 1",
    "nbagl": "NBA G League",
    "olympics_mbk": "Olympics men's basketball",
    "olympics_wbk": "Olympics women's basketball",
    "nbasl_lv": "NBA Summer League (Las Vegas)",
    "nbasl_ut": "NBA Summer League (Utah)",
    "nbasl_ca": "NBA Summer League (California)",
    "nbasl_sac": "NBA Summer League (Sacramento)",
    "nbasl_orl": "NBA Summer League (Orlando)",
    "nbasl_gs": "NBA Summer League (Golden State)",
    "odds": "Betting odds",
    "euroleague": "EuroLeague",
    "f1": "Formula 1",
    "espn_content": "ESPN content (news)",
    "espn_fantasy": "ESPN Fantasy",
    "thesportsdb": "TheSportsDB",
    "sihf": "SIHF (Swiss hockey)",
    "icehl": "ICE Hockey League",
    "metal": "Metal Ligaen",
    "elh": "Czech Extraliga",
    "liiga": "Liiga",
    "ha": "HockeyAllsvenskan",
    "nl": "National League",
    "magnus": "Ligue Magnus",
    "genius": "Genius Sports LiveStats",
    "atrium": "Sportradar Atrium",
    "nbl_au": "NBL Australia (Rosetta)",
    "fiba_hub": "FIBA (digital API and game pages)",
    "scb": "BBL / DBBL (SCB)",
    "lba": "Lega Basket Serie A",
    "wjbl": "W League (Japan)",
    "bleague": "B.LEAGUE",
    "bnxt": "BNXT League",
    "plg": "P. LEAGUE+",
    "dbl": "Basketligaen",
    "aba": "ABA League",
    "feb": "Spanish FEB",
    "ibba": "Israeli Premier League",
    "seriea": "Serie A",
    "soccer": "Soccer (all)",
    "yahoo": "Yahoo Sports",
}


def render_leagues_json() -> str:
    """``{"sports": [{key, label, leagues: [{prefix, label, group?}]}]}`` for every documented league, in
    :func:`_doc_leagues` order within each sport. A sport leagues.yaml names but :data:`_SPORTS` does not
    (cricket) is "other"; so is a league with no sport at all (odds, cbs, yahoo)."""
    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    sport_of = {lg.prefix: lg.sport for lg in cfg.leagues} | _EXTRA_LEAGUE_SPORT
    keys = {key for key, _ in _SPORTS}
    leagues: dict[str, list[dict[str, str]]] = {key: [] for key in keys}
    for prefix in _doc_leagues():
        sport = sport_of.get(prefix, "other")
        entry = {"prefix": prefix, "label": _doc_display_name(prefix)}
        if prefix in _LEAGUE_GROUPS:
            entry["group"] = _LEAGUE_GROUPS[prefix]
        leagues[sport if sport in keys else "other"].append(entry)
    sports = [{"key": key, "label": label, "leagues": leagues[key]} for key, label in _SPORTS if leagues[key]]
    return json.dumps({"sports": sports}, indent=2)


# intro.md is a hand-authored conceptual page EXCEPT for one table. The generator
# owns the span between these markers and rewrites it in place, so the "Supported
# leagues and data sources" table is drift-gated like every other generated page
# while the surrounding prose stays hand-written.
_INTRO_MARKERS = (
    "<!-- BEGIN generated: leagues-and-sources -->",
    "<!-- END generated: leagues-and-sources -->",
)


# ``sportsdataverse/discover.py`` (hand-written) indexes the package by league; the generator owns its
# ``_LEAGUES`` table, written from the same registry as leagues.json, so ``function_count()`` counts every
# documented league without the package importing ``tools/`` at runtime.
_DISCOVER_REL = "../../sportsdataverse/discover.py"
_DISCOVER_MARKERS = ("# BEGIN generated: league homes", "# END generated: league homes")


def render_discover_leagues() -> str:
    """The ``_LEAGUES`` literal for ``discover.py``: ``{prefix: module path under sportsdataverse}`` for
    every documented league, in ``leagues.json`` order (``"del": "hockey.del_"``, ``"epl": "soccer.epl"``)."""
    lines = ["_LEAGUES: Dict[str, str] = {"]
    for sport in json.loads(render_leagues_json())["sports"]:
        lines += [f'    "{lg["prefix"]}": "{_league_module(lg["prefix"])}",' for lg in sport["leagues"]]
    return "\n".join([*lines, "}"])


def _patch_between_markers(text: str, begin: str, end: str, body: str) -> str:
    """``text`` with everything between ``begin`` and ``end`` replaced by ``body``.

    Raises ``SystemExit`` naming the marker when it is absent, rather than silently
    appending -- a lost marker must fail the build, not drop the generated table."""
    i, j = text.find(begin), text.find(end)
    if i < 0 or j < 0 or j < i:
        missing = begin if i < 0 else end
        raise SystemExit(f"codegen: a generated span is missing the marker {missing}")
    return text[: i + len(begin)] + "\n" + body.rstrip() + "\n" + text[j:]


def _sidebar_order() -> list[tuple[str, str, str | None]]:
    """``[(sport_label, prefix, group)]`` in the order the sidebar lists them: sport by sport as in
    ``leagues.json``, each sport's ungrouped headline leagues first, then each group (in the order the
    registry first names it) -- the same walk ``sportItems()`` in ``docs/sidebars.ts`` makes."""
    out: list[tuple[str, str, str | None]] = []
    for sport in json.loads(render_leagues_json())["sports"]:
        groups: dict[str, list[str]] = {}
        for lg in sport["leagues"]:
            if "group" in lg:
                groups.setdefault(lg["group"], []).append(lg["prefix"])
            else:
                out.append((sport["label"], lg["prefix"], None))
        out += [(sport["label"], p, g) for g, members in groups.items() for p in members]
    return out


def _intro_sources_cell(rows: list[dict]) -> str:
    """The Data-sources cell: ``label (count)`` per provider. A league with ONE provider spells out its
    APIs instead (``ESPN (112): site API (v2) 24, core API (v2) 82, ...``), so the many ESPN-only leagues
    say what they carry rather than repeating one bare count."""
    if len(rows) == 1 and len(rows[0]["entries"]) > 1:
        r = rows[0]
        prefix = f"{r['label']} "
        parts = [
            f"{e['label'][len(prefix) :] if e['label'].startswith(prefix) else e['label']} {e['count']}"
            for e in r["entries"]
        ]
        return f"{r['label']} ({r['count']}): " + ", ".join(parts)
    return ", ".join(f"{r['label']} ({r['count']})" for r in rows)


def render_intro_sources_table(autodoc_by_scope: dict[str | None, list[str]]) -> str:
    """``| Sport | League | Module | Data sources |`` for every documented league, in sidebar order.

    The Data-sources cell lists each provider present in that league with its
    function count, in ``sources.yaml`` registry order -- the same rows the league
    index's own table shows, so the two can never disagree."""
    lines = ["| Sport | League | Module | Data sources |", "|---|---|---|---|"]
    for sport, prefix, group in _sidebar_order():
        rows = _league_source_rows(prefix, autodoc_names=autodoc_by_scope.get(prefix) or [])
        if not rows:
            continue
        where = f"{sport} ({group})" if group else sport
        module = _home_module(prefix)
        lines.append(
            f"| {where} | [{_doc_display_name(prefix)}]({prefix}/) | `{module}` | {_intro_sources_cell(rows)} |"
        )
    return "\n".join(lines)


# Relative to docs/docs, like _LEAGUES_JSON_REL: the home page's Data sources strip reads it.
_PROVIDERS_JSON_REL = "../src/data/providers.json"


def render_providers_json(autodoc_by_scope: dict[str | None, list[str]]) -> str:
    """``{"total": n, "sports": [{label, providers: [{key, label, href, featured?}]}]}``: every provider the
    intro sources table names, under each Sport it serves there, in ``sources.yaml`` registry order.
    ``featured`` is the registry flag the home page shows; the rest sit behind its "+N more" link."""
    from tools.codegen import sources

    entries = {e.key: e for e in sources.providers()}
    by_sport: dict[str, set[str]] = {}
    for sport, prefix, _group in _sidebar_order():
        for r in _league_source_rows(prefix, autodoc_names=autodoc_by_scope.get(prefix) or []):
            by_sport.setdefault(sport, set()).add(r["key"])
    seen = set().union(*by_sport.values())
    missing = sorted(k for k, e in entries.items() if e.featured and k not in seen)
    if missing:
        raise SystemExit(f"codegen: featured providers serve no documented league: {missing}")
    sports = [
        {
            "label": sport,
            "providers": [
                {"key": e.key, "label": e.label, "href": e.home} | ({"featured": True} if e.featured else {})
                for e in entries.values()
                if e.key in keys
            ],
        }
        for sport, keys in by_sport.items()
    ]
    return json.dumps({"total": len(seen), "sports": sports}, indent=2)


def _render_docs_all() -> dict[str, str]:
    """{relpath: content} for the full generated docs staging tree.

    Keys are relative to ``docs/docs``; :data:`_ANCHOR_MAP_REL` points outside it, at ``docs/static``."""
    out: dict[str, str] = {}
    anchor_map: dict[str, dict[str, str]] = {}
    autodoc_by_scope: dict[str | None, list[str]] = {}
    preserved = _preserved_docs_corpus()
    for i, prefix in enumerate(_doc_leagues()):
        apis = _apis_for(prefix)
        loaders = _loader_doc_views(prefix)
        out[f"{prefix}/_category_.json"] = render_category(_doc_display_name(prefix), 10 + i, True)
        # Sidebar order within a league's Reference category: Loaders first (1),
        # then native/flat APIs (NHL/MLB API; 10+), then ESPN APIs (site/web/core;
        # 20+). _apis_for returns ESPN first then flat, so assign position by kind
        # rather than by iteration order.
        espn_n = flat_n = 0
        for a in apis:
            if a["kind"] == "espn":
                pos = 20 + espn_n
                espn_n += 1
            else:
                pos = 10 + flat_n
                flat_n += 1
            out[f"{prefix}/reference/{a['slug']}.md"] = render_reference_page(prefix, a["name"], pos)
        if loaders:
            out[f"{prefix}/reference/loaders.md"] = render_loaders_page(prefix, 1)
        # Autodoc page for hand-written functions not covered by the generated
        # endpoint/loader pages above. "Already documented" is judged against the
        # other rendered pages for THIS league only (everything emitted so far
        # under `{prefix}/`), never against the autodoc page itself -- avoids
        # circularity and matches the coverage gate's per-league corpus
        # (`_docs_corpus(league)` = `docs/docs/{league}/**` only). Conceptual pages
        # outside the league dir are deliberately NOT consulted here so the autodoc
        # set stays in lockstep with what `--coverage` counts as missing.
        # Compute autodoc names from the reference-pages corpus (index excluded) so
        # the function count is available for the index table link.  The index
        # contains only table links, not function names, so excluding it from this
        # corpus does not change which names are "already documented".
        ref_corpus = "\n".join(c for rel, c in out.items() if rel.startswith(f"{prefix}/") and rel.endswith(".md"))
        autodoc_names_list = _autodoc_names(prefix, ref_corpus)
        # Kept for intro.md's table below: it must count the SAME hand-written names this
        # league's own index counts, or the two pages report different totals.
        autodoc_by_scope[prefix] = autodoc_names_list
        # {slug: content} for this league's reference pages (already in `out`), used
        # to anchor each Python function in the parity table to its doc page.
        ref_prefix = f"{prefix}/reference/"
        ref_pages = {
            rel[len(ref_prefix) : -3]: c for rel, c in out.items() if rel.startswith(ref_prefix) and rel.endswith(".md")
        }
        # Compute the autodoc page against the reference-pages corpus only -- the
        # SAME corpus as autodoc_names_list above -- NOT the index. The index now
        # carries the Python<->R parity table, which mentions autodoc function names;
        # including it here would make render_autodoc_page consider those functions
        # "already documented" and drop them from additional.md, breaking the parity
        # links that point at additional#<fn>. Excluding the index keeps the autodoc
        # page in lockstep with autodoc_names_list (the index has no function-name
        # headers of its own, so this doesn't lose any real documentation signal).
        # Rendered before the index so the family split below covers it and the
        # parity table can link each function's family page.
        autodoc = render_autodoc_page(prefix, ref_corpus)
        if autodoc is not None:
            out[f"{prefix}/reference/{_AUTODOC_PAGE}"] = autodoc
        moved = _split_family_pages(out, prefix, anchor_map)
        highlights_count = len(_highlighted_names(prefix, autodoc_names_list))
        remaining_count = len(autodoc_names_list) - highlights_count
        out[f"{prefix}/index.md"] = render_league_index(
            prefix,
            has_additional=bool(remaining_count),
            additional_count=remaining_count,
            has_highlights=bool(highlights_count),
            highlights_count=highlights_count,
            r_parity=_r_parity_rows(prefix, ref_pages, autodoc_names_list, moved),
            r_pkg=_R_PARITY_PACKAGE.get(prefix),
            source_rows=_league_source_rows(prefix, autodoc_names=autodoc_names_list, moved=moved),
            category_rows=_league_category_rows(prefix, autodoc_names_list, moved),
        )
        if apis or loaders or autodoc is not None:
            out[f"{prefix}/reference/_category_.json"] = render_category("Reference", 1, True)
    for scope in _SUBPACKAGE_HOMES:
        # Nothing else documents a subpackage, so its page holds every in-scope name.
        autodoc_by_scope[scope] = _autodoc_names(scope, "")
        page = render_autodoc_page(scope, "")
        if page is not None:
            out[f"{_SUBPACKAGE_DOCS_DIR}/{scope}.md"] = page
    _split_family_pages(out, None, anchor_map, ref_dir=f"{_SUBPACKAGE_DOCS_DIR}/")
    out["reference/parameters.md"] = render_parameters_page()
    # Package-level (global) autodoc page for hand-written package-level helpers
    # not found anywhere in the corpus: every rendered .md plus the preserved
    # conceptual pages, minus the global autodoc page itself.
    global_corpus = "\n".join(c for rel, c in out.items() if rel.endswith(".md")) + "\n" + preserved
    global_autodoc = render_autodoc_page(None, global_corpus)
    if global_autodoc is not None:
        out[f"reference/{_AUTODOC_GLOBAL_PAGE}"] = global_autodoc
    _split_family_pages(out, None, anchor_map)
    _relink_see_also(out, anchor_map)
    out[_ANCHOR_MAP_REL] = json.dumps(anchor_map, indent=1, sort_keys=True)
    # The tutorial pages (rendered by render_notebooks.py) deep-link functions; relink them against THIS
    # anchor map, so a function the splitter just moved never strands a link and --check covers them.
    out.update(render_notebooks.relinked_pages(anchor_map))
    out[_LEAGUES_JSON_REL] = render_leagues_json()
    try:
        from tools.hooks import sync_docs_changelog

        pages = sync_docs_changelog.render((ROOT / "CHANGELOG.md").read_text(encoding="utf-8"))
    except ValueError as e:  # an unrecognized CHANGELOG.md heading: name it, no traceback
        raise SystemExit(f"codegen: cannot render the docs changelog pages: {e}") from None
    out.update({_CHANGELOG_PAGES_REL + name: content for name, content in pages.items()})
    pkgs = render_packages_page()
    if pkgs is not None:
        out["packages.mdx"] = pkgs
    discover = DOCS / _DISCOVER_REL
    if discover.exists():
        out[_DISCOVER_REL] = _patch_between_markers(
            discover.read_text(encoding="utf-8"), *_DISCOVER_MARKERS, render_discover_leagues()
        )
    intro = DOCS / "intro.md"
    if intro.exists():
        out["intro.md"] = _patch_between_markers(
            intro.read_text(encoding="utf-8"),
            *_INTRO_MARKERS,
            render_intro_sources_table(autodoc_by_scope),
        )
    out[_PROVIDERS_JSON_REL] = render_providers_json(autodoc_by_scope)
    # Normalize every file to exactly one trailing newline so the generic
    # end-of-file-fixer / trailing-whitespace pre-commit hooks are a no-op and
    # never fight this drift gate (template whitespace control leaves some pages
    # with a double trailing newline).
    return {rel: content.rstrip() + "\n" for rel, content in out.items()}


# Top-level docs/docs dirs written by hand (tutorials by the notebook refresh); any other dir must be generated.
_HAND_AUTHORED_DOCS_DIRS = ("architecture", "guides", "parsers", "tutorials")


def _generated_docs_roots() -> set[str]:
    """Top-level docs/docs subdirs the generator fully owns (and may clobber): every
    documented league dir + the shared ``reference/`` dir. Conceptual top-level pages
    (intro.md, quality-of-life.md, architecture/, parsers/) are NOT here and survive."""
    return set(_doc_leagues()) | {_DOCS_REFERENCE_DIR}


def build_docs() -> list[Path]:
    """Regenerate the per-league reference subtree into the live Docusaurus tree
    (docs/docs/). Full-clobbers each generated root (league dirs + reference/) and
    rewrites it from metadata; conceptual top-level pages are left untouched."""
    rendered = _render_docs_all()
    for root in _generated_docs_roots():
        d = DOCS / root
        if d.exists():
            shutil.rmtree(d)
    written = []
    for rel, content in rendered.items():
        dest = DOCS / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(content, encoding="utf-8", newline="\n")
        written.append(dest)
    return sorted(written)


# Maintainer-only content that must never reach a public page: it reaches the site through docstrings,
# endpoint-YAML notes and column descriptions, and each pattern below once did. ``tools/models/<...>.py`` fitting
# scripts are NOT listed: model docstrings and the model-lineage page cite them as provenance.
_INTERNAL_LEAK_PATTERNS: dict[str, re.Pattern[str]] = {
    "agent-persona comment": re.compile(r"\bponytail:"),
    "private repository": re.compile(r"(?i)sdv[-_]internal[-_]refs|claude[-_ ]?cowork"),
    "working-note path": re.compile(r"(?<![\w/.-])dev/[\w./-]+\.md\b"),
    "plan task id": re.compile(r"\bTask\s+\d+[a-z]?\.\d+"),
    "plan phase id": re.compile(r"\bPhase \d+[a-z]\b|\bPLAN-phase"),
    "review rule id": re.compile(r"\b[A-Z]-[A-Z]{1,2}\d+\b"),
    "Scala file:line": re.compile(r"\.scala\s*:\d"),
    "local path": re.compile(r"\b[A-Za-z]:[/\\]Users[/\\]"),
}
# Executed notebooks are rendered by the tutorials refresh, not by this generator.
_LEAK_EXEMPT_DIRS = ("tutorials",)


def _internal_leaks(pages: dict[str, str] | None = None) -> list[str]:
    """``["<page>:<line>: <kind>: <text>"]`` for every maintainer-only reference on a public docs page.

    Args:
        pages: ``{relpath: markdown}`` to scan. Defaults to every ``docs/docs/**/*.md`` on disk outside
            :data:`_LEAK_EXEMPT_DIRS`; ``--check`` scans the disk only after the drift gate has proved
            it equal to a fresh render.
    """
    if pages is None:
        pages = {
            f.relative_to(DOCS).as_posix(): f.read_text(encoding="utf-8")
            for f in sorted(DOCS.rglob("*.md*"))
            if f.suffix in (".md", ".mdx") and f.relative_to(DOCS).parts[0] not in _LEAK_EXEMPT_DIRS
        }
        # The changelog pages publish too, and the fragments fold into them (A-34).
        for sub in ("docs/src/pages", "changelog.d"):
            for f in sorted((ROOT / sub).glob("*.md*")):
                if f.suffix in (".md", ".mdx"):
                    pages[f.relative_to(ROOT).as_posix()] = f.read_text(encoding="utf-8")
    hits = []
    for rel, text in pages.items():
        for kind, pat in _INTERNAL_LEAK_PATTERNS.items():
            for m in pat.finditer(text):
                line = text.count("\n", 0, m.start()) + 1
                hits.append(f"{rel}:{line}: {kind}: {text.splitlines()[line - 1].strip()[:120]}")
    return sorted(hits)


def _docs_stale(rendered: dict[str, str] | None = None) -> list[str]:
    """Live docs/docs generated files that differ from a fresh render. Orphan-checks
    ONLY the fully-generated roots (league dirs + reference/) so preserved conceptual
    pages outside them are never flagged.

    Args:
        rendered: An already-rendered docs corpus to compare against. Defaults to
            ``None``, which renders one. Rendering the docs tree is the single most
            expensive operation in the test suite, and callers that already hold a
            corpus (see ``tests/codegen/conftest.py``) can pass it instead of paying
            for an identical second render.
    """
    rendered = _render_docs_all() if rendered is None else rendered
    stale = []
    for rel, content in rendered.items():
        f = DOCS / rel
        if _differs(f, content):
            stale.append(rel)
    for root in _generated_docs_roots():
        d = DOCS / root
        if not d.exists():
            continue
        for f in d.rglob("*"):
            if f.is_file() and f.relative_to(DOCS).as_posix() not in rendered:
                stale.append(f"{f.relative_to(DOCS).as_posix()} (orphan)")
    # A league dropped from leagues.yaml leaves its directory behind, served and outside every root (A-35).
    owned = _generated_docs_roots() | set(_HAND_AUTHORED_DOCS_DIRS)
    for d in DOCS.iterdir() if DOCS.exists() else ():
        if d.is_dir() and d.name not in owned:
            stale.append(f"{d.name}/ (neither generated nor hand-authored)")
    return sorted(stale)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="generate.py")
    ap.add_argument("--check", action="store_true", help="fail if any generated file is stale")
    ap.add_argument(
        "--audit-releases",
        action="store_true",
        help="compare releases.yaml against the live sportsdataverse-data release list (network)",
    )
    ap.add_argument(
        "--loader-schemas",
        action="store_true",
        help="re-introspect release parquet footers -> schemas/loader_schemas.yaml (network)",
    )
    ap.add_argument(
        "--schemas",
        action="store_true",
        help="introspect parsers against captured fixtures -> per-league return schemas (offline)",
    )
    ap.add_argument(
        "--autodoc-schemas",
        action="store_true",
        help="call autodoc DataFrame functions live -> schemas/autodoc Returns col tables (network)",
    )
    ap.add_argument(
        "--docs",
        action="store_true",
        help="regenerate the per-league reference subtree into docs/docs/ and exit",
    )
    ap.add_argument(
        "--coverage",
        action="store_true",
        help="report user-facing functions that never reach the rendered docs (offline; report-only)",
    )
    ap.add_argument("--parsed-and-docs", action="store_true", help=argparse.SUPPRESS)
    args = ap.parse_args(argv)
    if args.parsed_and_docs:
        p, d = len(build_parsed_live()), len(build_docs())
        print(f"codegen: wrote {p} parsed modules + {d} doc files")
        return 0
    if args.coverage:
        return coverage_report()
    if args.autodoc_schemas:
        return refresh_autodoc_schemas()
    if args.schemas:
        return refresh_return_schemas()
    if args.loader_schemas:
        return refresh_loader_schemas()
    if args.audit_releases:
        return audit_releases()
    if args.docs:
        d = len(build_docs())
        print(f"codegen --docs: wrote {d} doc files to {DOCS}")
        return 0
    if args.check:
        rc = 0
        live = _live_stale()
        if live:
            print("codegen --check: stale live files:", ", ".join(sorted(live)), file=sys.stderr)
            rc = 1
        parsed = _parsed_stale()
        if parsed:
            print("codegen --check: stale parsed files:", ", ".join(sorted(parsed)), file=sys.stderr)
            rc = 1
        flat = _flat_stale()
        if flat:
            print("codegen --check: stale flat-API files:", ", ".join(sorted(flat)), file=sys.stderr)
            rc = 1
        loaders = _loaders_stale()
        if loaders:
            print("codegen --check: stale loader files:", ", ".join(sorted(loaders)), file=sys.stderr)
            rc = 1
        docs = _docs_stale()
        if docs:
            print("codegen --check: stale doc files:", ", ".join(sorted(docs)), file=sys.stderr)
            rc = 1
        unscoped = _unscoped_subpackages()
        if unscoped:
            print(
                "codegen --check: subpackages outside the coverage gates (add each to _COVERAGE_LEAGUES or"
                " _COVERAGE_EXEMPT_SUBPACKAGES):",
                ", ".join(unscoped),
                file=sys.stderr,
            )
            rc = 1
        gaps = _coverage_gaps()
        if gaps:
            missing_names = [name for _label, names in gaps for name in names]
            print(
                "codegen --check: undocumented user-facing functions:",
                ", ".join(missing_names),
                file=sys.stderr,
            )
            rc = 1
        src_gaps = _source_gaps()
        if src_gaps:
            print(
                "codegen --check: public functions with no single source:",
                "; ".join(f"{label}.{name}: {why}" for label, name, why in src_gaps),
                file=sys.stderr,
            )
            rc = 1
        leaks = _internal_leaks()
        if leaks:
            print(
                f"codegen --check: {len(leaks)} maintainer-only references on public docs pages:",
                *leaks[:50],
                sep="\n  ",
                file=sys.stderr,
            )
            rc = 1
        ret_gaps = _returns_gaps()
        if ret_gaps:
            print(
                "codegen --check: public functions with no documented return:",
                ", ".join(f"{label}.{name}" for label, name in ret_gaps),
                file=sys.stderr,
            )
            rc = 1
        if rc == 0:
            print("codegen --check: all generated files current")
        return rc
    n = len(build_live())
    f = len(build_flat_live())
    ldr = len(build_loaders_live())
    print(f"codegen: wrote {n} live + {f} flat-API + {ldr} loader modules", flush=True)
    # The parsed aliases and the docs read the package's live signatures and docstrings, and this
    # process imported the package (and cached what it read) before the stages above rewrote it.
    # Rendering them here took a second run to converge (A-L10); a fresh interpreter reads what
    # was just written.
    subprocess.run([sys.executable, str(Path(__file__).resolve()), "--parsed-and-docs"], check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
