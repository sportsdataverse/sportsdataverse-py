"""Turn validated endpoint specs into wrapper docstrings and reference-page fields."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass

from tools.codegen import spec
from tools.codegen.autodoc import VOCAB_RAISES as _VOCAB_RAISES
from tools.codegen.autodoc import _merge_raises, _normalize_rst


def _returns_dict(schema_doc: dict) -> bool:
    """True when a ``kind: frames`` schema describes a returned dict of frames. A schema
    with ``frames_by`` (one table per value of a REQUEST parameter) is ONE DataFrame."""
    return schema_doc.get("kind") == "frames" and not schema_doc.get("frames_by")


# The ``follow_links`` argument of a wrapper whose list ESPN answers with links only.
FOLLOW_LINKS_DOC = (
    "ESPN answers this list with links only. Pass True to fetch what each link points to and return its "
    "fields as columns beside the link: one more request per row, ten at a time."
)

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
        "sportsdataverse.racing.nascar_runtime",
        "sportsdataverse.racing.indycar_runtime",
        "sportsdataverse.racing.motogp_runtime",
        "sportsdataverse.mma.ufc_runtime",
        "sportsdataverse.boxing.boxerbook_runtime",
        "sportsdataverse.boxing.open_boxing_runtime",
        "sportsdataverse.rugby.world_rugby_runtime",
        "sportsdataverse.rugby_league.nrl_runtime",
        "sportsdataverse.providers.champion_data.champion_data_runtime",
        "sportsdataverse.australian_football.afl_runtime",
        "sportsdataverse.australian_football.squiggle_runtime",
        "sportsdataverse.volleyball.fivb_runtime",
        "sportsdataverse.providers.ncaa_gql.ncaa_gql_runtime",
        "sportsdataverse.golf.lpga_runtime",
        "sportsdataverse.golf.dpworld_runtime",
        "sportsdataverse.tennis.wta_runtime",
        "sportsdataverse.basketball.unrivaled.unrivaled_runtime",
        "sportsdataverse.baseball.wpbl.wpbl_runtime",
        "sportsdataverse.lacrosse.nll_runtime",
        "sportsdataverse.golf.wagr_runtime",
        "sportsdataverse.golf.let_runtime",
        "sportsdataverse.cricket.cricsheet_runtime",
        "sportsdataverse.f1.openf1_runtime",
        "sportsdataverse.sumo.sumo_runtime",
        "sportsdataverse.ultimate.ufa_runtime",
        "sportsdataverse.providers.myfantasyleague.mfl_runtime",
        "sportsdataverse.providers.fleaflicker.fleaflicker_runtime",
        "sportsdataverse.volleyball.lovb_runtime",
        "sportsdataverse.volleyball.mlv_runtime",
        "sportsdataverse.baseball.ausl.ausl_runtime",
        "sportsdataverse.aquatics.world_aquatics_runtime",
        "sportsdataverse.basketball.feb.feb_runtime",
        "sportsdataverse.basketball.scb.scb_runtime",
        "sportsdataverse.basketball.lba.lba_runtime",
        "sportsdataverse.basketball.acb.acb_runtime",
        "sportsdataverse.basketball.ibba.ibba_runtime",
        "sportsdataverse.basketball.ibba.ibba_segev_runtime",
        "sportsdataverse.basketball.kls.kls_runtime",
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
        "sportsdataverse.basketball.cibacopa.cibacopa_runtime",
        "sportsdataverse.basketball.plk.plk_runtime",
        "sportsdataverse.basketball.hunbasket.hunbasket_runtime",
        "sportsdataverse.basketball.proa.proa_runtime",
        "sportsdataverse.basketball.lnp.lnp_runtime",
        "sportsdataverse.basketball.laliganacional.laliganacional_runtime",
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
        "sportsdataverse.nfl.nfl_ngs_trends_runtime",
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
# (aliases a YAML ``raises:`` line may already use for the error, line to add)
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
                previous = best[end]
                if head is not None and word in _SLUG_WORDS and (previous is None or len(head) + 1 < len(previous)):
                    best[end] = [*head, word]
        return best[-1] or [part]

    words = [w for part in re.split(r"[_\-\s]+", slug.lower()) if part for w in split(part)]
    text = " ".join(w.upper() if w in _SLUG_ACRONYMS else w for w in words)
    return text[:1].upper() + text[1:]


def endpoint_spec_summary(ep: spec.Endpoint, doc_extras: dict | None = None) -> str:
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


@dataclass(frozen=True)
class EndpointDocs:
    """Defer league loading until a note needs its sport checked."""

    known_sports: Callable[[], frozenset[str]]

    def note_for_sport(self, note: str | dict, sport: str) -> str | None:
        """The text of one docstring note as the wrapper for ``sport`` shows it, or None to leave it out.

        A note is a string, shown for every league, or ``{text, sports}``, shown only for the leagues
        of those ESPN sports, so a caveat about one sport stays out of every other sport's docstring.
        :func:`spec._docstring` checked the note's shape at load; a sport no league has (a typo) is refused
        here, since it would hide the note from every league.
        """
        if isinstance(note, str):
            return note
        unknown = sorted(set(note["sports"]) - self.known_sports())
        if unknown:
            raise spec.SpecError(f"a docstring note names sports no league in leagues.yaml has: {unknown}")
        return note["text"] if sport in note["sports"] else None

    def build_docstring(
        self,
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
        links_only: bool = False,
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
        lines = [endpoint_spec_summary(ep, extras), ""]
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
        if links_only:
            lines.append(f"    follow_links: {FOLLOW_LINKS_DOC}")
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
                    f"{r} Also raised before any request when {' or '.join(checks)}."
                    if r.startswith("ValueError:")
                    else r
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
        notes = [n for n in (self.note_for_sport(n, sport) for n in extras.get("notes") or []) if n]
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
