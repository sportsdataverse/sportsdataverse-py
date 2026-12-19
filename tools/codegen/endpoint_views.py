"""Resolve endpoint metadata before building Python or documentation templates.

The generator supplies resolved ESPN names and flat API reservations. Resolution requires
no generated modules, template engine, schema files or network access.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Sequence

from tools.codegen import spec

# Release named in every generated loader deprecation. Per sportsdataverse
# ._deprecation policy a deprecated API survives >= 2 minor releases. It said 0.1.0
# while 0.1.x shipped with the shims still in place; 0.2.0 is the release that carries
# the re-dated warning, so 0.4.0 is the first release that may drop them.
# tests/test_deprecation.py fails if this falls behind the package version again.
LOADER_DEPRECATION_REMOVED_IN = "0.4.0"


@dataclasses.dataclass(frozen=True)
class ResolvedEndpoint:
    """The shared inputs to an endpoint wrapper, its reference page and the docs index."""

    ep: spec.Endpoint
    fn_name: str
    host_url: str
    doc_extras: dict | None
    api_name: str = ""
    schema_league: str | None = None
    renamed_from: str | None = None
    deprecation: dict | None = None
    league_deprecation: str | None = None
    see_also_fns: tuple[tuple[str, str], ...] = ()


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


def resolve_name(prefix: str, short: str, reserved: set, qualifier: str) -> str:
    """Clean ``{prefix}_{short}`` unless reserved, else ``{prefix}_{qualifier}_{short}``."""
    clean = f"{prefix}_{short}"
    if clean not in reserved:
        return clean
    return f"{prefix}_{qualifier}_{short}"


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


def with_league_defaults(ep: spec.Endpoint, prefix: str) -> spec.Endpoint:
    """``ep`` with this league's ``league_defaults`` swapped into its query- and path-param defaults."""
    defaults = ep.league_defaults.get(prefix)
    if not defaults:
        return ep

    def swap(params: list[spec.Param]) -> list[spec.Param]:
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


def link_espn_endpoints(league: spec.League, pending: Sequence[ResolvedEndpoint]) -> list[ResolvedEndpoint]:
    """Link siblings and replacements once all names and deprecations are known."""
    views: list[ResolvedEndpoint] = []
    by_short = {v.ep.short: v.fn_name for v in pending}
    dead = {v.fn_name: league.deprecated_apis[v.api_name] for v in pending if v.api_name in league.deprecated_apis}
    bad = {v.fn_name for v in pending if v.ep.deprecated or v.fn_name in dead}
    for item in pending:
        league_note = league.deprecated_apis.get(item.api_name)
        deprecation, doc_extras = _deprecation(item.ep, by_short, item.doc_extras, league_note, dead)
        warning = None
        if league_note:
            warning = (
                f"`{item.fn_name}` warns when called and is removed in {LOADER_DEPRECATION_REMOVED_IN}. " + league_note
            )
        views.append(
            dataclasses.replace(
                item,
                doc_extras=doc_extras,
                deprecation=deprecation,
                league_deprecation=warning,
                see_also_fns=_see_also_fns(item.ep, deprecation, by_short, bad),
            )
        )
    return views


def resolve_flat(api: spec.FlatApi, reserved: set[str]) -> list[ResolvedEndpoint]:
    """Resolve collisions before looking up replacements for deprecated flat endpoints."""
    views: list[ResolvedEndpoint] = []
    used: set[str] = set()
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
        views.append(ResolvedEndpoint(ep, fn_name, ep.host or api.host, doc_extras, deprecation=deprecation))
    return views
