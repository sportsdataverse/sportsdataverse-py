"""Replay endpoint examples using the same URL transforms as generated wrappers."""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from typing import Any, SupportsInt, cast
from urllib.parse import urlencode

from tools.codegen import spec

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


def _transform(name: str, module: str = "sportsdataverse._codegen_runtime") -> Callable[..., Any]:
    """The runtime callable a ``transform:`` names, from the family's getter module.

    A family with its own runtime (``getter_module:``, e.g. nba_stats' ``season_latest_with_data``)
    imports its transforms from there, so the replay must too; anything else is shared."""
    import importlib

    from sportsdataverse import _codegen_runtime

    candidate = getattr(importlib.import_module(module), name, None)
    # ponytail: nfl_api_runtime._bool_str is a copy of the shared bool_str.
    found: object = candidate or getattr(_codegen_runtime, {"_bool_str": "bool_str"}.get(name, name), None)
    if found is None:
        raise ValueError(f"runtime name {name!r} is in neither {module} nor sportsdataverse._codegen_runtime")
    if not callable(found):
        raise ValueError(f"runtime transform {name!r} is not callable")
    return found


def _apply_transform(p: spec.Param, value: object, vals: dict, getter_module: str) -> object:
    """What the wrapper computes for ``p`` from ``value`` (see :meth:`spec.Param.transform_call`)."""
    if p.transform_offset is not None:
        return None if value is None else int(cast(SupportsInt | str, value)) + p.transform_offset
    if p.transform is None:
        raise spec.SpecError(f"{p.python_name}: missing transform or offset")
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
    ``filterBy`` / ``filterQuery`` before requesting) or ``_route_query``, which is also given the URL. Empty URL when the example omits a
    required argument, since that call raises before it requests anything.

    A body endpoint (``body: form|json``) keeps only its ``in: query`` params and ``fixed_in_query``
    keys in the URL; :func:`_example_body` builds the rest.

    ``getter_module`` supplies the transforms; ``route_getter_module`` (the route's own ``getter:``
    module, default the same) supplies the rewrite.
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
    rewrite = getattr(importlib.import_module(route_getter_module or getter_module), "_route_query", None)
    if rewrite is not None:  # one that differs by route (wagr_runtime)
        qs = rewrite(f"{host_url}{path}", qs)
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
    passed through the endpoint's ``body_builder`` when it declares one (as the wrapper does), with ``example_body``
    standing in for anything the builder would read from the clock.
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
        body = _transform(ep.body_builder, getter_module)({**body, **ep.example_body})
    return {k: v for k, v in body.items() if v is not None}


def _example_curl(url: str, body: dict, kind: str) -> str:
    """A curl-style POST of ``body`` to ``url`` (JSON, or form fields)."""
    if kind == "json":
        return f"curl -X POST '{url}' -H 'Content-Type: application/json' -d '{json.dumps(body)}'"
    return f"curl -X POST '{url}' -d '{urlencode(body, doseq=True)}'"


def _example_call(ep: spec.Endpoint, fn_name: str, league: str = "") -> str:
    """``fn(k=v, ...)`` for the example args; ``league`` leads in league-param mode (a required arg).

    A required argument the YAML has no example for is shown as ``name=...``, so the call says what is needed.
    """
    example = {"league": league, **ep.example_args} if league else ep.example_args
    needed = [p.python_name for p in (*ep.path_params, *ep.query_params) if p.required and p.python_name not in example]
    args = ", ".join([f"{k}={v!r}" for k, v in example.items()] + [f"{name}=..." for name in needed])
    return f"{fn_name}({args})"
