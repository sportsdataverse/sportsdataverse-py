"""YAML endpoint specs -> typed dataclasses (the codegen data model)."""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from datetime import date
from pathlib import Path
from typing import TypedDict

import yaml


class SpecError(ValueError):
    """Raised when a YAML spec is malformed or internally inconsistent."""


@dataclass(frozen=True)
class Param:
    python_name: str
    api: str  # wire/query key
    type: str = "str"  # e.g. "int", "int|str"
    required: bool = False
    default: object = None
    pattern: str | None = None  # regex for docs/validation
    is_query: bool = True  # query vs path
    optional_segment: bool = False  # pairs with [/{token}] in path
    default_from: str | None = None  # use another arg's value when None
    transform: str | None = None  # named runtime transform (e.g. format_nhl_season, _csv)
    description: str = ""  # authored human-readable description for docs
    # Closed value set; the wrapper raises ValueError otherwise. Typed by ``type`` (see :func:`typed_choices`):
    # ints for ``int``, ISO-date strings for ``date``, strings for everything else.
    choices: list[object] = field(default_factory=list)
    # Render after ``*`` so a param added to an existing wrapper never shifts the
    # positional slot of ``headers`` (or any later arg) for existing callers.
    kw_only: bool = False
    # Travels in the request body (``Endpoint.body`` form / json) instead of the query string.
    # Body fields ride in ``query_params`` (signature, choices, docs rows are shared); the template splits
    # them out by this flag.
    in_body: bool = False
    # Runtime function that maps the public value to the one sent on the wire; used only to render the
    # curl example of a body endpoint (the wrapper passes the public value, the runtime converts it).
    wire_transform: str | None = None
    # Extra arguments (OTHER params of the same endpoint, by python name) passed after the value to the
    # named ``transform`` -- ``transform: {fn: shl_ssgt_uuid, with: [game_type]}`` renders
    # ``shl_ssgt_uuid(season, game_type)``. They are read as the wrapper's variables are at that point.
    transform_with: tuple[str, ...] = ()
    # Declarative ``value + offset`` (``transform: {offset: -1}``: a season END year -> START year), None-safe.
    transform_offset: int | None = None

    @property
    def has_transform(self) -> bool:
        return bool(self.transform) or self.transform_offset is not None

    def transform_call(self, arg: str) -> str:
        """The wrapper expression applying this param's transform to the variable ``arg``."""
        if self.transform_offset is not None:
            sign = "-" if self.transform_offset < 0 else "+"
            return f"None if {arg} is None else int({arg}) {sign} {abs(self.transform_offset)}"
        if self.transform == "bool_str":  # its ValueError names the parameter (A-M17)
            return f'bool_str({arg}, name="{self.python_name}")'
        return f"{self.transform}({', '.join((arg, *self.transform_with))})"


class ConditionalDefault(TypedDict):
    value: object
    when: list[str]


@dataclass(frozen=True)
class Endpoint:
    short: str
    path: str
    summary: str = ""
    scope: str = "universal"
    host: str | None = None
    parser: str | None = None
    returns_schema: str | None = None
    query_params: list[Param] = field(default_factory=list)
    path_params: list[Param] = field(default_factory=list)
    example_args: dict[str, object] = field(default_factory=dict)
    now_variant: str | None = None  # alternate path when the now_toggle param is None
    now_toggle: str | None = None  # the path param whose None selects now_variant
    # Blocklist of ESPN league SLUGS (``usa.1``, ``cfl``), not prefixes. A league_param family is
    # keyed by its default slug, so excluding ``eng.1`` would drop both ``soccer`` and ``epl``.
    exclude_leagues: list[str] = field(default_factory=list)
    # Allowlist of league PREFIXES (``nba``, ``cfb``, ``epl``) this endpoint is emitted
    # for, on top of ``scope``. Empty = every in-scope league. For a family whose
    # per-league availability was live-probed (ESPN CDN): a league no probe verified
    # gets no wrapper. Prefixes, not slugs, so the soccer param-mode catch-all
    # (slug ``eng.1``, prefix ``soccer``) is not swept in alongside ``epl``.
    include_prefixes: list[str] = field(default_factory=list)
    # Constant query params sent on every request and never exposed as arguments
    # (ESPN CDN ``xhr=1``: without it the page is served as HTML). Rendered before
    # the caller's params, so ``params=`` can still override. A family-level
    # ``fixed_params`` in an ESPN API YAML is merged into each of its endpoints.
    fixed_params: dict[str, object] = field(default_factory=dict)
    # Query key the league slug is sent under, for an ESPN path with no ``{league}`` segment
    # (golf's ``/golf/leaderboard?league=pga``). In param mode it carries the ``league`` argument.
    league_query: str | None = None
    # Same shape as FlatApi.docstring, scoped to ONE endpoint. Declared per
    # endpoint when a family is too large to opt in wholesale: the family-level
    # block rewrites every wrapper in the family, this one changes only its own.
    # Takes precedence over the family block when both are present.
    docstring: dict[str, object] = field(default_factory=dict)
    # Per-league override of ``example_args`` for the generated docs/examples, keyed
    # by league prefix (``{"cfb": {"week": 12, ...}}``). A league listed here uses
    # that dict INSTEAD of ``example_args`` (not merged), so a league that ignores a
    # default example param (football and ``date``) can swap in ones it honors.
    league_example_args: dict[str, dict[str, object]] = field(default_factory=dict)
    # Per-league override of a param's DESCRIPTION, keyed by league prefix (``{"pwhl": {"dates": "..."}}``), for a
    # league the shared text is wrong for (it names a wrapper the league's ``endpoints`` allowlist leaves out).
    league_param_docs: dict[str, dict[str, str]] = field(default_factory=dict)
    # Per-league override of a query or path param's DEFAULT, keyed by league prefix
    # (``{"mbb": {"groups": 50}}``). Unlike ``league_example_args`` this changes the
    # generated signature: ESPN's college basketball scoreboard without ``groups`` is a
    # short featured list, so the mbb / wbb wrappers default to Division I (and the season
    # QBR route is 404 without a group, so nfl / cfb default ``group_id`` to 9 / 80).
    league_defaults: dict[str, dict[str, object]] = field(default_factory=dict)
    # Per-league default a query param takes only when another param is sent, keyed by league prefix
    # (``{"cfb": {"season_type": {"value": 2, "when": [week]}}}``). ESPN's CDN football pages look a week up in
    # the CURRENT season phase unless told which, yet a plain call must stay bare to get the current games.
    # Not in the signature (the argument stays ``None``): the wrapper fills it after merging ``params=``.
    league_defaults_when: dict[str, dict[str, ConditionalDefault]] = field(default_factory=dict)
    # ``{replacement: <short>, note: <text>}``: the wrapper still works but warns
    # DeprecationWarning on every call (removed in LOADER_DEPRECATION_REMOVED_IN).
    # ``replacement`` names an ESPN endpoint short in any family; the generator resolves
    # it to that league's wrapper name. Omit it when nothing replaces the route.
    deprecated: dict[str, str] = field(default_factory=dict)
    # ``{<endpoint short>: <one-line note>}``: the sibling wrappers the docstring's ``See Also`` names (the
    # same resource served by another ESPN API, or its league-wide / per-athlete counterpart). Declared on
    # BOTH sides of a pair (validate_league_keys checks that); a league that does not emit the sibling, or
    # whose sibling is deprecated, drops the line. A deprecated wrapper names only its replacement.
    related: dict[str, str] = field(default_factory=dict)
    # HTTP method the family's getter sends (``get`` | ``post``). Docs only: the
    # rendered call is the same ``_get(url, params=...)`` either way, and a POST
    # family's runtime ``_get`` sends ``params`` as the request body. ``post`` makes
    # the docstring say ``POST`` and call the arguments body fields.
    method: str = "get"
    # Where the params go on a ``post``: ``query`` (default, the getter gets ``params=`` only),
    # ``form`` (``data=``) or ``json`` (``json=``). Non-query kinds send every param and every
    # ``fixed_params`` entry in the body unless the param says ``in: query`` (paging keys).
    body: str = "query"
    # ``fixed_params`` keys that stay in the query string of a body endpoint (CBA ``startNum``).
    fixed_in_query: list[str] = field(default_factory=list)
    # A body endpoint's runtime callable the wrapper passes its flat body dict through before sending,
    # e.g. to nest fields into the JSON the API expects. Resolved from the family's ``getter_module``,
    # else ``sportsdataverse._codegen_runtime`` (the generated import follows). Only top-level None
    # values are stripped from its output: the builder owns None handling inside what it nests.
    body_builder: str | None = None
    # Body keys the generated example request sets before ``body_builder`` runs, for a value the builder would
    # otherwise read from the clock (PGA TOUR ``tourCups(year:)`` sends this year, which staled the docs each January).
    example_body: dict[str, object] = field(default_factory=dict)
    # Per-route getter: the callable this route's wrapper calls instead of the family ``_get``. A bare name
    # is looked up in the family ``getter_module``; ``pkg.module:name`` imports it from that module (a
    # multi-host family whose routes need different transports). Its module supplies the route's
    # ``_build_query`` for the example replay and decides the error-vocabulary docstring; transforms still
    # come from the family ``getter_module``.
    getter: str | None = None

    @property
    def url_fixed(self) -> dict[str, object]:
        return {k: v for k, v in self.fixed_params.items() if self.body == "query" or k in self.fixed_in_query}

    @property
    def body_fixed(self) -> dict[str, object]:
        return {k: v for k, v in self.fixed_params.items() if k not in self.url_fixed}

    @property
    def body_params(self) -> list[Param]:
        return [p for p in self.query_params if p.in_body]

    @property
    def url_params(self) -> list[Param]:
        """The query-string params: every query param that is not a body field."""
        return [p for p in self.query_params if not p.in_body]


@dataclass(frozen=True)
class EspnApi:
    api: str
    host: str
    name_pattern: str
    endpoints: list[Endpoint]


@dataclass(frozen=True)
class FlatApi:
    """A non-sport/league API: a literal base host + endpoints (NHL api-web/edge/
    stats-rest/records, MLB stats). ``name_pattern`` is e.g. ``"nhl_{short}"``."""

    api: str
    host: str
    name_pattern: str
    module: str  # destination module name, e.g. "nhl_api_web"
    endpoints: list[Endpoint]
    parser_module: str | None = None  # dotted, e.g. "nhl.nhl_api_web_parsers"
    runtime_imports: list[str] = field(default_factory=lambda: ["_get"])
    qualifier: str = ""  # collision qualifier, e.g. "web"/"edge"/"stats_rest"/"records"/"api"
    # When True, the catch-all ``**kwargs`` is forwarded as (None-filtered) QUERY
    # params rather than to the HTTP layer -- reproduces the hand-written
    # ``**filters`` power feature of the NHL stats-REST / records / MLB families
    # (cayenneExp/sort/hydrate/fields/...).
    passthrough_query: bool = False
    # Dotted module the runtime helpers (``_get`` + transforms) are imported from.
    # Defaults to the shared no-auth runtime; auth'd families (NFL.com) point this
    # at a league runtime module that mints + threads a bearer token.
    getter_module: str = "sportsdataverse._codegen_runtime"
    # When True, each wrapper gains an optional ``headers`` arg threaded into the
    # getter so callers can reuse a minted-token dict across calls (NFL.com auth).
    auth: bool = False
    # Raw (``return_parsed=False``) response types this family's getter can return.
    # Defaults to JSON-only. A content-type-aware getter that hands back CSV/HTML
    # bodies as text declares ``raw_types: [Dict, str]`` so the generated wrappers
    # annotate + document the union they actually return (Torvik data files).
    raw_types: list[str] = field(default_factory=lambda: ["Dict"])
    # Optional per-family docstring extras merged into every generated wrapper:
    # ``raw_doc`` (prose for the return_parsed=False payload), ``raises`` (list of
    # "Exception: description"), ``see_also`` (list of {name, url, note}) and
    # ``example_import`` (bool -- prepend the import line to the Example block).
    docstring: dict[str, object] = field(default_factory=dict)
    # When True, every wrapper passes its returns-schema column names to the parser as
    # ``columns=[...]`` (and the module carries them as ``_PARSER_COLUMNS``), so an empty
    # payload parses to a zero-row frame WITH the documented schema (f1).
    parser_columns: bool = False
    # Prefix of the ``schema:`` key of this family's native returns-schemas, which is what
    # manual_column_descriptions.yaml is keyed by. Empty = the bare endpoint short; set it when a
    # bare short already names another family's descriptions (sihf: ``standings`` -> ``sihf_standings``).
    schema_prefix: str = ""
    # No R-package column descriptions for this family's returns tables (player / team AGGREGATES whose
    # sport's R dictionaries describe play-by-play; On3 recruiting tables that are not cfbfastR's): manual
    # text only. Replaces a hard-coded list of family names in generate.py.
    no_r_fallback: bool = False

    @property
    def prefix(self) -> str:
        """League prefix from ``name_pattern`` (``"nhl_{short}"`` -> ``"nhl"``)."""
        return self.name_pattern.split("_{", 1)[0]


SEASON_TOKEN = re.compile(r"\{season(?:\s*\+\s*(\d+))?\}")


def fill_season(url: str, season: int) -> str:
    """Resolve a loader asset URL's ``{season}`` / ``{season + N}`` token.

    The ``+ N`` form is the START-year -> END-year translation used by leagues whose
    published assets are keyed by the season's END year (NBA: ``1996`` = 1996-97 =
    ``nba_play_by_play_1997.parquet``). The public ``seasons`` argument stays the
    START year -- the offset lives only in the asset path.
    """
    return SEASON_TOKEN.sub(lambda m: str(season + int(m.group(1) or 0)), url)


@dataclass(frozen=True)
class Loader:
    """A 404-safe dataset loader over a sportsdataverse-data release asset."""

    fn: str
    league: str
    base: str  # key into ReleasesConfig.bases
    url: str  # asset path with a {season} token, relative to base
    tag: str  # release tag (provenance + audit key)
    min_season: int | None = None
    returns_schema: str | None = None
    example_args: dict[str, object] = field(default_factory=dict)
    automation: dict[str, str] = field(default_factory=dict)
    # Free-text caveat for this dataset -- coverage boundaries, partial
    # seasons, fields that only populate after some date. Rendered into the
    # generated docstring AND the loaders reference page, because a caveat
    # only a maintainer can see does not stop anyone averaging a
    # partly-empty column.
    notes: str | None = None
    # Companion links rendered as the docstring's ``See Also:`` block, each
    # ``{name, note, url}`` -- the same shape as an endpoint's ``docstring.see_also``.
    see_also: list[dict[str, str]] = field(default_factory=list)
    # ``<producer repo>/<dataset>``: the producer's dataset page, rendered as
    # https://github.com/sportsdataverse/<repo>/blob/main/docs/datasets/<dataset>.md in the
    # docstring and on the loaders page. Set only where the producer publishes that page.
    dataset_page: str | None = None
    stub: bool = False
    stub_message: str | None = None
    # Name of the loader that supersedes this one. When set, the generated body is
    # a DeprecationWarning shim that forwards to that loader instead of reading
    # ``url`` itself -- used when a release tag is retired and its content is
    # already carried by another (superset) tag. Both loaders must expose the same
    # public ``seasons`` convention so forwarding needs no year arithmetic; the
    # ``{season + N}`` offset in ``url`` is what keeps the two aligned.
    deprecated_for: str | None = None
    # Id columns to canonicalize to Int64 at the loader boundary. Producers have
    # shipped the same ESPN id as String, Int32 and Int64 across releases, which
    # makes a cross-dataset join on that id silently match nothing. Declaring the
    # column here normalizes it on read without touching the published asset.
    id_int64: list[str] = field(default_factory=list)
    # Id columns to cast to Int32 instead: a String id in a release family whose every
    # other dataset ships that id as Int32 (ESPN basketball game_rosters.game_id,
    # rosters.athlete_id, the crosswalk / NCAA bridge espn_* ids), so the join keys
    # are schema-equal, not merely joinable.
    id_int32: list[str] = field(default_factory=list)
    # ``{new_name: deprecated_old_name}`` for a column the producer is renaming: the loader emits BOTH
    # names whichever one the release ships (see ``_alias_columns``), so callers keep working for the
    # one-release deprecation window. Drop the entry when the old names are removed.
    column_aliases: dict[str, str] = field(default_factory=dict)
    # ``module:function`` applied to the concatenated frame before it is returned, for columns
    # the release does not ship but the loader adds (cfb pbp/box: the schedule's season type).
    # Imported inside the loader, so the hook may itself call this league's loaders.
    post_hook: str | None = None
    # ``module:function`` called as ``f(frame, season)`` on each season's frame as it is read, for a
    # column looked up per season when the rows do not say which season they are (mlb pbp: game_type).
    season_hook: str | None = None
    # ``{name: dtype}`` the post_hook or season_hook adds: appended to a re-captured schema when the footer
    # lacks them, so the returns table documents what the loader returns.
    post_hook_columns: dict[str, str] = field(default_factory=dict)
    # An ESPN play-by-play release: the loader adds ``play_id``, an Int64 copy of the play ``id``,
    # right after ``id`` when the release does not ship one (see ``_with_play_id``).
    play_id_from_id: bool = False
    # What the sdv-py loader does when a requested season has no published asset:
    # ``skip`` (default; the generated loaders -- the season is dropped) or ``raise``
    # (the hand-written nfl_loaders -- ``NoDataError``). Machine-readable so ports
    # that generate every entry (sdv-js) can honor the difference; sdv-py's own
    # generated output does not read it.
    on_missing: str = "skip"
    # ``{season_type: url}`` for a per-season dataset the producer also publishes for another
    # season type under its own stem (MLB ``mlb_expected_stats_postseason_{season}``). ``url``
    # stays the ``"regular"`` asset; each key here adds a choice to the generated loader's
    # keyword-only ``season_type`` argument and is read from its own url.
    season_types: dict[str, str] = field(default_factory=dict)
    # For a ``{season + N}`` asset: the year its ``season`` column holds. ``end`` (default) is the
    # asset's own key; ``start`` when the producer stamps the START year inside the END-year file.
    season_column: str = "end"


#: The season type a loader's plain ``url`` holds; never a key of ``Loader.season_types``.
DEFAULT_SEASON_TYPE = "regular"


@dataclass(frozen=True)
class ReleasesConfig:
    bases: dict[str, str]
    loaders: list[Loader]


@dataclass(frozen=True)
class League:
    prefix: str
    sport: str
    league: str
    scopes: list[str]
    league_param: bool = False
    group: str = ""
    # Allowlist of endpoint short names emitted for this league, on top of ``scopes``. Empty =
    # every in-scope endpoint. For a sport whose ESPN surface was live-probed and is thin
    # (lacrosse, golf): a short no probe saw return data gets no wrapper.
    endpoints: list[str] = field(default_factory=list)
    # ``{espn_api: note}``: every wrapper this league gets from that ESPN API is deprecated (it warns,
    # and its docstring and reference entry say so), with ``note`` as the reason. For an API that
    # serves the sport nothing (Core v2 lists no cricket leagues), short of removing the wrappers.
    deprecated_apis: dict[str, str] = field(default_factory=dict)
    # Where a ``league_param`` family's caller finds a valid ``league`` slug: the sentence that ends the
    # ``league`` entry of every wrapper's ``Args``. Required for a ``league_param`` family, refused otherwise.
    slug_doc: str = ""

    def emits(self, ep: Endpoint) -> bool:
        """True when this league gets a wrapper for ``ep`` (scope, exclusions, both allowlists)."""
        if ep.scope not in self.scopes or self.league in ep.exclude_leagues:
            return False
        if ep.include_prefixes and self.prefix not in ep.include_prefixes:
            return False
        return not self.endpoints or ep.short in self.endpoints


@dataclass(frozen=True)
class LeaguesConfig:
    hosts: dict[str, str]
    leagues: list[League]


_PATH_TOKEN = re.compile(r"\{(\w+)\}")


# libyaml's safe loader when PyYAML was built with it: the docs render parses the endpoint YAMLs ~2,000 times,
# and the pure-Python parser was a quarter of its time (A-36). Same constructor and resolver, so the same values.
YAML_LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)


def _read_yaml(path: Path) -> dict:
    raw = yaml.load(Path(path).read_text(encoding="utf-8"), Loader=YAML_LOADER)
    if not isinstance(raw, dict):
        raise SpecError(f"{path}: expected a YAML mapping")
    return raw


def load_parameters(path: Path) -> dict[str, Param]:
    raw = _read_yaml(path)["params"]
    out: dict[str, Param] = {}
    for key, v in raw.items():
        out[key] = Param(
            python_name=key,
            api=v.get("api", key),
            type=v.get("type", "str"),
            required=v.get("required", False),
            default=v.get("default"),
            pattern=v.get("pattern"),
            is_query=v.get("is_query", True),
            description=v.get("description", ""),
        )
    return out


def _deprecated_apis(lg: dict) -> dict[str, str]:
    """A league's ``deprecated_apis``, each reason whitespace-collapsed; a missing or blank reason is refused."""
    raw = lg.get("deprecated_apis") or {}
    if not isinstance(raw, dict):
        raise SpecError(f"leagues.yaml {lg.get('prefix')}: deprecated_apis must map an ESPN API to a reason")
    out = {}
    for api, note in raw.items():
        if not isinstance(note, str) or not note.strip():
            raise SpecError(f"leagues.yaml {lg.get('prefix')}: deprecated_apis.{api} needs a reason")
        out[str(api)] = " ".join(note.split())
    return out


def _slug_doc(lg: dict) -> str:
    """A league's ``slug_doc``, whitespace-collapsed: required for a ``league_param`` family, refused otherwise."""
    raw = lg.get("slug_doc") or ""
    if not isinstance(raw, str):
        raise SpecError(f"leagues.yaml {lg.get('prefix')}: slug_doc must be a string, got {raw!r}")
    doc = " ".join(raw.split())
    if bool(lg.get("league_param", False)) != bool(doc):
        raise SpecError(
            f"leagues.yaml {lg.get('prefix')}: slug_doc is required for, and only for, a league_param family"
        )
    return doc


def load_leagues(path: Path) -> LeaguesConfig:
    raw = _read_yaml(path)
    leagues = [
        League(
            prefix=lg["prefix"],
            sport=lg["sport"],
            league=str(lg["league"]),
            scopes=list(lg["scopes"]),
            league_param=bool(lg.get("league_param", False)),
            group=str(lg.get("group", "")),
            endpoints=list(lg.get("endpoints", [])),
            deprecated_apis=_deprecated_apis(lg),
            slug_doc=_slug_doc(lg),
        )
        for lg in raw["leagues"]
    ]
    return LeaguesConfig(hosts=dict(raw["hosts"]), leagues=leagues)


def typed_choices(raw: object, ptype: str, where: str) -> list[object]:
    """A param's ``choices:`` as values of its declared ``type`` (the wrapper compares them as typed).

    * ``int``: ints (a digit string is read as its int); ``True`` / ``2.5`` / ``"x"`` are a spec error.
    * ``date``: ISO ``YYYY-MM-DD`` strings, each a real calendar date.
    * anything else (``str``, ``int|str``, ...): strings, as before.

    Raises:
        SpecError: ``choices`` is not a list, or an entry does not fit the type.
    """
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise SpecError(f"{where}: choices must be a list; got {raw!r}")
    out: list[object] = []
    for c in raw:
        if ptype == "int":
            if isinstance(c, bool) or not (isinstance(c, int) or (isinstance(c, str) and re.fullmatch(r"-?\d+", c))):
                raise SpecError(f"{where}: choice {c!r} is not an int (the param is type: int)")
            out.append(int(c))
        elif ptype == "date":
            text = str(c)  # YAML reads an unquoted 2026-01-01 as a date; str() is its ISO form
            try:
                ok = bool(re.fullmatch(r"\d{4}-\d\d-\d\d", text)) and date.fromisoformat(text).isoformat() == text
            except ValueError:
                ok = False
            if not ok:
                raise SpecError(f"{where}: choice {c!r} is not an ISO date YYYY-MM-DD (the param is type: date)")
            out.append(text)
        else:
            out.append(str(c))
    if len(set(out)) != len(out):
        raise SpecError(f"{where}: choices repeat a value: {raw!r}")
    return out


def _parse_transform(raw: object, where: str) -> dict:
    """``transform:`` of a param -> ``Param`` kwargs. A bare name is a runtime callable of the value;
    ``{fn: name, with: [other params]}`` also passes those params; ``{offset: N}`` is ``int(value) + N``."""
    if raw is None:
        return {}
    if isinstance(raw, str):
        return {"transform": raw}
    if isinstance(raw, dict):
        if set(raw) == {"offset"} and isinstance(raw["offset"], int) and not isinstance(raw["offset"], bool):
            return {"transform_offset": raw["offset"]}
        if isinstance(raw.get("fn"), str) and set(raw) <= {"fn", "with"}:
            extra = raw.get("with") or []
            if isinstance(extra, list) and all(isinstance(x, str) for x in extra):
                return {"transform": raw["fn"], "transform_with": tuple(extra)}
    raise SpecError(f"{where}: transform must be a name, {{fn: name, with: [params]}} or {{offset: int}}; got {raw!r}")


def _resolve_param(name: str, registry: dict[str, Param], src: Path) -> Param:
    if name not in registry:
        raise SpecError(f"{src}: endpoint references unknown parameter key {name!r}")
    return registry[name]


def _docstring(raw: object, where: str, *, scoped_notes: bool) -> dict[str, object]:
    """A ``docstring:`` block, its notes checked at load so a malformed one fails here, not at render.

    A note is a string or, in an ESPN family, ``{text, sports: [<sport>, ...]}``: one sport's caveat
    stays out of the other sports' docstrings (generate.py checks the sports against leagues.yaml).
    A flat family has no sports, so it takes strings only. ``summary_lead`` (the lead of a deprecated
    wrapper's summary) and ``_family_opted_in`` are the generator's own keys, refused in the YAML."""
    if raw is not None and not isinstance(raw, dict):
        raise SpecError(f"{where}: docstring must be a mapping")
    doc = dict(raw or {})
    for key in ("summary_lead", "_family_opted_in"):
        if key in doc:
            raise SpecError(f"{where}: docstring.{key} is set by the generator, not the YAML")
    for note in doc.get("notes") or []:
        if isinstance(note, str):
            continue
        scoped = isinstance(note, dict) and set(note) == {"text", "sports"}
        if scoped_notes and scoped:
            text, sports = note["text"], note["sports"]
            if isinstance(text, str) and text.strip() and isinstance(sports, list) and sports:
                if all(isinstance(s, str) and s for s in sports):
                    continue
        shape = (
            "a string or {text, sports: [<sport>, ...]}" if scoped_notes else "a string (a flat family has no sports)"
        )
        raise SpecError(f"{where}: a docstring note must be {shape}: {note!r}")
    return doc


def _deprecated(e: dict, where: str) -> dict[str, str]:
    """An endpoint's ``deprecated:`` block. An empty one would load as "not deprecated", so a block that
    is there must say something: a non-blank note, a replacement, or both."""
    if "deprecated" not in e:
        return {}
    raw = e["deprecated"]
    if not isinstance(raw, dict) or not all(isinstance(v, str) for v in raw.values()):
        raise SpecError(f"{where}: deprecated must map replacement / note to text, got {raw!r}")
    if not any(str(raw.get(k, "")).strip() for k in ("note", "replacement")):
        raise SpecError(f"{where}: deprecated needs a note or a replacement, got {raw!r}")
    return dict(raw)


def _related(raw: object, where: str) -> dict[str, str]:
    """An endpoint's ``related:`` as ``{short: one-line note}``, each note whitespace-collapsed; any other shape fails here."""
    if raw is None:
        return {}
    if not isinstance(raw, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in raw.items()):
        raise SpecError(f"{where}: related must map an endpoint short to a note, got {raw!r}")
    return {k: " ".join(v.split()) for k, v in raw.items()}


def _parse_endpoint(e: dict, registry: dict[str, Param], path: Path, *, scoped_notes: bool = True) -> Endpoint:
    """Parse one endpoint dict (shared by ESPN + flat-API loaders; a flat one passes ``scoped_notes=False``)."""
    body = str(e.get("body") or "query").lower()
    qps = [_resolve_param(k, registry, path) for k in e.get("params", [])]
    if body != "query":
        qps = [replace(p, in_body=True) for p in qps]
    for extra in e.get("extra_params", []):
        where = extra.get("in")
        if where not in (None, "query", "body"):
            raise SpecError(
                f"{path}: endpoint {e.get('short')!r} param {extra['name']!r} in {where!r} is not query or body"
            )
        if where == "body" and body == "query":
            raise SpecError(
                f"{path}: endpoint {e.get('short')!r} param {extra['name']!r} is in: body but the endpoint has no body kind"
            )
        # Inherit description from the shared registry when not set inline.
        reg_desc = registry.get(extra["name"], None)
        inherited_desc = reg_desc.description if reg_desc is not None else ""
        qps.append(
            Param(
                python_name=extra["name"],
                api=extra.get("query_key", extra["name"]),
                type=extra.get("type", "str"),
                required=extra.get("required", False),
                default=extra.get("default"),
                description=extra.get("description", "") or inherited_desc,
                choices=typed_choices(
                    extra.get("choices"), extra.get("type", "str"), f"{path}: {e.get('short')}.{extra['name']}"
                ),
                kw_only=bool(extra.get("kw_only", False)),
                in_body=body != "query" and where != "query",
                wire_transform=extra.get("wire_transform"),
                **_parse_transform(extra.get("transform"), f"{path}: {e.get('short')}.{extra['name']}"),
            ),
        )
    pps = []
    for pp in e.get("path_params", []):
        pps.append(
            Param(
                python_name=pp["name"],
                api=pp["name"],
                type=pp.get("type", "str"),
                required=pp.get("required", True),
                default=pp.get("default"),
                is_query=False,
                optional_segment=pp.get("optional_segment", False),
                default_from=pp.get("default_from"),
                description=pp.get("description", ""),
                choices=typed_choices(
                    pp.get("choices"), pp.get("type", "str"), f"{path}: {e.get('short')}.{pp['name']}"
                ),
                **_parse_transform(pp.get("transform"), f"{path}: {e.get('short')}.{pp['name']}"),
            ),
        )
    ep = Endpoint(
        short=e["short"],
        path=e["path"],
        summary=e.get("summary", ""),
        scope=e.get("scope", "universal"),
        host=e.get("host"),
        parser=e.get("parser"),
        returns_schema=e.get("returns_schema"),
        query_params=qps,
        path_params=pps,
        example_args=e.get("example_args", {}) or {},
        now_variant=e.get("now_variant"),
        now_toggle=e.get("now_toggle"),
        exclude_leagues=list(e.get("exclude_leagues", [])),
        include_prefixes=list(e.get("include_prefixes", [])),
        fixed_params=dict(e.get("fixed_params") or {}),
        league_query=e.get("league_query"),
        docstring=_docstring(e.get("docstring"), f"{path.name} {e.get('short')}", scoped_notes=scoped_notes),
        league_example_args={k: dict(v or {}) for k, v in (e.get("league_example_args") or {}).items()},
        league_param_docs={k: dict(v or {}) for k, v in (e.get("league_param_docs") or {}).items()},
        league_defaults={k: dict(v or {}) for k, v in (e.get("league_defaults") or {}).items()},
        league_defaults_when=e.get("league_defaults_when", {}),  # shape checked by validate_league_keys
        deprecated=_deprecated(e, f"{path.name} {e.get('short')}"),
        related=_related(e.get("related"), f"{path.name} {e.get('short')}"),
        method=str(e.get("method") or "get").lower(),
        body=body,
        fixed_in_query=list(e.get("fixed_in_query") or []),
        body_builder=e.get("body_builder"),
        example_body=dict(e.get("example_body") or {}),
        getter=e.get("getter"),
    )
    if ep.method not in ("get", "post"):
        raise SpecError(f"{path}: endpoint {ep.short!r} method {ep.method!r} is not get or post")
    unknown = sorted(set(ep.fixed_in_query) - set(ep.fixed_params))
    if unknown:
        raise SpecError(f"{path}: endpoint {ep.short!r} fixed_in_query names {unknown} not in fixed_params")
    if ep.body not in ("query", "form", "json"):
        raise SpecError(f"{path}: endpoint {ep.short!r} body {ep.body!r} is not query, form or json")
    if ep.body != "query" and ep.method != "post":
        raise SpecError(f"{path}: endpoint {ep.short!r} sets body {ep.body!r} but is not a post")
    if ep.body_builder and ep.body == "query":
        raise SpecError(f"{path}: endpoint {ep.short!r} sets body_builder but has no body kind (form or json)")
    if "example_body" in e and not ep.body_builder:
        raise SpecError(f"{path}: endpoint {ep.short!r} sets example_body but has no body_builder")
    already = sorted(set(ep.example_body) & {*ep.body_fixed, *(p.api for p in ep.query_params if p.in_body)})
    if already:
        raise SpecError(f"{path}: endpoint {ep.short!r} example_body repeats body keys the request sets: {already}")
    names = [p.python_name for p in (*ep.query_params, *ep.path_params)]
    if len(names) != len(set(names)):
        raise SpecError(f"{path}: endpoint {ep.short!r} repeats a parameter name: {sorted(names)}")
    for p in (*ep.query_params, *ep.path_params):
        if set(p.transform_with) - set(names):
            raise SpecError(
                f"{path}: endpoint {ep.short!r} param {p.python_name!r} transform uses unknown param(s) "
                f"{sorted(set(p.transform_with) - set(names))}"
            )
    # validate path tokens (excluding the {sport}/{league} slugs) have a known param;
    # strip optional-segment brackets first so "[/{token}]" tokens are seen.
    bare_path = ep.path.replace("[", "").replace("]", "")
    tokens = set(_PATH_TOKEN.findall(bare_path)) - {"sport", "league"}
    known = {p.python_name for p in ep.path_params} | set(registry)
    missing = tokens - known
    if missing:
        raise SpecError(f"{path}: endpoint {ep.short!r} path token(s) {missing} have no param")
    return ep


def load_espn_api(path: Path, registry: dict[str, Param]) -> EspnApi:
    raw = _read_yaml(path)
    if any(e.get("getter") for e in raw["endpoints"]):
        raise SpecError(f"{path}: getter: is for flat APIs; ESPN endpoints share one getter")
    fam = raw.get("fixed_params") or {}
    endpoints = [
        _parse_endpoint({**e, "fixed_params": {**fam, **(e.get("fixed_params") or {})}}, registry, path)
        for e in raw["endpoints"]
    ]
    return EspnApi(api=raw["api"], host=raw["host"], name_pattern=raw["name_pattern"], endpoints=endpoints)


def validate_league_endpoints(apis: list[EspnApi], cfg: LeaguesConfig) -> None:
    """Reject a league ``endpoints`` allowlist entry that names no short in ``apis`` (the full ESPN
    family set) -- a typo would otherwise silently drop that wrapper for the league."""
    shorts = {e.short for a in apis for e in a.endpoints}
    for lg in cfg.leagues:
        if set(lg.endpoints) - shorts:
            raise SpecError(f"leagues.{lg.prefix}: unknown endpoint short(s) {sorted(set(lg.endpoints) - shorts)}")


def validate_league_keys(apis: list[EspnApi], cfg: LeaguesConfig) -> None:
    """Reject an ``include_prefixes`` / ``league_example_args`` / ``league_defaults_when`` entry that names no league
    in ``leagues.yaml``, or an ``exclude_leagues`` entry that is no league's slug -- a typo
    would otherwise silently drop (or keep) the endpoint (or its example) for that league."""
    known = {lg.prefix for lg in cfg.leagues}
    slugs = {lg.league for lg in cfg.leagues}
    by_short = {e.short: e for a in apis for e in a.endpoints}
    for api in apis:
        for ep in api.endpoints:
            _validate_defaults_when(api, ep, cfg)
            bad = (
                set(ep.include_prefixes)
                | set(ep.league_example_args)
                | set(ep.league_param_docs)
                | set(ep.league_defaults)
                | set(ep.league_defaults_when)
            ) - known
            if bad:
                raise SpecError(f"{api.api}.{ep.short}: unknown league prefix(es) {sorted(bad)}")
            if set(ep.exclude_leagues) - slugs:
                raise SpecError(
                    f"{api.api}.{ep.short}: exclude_leagues names unknown league slug(s) "
                    f"{sorted(set(ep.exclude_leagues) - slugs)} (ESPN slugs such as usa.1, not prefixes)"
                )
            for pp in ep.path_params:
                if pp.required and pp.default is not None:
                    raise SpecError(f"{api.api}.{ep.short}: required path param {pp.python_name} takes no default")
                if not pp.required and pp.default is None and not (pp.optional_segment or pp.default_from):
                    raise SpecError(
                        f"{api.api}.{ep.short}: optional path param {pp.python_name} needs a default, a default_from "
                        "or an optional segment (None would reach the URL)"
                    )
            for prefix, values in ep.league_defaults.items():
                for pp in ep.path_params:
                    if pp.python_name not in values:
                        continue
                    if pp.required:
                        raise SpecError(
                            f"{api.api}.{ep.short}: league_defaults[{prefix}] sets required path param {pp.python_name}"
                        )
                    if values[pp.python_name] is None and not pp.optional_segment:
                        raise SpecError(
                            f"{api.api}.{ep.short}: league_defaults[{prefix}] sets path param {pp.python_name} to "
                            "null, but only an optional segment may be left out"
                        )
            params = {p.python_name for p in (*ep.query_params, *ep.path_params)}
            for prefix, values in ep.league_defaults.items():
                if set(values) - params:
                    raise SpecError(
                        f"{api.api}.{ep.short}: league_defaults[{prefix}] names unknown param(s) "
                        f"{sorted(set(values) - params)}"
                    )
            for prefix, docs in ep.league_param_docs.items():
                if set(docs) - params:
                    raise SpecError(
                        f"{api.api}.{ep.short}: league_param_docs[{prefix}] names unknown param(s) "
                        f"{sorted(set(docs) - params)}"
                    )
            _validate_related(api, ep, by_short)
        _validate_deprecated(api.api, api.endpoints, by_short)  # an ESPN replacement may sit in any family


def _validate_defaults_when(api: EspnApi, ep: Endpoint, cfg: LeaguesConfig) -> None:
    """Every ``league_defaults_when`` rule can fire: ``{league: {query param: {value, when: [other query params]}}}``
    for a league the endpoint is emitted for, with a value of the param's type (None would never be sent)."""
    where = f"{api.api}.{ep.short}: league_defaults_when"
    types = {p.python_name: p.type for p in ep.query_params}
    if not isinstance(ep.league_defaults_when, dict):
        raise SpecError(f"{where} must map league prefixes to rules")
    for prefix, rules in ep.league_defaults_when.items():
        if not any(lg.prefix == prefix and lg.emits(ep) for lg in cfg.leagues):
            raise SpecError(f"{where}[{prefix}]: the endpoint is not emitted for that league")
        if not isinstance(rules, dict) or not rules:
            raise SpecError(f"{where}[{prefix}] must map query params to {{value: ..., when: [params]}}")
        for name, rule in rules.items():
            if name not in types:
                raise SpecError(f"{where}[{prefix}].{name} is not a query param of the endpoint")
            if not isinstance(rule, dict) or set(rule) != {"value", "when"}:
                raise SpecError(f"{where}[{prefix}].{name} must be {{value: ..., when: [params]}}")
            value, when = rule["value"], rule["when"]
            if type(value) is not (int if types[name] == "int" else str) or value == "":
                raise SpecError(f"{where}[{prefix}].{name} value must be of type {types[name]}; got {value!r}")
            others = [n for n in types if n != name]
            if not isinstance(when, list) or not when or any(w not in others for w in when):
                raise SpecError(f"{where}[{prefix}].{name} when must list other query params; got {when!r}")


def _validate_deprecated(api_name: str, endpoints: list[Endpoint], by_short: dict[str, Endpoint]) -> None:
    """Every ``deprecated:`` block takes only replacement / note and names a live endpoint in ``by_short``."""
    for ep in endpoints:
        if set(ep.deprecated) - {"replacement", "note"}:
            raise SpecError(f"{api_name}.{ep.short}: deprecated takes only replacement / note")
        replacement = ep.deprecated.get("replacement")
        if replacement and replacement not in by_short:
            raise SpecError(f"{api_name}.{ep.short}: deprecated replacement {replacement!r} is no endpoint")
        if replacement and by_short[replacement].deprecated:
            raise SpecError(f"{api_name}.{ep.short}: deprecated replacement {replacement!r} is deprecated too")


def _validate_related(api: EspnApi, ep: Endpoint, by_short: dict[str, Endpoint]) -> None:
    """``ep.related`` names real endpoints, each with a one-line note, and the pair is declared both ways."""
    for short, note in ep.related.items():
        where = f"{api.api}.{ep.short}: related[{short!r}]"
        if short == ep.short or short not in by_short:
            raise SpecError(f"{where} is no other endpoint")
        if not isinstance(note, str) or not note.strip() or "\n" in note.strip():
            raise SpecError(f"{where} needs a one-line note")
        if ep.deprecated or by_short[short].deprecated:
            raise SpecError(f"{where}: a deprecated endpoint takes no related sibling and is named by none")
        if ep.short not in by_short[short].related:
            raise SpecError(f"{where}: {short} does not list {ep.short} back in its own related")


def _on_missing(ld: dict) -> str:
    value = ld.get("on_missing", "skip")
    if not isinstance(value, str) or value not in ("skip", "raise"):
        raise ValueError(f"{ld['fn']}: on_missing must be 'skip' or 'raise', got {value!r}")
    return value


def _season_column(ld: dict) -> str:
    value = ld.get("season_column", "end")
    if not isinstance(value, str) or value not in ("end", "start"):
        raise ValueError(f"{ld['fn']}: season_column must be 'end' or 'start', got {value!r}")
    match = SEASON_TOKEN.search(ld["url"])
    if value == "start" and not (match and match.group(1)):
        raise ValueError(f"{ld['fn']}: season_column: start needs a {{season + N}} url")
    return value


def _season_types(ld: dict) -> dict[str, str]:
    """Validate a loader's ``season_types`` map: per-season urls, never the default type."""
    value = dict(ld.get("season_types", {}) or {})
    if not value:
        return value
    if ld.get("deprecated_for") or ld.get("stub"):
        raise ValueError(f"{ld['fn']}: season_types cannot be set on a deprecated or stub loader")
    base_tokens = [m.group(0) for m in SEASON_TOKEN.finditer(ld["url"])]
    if not base_tokens:
        raise ValueError(f"{ld['fn']}: season_types needs a per-season url (a {{season}} token)")
    for name, url in value.items():
        # A YAML-coerced key (``true``, ``1``) must fail here, not reach the generated loader.
        if not isinstance(name, str) or not name.isidentifier():
            raise ValueError(f"{ld['fn']}: season_types key {name!r} is not an identifier")
        if name == DEFAULT_SEASON_TYPE:
            raise ValueError(f"{ld['fn']}: season_types must not name {DEFAULT_SEASON_TYPE!r}; `url` is that asset")
        if not isinstance(url, str) or [m.group(0) for m in SEASON_TOKEN.finditer(url)] != base_tokens:
            raise ValueError(f"{ld['fn']}: season_types[{name!r}] must carry the same season token(s) as `url`")
    return value


def load_releases(path: Path) -> ReleasesConfig:
    """Load the dataset-loader manifest (releases.yaml)."""
    raw = _read_yaml(path)
    for ld in raw["loaders"]:
        for kind in ("post_hook", "season_hook"):
            hook = ld.get(kind)
            if hook is not None and (hook.count(":") != 1 or not all(hook.split(":"))):
                raise ValueError(f"{ld['fn']}: {kind} must be 'module:function', got {hook!r}")
    loaders = [
        Loader(
            fn=ld["fn"],
            league=ld["league"],
            base=ld["base"],
            url=ld["url"],
            tag=ld["tag"],
            min_season=ld.get("min_season"),
            returns_schema=ld.get("returns_schema"),
            example_args=ld.get("example_args", {}) or {},
            automation=ld.get("automation", {}) or {},
            notes=ld.get("notes"),
            see_also=list(ld.get("see_also", []) or []),
            dataset_page=ld.get("dataset_page"),
            stub=ld.get("stub", False),
            stub_message=ld.get("stub_message"),
            deprecated_for=ld.get("deprecated_for"),
            id_int64=list(ld.get("id_int64", []) or []),
            id_int32=list(ld.get("id_int32", []) or []),
            column_aliases=dict(ld.get("column_aliases", {}) or {}),
            post_hook=ld.get("post_hook"),
            season_hook=ld.get("season_hook"),
            post_hook_columns=dict(ld.get("post_hook_columns", {}) or {}),
            play_id_from_id=bool(ld.get("play_id_from_id", False)),
            on_missing=_on_missing(ld),
            season_types=_season_types(ld),
            season_column=_season_column(ld),
        )
        for ld in raw["loaders"]
    ]
    return ReleasesConfig(bases=dict(raw["bases"]), loaders=loaders)


def load_flat_api(path: Path, registry: dict[str, Param]) -> FlatApi:
    """Load a flat (non-sport/league) API spec: NHL api-web/edge/stats-rest/records, MLB stats."""
    raw = _read_yaml(path)
    endpoints = [_parse_endpoint(e, registry, path, scoped_notes=False) for e in raw["endpoints"]]
    _validate_deprecated(raw["api"], endpoints, {ep.short: ep for ep in endpoints})
    return FlatApi(
        api=raw["api"],
        host=raw["host"],
        name_pattern=raw["name_pattern"],
        module=raw["module"],
        endpoints=endpoints,
        parser_module=raw.get("parser_module"),
        runtime_imports=list(raw.get("runtime_imports", ["_get"])),
        qualifier=raw.get("qualifier", ""),
        passthrough_query=bool(raw.get("passthrough_query", False)),
        getter_module=raw.get("getter_module", "sportsdataverse._codegen_runtime"),
        auth=bool(raw.get("auth", False)),
        raw_types=list(raw.get("raw_types") or ["Dict"]),
        docstring=_docstring(raw.get("docstring"), path.name, scoped_notes=False),
        parser_columns=bool(raw.get("parser_columns", False)),
        schema_prefix=str(raw.get("schema_prefix") or ""),
        no_r_fallback=bool(raw.get("no_r_fallback", False)),
    )
