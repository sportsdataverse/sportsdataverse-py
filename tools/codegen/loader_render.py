"""Render dataset loader modules from manifest entries and a supplied schema table."""

from __future__ import annotations

from tools.codegen import render, spec
from tools.codegen.endpoint_views import LOADER_DEPRECATION_REMOVED_IN


def build_loader_docstring(ld: spec.Loader, schemas: dict) -> str:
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
    shifted = token and token.group(1) and any(c["name"] == "season" for c in schemas.get(ld.fn) or [])
    if shifted and ld.season_column == "start":
        lines.append("")
        lines.append("    .. note:: The ``season`` COLUMN carries the START year, the same value as")
        lines.append("       the ``seasons`` argument, although the asset is named for the END year.")
        lines.append("       Most sibling loaders stamp the END year, so normalize before joining")
        lines.append("       on ``season`` across the two.")
    elif shifted and token is not None:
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
    cols = schemas.get(ld.fn) or []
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

    def __init__(self, ld: spec.Loader, bases: dict, schemas: dict):
        self.fn = ld.fn
        self.tag = ld.tag
        self.min_season = ld.min_season
        self.example_args = ld.example_args
        self.stub = ld.stub
        self.stub_message = ld.stub_message
        self.deprecated_for = ld.deprecated_for
        self.removed_in = LOADER_DEPRECATION_REMOVED_IN
        self.abs_url = "" if ld.stub else f"{bases[ld.base]}{ld.url}"
        self.docstring = build_loader_docstring(ld, schemas)
        self.id_int64 = ld.id_int64
        self.id_int32 = ld.id_int32
        self.column_aliases = ld.column_aliases
        self.post_hook = tuple(ld.post_hook.split(":")) if ld.post_hook else None
        self.season_hook = tuple(ld.season_hook.split(":")) if ld.season_hook else None
        self.play_id_from_id = ld.play_id_from_id
        # (season_type, absolute url) for every non-default season type; the default reads abs_url.
        self.season_types = [(name, f"{bases[ld.base]}{url}") for name, url in ld.season_types.items()]
        self.season_type_choices = (spec.DEFAULT_SEASON_TYPE, *ld.season_types)
        self.single = _loader_is_single(ld)
        has_table = ld.fn in schemas
        self.empty = f'_empty_from_schema("loader_schemas:{ld.fn}")' if has_table else "pl.DataFrame()"
        self.table = f"loader_schemas:{ld.fn}" if has_table else ""


def render_loader_module(league: str, loaders: list[spec.Loader], bases: dict, schemas: dict) -> str:
    """Render a league's 404-safe dataset-loader module."""
    views = [_LoaderView(ld, bases, schemas) for ld in loaders]
    template = render.ENV.get_template("load_module.py.jinja")
    source: object = template.render(league=league, loaders=views)
    if not isinstance(source, str):
        raise TypeError("loader template must produce Python source text")
    return source
