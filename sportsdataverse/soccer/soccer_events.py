"""Soccer event data through `kloppy <https://kloppy.pysport.org>`_ (the optional ``soccer`` extra).

kloppy reads ~15 event / tracking providers (StatsBomb, Opta, Wyscout, Sportec, SkillCorner,
Second Spectrum, Metrica, ...) into one event model. This module does two small things on top:
load a provider's free open data by match id, and turn any kloppy dataset into the package's
polars / pandas frame convention. kloppy fetches its own files (it does not go through
``dl_utils.download``), so these helpers never rewrite a provider reader.

Install with ``pip install "sportsdataverse[soccer]"``.
"""

from __future__ import annotations

import contextlib
import dataclasses
import importlib
import json
import os
from collections.abc import Callable
from types import ModuleType as _ModuleType
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.dl_utils import _unique_column_names, underscore
from sportsdataverse.errors import AssetFetchError

if TYPE_CHECKING:  # pragma: no cover -- annotation-only imports (PEP 563 defers eval)
    import pandas as pd
    import polars as pl

__all__ = ["soccer_events_to_frame", "soccer_open_dataset", "soccer_open_events"]

_INSTALL_HINT = 'pip install "sportsdataverse[soccer]"'


def _kloppy() -> _ModuleType:
    """Import kloppy lazily so the package imports without the ``soccer`` extra."""
    try:
        return importlib.import_module("kloppy")
    except ImportError as exc:
        raise ImportError(f"kloppy is required: {_INSTALL_HINT}") from exc


def _open_data_reader(key: str) -> Callable[..., Any]:
    """Import and check the provider explicitly. A bare kloppy import does not attach it."""
    _kloppy()
    name = f"kloppy.{_OPEN_DATA_PROVIDERS[key]}"
    try:
        module = importlib.import_module(name)
    except ImportError as exc:
        raise ImportError(f"Cannot import {name}: {_INSTALL_HINT}") from exc
    load: object = getattr(module, "load_open_data", None)
    if not callable(load):
        raise ImportError(f"{name}.load_open_data is required: {_INSTALL_HINT}")
    return load


def _stamp_game_id(dataset: Any, game_id: int | str) -> Any:
    """Record ``game_id`` on a dataset whose loader left it unset (kloppy's StatsBomb one does)."""
    if dataset.metadata.game_id is None:
        dataset.metadata = dataclasses.replace(dataset.metadata, game_id=str(game_id))
    return dataset


# provider -> the kloppy module attribute whose ``load_open_data(match_id=...)`` serves it.
# ponytail: statsbomb only; Metrica / SkillCorner open samples follow the same shape when asked for.
_OPEN_DATA_PROVIDERS: dict[str, str] = {"statsbomb": "statsbomb"}
# The files each provider's loader reads, as (GitHub repository, paths): evicted from kloppy's cache when one
# arrives cut off (a file never cached, such as a match without 360 data, matches nothing). The first path is
# the one a corrupt-body error names.
_OPEN_DATA_FILES: dict[str, tuple] = {
    "statsbomb": (
        "statsbomb/open-data",
        ("data/events/{match_id}.json", "data/lineups/{match_id}.json", "data/three-sixty/{match_id}.json"),
    ),
}


def _open_data_urls(key: str, match_id: int | str) -> list:
    """Every URL a cached copy of the match's files can sit under; the events file's resolved URL first.

    kloppy's ``github_resolve_raw_data_url`` makes a live HEAD request and returns where GitHub redirects
    (``statsbomb/open-data`` now lands on ``raw.githubusercontent.com/hudl/open-data/refs/heads/...``),
    or, when that request fails, ``raw.githubusercontent.com/<repository>/<branch>/<file>``. Two calls
    can therefore disagree, and kloppy keys its cache by the URL it got, so both forms are returned:
    evicting only one let a cut-off body survive the retry whenever the two requests disagreed.
    """
    resolve = importlib.import_module("kloppy.utils").github_resolve_raw_data_url
    repository, paths = _OPEN_DATA_FILES[key]
    files = [p.format(match_id=match_id) for p in paths]
    resolved = [resolve(repository=repository, branch="master", file=f) for f in files]
    # kloppy's own fallback, encoded the same way (each path part quoted, safe="")
    fallback = [
        f"https://raw.githubusercontent.com/{repository}/master/"
        + "/".join(quote(part, safe="") for part in f.split("/"))
        for f in files
    ]
    return list(dict.fromkeys([*resolved, *fallback]))


def _evict_cached(urls: list) -> None:
    """Delete kloppy's cached copy of each URL, and nothing else.

    kloppy reads through an fsspec ``simplecache`` keyed by a hash of the URL. Evicting only these
    files leaves kloppy's process-wide ``cache`` setting alone, so a concurrent load is unaffected.
    """
    cache = importlib.import_module("kloppy.config").get_config("cache")
    if not cache:  # caching off: the retry refetches anyway
        return
    fs = importlib.import_module("fsspec").filesystem("simplecache", target_protocol="http", cache_storage=cache)
    for url in urls:
        # ponytail: fsspec's private _check_file is the one helper that maps a URL to its cache file
        fn = fs._check_file(fs._strip_protocol(url))
        if fn:
            with contextlib.suppress(FileNotFoundError):  # a concurrent eviction got there first
                os.remove(fn)


def _load_open_data(load: Callable[..., Any], key: str, match_id: int | str, kwargs: dict[str, Any]) -> Any:
    """``module.load_open_data``, retried once after evicting a cut-off body from kloppy's cache.

    The cache keeps a truncated download, so a plain retry would re-read the same partial file. A
    second corrupt body is a failed fetch (``AssetFetchError``), never a raw ``JSONDecodeError``.
    """
    try:
        return load(match_id=match_id, **kwargs)
    except json.JSONDecodeError:
        urls = _open_data_urls(key, match_id)
        _evict_cached(urls)
        try:
            return load(match_id=match_id, **kwargs)
        except json.JSONDecodeError as exc:
            raise AssetFetchError(
                f"{key} open data: truncated or corrupt body for match {match_id} ({urls[0]}), "
                "also after one retry with its cached copy evicted"
            ) from exc


def soccer_events_to_frame(dataset: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Turn a kloppy dataset (any provider, any file) into a tidy frame.

    The one place the package's column convention is applied to kloppy output: one row per
    event, columns snake-cased (kloppy's own names -- ``event_id``, ``event_type``,
    ``period_id``, ``timestamp``, ``team_id``, ``player_id``, ``coordinates_x``,
    ``coordinates_y``, ... -- already are, so this is a no-op guard for any extra column).

    Args:
        dataset: A kloppy ``EventDataset`` (or any dataset with ``to_df``), e.g. from
            ``kloppy.statsbomb.load(event_data=..., lineup_data=...)`` or ``kloppy.opta.load(...)``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A polars DataFrame (pandas with ``return_as_pandas=True``), one row per event.
        Coordinates are in the dataset's coordinate system -- kloppy's default is a 0-1
        normalized pitch; pass ``coordinates="statsbomb"`` (etc.) to kloppy's loader to keep
        the provider's units.

    Raises:
        AttributeError: ``dataset`` has no ``to_df`` (it is not a kloppy dataset).

    Example:
        Quick start (a local StatsBomb match)::

            from kloppy import statsbomb
            from sportsdataverse.soccer import soccer_events_to_frame
            ds = statsbomb.load(event_data="8658.json", lineup_data="lineups_8658.json")
            df = soccer_events_to_frame(ds)
            print(df.shape)

        Useful parameter combination::

            df_pd = soccer_events_to_frame(ds, return_as_pandas=True)

        Pipeline next step (one line)::

            df.filter(pl.col("event_type") == "SHOT").select("player_id", "coordinates_x", "coordinates_y")

    See Also:
        * `kloppy`_ -- the provider readers and the event model behind this frame
        * `sdvplot pitch_coords`_ -- puts the frame on the 105 x 68 pitch (``provider="statsbomb"``)
        * `sdvplotR sdv_pitch_coords`_ -- the R twin

    .. _kloppy: https://kloppy.pysport.org
    .. _sdvplot pitch_coords: https://sdvplot.sportsdataverse.org/
    .. _sdvplotR sdv_pitch_coords: https://sdvplotR.sportsdataverse.org/
    """
    to_df = getattr(dataset, "to_df", None)
    if not callable(to_df):
        raise TypeError("Expected a kloppy dataset with a callable to_df method")
    df = to_df(engine="polars")
    columns = df.columns
    names = _unique_column_names([underscore(c) for c in columns])
    renames = {c: name for c, name in zip(columns, names, strict=True) if c != name}
    if renames:
        df = df.rename(renames)
    return _as_pandas(df) if return_as_pandas else df


def soccer_open_dataset(provider: str, match_id: int | str, **kwargs: Any) -> Any:
    """Load one match of a provider's free open event data as a kloppy ``EventDataset``.

    ``provider="statsbomb"`` reads StatsBomb open data (https://github.com/statsbomb/open-data)
    through ``kloppy.statsbomb.load_open_data(match_id=...)``. That data is free for research and
    non-commercial use only, under StatsBomb's open-data license -- read it before publishing
    anything built on it. This is the input :func:`soccer_spadl` expects;
    :func:`soccer_open_events` is the same load flattened to a frame.

    Args:
        provider: Open-data provider key; currently ``"statsbomb"``.
        match_id: The provider's match id (StatsBomb: e.g. ``8658`` -- France v Croatia, 2018
            World Cup final).
        **kwargs: Forwarded to the kloppy loader. ``coordinates`` defaults to the provider's own
            units (StatsBomb: 120 x 80 yards); pass ``coordinates="kloppy"`` for kloppy's 0-1
            normalized pitch. Others pass through, e.g. ``event_types=["shot", "pass"]``.

    Returns:
        A kloppy ``EventDataset``.

    Raises:
        ImportError: kloppy is not installed -- ``pip install "sportsdataverse[soccer]"``.
        ValueError: ``provider`` is not a supported open-data key.
        AssetFetchError: the events file arrived truncated or corrupt twice (the retry evicts
            kloppy's cached copy first).

    Example:
        Quick start::

            from sportsdataverse.soccer import soccer_open_dataset, soccer_spadl
            dataset = soccer_open_dataset("statsbomb", 8658)
            actions = soccer_spadl(dataset)

        Pipeline next step (one line)::

            frame = dataset.to_df(engine="polars")

    See Also:
        * `kloppy`_ -- the dataset model and every other provider loader

    .. _kloppy: https://kloppy.pysport.org
    """
    key = provider.lower()
    if key not in _OPEN_DATA_PROVIDERS:
        raise ValueError(f"unknown open-data provider {provider!r}; supported: {sorted(_OPEN_DATA_PROVIDERS)}")
    load = _open_data_reader(key)
    kwargs.setdefault("coordinates", key)  # provider units (StatsBomb 120 x 80), what pitch_coords() expects
    dataset = _load_open_data(load, key, match_id, kwargs)
    return _stamp_game_id(dataset, match_id)


def soccer_open_events(
    provider: str,
    match_id: int | str,
    *,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Load one match of a provider's free open event data as a tidy frame.

    ``provider="statsbomb"`` reads StatsBomb open data (https://github.com/statsbomb/open-data)
    through ``kloppy.statsbomb.load_open_data(match_id=...)``. That data is free for research and
    non-commercial use only, under StatsBomb's open-data license -- read it before publishing
    anything built on it. Other kloppy open samples (Metrica, SkillCorner) follow the same
    shape and are added on request.

    Args:
        provider: Open-data provider key; currently ``"statsbomb"``.
        match_id: The provider's match id (StatsBomb: e.g. ``8658`` -- France v Croatia, 2018
            World Cup final).
        return_as_pandas: Return a pandas DataFrame instead of polars.
        **kwargs: Forwarded to the kloppy loader. ``coordinates`` defaults to the provider's own
            units (StatsBomb: 120 x 80 yards, what sdvplot's ``pitch_coords`` expects); pass
            ``coordinates="kloppy"`` for kloppy's 0-1 normalized pitch. Others pass through, e.g.
            ``event_types=["shot", "pass"]``.

    Returns:
        A polars DataFrame (pandas with ``return_as_pandas=True``), one row per event; see
        :func:`soccer_events_to_frame` for the columns.

    Raises:
        ImportError: kloppy is not installed -- ``pip install "sportsdataverse[soccer]"``.
        ValueError: ``provider`` is not a supported open-data key.
        AssetFetchError: the events file arrived truncated or corrupt twice (the retry evicts
            kloppy's cached copy first).

    Example:
        Quick start::

            from sportsdataverse.soccer import soccer_open_events
            df = soccer_open_events("statsbomb", 8658)
            print(df.shape)

        Useful parameter combination::

            df_pd = soccer_open_events("statsbomb", 8658, coordinates="statsbomb", return_as_pandas=True)

        Pipeline next step (one line)::

            df.filter(pl.col("event_type") == "SHOT").group_by("team_id").len()

    See Also:
        * `kloppy`_ -- every other provider / file goes through kloppy then :func:`soccer_events_to_frame`
        * `sdvplot pitch_coords`_ -- ``pitch_coords(df, provider="statsbomb")`` for plotting
        * `sdvplotR sdv_pitch_coords`_ -- the R twin

    .. _kloppy: https://kloppy.pysport.org
    .. _sdvplot pitch_coords: https://sdvplot.sportsdataverse.org/
    .. _sdvplotR sdv_pitch_coords: https://sdvplotR.sportsdataverse.org/
    """
    dataset = soccer_open_dataset(provider, match_id, **kwargs)
    return soccer_events_to_frame(dataset, return_as_pandas=return_as_pandas)
