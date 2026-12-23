"""One season of a published release, for the tools that write a table beside themselves."""

from __future__ import annotations

from collections.abc import Callable

import polars as pl


def release_season(load: Callable[[list[int]], pl.DataFrame], year: int) -> pl.DataFrame:
    """``load([year])``, or an error when the release has no rows for that year.

    A release loader only warns about a missing season and returns an empty frame. A tool that pools seasons would
    then write its usual file from the seasons it did find, with nothing in the file to say so.
    """
    frame = load([year])
    if frame.is_empty():
        raise ValueError(f"{getattr(load, '__name__', load)}([{year}]) returned no rows: the season is not published")
    return frame
