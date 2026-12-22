"""HTTP getter for the JSON API behind lpga.com and epsontour.com (one API, a host per tour).

No key. The routes are undocumented: sdv-py calls them only when you run a function, one request at a time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed

__all__: list = []

HOST = "https://www.lpga.com/-"
#: The API's host by the ``tour`` argument every function takes.
HOSTS = {"lpga": HOST, "epson": "https://www.epsontour.com/-"}
FEED = LeagueFeed()

_STATS_PAGE = "/stats-and-rankings"
#: ``section`` of ``lpga_stat_tables``, and the site page that lists its tables.
SECTIONS = {
    "strokes_gained": _STATS_PAGE,
    **{
        name: f"{_STATS_PAGE}/{name.replace('_', '-')}"
        for name in (
            "putting",
            "driving",
            "approach_the_green",
            "around_the_green",
            "scoring",
            "money_and_finishes",
            "points",
        )
    },
}


def _choice(name: str, value: Any, known: dict[str, str]) -> str:
    try:
        return known[str(value).lower()]
    except KeyError:
        raise ValueError(f"{name} must be one of {', '.join(known)}, not {value!r}") from None


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one route from the site of the ``tour`` in ``params`` (``"lpga"`` when there is none).

    Args:
        url: The fully built route URL, on the LPGA host.
        params: Query values. ``tour`` picks the host and ``section`` the statistics page; neither is sent.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        The JSON object, stamped with the request (``tour`` included).

    Raises:
        NoDataError: HTTP 404, an unknown season, statistic table or profile.
        ValueError: HTTP 400 or 422, or an unknown ``tour`` or ``section``.
        AssetFetchError: any other failed request.
    """
    query = {k: v for k, v in (params or {}).items() if v is not None}
    tour = str(query.pop("tour", "lpga")).lower()
    host = _choice("tour", tour, HOSTS)
    if "section" in query:
        query["url"] = _choice("section", query.pop("section"), SECTIONS)
    return FEED.get(url.replace(HOST, host, 1), query, stamp={**query, "tour": tour}, **kwargs)
