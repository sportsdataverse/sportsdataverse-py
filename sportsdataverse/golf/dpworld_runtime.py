"""Page getter for the DP World Tour's site, www.europeantour.com (its three tours).

The site closes its JSON routes to programs, so only the data its pages carry is read: the current season's
schedule, rankings and players. sdv-py reads a page only when you call a function, one request at a time.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._site_pages import SitePages, next_props

__all__: list = []

HOST = "https://www.europeantour.com"
TOURS = ("dpworld-tour", "hotelplanner-tour", "legends-tour")
_TOUR = rf"/(?P<tour>{'|'.join(TOURS)})"
FEED = SitePages(
    {
        rf"{_TOUR}/schedule": next_props("scheduleData"),
        rf"{_TOUR}/rankings": next_props("initialRankingData"),
        rf"{_TOUR}/players": next_props("initialPlayerListingData", "initialRecentWinnersData"),
    }
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one page of the site and read its data.

    Args:
        url: The fully built page URL.
        params: Query values.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        The page's data as a JSON object, stamped with the request.

    Raises:
        ValueError: an unknown ``tour``, or HTTP 400 or 422.
        NoDataError: HTTP 404.
        AssetFetchError: any other failed request, or a page without its data.
    """
    if not url.startswith(f"{HOST}/") or not FEED.path_args(url):
        tour = url.removeprefix(HOST).strip("/").split("/")[0]
        raise ValueError(f"tour must be one of {', '.join(TOURS)}, not {tour!r}")
    return FEED.get(url, params, **kwargs)
