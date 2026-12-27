"""Page getter for the Athletes Unlimited Softball League's site, theausl.com.

The league has no public data route, so the tables its pages print are read. sdv-py reads a page only when you call a
function, one request at a time, and publishes no data from it.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._site_pages import SitePages, tables

__all__: list = []

HOST = "https://theausl.com"
FEED = SitePages(
    {
        r"/(?P<season>\d{4})/schedule": tables,
        r"/(?P<season>\d{4})/standings": tables,
        r"/(?P<season>\d{4})/stats(?:/(?:team/)?(?:batting|pitching|fielding))?": tables,
    }
)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one page of the site and read its tables.

    Args:
        url: The fully built page URL.
        params: Query values; the pages take none.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        The page's tables as a JSON object, stamped with the request.

    Raises:
        NoDataError: HTTP 404, a season the site has no page for.
        ValueError: HTTP 400 or 422.
        AssetFetchError: any other failed request, or a page without a table.
    """
    return FEED.get(url, params, **kwargs)
