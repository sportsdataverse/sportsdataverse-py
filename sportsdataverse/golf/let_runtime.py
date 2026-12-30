"""HTTP getter for the data files behind ladieseuropeantour.com, written by the tour's scoring supplier (OCS Sport).

No key. The files are undocumented: sdv-py reads one only when you run a function. They also hold staff and club
contacts and the site's own keys, which :func:`_get` removes before anything is returned. The response cache is never
used, because it would keep a file as it came.
"""

from __future__ import annotations

import re
from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import REQUEST_KEY, LeagueFeed
from sportsdataverse.errors import NoDataError

__all__: list = []

_EVENT = r"/let/cache/let/(?P<season>\d+)/(?P=season)-(?P<event>[^/]+)"
FEED = LeagueFeed(
    [
        r"/let/cache/let/(?P<season>\d+)/tmticx",
        r"/let/cache/let/(?P<season>\d+)/(?P=season)-ooms-oom-(?P<table>[^/]+)\.json",
        r"/let/cache/let/(?P<season>\d+)/(?P=season)-stats-stats-(?P<statistic>[^/]+)\.json",
        r"/let/cache/let/(?P<season>\d+)/(?P=season)-players-(?P<player>[^/]+)",
        _EVENT + r"-tmticx\.json",
        _EVENT + r"-result-result-PF\.json",
        _EVENT + r"-scores-latest\.json",
        _EVENT + r"-draw-R(?P<round>[^/]+)-draw\.json",
    ]
)
#: Fields that are not about the competition: contacts, addresses, the caddie list, passcodes, bank and payment
#: settings, site keys and advertising.
_PRIVATE = re.compile(
    r"mail|telephone|^tel$|_fax$|^addr|^company_|_manager$|passcode|passocde|bank|^mos_|^mk_|^sms_|_keys?$"
    r"|youtube|google|caddie|administrator|^ad_files$|^fact_sheets$|^medianet$",
    re.IGNORECASE,
)


def _public(node: Any) -> Any:
    """``node`` without the :data:`_PRIVATE` fields, at any depth."""
    if isinstance(node, dict):
        return {k: _public(v) for k, v in node.items() if not _PRIVATE.search(k)}
    return [_public(v) for v in node] if isinstance(node, list) else node


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one data file.

    Args:
        url: The fully built file URL.
        params: Query values; the files take none.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`; ``cache_ttl`` is always 0.

    Returns:
        The JSON object without its contacts and keys, stamped with the request.

    Raises:
        NoDataError: no such season, tournament, round, table or player. The site answers ``{}`` for most, and
            the start of a player id with some other player.
        ValueError: HTTP 400 or 422.
        AssetFetchError: any other failed request.
    """
    body = FEED.get(url, params, **{**kwargs, "cache_ttl": 0})
    asked = body[REQUEST_KEY]
    if len(body) == 1:
        raise NoDataError(f"the Ladies European Tour has no file for {asked}")
    if "player" in asked and str(body.get("member")) != asked["player"]:
        raise NoDataError(f"the Ladies European Tour has no player {asked['player']} in {asked['season']}")
    return {**_public(body), REQUEST_KEY: asked}
