"""Getter for the Next Gen Stats trends routes of ``api.nfl.com`` (the data behind NFL.com's team trends pages).

The routes take the same anonymous token as :mod:`sportsdataverse.nfl.nfl_api_runtime`. A season or team they do not
have is answered with HTTP 200 and ``{}``, which becomes :class:`~sportsdataverse.errors.NoDataError` here.
"""

from __future__ import annotations

from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.errors import NoDataError
from sportsdataverse.nfl import nfl_api_runtime

__all__: list = []

# The insights name the league staff who wrote them, some by e-mail address.
_PRIVATE = frozenset({"createdBy", "updatedBy"})


def _route_query(_url: str, params: dict[str, Any]) -> dict[str, Any]:
    """The query for a wrapper's arguments: a team id is four digits, zero-padded (``610`` is ``"0610"``)."""
    query = {k: v for k, v in params.items() if v is not None}
    if "teamId" in query:
        query["teamId"] = str(query["teamId"]).zfill(4)
    return query


@_rt._no_content_is_empty
def _get(
    url: str, params: dict | None = None, headers: dict[str, str] | None = None, **kwargs: Any
) -> dict[str, Any] | list:
    """GET one trends route.

    Args:
        url: The route's absolute address.
        params: Query values; ``None`` is dropped.
        headers: A :func:`~sportsdataverse.nfl.nfl_games.nfl_headers_gen` dict to reuse; minted when ``None``.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`; ``cache_ttl`` is always 0.

    Returns:
        The JSON object, without the names of the staff who wrote an insight.

    Raises:
        NoDataError: no such season or team. The trends start in 2018.
        ValueError: HTTP 400 or 422, for example a metric the route does not have.
        AssetFetchError: any other failed request.
    """
    query = _route_query(url, params or {})
    resp = nfl_api_runtime._fetch(url, params=query, headers=headers, **{**kwargs, "cache_ttl": 0})
    _rt._check_no_content(resp.status_code)
    body = _rt._json_body(resp, url)
    if body == {}:
        asked = ", ".join(f"{k}={v}" for k, v in query.items()) or "the season in progress"
        raise NoDataError(
            f"NFL.com has no trends for {asked}: they start in 2018, and 2018 and 2020 have no playoff odds"
        )
    if isinstance(body, dict) and isinstance(body.get("blurbs"), list):
        body["blurbs"] = [
            {k: v for k, v in b.items() if k not in _PRIVATE} if isinstance(b, dict) else b for b in body["blurbs"]
        ]
    return body
