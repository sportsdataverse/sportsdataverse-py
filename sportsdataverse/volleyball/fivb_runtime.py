"""HTTP getter for the FIVB's VIS web service (``www.fivb.org/vis2009``): international volleyball and beach volleyball.

No key for public data. The service has one POST route: its body is an XML request naming a list, the fields wanted and
a filter. The wrappers pass a list name and plain filter values, and this module writes the XML.
"""

from __future__ import annotations

from typing import Any
from xml.sax.saxutils import quoteattr

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed, nodes
from sportsdataverse.errors import AssetFetchError

__all__: list = []

HOST = "https://www.fivb.org/vis2009"
FEED = LeagueFeed()

_SETS = " ".join(f"PointsTeam{team}Set{n}" for n in range(1, 6) for team in "AB")
_SCORE = "No NoInTournament NoTournament TeamAName TeamBName MatchPointsA MatchPointsB Status"
#: The fields each list is asked for.
FIELDS = {
    "GetVolleyTournamentList": "No Name Season Gender StartDate EndDate Type",
    "GetVolleyMatchList": f"{_SCORE} DateLocal TimeLocal City Hall TeamACode TeamBCode {_SETS}",
    "GetBeachTournamentList": "No Code Name Season Gender StartDateMainDraw EndDateMainDraw CountryCode Type",
    "GetBeachMatchList": f"{_SCORE} LocalDate LocalTime Court RoundName {_SETS.split(' PointsTeamASet4')[0]}",
}


def request_xml(body: dict[str, Any]) -> dict[str, str]:
    """The form body of one list request.

    Args:
        body: ``operation`` (a :data:`FIELDS` key) and the filter attributes; ``None`` values are dropped.

    Returns:
        ``{"Request": <the XML request>}``.

    Raises:
        ValueError: no filter value. The service would answer with every row it holds.
    """
    wire = {k: _rt._wire_text(v) for k, v in body.items() if v is not None}
    operation = wire.pop("operation", "")
    if not wire:
        raise ValueError("name a tournament or a date: without one the service answers with every row it holds")
    attributes = " ".join(f"{name}={quoteattr(value)}" for name, value in wire.items())
    fields = quoteattr(FIELDS.get(operation, "No"))
    return {
        "Request": f"<Requests><Request Type={quoteattr(operation)} Fields={fields}>"
        f"<Filter {attributes}/></Request></Requests>"
    }


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """POST one list request (``data`` from :func:`request_xml`).

    Returns:
        The service's JSON object. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404.
        ValueError: HTTP 400 / 422.
        AssetFetchError: any other non-2xx after retries, a dead connection, a body that is not JSON, or an error
            the service reports inside an HTTP 200.
    """
    raw = FEED.get(url, params, **kwargs)
    errors = [error for response in nodes(raw, "responses") for error in nodes(response, "errors")]
    if errors:
        raise AssetFetchError(
            f"{_rt._where(url)} refused the request: {errors[0].get('code')} {errors[0].get('detail')}"
        )
    return raw
