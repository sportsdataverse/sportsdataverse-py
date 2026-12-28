"""Runtime for the generated ``ibba_segev`` wrappers (Segev Stats JSON-RPC, ``stats.segevstats.com``, keyless).

Measured against the live host (2026-10-12):

* **One flat game-id space.** ``game_id`` is the only parameter; there is no season (the season of a game is
  its tip-off time, or the IBBA game that names it in ``ExternalID``). Ids mix every competition Segev scores
  (men's, women's, Leumit, youth, school, pre-season): the header's ``competition.name`` says which.
* **JSON served as ``text/html``.** The body is JSON whatever the content type says; the three methods are
  ``getGameInfo``, ``getBoxScore`` and ``getActions`` (no game list exists).
* **Errors are HTTP 200.** ``{"result": {"success": false}, "error": {...}}``: code ``-32000`` (``game not
  found``, what an unknown id answers) is ``NoDataError``; any other code is ``AssetFetchError``.
* **Silent wrong answers, all refused** (fail closed, type-strict compares): a body without the method's block;
  a ``gameId`` other than the one asked for; a game that is not finished (``gameFinished`` is not ``true``, and for
  ``getActions`` the clock does not run down to 0:00 in the last period either: the scorer sometimes forgets
  the flag).

Error vocabulary. ``NoDataError``: HTTP 404, ``game not found``, a game with no actions.
``ValueError``: a ``game_id`` that is not a positive integer, an unknown method, HTTP 400 / 422.
``AssetFetchError``: any other non-200 (429 / 502 / 503 / 504 retried three times, spaced by
``dl_utils.download`` and honoring ``Retry-After``), a dead connection, an empty or non-JSON body, an error
or changed envelope, a wrong-scope or unfinished game.

Every attempt, retries included, goes through the shared ``basketball_runtime.SESSION`` and so waits its turn
(at least 1 s per host).
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta
from itertools import pairwise
from typing import Any, Dict, Optional
from urllib.parse import urlsplit

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.basketball.basketball_runtime import SESSION
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__ = ["REQUEST_KEY", "METHODS"]

URL = "https://stats.segevstats.com/realtimestat_heb/api/"
REQUEST_KEY = "_request"
ATTEMPTS = 3
TIMEOUT = 60
RETRY_STATUSES = frozenset({429, 502, 503, 504})
METHODS = frozenset({"getGameInfo", "getBoxScore", "getActions"})
NOT_FOUND = "-32000"  # the JSON-RPC code of "game not found"
#: Seconds without a play that a whole game may have. The longest in 82 unflagged ones of 2023-26 is 84, and in the
#: flagged ones 195; the games that had lost plays have 535 and more.
MAX_SILENCE = 240
#: The same before the last buzzer, where lost plays leave no gap between two others: 123 there, once 195.
LAST_SILENCE = 130


def _fail(msg: str) -> AssetFetchError:
    return AssetFetchError(msg)


def _fetch(params: Dict[str, Any]) -> Any:
    """GET through the throttled session; every attempt waits its turn. Returns the final response."""
    with _rt._transport_errors(URL):  # redacted, chained AssetFetchError
        return download(
            URL,
            params=params,
            session=SESSION,
            timeout=TIMEOUT,
            num_retries=ATTEMPTS - 1,
            retry_statuses=RETRY_STATUSES,
            cache_ttl=0,
        )


def _same(a: Any, b: Any) -> bool:
    """Type-strict equality: a string never equals an integer, so an echoed ``"50"`` is not ``50``."""
    return type(a) is type(b) and a == b


def _left(action: Dict[str, Any]) -> Optional[int]:
    """The seconds left in the period, or ``None`` without a clock."""
    clock = re.fullmatch(r"(\d+):(\d\d)", str(action.get("quarterTime")))
    return int(clock[1]) * 60 + int(clock[2]) if clock else None


def _played_out(info: Dict[str, Any], actions: Any) -> bool:
    """The plays are those of a whole game: the scorer sometimes never sets ``gameFinished`` for one that is over.

    It began more than a day ago. The clock runs down to 0:00 in the last period, and the score is not level. Every
    period has points, and no ``MAX_SILENCE`` without a play (``LAST_SILENCE`` before the buzzer): a game with rows to
    the end had lost most of its last quarter.
    """
    if not isinstance(actions, list) or not actions or not all(isinstance(a, dict) for a in actions):
        return False
    # not the last row's period: a correction of the fourth can come in overtime
    period = max((a["quarter"] for a in actions if type(a.get("quarter")) is int), default=0)
    periods = info.get("numberOfQuarters")
    if type(periods) is not int or period < max(periods, 4):
        return False
    score = next((str(a["score"]).split("-") for a in reversed(actions) if a.get("score")), [])
    if len(score) != 2 or score[0].strip() == score[1].strip():
        return False
    # a correction can follow the buzzer, with an earlier time; and a period can open with the 0:00 of the one before
    clock = [_left(a) for a in actions if a.get("quarter") == period]
    late = next((i for i, left in enumerate(clock) if left and left <= LAST_SILENCE), len(clock))
    if 0 not in clock[late:]:
        return False
    try:  # Israel's time; at the buzzer free throws may still come
        if datetime.now() - datetime.fromisoformat(str(info.get("time"))) < timedelta(days=1):
            return False
    except (TypeError, ValueError):  # no time, or one with a zone
        return False
    for number in range(1, period + 1):
        # the operator's clock rows come all the time, also where plays are missing
        part = [a for a in actions if a.get("quarter") == number and a.get("type") != "clock"]
        left = sorted({0, 600 if number <= 4 else 300, *(s for a in part if (s := _left(a)) is not None)})
        if not any(a.get("score") for a in part) or max(b - a for a, b in pairwise(left)) > MAX_SILENCE:
            return False
        if number == period and left[1] > LAST_SILENCE:
            return False
    return True


def _rpc_result(game_id: int, body: Any, where: str) -> dict[str, Any]:
    if not isinstance(body, dict) or "result" not in body or "error" not in body:
        raise _fail(f"{where}: not a JSON-RPC envelope")
    err = body["error"]
    if err is not None:
        code = err.get("code") if isinstance(err, dict) else None
        if _same(code, NOT_FOUND):
            raise NoDataError(f"{where}: game {game_id} not found")
        raise _fail(f"{where}: rpc error code {code!r}")
    result = body["result"]
    if not isinstance(result, dict) or result.get("success") is not True:
        raise _fail(f"{where}: result.success is not true")
    return result


def _validate(method: str, game_id: int, body: Any, where: str) -> None:
    """Refuse everything that is not this method's finished-game answer for ``game_id``."""
    result = _rpc_result(game_id, body, where)
    if method == "getBoxScore":
        box = result.get("boxscore")
        info = box.get("gameInfo") if isinstance(box, dict) else None
        if not isinstance(box, dict) or not all(isinstance(box.get(k), dict) for k in ("homeTeam", "awayTeam")):
            raise _fail(f"{where}: no boxscore with two teams")
    else:
        info = result.get("gameInfo")
    if not isinstance(info, dict):
        raise _fail(f"{where}: no gameInfo")
    if not _same(info.get("gameId"), str(game_id)):
        raise _fail(f"{where}: out of scope: gameId={info.get('gameId')!r}, asked {game_id}")
    if method == "getActions" and not result.get("actions"):
        raise NoDataError(f"{where}: game {game_id} has no actions")
    finished = info.get("gameFinished") is True
    if not finished and not (method == "getActions" and _played_out(info, result.get("actions"))):
        raise _fail(f"{where}: game {game_id} is not final (gameFinished is not true)")


@_rt._no_content_is_empty
def _get(url: str, params: Optional[dict] = None, **kwargs: Any) -> Dict[str, Any]:
    """GET one Segev method, refuse every wrong answer, return the JSON-RPC envelope with the request stamped.

    Args:
        url: the URL a generated wrapper built (``stats.segevstats.com/realtimestat_heb/api/``).
        params: ``method`` (``getGameInfo`` / ``getBoxScore`` / ``getActions``) and ``game_id`` (a positive
            integer); ``None`` values are dropped.
        **kwargs: accepted from the generated wrappers; none is supported, so any raises.

    Returns:
        The parsed envelope with ``_request`` = ``{"method": ..., "game_id": ...}``.

    Raises:
        NoDataError: HTTP 404, ``game not found``, a game with no actions.
        ValueError: a bad method or ``game_id``, or HTTP 400 / 422.
        AssetFetchError: any other failed or wrong answer (see the module docstring).
        TypeError: an unsupported keyword argument.
    """
    if kwargs:
        raise TypeError(f"unsupported argument(s) for a Segev request: {sorted(kwargs)}")
    parts = urlsplit(url)
    if f"{parts.scheme}://{parts.netloc}{parts.path}" != URL:
        raise ValueError(f"not a Segev route: {_rt._where(url)}")
    q = {k: v for k, v in (params or {}).items() if v is not None}
    method, gid = q.get("method"), q.get("game_id")
    if method not in METHODS:
        raise ValueError(f"method must be one of {sorted(METHODS)}; got {method!r}")
    if isinstance(gid, bool) or not isinstance(gid, (int, str)) or not str(gid).strip().isdigit() or int(gid) < 1:
        raise ValueError(f"game_id must be a positive integer; got {gid!r}")
    game_id = int(gid)
    where = _rt._where(URL)
    resp = _fetch({"method": method, "game_id": game_id})
    status = getattr(resp, "status_code", None)
    _rt._check_no_content(status)  # a 204 / 205 is {} (EX-SYNC-a)
    if status == 404:
        raise NoDataError(f"{where} answered HTTP 404")
    if status in (400, 422):
        raise ValueError(f"{where} rejected the request: HTTP {status}")
    if status != 200:
        raise _fail(f"{where} answered HTTP {status}, not 200")
    text = getattr(resp, "text", "") or ""
    if not text.strip():
        raise _fail(f"{where} answered HTTP 200 with an empty body")
    try:
        body = json.loads(text)  # served as text/html; the body is JSON
    except ValueError:
        raise _fail(f"{where} answered a body that is not JSON") from None
    _validate(method, game_id, body, where)
    body[REQUEST_KEY] = {"method": method, "game_id": game_id}
    return body
