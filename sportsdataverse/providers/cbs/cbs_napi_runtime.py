"""Runtime getter for the generated CBS Sports NAPI wrappers (:mod:`sportsdataverse.providers.cbs.cbs_napi`).

The generated module imports ``_get`` from here (``getter_module`` in
``tools/codegen/endpoints/cbs_napi.yaml``, written by ``tools/codegen/gen_cbs.py``). It is the
shared :func:`sportsdataverse._codegen_runtime._get` plus one rule: NAPI answers an unknown id
with HTTP 200 and ``{"warnings": [{"code": 404, "type": "NotFoundException", ...}]}``
(``tests/fixtures/cbs_napi/warnings_404.json``). That is "nothing here", so it raises
:class:`~sportsdataverse.errors.NoDataError` instead of parsing to a zero-row frame (B-L60).

On 2026-12-22 the routes checked answered HTTP 401, ``requireAuth: true`` with an allow list
(``tests/fixtures/cbs_napi/auth_401.json``). CBS serves the content API only to callers that present the
``access_token`` its own web/app JS carries: the public ``sportsmediajs`` bundle hard-codes it for the
``getTorqStateFile`` JSONP fallback, it rotates by addition (old values keep working), and sent as an
``?access_token=`` query param it reopens every ``/napi/resource/...`` route (verified 2027-01-02 on the
scoring plays / drives / scoreboard / playerStats routes, NFL and CFB). :func:`_get` sends it on every
request; override or clear it with ``SDV_PY_CBS_ACCESS_TOKEN`` (an empty value sends none, restoring the 401).
"""

from __future__ import annotations

import os
import re
from typing import Any

from sportsdataverse import _codegen_runtime
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__ = ["_get"]

#: The ``access_token`` cbssports.com's public ``sportsmediajs`` JS sends on every NAPI request. It is
#: open (hard-coded and shipped in the page bundle) and the owner has cleared its use (2027-01-02).
_ACCESS_TOKEN = "23acc7742eb3f95c4f162e969caa4aed380a4bc8"


def _access_token() -> str | None:
    """The token to send, or None. ``SDV_PY_CBS_ACCESS_TOKEN`` overrides it; an empty value clears it."""
    token = os.environ.get("SDV_PY_CBS_ACCESS_TOKEN", _ACCESS_TOKEN)
    return token or None


def _get(url: str, params: dict | None = None, **kwargs: Any) -> Any:
    """GET a NAPI route as JSON (see :func:`sportsdataverse._codegen_runtime._get`).

    The public ``access_token`` (see the module docstring) is added to the query string unless the
    caller already set one (pass ``params={"access_token": None}`` to force the anonymous 401).

    Raises:
        NoDataError: the host answered 404, or HTTP 200 with a ``warnings`` entry whose
            ``code`` is 404 (NAPI's unknown-id answer).
        ValueError: the host answered 400 / 422 -- the request is wrong.
        AssetFetchError: a 401 (the token was rejected -- it may have rotated, or was cleared), any
            other non-2xx after retries, a connection failure after retries, or a 2xx whose body is
            empty (not 204/205) or not JSON.
    """
    params = dict(params or {})
    token = _access_token()
    if token and "access_token" not in params:
        params["access_token"] = token
    try:
        body = _codegen_runtime._get(url, params, **kwargs)
    except AssetFetchError as exc:
        if not re.search(r"answered HTTP 401\b", str(exc)):
            raise
        raise AssetFetchError(
            f"{exc}. CBS serves this API only to callers presenting its public web access_token; the token "
            "sent was rejected (it may have rotated -- set SDV_PY_CBS_ACCESS_TOKEN -- or was cleared)."
        ) from exc
    warnings = body.get("warnings") if isinstance(body, dict) else None
    for warning in warnings if isinstance(warnings, list) else []:
        if isinstance(warning, dict) and warning.get("code") == 404:
            raise NoDataError(
                f"{_codegen_runtime._where(url)} answered HTTP 200 with a 404 warning: {warning.get('message', '')}"
            )
    return body
