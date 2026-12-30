"""Exercise the soccer response boundary with captured payloads, before parsing."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import Mock

import pytest
from requests import Response

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.soccer import football_data_runtime as football
from sportsdataverse.soccer import uefa_runtime as uefa
from sportsdataverse.soccer.mls import mls_api_runtime as mls
from sportsdataverse.soccer.nwsl import nwsl_api_runtime as nwsl

FIX = Path(__file__).parents[1] / "fixtures"


def _response(body: bytes, content_type: str = "application/json", status: int = 200) -> Response:
    response = Response()
    response.status_code = status
    response._content = body
    response.encoding = "utf-8"
    response.headers["Content-Type"] = content_type
    return response


@pytest.mark.parametrize("runtime, folder", [(mls, "mls_api"), (nwsl, "nwsl_api"), (uefa, "uefa")])
def test_collections_retain_identifiers_and_source_order(monkeypatch, runtime, folder):
    files = sorted((FIX / folder).glob("*.json"))
    assert files
    for file in files:
        raw = file.read_bytes()
        monkeypatch.setattr(runtime, "download", Mock(return_value=_response(raw)))
        assert runtime._get(file.as_uri()) == json.loads(raw)


def test_csv_text_is_unchanged(monkeypatch):
    files = sorted((FIX / "football_data").glob("*.csv"))
    assert files
    for file in files:
        raw = file.read_bytes()
        monkeypatch.setattr(football, "download", Mock(return_value=_response(raw, "text/csv")))
        assert football._get(file.as_uri()) == raw.decode()


@pytest.mark.parametrize("bom, encoding", [(b"", "utf-8"), (b"\xef\xbb\xbf", "ISO-8859-1")])
def test_mislabeled_html_fails(monkeypatch, bom, encoding):
    page = (FIX / "khl_rest/servicepipe_challenge.html").read_bytes()
    response = _response(bom + page, "text/plain")
    response.encoding = encoding
    monkeypatch.setattr(football, "download", Mock(return_value=response))
    with pytest.raises(AssetFetchError):
        football._get("https://www.football-data.co.uk/fixtures.csv")


@pytest.mark.parametrize("runtime", [mls, nwsl, uefa, football])
def test_json_collections_and_no_content_are_distinct_from_failures(monkeypatch, runtime):
    url = "https://api.openligadb.de/getlastchangedate/bl1/2023/1"
    # A real string route supported by the underlying decoder, never by these readers.
    timestamp = (FIX / "openligadb/getlastchangedate__league__season__group.json").read_bytes()
    monkeypatch.setattr(runtime, "download", Mock(return_value=_response(timestamp)))
    with pytest.raises(AssetFetchError, match="object or array"):
        runtime._get(url)

    # Exercise the object and array contracts with unmodified soccer captures.
    single = (FIX / "mls_api/statsapi_match_single.json").read_bytes()
    monkeypatch.setattr(runtime, "download", Mock(return_value=_response(single)))
    assert runtime._get("https://stats-api.mlssoccer.com/matches/MLS-MAT-0009H8") == json.loads(single)

    url = "https://match.uefa.com/v5/matches"
    raw = (FIX / "uefa/match__v5__matches.json").read_bytes()
    monkeypatch.setattr(runtime, "download", Mock(return_value=_response(raw)))
    assert runtime._get(url) == json.loads(raw)
    monkeypatch.setattr(runtime, "download", Mock(return_value=_response(raw.rstrip()[:-1])))
    with pytest.raises(AssetFetchError):
        runtime._get(url)
    for status in (204, 205):
        monkeypatch.setattr(runtime, "download", Mock(return_value=_response(b"", status=status)))
        assert runtime._get(url) == {}
    for status, error in ((200, AssetFetchError), (404, NoDataError), (422, ValueError)):
        monkeypatch.setattr(runtime, "download", Mock(return_value=_response(b"", status=status)))
        with pytest.raises(error):
            runtime._get(url)
