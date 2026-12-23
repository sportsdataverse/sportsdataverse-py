"""Offline tests for the sports247_site_pages stem (247sports.com front-end page
models): the transport-injectable auth-free runtime, the generic FK-surfacing +
string-numeric-cast parser on real captures, and wrapper wiring."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

FIXTURES = Path(__file__).parent / "fixtures" / "sports247_site_pages"


def _load(stem: str):
    return json.loads((FIXTURES / f"{stem}.json").read_text(encoding="utf-8"))


# ===========================================================================
# Runtime (transport-injectable _get; auth-free; no trailing-slash rewrite)
# ===========================================================================


def test_get_does_not_append_trailing_slash():
    # site-pages URLs terminate in .json; a trailing slash would 404
    from sportsdataverse.cfb.sports247_site_pages_runtime import _get

    seen = {}

    def fake(url, params, headers, proxy_url):
        seen["url"] = url
        return 200, '{"Key": 24099}'

    _get("https://247sports.com/Institution/24099.json", transport=fake)
    assert seen["url"] == "https://247sports.com/Institution/24099.json"  # unchanged


def test_get_sends_no_authorization_header():
    from sportsdataverse.cfb.sports247_site_pages_runtime import _get

    seen = {}

    def fake(url, params, headers, proxy_url):
        seen["auth"] = headers.get("Authorization")
        seen["ua"] = headers.get("User-Agent")
        return 200, "[]"

    _get("https://247sports.com/Institution.json", {"items": 50}, transport=fake)
    assert seen["auth"] is None  # no JWT / bearer on the site-pages surface
    assert seen["ua"]  # browser UA present


def test_get_strips_none_params_and_parses_array():
    from sportsdataverse.cfb.sports247_site_pages_runtime import _get

    seen = {}

    def fake(url, params, headers, proxy_url):
        seen["params"] = params
        return 200, '[{"Key": 1}]'

    out = _get(
        "https://247sports.com/Institution.json",
        {"items": 50, "Page": None},
        transport=fake,
    )
    assert out == [{"Key": 1}]
    assert seen["params"] == {"items": 50}


def test_get_raises_on_non_200_or_bad_json():
    # A refusal or a non-JSON 200 is a failed fetch, never an empty payload (was ``{}``).
    from sportsdataverse.cfb.sports247_site_pages_runtime import _get
    from sportsdataverse.errors import AssetFetchError

    with pytest.raises(AssetFetchError):
        _get("https://247sports.com/Institution.json", transport=lambda *a: (403, ""))
    with pytest.raises(AssetFetchError):
        _get("https://247sports.com/Institution.json", transport=lambda *a: (200, "<html>"))
    with pytest.raises(AssetFetchError, match="empty body"):  # only 204/205 mean "nothing"
        _get("https://247sports.com/Institution.json", transport=lambda *a: (200, ""))
    assert _get("https://247sports.com/Institution.json", transport=lambda *a: (204, "")) == {}


# ===========================================================================
# Parser (FK-surfacing + string-numeric cast) on real captures
# ===========================================================================


def test_single_object_capture_is_one_row_with_int_fk_and_cast_numerics():
    from sportsdataverse.cfb.sports247_site_pages_parsers import parse_sports247_site_page

    df = parse_sports247_site_page(_load("institution"))
    assert df.height == 1
    assert {"key", "name", "location", "state", "latitude"}.issubset(df.columns)
    assert df.schema["key"].is_integer()  # bare int PK
    assert df.schema["location"].is_integer()  # bare int FK, surfaced, NOT traversed
    assert df.schema["state"].is_integer()  # bare int FK
    assert df.schema["latitude"] == pl.Float64  # string "0.000000" cast to real dtype
    assert df.schema["name"] == pl.Utf8  # genuine string stays Utf8


def test_array_capture_with_inlined_player_flattens_fk_columns():
    from sportsdataverse.cfb.sports247_site_pages_parsers import parse_sports247_site_page

    df = parse_sports247_site_page(_load("recruits_season"))
    assert df.height > 1
    # inlined Player object -> flattened (sep="_"); bare FK ints surfaced not inlined
    assert {"key", "player_key", "player_full_name", "institution", "player_sport"}.issubset(df.columns)
    assert df.schema["player_key"].is_integer()


def test_genuine_string_numeric_hybrids_stay_utf8():
    from sportsdataverse.cfb.sports247_site_pages_parsers import parse_sports247_site_page

    # Rankable="True" and Height="6-5" style values must NOT be coerced numeric.
    df = parse_sports247_site_page(_load("institution"))
    assert df.schema["rankable"] == pl.Utf8


def test_event_primary_color_stays_text():
    """B-M18: ``"000000"`` passed the no-new-nulls check and became Int64 0 on event.json only."""
    from sportsdataverse.cfb.sports247_site_pages_parsers import parse_sports247_site_page

    df = parse_sports247_site_page(_load("event"))
    assert df.schema["primary_color"] == pl.Utf8
    assert df["primary_color"].to_list() == ["000000"]
    assert df.schema["key"].is_integer()  # a real integer column still casts


@pytest.mark.parametrize(
    ("stem", "column", "value"),
    [("recruitment_finalchoice", "jersey", "3"), ("institution_location", "postal_code", "32605")],
)
def test_jersey_and_postal_code_stay_text(stem, column, value):
    """Labels, not quantities: one dtype whatever the capture holds, so "00" / "02134" keep their zeros."""
    from sportsdataverse.cfb.sports247_site_pages_parsers import parse_sports247_site_page

    df = parse_sports247_site_page(_load(stem))
    assert df.schema[column] == pl.Utf8
    assert df[column].to_list() == [value]


def test_colour_without_leading_zero_and_zero_padded_text_stay_text():
    """A color such as ``"990000"`` is a label too; any other zero-padded column keeps its zeros."""
    from sportsdataverse.cfb.sports247_site_pages_parsers import _cast_numeric_strings

    df = _cast_numeric_strings(pl.DataFrame({"primary_color": ["990000"], "code": ["007"], "rank": ["7"]}))
    assert df.schema["primary_color"] == pl.Utf8 and df.schema["code"] == pl.Utf8
    assert df["code"].to_list() == ["007"]
    assert df.schema["rank"] == pl.Int64


def test_zero_coordinates_are_null_and_real_ones_kept():
    """B-M18: 247's ``"0.000000"`` no-location sentinel is null, not a point off the coast of Africa."""
    from sportsdataverse.cfb.sports247_site_pages_parsers import parse_sports247_site_page

    df = parse_sports247_site_page(_load("institution_list"))
    assert df.schema["latitude"] == pl.Float64 and df.schema["longitude"] == pl.Float64
    assert df["latitude"].null_count() == df["longitude"].null_count() == 3
    assert df["latitude"].drop_nulls().to_list() == [40.622601, 41.785476]
    assert (df["latitude"] == 0).sum() == 0 and (df["longitude"] == 0).sum() == 0


def test_only_a_zero_zero_pair_is_the_sentinel():
    """R48b-5: a lone zero is a real place (the equator / the Greenwich meridian); only (0, 0) is unknown."""
    from sportsdataverse.cfb.sports247_site_pages_parsers import _cast_numeric_strings

    df = _cast_numeric_strings(
        pl.DataFrame(
            {
                "hometown_latitude": ["0.000000", "0.000000", "51.4779"],
                "hometown_longitude": ["0.000000", "32.58", "0.000000"],
            }
        )
    )
    assert df["hometown_latitude"].to_list() == [None, 0.0, 51.4779]
    assert df["hometown_longitude"].to_list() == [None, 32.58, 0.0]


@pytest.mark.parametrize("payload", [None, {}, [], "nope", 3])
def test_zero_row_on_empty_or_malformed(payload):
    from sportsdataverse.cfb.sports247_site_pages_parsers import parse_sports247_site_page

    assert parse_sports247_site_page(payload).height == 0


def test_returns_pandas_when_asked():
    import pandas as pd

    from sportsdataverse.cfb.sports247_site_pages_parsers import parse_sports247_site_page

    assert isinstance(parse_sports247_site_page(_load("institution"), return_as_pandas=True), pd.DataFrame)


# ===========================================================================
# Generated wrapper wiring
# ===========================================================================


def test_wrappers_route_fixtures_through_parser(monkeypatch):
    import sportsdataverse.cfb.sports247_site_pages as sp

    monkeypatch.setattr(sp, "_get", lambda *a, **k: _load("institution"))
    df = sp.sports247_site_pages_institution(key=24099)
    assert isinstance(df, pl.DataFrame) and "location" in df.columns
    assert isinstance(sp.sports247_site_pages_institution(key=24099, return_parsed=False), dict)


def test_wrappers_exported_from_cfb_package():
    from sportsdataverse.cfb import (
        sports247_site_pages_institution,
        sports247_site_pages_season_recruits,
    )

    assert callable(sports247_site_pages_institution)
    assert callable(sports247_site_pages_season_recruits)


@pytest.mark.parametrize(
    ("number", "second"),
    [("3", None), ("3", {"Jersey": None}), ("3.0", {"Jersey": None})],
    ids=["int", "int_with_null", "float_with_null"],
)
def test_a_jersey_shipped_as_a_json_number_is_text(number, second):
    """CodeRabbit PRRT_..Swdh: ``"Jersey": 3`` (a JSON number) skipped the text rule and stayed numeric,
    so the dtype depended on the payload; a Float64 one (a JSON ``3.0``) must still read "3", never "3.0"."""
    from sportsdataverse.cfb.sports247_site_pages_parsers import parse_sports247_site_page

    raw = json.loads(
        (FIXTURES / "recruitment_finalchoice.json")
        .read_text(encoding="utf-8")
        .replace('"Jersey":"3"', f'"Jersey":{number}')
    )
    rows = [raw] if second is None else [raw, {**raw, **second}]
    df = parse_sports247_site_page(rows)
    assert df.schema["jersey"] == pl.Utf8
    assert df["jersey"].to_list() == ["3"] + ([None] if second else [])
