"""Venue weather fetchers on real captured IEM / NCEI responses (``tests/fixtures/venues_weather/``).

Transport is mocked at ``weather.download``; every body is a real capture (see the fixture README).
The issued-before tests use the real MOS model-cycle times in those captures: each MOS file also holds
the run whose cycle equals the cutoff, which was published after it and must never come back.
"""

from __future__ import annotations

import datetime as dt
import json
import math
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.venues import _era5 as era5_module
from sportsdataverse.venues import weather as w
from sportsdataverse.venues import (
    weather_forecast_as_issued,
    weather_observed,
    weather_observed_at_venue,
    weather_reanalysis,
    weather_stations_nearest,
)

FIXTURES = Path(__file__).parents[1] / "fixtures" / "venues_weather"
UTC = dt.timezone.utc
KICKOFF = dt.datetime(2023, 1, 15, 18, tzinfo=UTC)  # Bills vs Dolphins wild card, Orchard Park


class _Resp:
    def __init__(self, text: str, status: int = 200) -> None:
        self.text = text
        self.status_code = status


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch):
    """Serve fixture bodies in order, each only to the host path it was captured from; record requests."""
    calls: list[tuple[str, dict[str, Any]]] = []
    queue: list[tuple[str, Any]] = []

    def fake_download(url: str, params: Any = None, **kw: Any) -> _Resp:
        calls.append((url, dict(params or {})))
        if not queue:
            raise AssertionError(f"unexpected request {url}")
        want, answer = queue.pop(0)
        assert url == want, f"request went to {url}, the fixture was captured from {want}"
        if isinstance(answer, Exception):
            raise answer
        return answer

    def serve(*names: str, status: int = 200) -> None:
        for n in names:
            queue.append((_URL_OF[n.split("_", 1)[0]], _Resp((FIXTURES / n).read_text(encoding="utf-8"), status)))

    def answer(url: str, resp: Any) -> None:
        queue.append((url, resp))

    monkeypatch.setattr(w, "download", fake_download)
    w._station_table.cache_clear()
    yield serve, calls, answer
    w._station_table.cache_clear()


_URL_OF = {"ghcnh": w.GHCNH_STATIONS_URL, "asos": w.IEM_ASOS_URL, "mos": w.IEM_MOS_URL}


# --- nearest station -------------------------------------------------------------------------


def test_nearest_station_to_highmark_is_buffalo_and_skips_non_airport_rows(served) -> None:
    serve, calls, _ = served
    serve("ghcnh_station_list_trimmed.csv")
    df = weather_stations_nearest(42.7738, -78.7870, n=3)
    assert calls[0][0] == w.GHCNH_STATIONS_URL
    assert df.schema == pl.Schema(w.STATIONS_SCHEMA)
    assert df["icao"].to_list() == ["KBUF", "KXNT", "KIAG"]
    assert df["ghcn_id"][0] == "USW00014733"
    assert df["distance_km"].round(1).to_list() == [19.9, 31.3, 39.2]
    # three stations without an ICAO id sit closer than KBUF in the real list; none may come back
    raw = pl.read_csv(FIXTURES / "ghcnh_station_list_trimmed.csv", infer_schema=False)
    assert raw.filter(pl.col("ICAO").is_null()).height > 0
    assert df["icao"].null_count() == 0


def test_nearest_station_abroad_and_distance_cap(served) -> None:
    serve, calls, _ = served
    serve("ghcnh_station_list_trimmed.csv")
    df = weather_stations_nearest(51.6043, -0.0664, n=4, max_distance_km=26)
    assert df["icao"].to_list() == ["EGLC", "EGWU", "EGTI"]
    assert df["country_iso"].unique().to_list() == ["GB"]
    assert (df["distance_km"] <= 26).all()
    lambeau = weather_stations_nearest(44.5013, -88.0622, n=1)  # second call: the list is fetched once
    assert lambeau.select("icao", pl.col("distance_km").round(1)).row(0) == ("KGRB", 3.9)
    assert len(calls) == 1


def test_station_missing_elevation_is_null_not_sentinel(served) -> None:
    serve, _, _ = served
    serve("ghcnh_station_list_trimmed.csv")
    raw = pl.read_csv(FIXTURES / "ghcnh_station_list_trimmed.csv", infer_schema=False)
    assert raw.filter(pl.col("ICAO") == "CYKZ")["ELEVATION"].to_list() == ["-999.9"]  # GHCNh's sentinel
    table = w._station_table()
    assert table.filter(pl.col("icao") == "CYKZ")["elevation_m"].to_list() == [None]
    assert (table["elevation_m"].drop_nulls() > -999).all()


def test_station_list_404_is_a_failed_fetch(served) -> None:
    _, _, answer = served
    answer(w.GHCNH_STATIONS_URL, NoDataError("gone"))
    with pytest.raises(AssetFetchError, match="404"):
        weather_stations_nearest(42.7738, -78.7870)


def test_nearest_station_as_pandas(served) -> None:
    serve, _, _ = served
    serve("ghcnh_station_list_trimmed.csv")
    pdf = weather_stations_nearest(42.7738, -78.7870, n=2, return_as_pandas=True)
    assert list(pdf["icao"]) == ["KBUF", "KXNT"]


@pytest.mark.parametrize(
    "kwargs", [{"lat": 91.0, "lon": 0.0}, {"lat": 0.0, "lon": -181.0}, {"lat": 0, "lon": 0, "n": 0}]
)
def test_nearest_station_rejects_bad_input(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        weather_stations_nearest(**kwargs)


# --- observed --------------------------------------------------------------------------------


def test_observed_buffalo_kickoff_window(served) -> None:
    serve, calls, _ = served
    serve("asos_KBUF_20230115T15_21Z.csv")
    start, end = dt.datetime(2023, 1, 15, 15, tzinfo=UTC), dt.datetime(2023, 1, 15, 21, tzinfo=UTC)
    df = weather_observed("kbuf", start, end)
    url, params = calls[0]
    assert url == w.IEM_ASOS_URL
    assert params["station"] == "KBUF"
    assert params["report_type"] == ["3", "4"]
    assert (params["sts"], params["ets"]) == ("2023-01-15T15:00Z", "2023-01-15T21:00Z")
    assert df.schema == pl.Schema(w.OBSERVED_SCHEMA)
    assert df.height == 9
    assert df["valid_time"].is_sorted()
    row = df.filter(pl.col("valid_time") == dt.datetime(2023, 1, 15, 17, 54, tzinfo=UTC)).row(0, named=True)
    assert (row["station"], row["temp_c"], row["dewpoint_c"], row["rel_humidity_pct"]) == ("BUF", -2.22, -7.22, 68.57)
    assert row["wind_gust_kt"] is None and row["precip_1h_in"] == 0.0
    assert df["weather_kind"].unique().to_list() == ["observed"]


def test_observed_window_is_half_open(served) -> None:
    serve, _, _ = served
    serve("asos_KBUF_20230115T15_21Z.csv")
    end = dt.datetime(2023, 1, 15, 18, 8, tzinfo=UTC)  # a SPECI was reported at exactly 18:08
    df = weather_observed("KBUF", dt.datetime(2023, 1, 15, 15, tzinfo=UTC), end)
    assert df["valid_time"].max() == dt.datetime(2023, 1, 15, 17, 54, tzinfo=UTC)


def test_observed_rejects_naive_and_reversed_windows() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        weather_observed("KBUF", dt.datetime(2023, 1, 15, 15), dt.datetime(2023, 1, 15, 21, tzinfo=UTC))
    with pytest.raises(ValueError, match="after start"):
        weather_observed("KBUF", KICKOFF, KICKOFF)


def test_observed_failed_fetch_is_not_an_empty_window(served) -> None:
    serve, _, _ = served
    serve("asos_KBUF_20230115T15_21Z.csv", status=503)
    with pytest.raises(AssetFetchError):
        weather_observed("KBUF", KICKOFF - dt.timedelta(hours=3), KICKOFF)


# --- forecast as issued: the issued-before rule ------------------------------------------------


def _runtimes(name: str) -> set[dt.datetime]:
    raw = pl.read_csv(FIXTURES / name, infer_schema=False)
    return {dt.datetime.strptime(v, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC) for v in raw["runtime"].unique()}


def test_kickoff_forecast_excludes_the_run_published_after_kickoff(served) -> None:
    serve, calls, _ = served
    serve("mos_KBUF_GFS_before_20230115T18Z.csv")
    # the capture holds the 18Z run: same cycle time as kickoff, published about 4 h later
    assert KICKOFF in _runtimes("mos_KBUF_GFS_before_20230115T18Z.csv")
    df = weather_forecast_as_issued("KBUF", issued_before=KICKOFF)
    assert calls[0][1] == {
        "station": "KBUF",
        "model": "GFS",
        "sts": "2023-01-13T18:00Z",
        "ets": "2023-01-15T18:00Z",
        "format": "csv",
    }
    assert df.schema == pl.Schema(w.FORECAST_SCHEMA)
    assert df["runtime"].unique().to_list() == [dt.datetime(2023, 1, 15, 12, tzinfo=UTC)]
    assert (df["available_at"] < KICKOFF).all()
    assert df["available_at"][0] == dt.datetime(2023, 1, 15, 17, tzinfo=UTC)
    at_ko = df.filter(pl.col("valid_time") == KICKOFF).row(0, named=True)
    assert (
        at_ko["temp_f"],
        at_ko["dewpoint_f"],
        at_ko["cloud_cover"],
        at_ko["wind_dir_deg"],
        at_ko["wind_speed_kt"],
    ) == (
        30.0,
        13.0,
        "BK",
        320.0,
        4.0,
    )
    assert at_ko["lead_hours"] == 6 and at_ko["precip_type"] == "S"
    assert df["issued_before"].unique().to_list() == [KICKOFF]


def test_cutoff_equal_to_publication_time_excludes_the_run(served) -> None:
    serve, _, _ = served
    serve("mos_KBUF_GFS_before_20230115T18Z.csv")
    cutoff = dt.datetime(2023, 1, 15, 17, tzinfo=UTC)  # the 12Z run counts as issued at 17:00, not before
    df = weather_forecast_as_issued("KBUF", issued_before=cutoff)
    assert df["runtime"].unique().to_list() == [dt.datetime(2023, 1, 15, 6, tzinfo=UTC)]
    assert df.filter(pl.col("valid_time") == KICKOFF)["temp_f"].to_list() == [31.0]


def test_all_runs_before_the_cutoff(served) -> None:
    serve, _, _ = served
    serve("mos_KBUF_GFS_before_20230115T18Z.csv")
    df = weather_forecast_as_issued("KBUF", issued_before=KICKOFF, latest_only=False)
    expected = {r for r in _runtimes("mos_KBUF_GFS_before_20230115T18Z.csv") if r + dt.timedelta(hours=5) < KICKOFF}
    assert set(df["runtime"].unique().to_list()) == expected
    assert len(expected) == 8 and KICKOFF not in expected
    assert (df["available_at"] < KICKOFF).all()


def test_day_before_forecast(served) -> None:
    serve, calls, _ = served
    serve("mos_KBUF_GFS_before_20230114T18Z.csv")
    d1 = KICKOFF - dt.timedelta(days=1)
    df = weather_forecast_as_issued("KBUF", issued_before=d1)
    assert (calls[0][1]["sts"], calls[0][1]["ets"]) == ("2023-01-12T18:00Z", "2023-01-14T18:00Z")
    assert df["runtime"].unique().to_list() == [dt.datetime(2023, 1, 14, 12, tzinfo=UTC)]
    row = df.filter(pl.col("valid_time") == KICKOFF).row(0, named=True)
    assert (row["lead_hours"], row["temp_f"], row["dewpoint_f"], row["cloud_cover"], row["pop_6h_pct"]) == (
        30,
        27.0,
        14.0,
        "FW",
        0.0,
    )


def test_avn_era_forecast(served) -> None:
    serve, _, _ = served
    serve("mos_KGRB_AVN_before_20021222T18Z.csv")
    cutoff = dt.datetime(2002, 12, 22, 18, tzinfo=UTC)
    df = weather_forecast_as_issued("KGRB", issued_before=cutoff, model="avn")
    assert df["model"].unique().to_list() == ["AVN"]
    assert df["runtime"].unique().to_list() == [dt.datetime(2002, 12, 22, 12, tzinfo=UTC)]
    assert (df["available_at"] < cutoff).all()


def test_no_mos_abroad_is_an_empty_frame(served) -> None:
    serve, _, _ = served
    serve("mos_EGLC_GFS_before_20231008T1330Z.csv")
    df = weather_forecast_as_issued("EGLC", issued_before=dt.datetime(2023, 10, 8, 13, 30, tzinfo=UTC))
    assert df.height == 0
    assert df.schema == pl.Schema(w.FORECAST_SCHEMA)


def test_cutoff_in_another_zone_is_converted_to_utc(served) -> None:
    serve, calls, _ = served
    serve("mos_KBUF_GFS_before_20230115T18Z.csv")
    eastern = dt.timezone(dt.timedelta(hours=-5))
    df = weather_forecast_as_issued("KBUF", issued_before=dt.datetime(2023, 1, 15, 13, tzinfo=eastern))
    assert calls[0][1]["ets"] == "2023-01-15T18:00Z"
    assert df["runtime"].unique().to_list() == [dt.datetime(2023, 1, 15, 12, tzinfo=UTC)]


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"issued_before": dt.datetime(2023, 1, 15, 18)}, "timezone-aware"),
        ({"issued_before": KICKOFF, "model": "ECM"}, "model must be one of"),
        ({"issued_before": KICKOFF, "lookback_hours": 0}, "lookback_hours"),
    ],
)
def test_forecast_rejects_bad_input(kwargs: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        weather_forecast_as_issued("KBUF", **kwargs)


def test_observed_header_only_is_an_empty_window(served) -> None:
    _, _, answer = served
    header = (FIXTURES / "asos_KBUF_20230115T15_21Z.csv").read_text(encoding="utf-8").splitlines()[0]  # cut capture
    answer(w.IEM_ASOS_URL, _Resp(header + "\n"))
    df = weather_observed("KBUF", KICKOFF - dt.timedelta(hours=3), KICKOFF)
    assert df.height == 0 and df.schema == pl.Schema(w.OBSERVED_SCHEMA)


@pytest.mark.parametrize(
    "body",
    [
        "<html><body>Service unavailable</body></html>",
        "ERROR: Invalid station provided\n",
    ],
)
def test_observed_body_that_is_not_the_csv_is_a_failed_fetch(served, body: str) -> None:
    _, _, answer = served
    answer(w.IEM_ASOS_URL, _Resp(body))
    with pytest.raises(AssetFetchError):
        weather_observed("KBUF", KICKOFF - dt.timedelta(hours=3), KICKOFF)


def test_observed_window_end_with_seconds_rounds_up(served) -> None:
    serve, calls, _ = served
    serve("asos_KBUF_20230115T15_21Z.csv")
    weather_observed(
        "KBUF",
        KICKOFF - dt.timedelta(hours=3),
        KICKOFF + dt.timedelta(minutes=8, seconds=30),
    )
    assert calls[0][1]["ets"] == "2023-01-15T18:09Z"


def test_publish_lags_are_pinned() -> None:
    # estimates from the 2026-12-14 NOMADS postings plus a margin (module notes); changing one is a rule change
    hours = {m: lag.total_seconds() / 3600 for m, lag in w._MOS_PUBLISH_LAG.items()}
    assert hours == {
        "AVN": 5,
        "GFS": 5,
        "ETA": 5,
        "NAM": 5,
        "MEX": 7,
        "NBS": 3,
        "NBE": 3,
        "LAV": 2,
    }


def test_lamp_run_at_the_cutoff_is_excluded(served) -> None:
    serve, calls, _ = served
    serve("mos_KBUF_LAV_before_20230115T18Z.csv")
    assert KICKOFF in _runtimes("mos_KBUF_LAV_before_20230115T18Z.csv")
    df = weather_forecast_as_issued("KBUF", issued_before=KICKOFF, model="LAV", lookback_hours=6)
    assert calls[0][1]["model"] == "LAV"
    assert df["runtime"].unique().to_list() == [dt.datetime(2023, 1, 15, 12, tzinfo=UTC)]
    assert df["available_at"][0] == dt.datetime(2023, 1, 15, 14, tzinfo=UTC)
    at_ko = df.filter(pl.col("valid_time") == KICKOFF).select("temp_f", "cloud_cover", "precip_type").row(0)
    assert at_ko == (31.0, "FW", "S")


def test_lamp_cutoff_equal_to_publication_time_leaves_nothing(served) -> None:
    serve, _, _ = served
    serve("mos_KBUF_LAV_before_20230115T18Z.csv")
    cutoff = dt.datetime(2023, 1, 15, 14, tzinfo=UTC)  # the 12Z run counts as issued at 14:00, not before
    df = weather_forecast_as_issued("KBUF", issued_before=cutoff, model="LAV", lookback_hours=6)
    assert df.height == 0


def test_mos_precipitation_amounts_stay_categories(served) -> None:
    serve, _, _ = served
    serve("mos_KBUF_GFS_before_20230115T18Z.csv")
    df = weather_forecast_as_issued("KBUF", issued_before=KICKOFF)
    assert set(df["qpf_6h_cat"].drop_nulls()) <= set(range(7)) and df["qpf_6h_cat"].max() >= 1
    assert df["qpf_6h_in"].null_count() == df["qpf_12h_in"].null_count() == df.height


@pytest.mark.parametrize("model", sorted(w._MOS_PUBLISH_LAG))
def test_only_the_blend_reports_rain_in_inches(model) -> None:
    out = w._split_qpf(pl.DataFrame({"qpf_6h_cat": [3.0], "qpf_12h_cat": [5.0]}), model).row(0, named=True)
    blend = {"qpf_6h_cat": None, "qpf_12h_cat": None, "qpf_6h_in": 0.03, "qpf_12h_in": 0.05}
    mos = {"qpf_6h_cat": 3.0, "qpf_12h_cat": 5.0, "qpf_6h_in": None, "qpf_12h_in": None}
    assert out == (blend if model in ("NBS", "NBE") else mos)


def test_dir_lists_the_lazy_weather_names() -> None:
    import sportsdataverse.venues as venues

    assert set(venues.__all__) <= set(dir(venues))


def test_nbm_forecast_carries_sky_and_gust(served) -> None:
    serve, _, _ = served
    serve("mos_KBUF_NBS_before_20230115T18Z.csv", "mos_KBUF_NBS_before_20230115T18Z.csv")
    df = weather_forecast_as_issued("KBUF", issued_before=KICKOFF, model="NBS", lookback_hours=24)
    assert df["runtime"].unique().to_list() == [dt.datetime(2023, 1, 15, 13, tzinfo=UTC)]
    row = df.filter(pl.col("valid_time") == KICKOFF).row(0, named=True)
    assert (
        row["temp_f"],
        row["sky_cover_pct"],
        row["wind_gust_kt"],
        row["wind_dir_deg"],
    ) == (27.0, 51.0, 3.0, 10.0)
    assert row["cloud_cover"] is None and row["precip_type"] is None
    # NBM amounts are hundredths of an inch (raw 0..3 here), not MOS categories
    assert df["qpf_6h_cat"].null_count() == df["qpf_12h_cat"].null_count() == df.height
    raw = pl.read_csv(FIXTURES / "mos_KBUF_NBS_before_20230115T18Z.csv", infer_schema_length=None)
    raw = raw.filter(pl.col("runtime").cast(pl.String).str.contains("2023-01-15.13"))
    for src, out in (("q06", "qpf_6h_in"), ("q12", "qpf_12h_in")):
        inches = [v / 100 for v in raw[src].drop_nulls()]
        assert inches and df[out].drop_nulls().to_list() == pytest.approx(inches)
    at_pub = weather_forecast_as_issued(
        "KBUF",
        issued_before=dt.datetime(2023, 1, 15, 16, tzinfo=UTC),
        model="NBS",
        lookback_hours=24,
    )
    assert at_pub["runtime"].unique().to_list() == [dt.datetime(2023, 1, 15, 7, tzinfo=UTC)]


def test_rows_from_another_model_are_refused(served) -> None:
    serve, _, _ = served
    serve("mos_KGRB_AVN_before_20021222T18Z.csv")
    with pytest.raises(AssetFetchError, match="AVN"):
        weather_forecast_as_issued("KGRB", issued_before=dt.datetime(2002, 12, 22, 18, tzinfo=UTC), model="GFS")


def test_zoneinfo_cutoff_is_converted_to_utc(served) -> None:
    from zoneinfo import ZoneInfo

    serve, calls, _ = served
    serve("mos_KBUF_GFS_before_20230115T18Z.csv")
    cutoff = dt.datetime(2023, 1, 15, 13, tzinfo=ZoneInfo("America/New_York"))  # EST: 18:00Z
    df = weather_forecast_as_issued("KBUF", issued_before=cutoff)
    assert calls[0][1]["ets"] == "2023-01-15T18:00Z"
    assert df["issued_before"].unique().to_list() == [KICKOFF]


def test_pytz_zone_attached_with_tzinfo_is_refused() -> None:
    pytz = pytest.importorskip("pytz")
    cutoff = dt.datetime(2023, 1, 15, 13, tzinfo=pytz.timezone("America/New_York"))  # LMT -4:56, not EST
    with pytest.raises(ValueError, match="pytz"):
        weather_forecast_as_issued("KBUF", issued_before=cutoff)


def test_all_runs_respect_the_lookback(served) -> None:
    serve, _, _ = served
    serve("mos_KBUF_GFS_before_20230115T18Z.csv")
    df = weather_forecast_as_issued("KBUF", issued_before=KICKOFF, lookback_hours=12, latest_only=False)
    # the fake serves the 48 h capture; only runs at or after 06Z may come back
    assert sorted(df["runtime"].unique().to_list()) == [
        dt.datetime(2023, 1, 15, 6, tzinfo=UTC),
        dt.datetime(2023, 1, 15, 12, tzinfo=UTC),
    ]


# --- ERA5 abroad, US-only stations (owner decision 2026-12-15) ---------------------------------

ERA5 = FIXTURES / "era5"
ERA5_INDEX = json.loads((ERA5 / "index.json").read_text(encoding="utf-8"))
ORACLE = json.loads((ERA5 / "oracle_cblosc.json").read_text(encoding="utf-8"))
TOTTENHAM = (51.6043, -0.0664)
LONDON_KO = dt.datetime(2023, 10, 8, 13, tzinfo=UTC)  # Jaguars vs Bills kicked off 13:30Z; the 13Z hour


def _oracle(variable: str, when: dt.datetime) -> float:
    return ORACLE["values"][f"{variable} {when.isoformat()}"]


class _BinResp:
    def __init__(self, content: bytes, status: int = 206) -> None:
        self.content = content
        self.status_code = status
        self.text = ""


def _patch_era5(monkeypatch: pytest.MonkeyPatch, calls: list[tuple[str, str]]) -> None:
    """Serve the captured ARCO-ERA5 byte ranges by (url, Range); refuse every station-side request."""

    def fake_download(url: str, headers: Any = None, **kw: Any) -> _BinResp:
        rng = (headers or {}).get("Range", "")
        calls.append((url, rng))
        hit = ERA5_INDEX.get(f"{url} {rng}")
        if hit is None:
            raise AssertionError(f"unexpected ERA5 request {url} {rng}")
        return _BinResp((ERA5 / hit["file"]).read_bytes(), hit["status"])

    def no_station_requests(url: str, **kw: Any) -> Any:
        raise AssertionError(f"station-side request {url}")

    monkeypatch.setattr(era5_module, "download", fake_download)
    monkeypatch.setattr(w, "download", no_station_requests)


@pytest.fixture
def arco(monkeypatch: pytest.MonkeyPatch):
    calls: list[tuple[str, str]] = []
    w._station_table.cache_clear()
    _patch_era5(monkeypatch, calls)
    yield calls
    w._station_table.cache_clear()


def test_era5_point_from_real_capture(arco) -> None:
    df = weather_reanalysis(*TOTTENHAM, LONDON_KO, LONDON_KO + dt.timedelta(hours=1))
    assert df.schema == pl.Schema(w.VENUE_OBSERVED_SCHEMA)
    assert len(arco) == 12 and all(u.startswith(era5_module.ARCO_ERA5_URL) for u, _ in arco)
    row = df.row(0, named=True)
    assert (row["valid_time"], row["lat"], row["lon"]) == (LONDON_KO, 51.5, 0.0)
    assert (row["source"], row["source_kind"], row["weather_kind"], row["station"]) == (
        "era5_reanalysis",
        "reanalysis",
        "observed",
        None,
    )
    # expected values come from c-blosc (numcodecs) decoding the whole chunks, not from the code under test
    t, d = _oracle("2m_temperature", LONDON_KO), _oracle("2m_dewpoint_temperature", LONDON_KO)
    u, v = _oracle("10m_u_component_of_wind", LONDON_KO), _oracle("10m_v_component_of_wind", LONDON_KO)
    assert row["temp_c"] == pytest.approx(t - 273.15, abs=1e-9)
    assert row["dewpoint_c"] == pytest.approx(d - 273.15, abs=1e-9)
    knots = 3600 / 1852
    assert row["wind_speed_kt"] == pytest.approx((u * u + v * v) ** 0.5 * knots, abs=1e-9)
    # u, v > 0 blows toward the northeast, so it comes from the southwest: 180 + atan(u / v) in degrees
    assert row["wind_dir_deg"] == pytest.approx(180 + math.degrees(math.atan(u / v)), abs=1e-9)
    assert row["wind_gust_kt"] == pytest.approx(_oracle("instantaneous_10m_wind_gust", LONDON_KO) * knots, abs=1e-9)
    assert row["precip_1h_in"] == _oracle("total_precipitation", LONDON_KO) == 0.0
    assert 6.0 < row["wind_speed_kt"] < 6.1 and 234 < row["wind_dir_deg"] < 236  # Open-Meteo ERA5: 6.0 kt, 234
    assert row["rel_humidity_pct"] == pytest.approx(49.28, abs=0.01)
    assert row["distance_km"] == pytest.approx(12.47, abs=0.01)


def test_era5_wet_hour_matches_cblosc_and_converts_to_inches(arco, monkeypatch: pytest.MonkeyPatch) -> None:
    wet = dt.datetime(2023, 10, 20, 12, tzinfo=UTC)
    tp = era5_module.read_cell("total_precipitation", wet, 154, 0)
    assert tp == _oracle("total_precipitation", wet) > 0
    real = era5_module.read_cell
    monkeypatch.setattr(
        era5_module,
        "read_cell",
        lambda name, when, r, c: real(name, when, r, c) if name == "total_precipitation" else 280.0,
    )
    row = w._era5_row(era5_module.grid_cell(*TOTTENHAM), wet, 0.0)
    assert row["precip_1h_in"] == pytest.approx(tp / 0.0254, abs=1e-12)


def test_non_us_venue_never_calls_the_station_path(arco) -> None:
    df = weather_observed_at_venue(*TOTTENHAM, LONDON_KO, LONDON_KO + dt.timedelta(hours=1), country_iso="gb")
    assert df["source"].to_list() == ["era5_reanalysis"]
    assert {u.split("/")[2] for u, _ in arco} == {"storage.googleapis.com"}


def test_us_venue_uses_the_nearest_us_airport(served) -> None:
    serve, calls, _ = served
    serve("ghcnh_station_list_trimmed.csv", "asos_KBUF_20230115T15_21Z.csv")
    df = weather_observed_at_venue(
        42.7738,
        -78.7870,
        dt.datetime(2023, 1, 15, 15, tzinfo=UTC),
        KICKOFF + dt.timedelta(hours=3),
        country_iso="US",
    )
    assert calls[1][1]["station"] == "KBUF"
    assert df.schema == pl.Schema(w.VENUE_OBSERVED_SCHEMA)
    assert df.select("source", "source_kind").unique().rows() == [("metar_station", "observed_station")]
    # from where IEM places KBUF; GHCNh's position for it is 19.9 km away
    assert df["distance_km"].round(1).unique().to_list() == [19.0]


def test_a_reused_airport_id_is_skipped_for_the_next_airport(served) -> None:
    serve, calls, _ = served
    serve("ghcnh_station_list_trimmed.csv", "asos_KLRY_20231029T20_21Z.csv", "asos_KBJC_20231029T20_21Z.csv")
    # Chiefs at Broncos. GHCNh still has LRY in Denver (Lowry AFB); IEM's LRY is in Missouri and was 5 °C warmer
    start = dt.datetime(2023, 10, 29, 20, tzinfo=UTC)
    df = weather_observed_at_venue(39.74389, -105.02, start, start + dt.timedelta(hours=1), country_iso="US")
    assert [params["station"] for _, params in calls[1:]] == ["KLRY", "KBJC"]
    assert df["station"].unique().to_list() == ["BJC"]
    assert df["temp_c"].to_list() == [-3.0, -3.0]
    assert df["distance_km"].round(1).unique().to_list() == [20.1]


def test_us_venue_without_a_close_airport_gets_era5(monkeypatch: pytest.MonkeyPatch) -> None:
    body = (FIXTURES / "ghcnh_station_list_trimmed.csv").read_text(encoding="utf-8")
    w._station_table.cache_clear()
    try:
        monkeypatch.setattr(w, "download", lambda url, **kw: _Resp(body))
        w._station_table()  # the real station list, cached for the call below
        calls: list[tuple[str, str]] = []
        _patch_era5(monkeypatch, calls)
        df = weather_observed_at_venue(
            *TOTTENHAM, LONDON_KO, LONDON_KO + dt.timedelta(hours=1), country_iso="US", max_station_km=1.0
        )
    finally:
        w._station_table.cache_clear()
    assert df["source_kind"].to_list() == ["reanalysis"] and len(calls) == 12


@pytest.mark.parametrize(
    "station", ["EGLC", "EGLL", "CYYZ", "MMMX", "BUF", "", " eglc ", "PKMJ", "PTRO", "NSFA", "TXKF", "KBÜF"]
)
def test_non_us_station_is_refused_before_any_request(monkeypatch: pytest.MonkeyPatch, station: str) -> None:
    def no_requests(url: str, **kw: Any) -> Any:
        raise AssertionError(f"request made for {station}: {url}")

    monkeypatch.setattr(w, "download", no_requests)
    with pytest.raises(ValueError, match="US ICAO"):
        weather_observed(station, LONDON_KO, LONDON_KO + dt.timedelta(hours=1))


@pytest.mark.parametrize("station", ["KBUF", "panc", "PHNL", "TJSJ", "PGUM", "TIST", " kgrb "])
def test_us_and_territory_airports_are_accepted(station: str) -> None:
    assert w._us_icao(station) == station.strip().upper()


def _cached_station_table(monkeypatch: pytest.MonkeyPatch) -> None:
    body = (FIXTURES / "ghcnh_station_list_trimmed.csv").read_text(encoding="utf-8")
    w._station_table.cache_clear()
    monkeypatch.setattr(w, "download", lambda url, **kw: _Resp(body))
    w._station_table()


def test_border_venue_skips_a_closer_foreign_airport(monkeypatch: pytest.MonkeyPatch) -> None:
    # a point north of Lake Ontario: every airport within 60 km is Canadian (real GHCNh rows)
    point = (43.86, -79.37)
    try:
        _cached_station_table(monkeypatch)
        closest = weather_stations_nearest(*point, n=1)
        us = w._nearest_us_stations(*point, 200.0)
    finally:
        w._station_table.cache_clear()
    assert closest["country_iso"][0] == "CA"
    assert us and all(icao.startswith("K") for icao, _ in us)
    assert us[0][1] > closest["distance_km"][0]


def test_silent_station_falls_through_to_the_next_then_era5(monkeypatch: pytest.MonkeyPatch) -> None:
    header = (FIXTURES / "asos_KBUF_20230115T15_21Z.csv").read_text(encoding="utf-8").splitlines()[0] + "\n"
    asked: list[str] = []
    try:
        _cached_station_table(monkeypatch)

        def header_only(url: str, params: Any = None, **kw: Any) -> _Resp:
            asked.append(params["station"])
            return _Resp(header)  # a real header with no reports: the station was silent

        monkeypatch.setattr(w, "download", header_only)
        monkeypatch.setattr(w, "_era5_frame", lambda *a: pl.DataFrame(schema=w.VENUE_OBSERVED_SCHEMA))
        w._venue_frame(42.7738, -78.7870, KICKOFF - dt.timedelta(hours=1), KICKOFF, True, 50.0)
    finally:
        w._station_table.cache_clear()
    assert asked == ["KBUF", "KXNT", "KIAG"]


def test_window_without_a_whole_hour_is_refused() -> None:
    with pytest.raises(ValueError, match="no whole UTC hour"):
        weather_reanalysis(*TOTTENHAM, LONDON_KO + dt.timedelta(minutes=10), LONDON_KO + dt.timedelta(minutes=50))


def test_era5_refuses_a_codec_it_does_not_decode(arco, monkeypatch: pytest.MonkeyPatch) -> None:
    head = bytearray((ERA5 / "2m_temperature__1084933.0.0__0-271.bin").read_bytes())
    head[2] |= 0x04  # the real header with bitshuffle switched on
    monkeypatch.setattr(era5_module, "_range_get", lambda url, first, last: bytes(head))
    with pytest.raises(AssetFetchError, match="codec"):
        era5_module.read_cell("2m_temperature", LONDON_KO, 154, 0)


def test_era5_missing_hour_is_a_failed_fetch(monkeypatch: pytest.MonkeyPatch) -> None:
    def gone(url: str, **kw: Any) -> Any:
        raise NoDataError("404")

    monkeypatch.setattr(era5_module, "download", gone)
    with pytest.raises(AssetFetchError, match="404"):
        era5_module.read_cell("2m_temperature", LONDON_KO, 154, 0)


def test_era5_window_is_capped() -> None:
    with pytest.raises(ValueError, match="at most 72"):
        weather_reanalysis(*TOTTENHAM, LONDON_KO, LONDON_KO + dt.timedelta(hours=73))


@pytest.mark.parametrize(
    ("point", "cell"),
    [((51.6043, -0.0664), (154, 0, 51.5, 0.0)), ((19.4028, -99.0953), (282, 1044, 19.5, -99.0))],
)
def test_grid_cell(point: tuple[float, float], cell: tuple[int, int, float, float]) -> None:
    # rows run 90 -> -90 and columns 0 -> 359.75 (the store's latitude / longitude arrays, checked live)
    assert era5_module.grid_cell(*point) == cell


def test_attribution_covers_every_source() -> None:
    assert set(w.ATTRIBUTION) == {"metar_station", "iem_mos", "era5_reanalysis"}
    assert "CC BY 4.0" in w.ATTRIBUTION["era5_reanalysis"] and "Copernicus" in w.ATTRIBUTION["era5_reanalysis"]
