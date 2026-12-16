"""Venue weather fetchers on real captured IEM / NCEI responses (``tests/fixtures/venues_weather/``).

Transport is mocked at ``weather.download``; every body is a real capture (see the fixture README).
The issued-before tests use the real MOS model-cycle times in those captures: each MOS file also holds
the run whose cycle equals the cutoff, which was published after it and must never come back.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.venues import weather as w
from sportsdataverse.venues import weather_forecast_as_issued, weather_observed, weather_stations_nearest
from tests.conftest import skip_if_no_live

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


@skip_if_no_live
def test_observed_international_airport_live() -> None:
    # Live only: non-US METARs fall under WMO Resolution 40, so none are committed as fixtures.
    ko = dt.datetime(2023, 10, 8, 13, 30, tzinfo=UTC)  # Jaguars vs Bills at Tottenham
    df = weather_observed("EGLC", ko - dt.timedelta(hours=2, minutes=30), ko + dt.timedelta(hours=3, minutes=30))
    assert df.height > 0 and df["station"].unique().to_list() == ["EGLC"]
    assert df["temp_c"].is_between(-30, 45).all()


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
