"""Venue weather from free, public sources: observed at a station, and forecasts as they were issued.

Three fetchers, each returning a polars frame:

* :func:`weather_stations_nearest`: the weather stations nearest a venue's latitude / longitude, with
  the great-circle distance. The station list is NOAA NCEI's Global Historical Climatology Network
  hourly (GHCNh) inventory, restricted to stations with an ICAO id (airports, which report METARs and
  carry Model Output Statistics forecasts).
* :func:`weather_observed`: METAR observations at a station for a UTC time window, from the Iowa
  Environmental Mesonet (IEM) ASOS / METAR archive.
* :func:`weather_forecast_as_issued`: NWS Model Output Statistics (MOS) point forecasts at a station,
  from IEM's MOS archive, keeping only model runs that were published before ``issued_before``.

**The issued-before rule.** A pregame forecast must have existed before the cutoff (the decision
time: kickoff, or kickoff minus a day). IEM stores each MOS run's model cycle time (``runtime``), not
the time the bulletin was published, so :func:`weather_forecast_as_issued` computes
``available_at = runtime + publish lag`` per model (:data:`_MOS_PUBLISH_LAG`) and keeps a row only
when ``available_at < issued_before``. The returned frame is then re-checked row by row against the
lag of the model IEM says produced that row, and a row from another model or past the cutoff raises.
There is no "latest run" shortcut anywhere in this module.

The lags are an **estimate**, not an archived fact: they come from one day of NOMADS postings
(2026-12-14: GFS MOS 00Z at cycle + 4h11m, NBM text at + 1h16m), are not verified for 2000-2025, and
do not cover a day when a run was posted late. Rows carry ``runtime``, ``available_at`` and
``issued_before`` so a stored table can be re-audited when archived issue times are found.

**Licenses.** GHCNh is NOAA data (CC0 on AWS Open Data). IEM states its archive "may be used freely
by anyone for any lawful purpose". MOS forecasts and US-station METARs are NWS / FAA products, US
Government works in the public domain, so they may feed free and paid products. **Non-US station
observations are not**: they come from foreign weather services, and NOAA's ISD readme (the product
GHCNh replaces) says "the non-U.S. data in ISD are subject to WMO Resolution 40 restrictions, and
cannot be redistributed"; keep them out of any published or paid product until their terms are
cleared. Attribution, which NOAA and IEM request: "Weather observations and MOS forecasts: NOAA /
National Weather Service via the Iowa Environmental Mesonet, Iowa State University; station list:
NOAA NCEI GHCNh." Never imply that NOAA, the NWS or Iowa State endorses SportsDataverse.
"""

from __future__ import annotations

import datetime as dt
import io
from functools import lru_cache
from typing import TYPE_CHECKING, Final

import polars as pl

from sportsdataverse._codegen_runtime import _excerpt, _text_body, _transport_errors, _where
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.venues.geo import _haversine_km

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["weather_forecast_as_issued", "weather_observed", "weather_stations_nearest"]

#: NOAA NCEI GHCNh station inventory (CC0); one row per station, ``ICAO`` filled for airports.
GHCNH_STATIONS_URL: Final = (
    "https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly/doc/ghcnh-station-list.csv"
)
#: IEM ASOS / METAR download service.
IEM_ASOS_URL: Final = "https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py"
#: IEM Model Output Statistics archive; ``sts`` / ``ets`` bound the model RUN time, both inclusive.
IEM_MOS_URL: Final = "https://mesonet.agron.iastate.edu/cgi-bin/request/mos.py"

#: Hours from a MOS model cycle (``runtime``) until the run is counted as published. An ESTIMATE with a
#: margin over one day of NOMADS postings (2026-12-14): GFS MAV 00Z at 04:11, MEX 00Z at 05:28, NBM
#: text 00Z at 01:14-01:16; LAMP posted within minutes of its HH:30 run, which IEM stores as HH:00.
#: ETA / NAM MOS were not measured and take the GFS lag. Not verified for 2000-2025 or for a run
#: posted late. Archive windows on IEM (its /mos/ page, read 2026-12-15): AVN 2000-06-01 to 2003-12-16,
#: GFS 2003-12-16 on, ETA 2002-02-24 to 2008-12-09, NAM 2008-12-09 to 2026-11-03, NBS 2018-11-07 on,
#: LAV and MEX 2020-07-12 on, NBE 2020-07-23 on.
_MOS_PUBLISH_LAG: Final[dict[str, dt.timedelta]] = {
    "AVN": dt.timedelta(hours=5),
    "GFS": dt.timedelta(hours=5),
    "ETA": dt.timedelta(hours=5),
    "NAM": dt.timedelta(hours=5),
    "MEX": dt.timedelta(hours=7),
    "NBS": dt.timedelta(hours=3),
    "NBE": dt.timedelta(hours=3),
    "LAV": dt.timedelta(hours=2),
}

_UTC = pl.Datetime("us", "UTC")
#: GHCNh's missing-value sentinel for coordinates and elevation.
_GHCNH_MISSING = -999.9

STATIONS_SCHEMA: Final[dict[str, pl.DataType]] = {
    "ghcn_id": pl.String(),
    "icao": pl.String(),
    "station_name": pl.String(),
    "state": pl.String(),
    "country_iso": pl.String(),
    "lat": pl.Float64(),
    "lon": pl.Float64(),
    "elevation_m": pl.Float64(),
    "distance_km": pl.Float64(),
}

#: IEM ASOS column -> (output column, dtype). Units as METAR reports them (wind in knots,
#: precipitation in inches since the previous routine report).
_ASOS_FIELDS: Final[dict[str, tuple[str, pl.DataType]]] = {
    "tmpc": ("temp_c", pl.Float64()),
    "dwpc": ("dewpoint_c", pl.Float64()),
    "relh": ("rel_humidity_pct", pl.Float64()),
    "drct": ("wind_dir_deg", pl.Float64()),
    "sknt": ("wind_speed_kt", pl.Float64()),
    "gust": ("wind_gust_kt", pl.Float64()),
    "p01i": ("precip_1h_in", pl.Float64()),
    "wxcodes": ("wx_codes", pl.String()),
}

OBSERVED_SCHEMA: Final[dict[str, pl.DataType]] = {
    "station": pl.String(),
    "valid_time": _UTC,
    "lat": pl.Float64(),
    "lon": pl.Float64(),
    "elevation_m": pl.Float64(),
    **dict(_ASOS_FIELDS.values()),
    "weather_kind": pl.String(),
    "source": pl.String(),
}

#: IEM MOS column -> (output column, dtype). MAV / MET / MEX / LAV carry ``cld`` and ``typ``; NBM
#: (NBS / NBE) carries ``sky`` and ``gst`` instead. A column a model does not ship stays null.
_MOS_FIELDS: Final[dict[str, tuple[str, pl.DataType]]] = {
    "tmp": ("temp_f", pl.Float64()),
    "dpt": ("dewpoint_f", pl.Float64()),
    "cld": ("cloud_cover", pl.String()),
    "sky": ("sky_cover_pct", pl.Float64()),
    "wdr": ("wind_dir_deg", pl.Float64()),
    "wsp": ("wind_speed_kt", pl.Float64()),
    "gst": ("wind_gust_kt", pl.Float64()),
    "p06": ("pop_6h_pct", pl.Float64()),
    "p12": ("pop_12h_pct", pl.Float64()),
    "q06": ("qpf_6h_cat", pl.Float64()),
    "q12": ("qpf_12h_cat", pl.Float64()),
    "typ": ("precip_type", pl.String()),
}

FORECAST_SCHEMA: Final[dict[str, pl.DataType]] = {
    "station": pl.String(),
    "model": pl.String(),
    "runtime": _UTC,
    "available_at": _UTC,
    "issued_before": _UTC,
    "valid_time": _UTC,
    "lead_hours": pl.Int64(),
    **dict(_MOS_FIELDS.values()),
    "weather_kind": pl.String(),
    "source": pl.String(),
}


def _utc(value: dt.datetime, name: str) -> dt.datetime:
    """``value`` in UTC. Refused: a naive datetime (its zone would be a guess), a pytz zone attached
    with ``tzinfo=`` (it applies the zone's first historical offset, New York's -4:56 LMT, so the
    instant is off by about an hour), and any offset that is not a whole quarter hour."""
    if not isinstance(value, dt.datetime):
        raise TypeError(f"{name} must be a datetime, got {type(value).__name__}")
    offset = value.utcoffset() if value.tzinfo is not None else None
    if offset is None:
        raise ValueError(f"{name} must be timezone-aware (for example datetime(..., tzinfo=timezone.utc))")
    if type(value.tzinfo).__module__.split(".")[0] == "pytz" or offset % dt.timedelta(minutes=15):
        raise ValueError(
            f"{name} carries a UTC offset of {offset}; use zoneinfo.ZoneInfo or datetime.timezone, not a pytz zone"
        )
    return value.astimezone(dt.timezone.utc)


def _iem_time(value: dt.datetime, *, round_up: bool = False) -> str:
    """IEM's minute-resolution timestamp; ``round_up`` takes the next minute when seconds remain."""
    if round_up and (value.second or value.microsecond):
        value = value.replace(second=0, microsecond=0) + dt.timedelta(minutes=1)
    return value.strftime("%Y-%m-%dT%H:%MZ")


def _fetch_text(url: str, params: dict | None = None) -> str:
    """GET ``url`` through :func:`~sportsdataverse.dl_utils.download` under the error vocabulary.

    These hosts answer "nothing in that window" with a header-only CSV, so a 404 means the service or
    file moved: the answer is unknown, ``AssetFetchError``, never an empty result.
    """
    try:
        with _transport_errors(url):
            resp = download(url=url, params=params)
    except NoDataError as exc:
        raise AssetFetchError(f"{_where(url)} answered HTTP 404: the service or file moved") from exc
    return _text_body(resp, url, html=False)


def _read_strings(text: str, url: str, required: tuple[str, ...], optional: tuple[str, ...]) -> pl.DataFrame:
    """The CSV with every column as String, trimmed, empty -> null; ``optional`` columns padded with null.

    A body without the ``required`` columns is not this service's CSV (an error message, a changed
    format) and raises ``AssetFetchError``, so it can never pass for an empty window.
    """
    try:
        frame = pl.read_csv(io.StringIO(text), infer_schema=False)
    except (pl.exceptions.PolarsError, ValueError) as exc:
        raise AssetFetchError(f"{_where(url)} answered a body that is not CSV: {_excerpt(text)}") from exc
    missing = [c for c in required if c not in frame.columns]
    if missing:
        raise AssetFetchError(f"{_where(url)} answered without columns {missing}: {_excerpt(text)}")
    frame = frame.with_columns(pl.all().str.strip_chars().replace("", None))
    pad = [pl.lit(None, pl.String()).alias(c) for c in optional if c not in frame.columns]
    return frame.with_columns(pad) if pad else frame


def _typed(frame: pl.DataFrame, exprs: list[pl.Expr], url: str) -> pl.DataFrame:
    """``frame.select(exprs)``; a value that does not parse is a changed format, ``AssetFetchError``."""
    try:
        return frame.select(exprs)
    except pl.exceptions.PolarsError as exc:
        raise AssetFetchError(f"{_where(url)} answered values that do not parse: {exc}") from exc


@lru_cache(maxsize=1)
def _station_table() -> pl.DataFrame:
    """GHCNh stations that have an ICAO id and coordinates, typed; fetched once per process."""
    cols = ("GHCN_ID", "LATITUDE", "LONGITUDE", "ELEVATION", "STATE", "NAME", "ICAO", "ISO_CODE")
    raw = _read_strings(_fetch_text(GHCNH_STATIONS_URL), GHCNH_STATIONS_URL, cols, ())

    def num(col: str) -> pl.Expr:
        value = pl.col(col).cast(pl.Float64)
        return pl.when(value == _GHCNH_MISSING).then(None).otherwise(value)

    typed = _typed(
        raw.filter(pl.col("ICAO").is_not_null()),
        [
            pl.col("GHCN_ID").alias("ghcn_id"),
            pl.col("ICAO").alias("icao"),
            pl.col("NAME").alias("station_name"),
            pl.col("STATE").alias("state"),
            pl.col("ISO_CODE").alias("country_iso"),
            num("LATITUDE").alias("lat"),
            num("LONGITUDE").alias("lon"),
            num("ELEVATION").alias("elevation_m"),
        ],
        GHCNH_STATIONS_URL,
    )
    return typed.filter(pl.col("lat").is_not_null() & pl.col("lon").is_not_null())


def weather_stations_nearest(
    lat: float,
    lon: float,
    *,
    n: int = 3,
    max_distance_km: float | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """The airport weather stations nearest a point, nearest first, with the distance in km.

    Stations come from NOAA NCEI's GHCNh station inventory (CC0), restricted to the stations with an
    ICAO id and coordinates: those report METARs (:func:`weather_observed`) and, in the US, carry NWS
    MOS forecasts (:func:`weather_forecast_as_issued`). The inventory carries no period of record, so
    a station that was not reporting on a game's date can be returned; check the observations and
    fall back to the next station. The list is downloaded once per process.

    Args:
        lat: Venue latitude in degrees (-90 to 90).
        lon: Venue longitude in degrees (-180 to 180).
        n: How many stations to return (at least 1).
        max_distance_km: Drop stations farther than this; ``None`` keeps all ``n``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: One row per station, nearest first.

        | col_name | type | description |
        |---|---|---|
        | ghcn_id | String | GHCNh station id, e.g. ``USW00014733`` |
        | icao | String | ICAO id, e.g. ``KBUF``; the id the other two fetchers take |
        | station_name | String | GHCNh station name |
        | state | String | US state code where GHCNh has one, else null |
        | country_iso | String | ISO 3166 alpha-2 country code; anything but ``US`` is non-US data (see the module notes on licenses) |
        | lat | Float64 | station latitude, degrees |
        | lon | Float64 | station longitude, degrees |
        | elevation_m | Float64 | station elevation, meters; null where GHCNh has none |
        | distance_km | Float64 | great-circle distance from (lat, lon), km |

    Raises:
        ValueError: A coordinate out of range, or ``n`` below 1.
        AssetFetchError: The station list could not be fetched or read.

    Example:
        Quick start (Highmark Stadium, Orchard Park NY)::

            from sportsdataverse.venues import weather_stations_nearest
            df = weather_stations_nearest(42.7738, -78.7870)
            print(df.select("icao", "station_name", "distance_km"))

        Only stations within 30 km::

            df = weather_stations_nearest(42.7738, -78.7870, n=5, max_distance_km=30)

        Next step, observations at the nearest one::

            from datetime import datetime, timezone
            from sportsdataverse.venues import weather_observed
            obs = weather_observed(df["icao"][0], datetime(2023, 1, 15, 15, tzinfo=timezone.utc),
                                   datetime(2023, 1, 15, 21, tzinfo=timezone.utc))

    See Also:
        * `GHCNh`_ -- NOAA NCEI hourly station data and inventory
        * `IEM ASOS`_ -- the METAR archive the stations feed

    .. _GHCNh: https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly
    .. _IEM ASOS: https://mesonet.agron.iastate.edu/request/download.phtml
    """
    if not -90 <= lat <= 90 or not -180 <= lon <= 180:
        raise ValueError(f"lat/lon out of range: ({lat}, {lon})")
    if n < 1:
        raise ValueError(f"n must be at least 1, got {n}")
    near = (
        _station_table()
        .with_columns(
            _haversine_km(pl.lit(float(lat)), pl.lit(float(lon)), pl.col("lat"), pl.col("lon")).alias("distance_km")
        )
        .sort("distance_km", "icao")
    )
    if max_distance_km is not None:
        near = near.filter(pl.col("distance_km") <= max_distance_km)
    out = near.head(n).select(list(STATIONS_SCHEMA)).cast(STATIONS_SCHEMA)
    return out.to_pandas() if return_as_pandas else out


def _asos_params(station: str, start: dt.datetime, end: dt.datetime) -> dict:
    return {
        "station": station,
        "data": list(_ASOS_FIELDS),
        "tz": "Etc/UTC",
        "format": "onlycomma",
        "latlon": "yes",
        "elev": "yes",
        "missing": "empty",
        "trace": "0.0001",
        "report_type": ["3", "4"],
        "sts": _iem_time(start),
        "ets": _iem_time(end, round_up=True),
    }


def weather_observed(
    station: str,
    start: dt.datetime,
    end: dt.datetime,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """METAR observations at one station for a UTC time window (``start`` <= valid time < ``end``).

    From the Iowa Environmental Mesonet ASOS / METAR archive: routine and special reports
    (``report_type`` 3 and 4; the 5-minute high-frequency rows are left out), as the station
    reported them. This is what happened, so it is ``weather_kind = "observed"``: never a pregame
    model feature (use :func:`weather_forecast_as_issued` for that). International airports work
    too (e.g. ``EGLL``), but their reports come from foreign weather services and may not be
    redistributed (WMO Resolution 40); see the module notes. US ASOS data goes back to about 2000.

    IEM throttles each client to about one request per second; call it sequentially.

    Args:
        station: ICAO id (``KBUF``, ``EGLC``) or IEM's 3-letter US id (``BUF``).
        start: Window start, timezone-aware.
        end: Window end (exclusive), timezone-aware, after ``start``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: One row per report, in time order; empty (same columns) when the station
        reported nothing in the window.

        | col_name | type | description |
        |---|---|---|
        | station | String | IEM station id (3-letter for US ASOS, ICAO elsewhere) |
        | valid_time | Datetime(us, UTC) | observation time |
        | lat | Float64 | station latitude, degrees |
        | lon | Float64 | station longitude, degrees |
        | elevation_m | Float64 | station elevation, meters |
        | temp_c | Float64 | air temperature, deg C |
        | dewpoint_c | Float64 | dew point, deg C |
        | rel_humidity_pct | Float64 | relative humidity, percent |
        | wind_dir_deg | Float64 | wind direction, degrees from north (0 when calm) |
        | wind_speed_kt | Float64 | wind speed, knots |
        | wind_gust_kt | Float64 | gust, knots; null when none reported |
        | precip_1h_in | Float64 | precipitation since the previous routine report, inches; 0.0001 = trace |
        | wx_codes | String | present-weather codes (``-SN``, ``RA BR``) |
        | weather_kind | String | always ``observed`` |
        | source | String | always ``iem_asos`` |

    Raises:
        ValueError: A naive, pytz or reversed time window, or an empty station id.
        AssetFetchError: IEM could not be reached, refused the request, or answered something that
            is not its CSV.

    Example:
        Quick start (Bills vs Dolphins, 2023-01-15, kickoff 18:00 UTC)::

            from datetime import datetime, timezone
            import polars as pl
            from sportsdataverse.venues import weather_observed
            df = weather_observed(
                "KBUF",
                datetime(2023, 1, 15, 15, tzinfo=timezone.utc),
                datetime(2023, 1, 15, 21, tzinfo=timezone.utc),
            )

        Pick the report nearest kickoff::

            ko = datetime(2023, 1, 15, 18, tzinfo=timezone.utc)
            df.sort((pl.col("valid_time") - ko).abs()).head(1)

    See Also:
        * `IEM ASOS`_ -- the archive and its terms

    .. _IEM ASOS: https://mesonet.agron.iastate.edu/request/download.phtml
    """
    station = (station or "").strip().upper()
    if not station:
        raise ValueError("station must be a non-empty station id")
    start_utc, end_utc = _utc(start, "start"), _utc(end, "end")
    if end_utc <= start_utc:
        raise ValueError(f"end ({end_utc}) must be after start ({start_utc})")
    out = _observed_frame(station, start_utc, end_utc)
    return out.to_pandas() if return_as_pandas else out


def _observed_frame(station: str, start_utc: dt.datetime, end_utc: dt.datetime) -> pl.DataFrame:
    """Fetch and type :func:`weather_observed`'s window (arguments already checked, UTC)."""
    text = _fetch_text(IEM_ASOS_URL, _asos_params(station, start_utc, end_utc))
    raw = _read_strings(text, IEM_ASOS_URL, ("station", "valid"), ("lon", "lat", "elevation", *_ASOS_FIELDS))
    typed = _typed(
        raw,
        [
            pl.col("station"),
            pl.col("valid").str.to_datetime("%Y-%m-%d %H:%M", time_unit="us", time_zone="UTC").alias("valid_time"),
            pl.col("lat").cast(pl.Float64),
            pl.col("lon").cast(pl.Float64),
            pl.col("elevation").cast(pl.Float64).alias("elevation_m"),
            *(pl.col(src).cast(dtype).alias(name) for src, (name, dtype) in _ASOS_FIELDS.items()),
            pl.lit("observed").alias("weather_kind"),
            pl.lit("iem_asos").alias("source"),
        ],
        IEM_ASOS_URL,
    )
    return (
        typed.filter((pl.col("valid_time") >= start_utc) & (pl.col("valid_time") < end_utc))
        .sort("valid_time")
        .cast(OBSERVED_SCHEMA)
    )


def _mos_params(station: str, model: str, cutoff: dt.datetime, lookback: dt.timedelta) -> dict:
    return {
        "station": station,
        "model": model,
        "sts": _iem_time(cutoff - lookback, round_up=True),
        "ets": _iem_time(cutoff, round_up=True),
        "format": "csv",
    }


def _as_issued(frame: pl.DataFrame, model: str, cutoff: dt.datetime, latest_only: bool) -> pl.DataFrame:
    """Rows of ``model``'s runs published strictly before ``cutoff``, then re-checked independently.

    The re-check does not reuse ``available_at``: it takes each row's lag from the model IEM says
    produced it, so a row from another model, or a lag misapplied upstream, raises instead of passing.
    """
    kept = frame.filter(pl.col("available_at") < cutoff)
    if latest_only and kept.height:
        kept = kept.filter(pl.col("runtime") == pl.col("runtime").max())
    if kept.height and kept["model"].unique().to_list() != [model]:
        raise RuntimeError(f"rows from models {kept['model'].unique().to_list()} in a {model} request")
    late = kept.filter(pl.col("runtime") + _MOS_PUBLISH_LAG[model] >= cutoff).height
    if late:
        raise RuntimeError(f"{late} forecast rows were published at or after the cutoff {cutoff.isoformat()}")
    return kept


def weather_forecast_as_issued(
    station: str,
    issued_before: dt.datetime,
    *,
    model: str = "GFS",
    lookback_hours: int = 48,
    latest_only: bool = True,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """NWS MOS point forecasts at a station as they stood before a cutoff: never a later run.

    Reads IEM's MOS archive for runs in the ``lookback_hours`` before ``issued_before`` and keeps a
    run only when ``available_at = runtime + lag < issued_before`` (per-model lag in
    :data:`_MOS_PUBLISH_LAG`; IEM records the model cycle, not the release time, so the lags are
    estimates). ``latest_only`` returns only the newest such run, the forecast a reader had at the
    cutoff. Pass the decision time: kickoff, kickoff minus 24 hours, or the publish time of whatever
    uses the forecast; then filter ``valid_time`` to the hours around kickoff.

    MOS exists only at US stations; abroad it returns no rows. Use ``model="AVN"`` for cutoffs
    before 2003-12-16 (the archive starts 2000-06-01).

    Args:
        station: 4-character ICAO id, e.g. ``KBUF``.
        issued_before: The cutoff, timezone-aware (``datetime.timezone`` or ``zoneinfo.ZoneInfo``).
            Every returned row has ``available_at < issued_before``.
        model: IEM MOS model: ``GFS`` (MAV), ``AVN``, ``NAM`` (MET), ``ETA``, ``MEX`` (GFS
            extended), ``NBS`` / ``NBE`` (National Blend), ``LAV`` (LAMP).
        lookback_hours: How far before the cutoff to look for runs (1-240).
        latest_only: Return only the newest qualifying run (default) instead of all of them.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: One row per run and valid time; empty (same columns) when no run qualifies.

        | col_name | type | description |
        |---|---|---|
        | station | String | ICAO id |
        | model | String | IEM model name |
        | runtime | Datetime(us, UTC) | model cycle the forecast came from |
        | available_at | Datetime(us, UTC) | ``runtime`` + publish lag: earliest time the run counts as issued (an estimate) |
        | issued_before | Datetime(us, UTC) | the cutoff this frame was built for |
        | valid_time | Datetime(us, UTC) | time the forecast is for |
        | lead_hours | Int64 | ``valid_time - runtime`` in hours |
        | temp_f | Float64 | temperature, deg F |
        | dewpoint_f | Float64 | dew point, deg F |
        | cloud_cover | String | MOS cloud category (CL, FW, SC, BK, OV) |
        | sky_cover_pct | Float64 | NBM sky cover, percent |
        | wind_dir_deg | Float64 | wind direction, degrees |
        | wind_speed_kt | Float64 | wind speed, knots |
        | wind_gust_kt | Float64 | NBM gust, knots |
        | pop_6h_pct | Float64 | probability of precipitation in the 6 h ending at valid_time, percent |
        | pop_12h_pct | Float64 | probability of precipitation in the 12 h ending at valid_time, percent |
        | qpf_6h_cat | Float64 | MOS 6 h precipitation-amount category |
        | qpf_12h_cat | Float64 | MOS 12 h precipitation-amount category |
        | precip_type | String | precipitation type (R rain, S snow, Z freezing) |
        | weather_kind | String | always ``forecast_as_issued`` |
        | source | String | always ``iem_mos`` |

    Raises:
        ValueError: An unknown model, a naive or pytz cutoff, an empty station or a lookback out
            of range.
        AssetFetchError: IEM could not be reached, refused the request, or answered something that
            is not its CSV.
        RuntimeError: A returned row breaks the issued-before rule or came from another model (a
            bug or an upstream change; never expected).

    Example:
        Quick start (the forecast for Bills vs Dolphins as it stood at kickoff)::

            from datetime import datetime, timezone
            from sportsdataverse.venues import weather_forecast_as_issued
            ko = datetime(2023, 1, 15, 18, tzinfo=timezone.utc)
            df = weather_forecast_as_issued("KBUF", issued_before=ko)

        The day-before forecast for the kickoff hour::

            from datetime import timedelta
            import polars as pl
            d1 = weather_forecast_as_issued("KBUF", issued_before=ko - timedelta(days=1))
            d1.filter(pl.col("valid_time") == ko)

    See Also:
        * `IEM MOS`_ -- the archive and its model windows
        * `MOS`_ -- NWS Model Output Statistics

    .. _IEM MOS: https://mesonet.agron.iastate.edu/mos/
    .. _MOS: https://vlab.noaa.gov/web/mdl/short-range-gfs-mos
    """
    station, model, cutoff, lookback = _forecast_args(station, issued_before, model, lookback_hours)
    frame = _mos_frame(station, model, cutoff, lookback)
    out = (
        _as_issued(frame, model, cutoff, latest_only)
        .select(list(FORECAST_SCHEMA))
        .cast(FORECAST_SCHEMA)
        .sort("runtime", "valid_time")
    )
    return out.to_pandas() if return_as_pandas else out


def _forecast_args(
    station: str, issued_before: dt.datetime, model: str, lookback_hours: int
) -> tuple[str, str, dt.datetime, dt.timedelta]:
    """:func:`weather_forecast_as_issued`'s arguments, checked and normalized."""
    station = (station or "").strip().upper()
    if not station:
        raise ValueError("station must be a non-empty ICAO id")
    model = (model or "").strip().upper()
    if model not in _MOS_PUBLISH_LAG:
        raise ValueError(f"model must be one of {sorted(_MOS_PUBLISH_LAG)}, got {model!r}")
    if not 1 <= lookback_hours <= 240:
        raise ValueError(f"lookback_hours must be between 1 and 240, got {lookback_hours}")
    return station, model, _utc(issued_before, "issued_before"), dt.timedelta(hours=lookback_hours)


def _mos_frame(station: str, model: str, cutoff: dt.datetime, lookback: dt.timedelta) -> pl.DataFrame:
    """Every run IEM returns for the request, typed, with ``available_at``; not yet cut at the cutoff."""
    text = _fetch_text(IEM_MOS_URL, _mos_params(station, model, cutoff, lookback))
    raw = _read_strings(text, IEM_MOS_URL, ("station", "model", "runtime", "ftime"), tuple(_MOS_FIELDS))
    # IEM serves runtime / ftime as naive UTC strings ("2023-01-15 12:00:00"; the captures agree).
    fmt = "%Y-%m-%d %H:%M:%S"
    typed = _typed(
        raw,
        [
            pl.col("station"),
            pl.col("model").str.to_uppercase(),
            pl.col("runtime").str.to_datetime(fmt, time_unit="us", time_zone="UTC"),
            pl.col("ftime").str.to_datetime(fmt, time_unit="us", time_zone="UTC").alias("valid_time"),
            *(pl.col(src).cast(dtype).alias(name) for src, (name, dtype) in _MOS_FIELDS.items()),
        ],
        IEM_MOS_URL,
    )
    foreign = typed.filter(pl.col("model") != model)["model"].unique().to_list()
    if foreign:
        raise AssetFetchError(f"{_where(IEM_MOS_URL)} answered {foreign} rows to a model={model} request")
    return typed.filter(pl.col("runtime") >= cutoff - lookback).with_columns(
        (pl.col("runtime") + _MOS_PUBLISH_LAG[model]).alias("available_at"),
        pl.lit(cutoff).cast(_UTC).alias("issued_before"),
        ((pl.col("valid_time") - pl.col("runtime")).dt.total_hours()).alias("lead_hours"),
        pl.lit("forecast_as_issued").alias("weather_kind"),
        pl.lit("iem_mos").alias("source"),
    )
