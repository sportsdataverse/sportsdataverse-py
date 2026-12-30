"""Venue weather from free, public sources: observed at a station, and forecasts as they were issued.

Five fetchers, each returning a polars frame:

* :func:`weather_stations_nearest`: the weather stations nearest a venue's latitude / longitude, with
  the great-circle distance. The station list is NOAA NCEI's Global Historical Climatology Network
  hourly (GHCNh) inventory, restricted to stations with an ICAO id (airports, which report METARs and
  carry Model Output Statistics forecasts).
* :func:`weather_observed`: METAR observations at a US station for a UTC time window, from the Iowa
  Environmental Mesonet (IEM) ASOS / METAR archive. Non-US stations are refused (see Licenses).
* :func:`weather_reanalysis`: hourly ERA5 reanalysis at a latitude / longitude (the nearest 0.25-degree
  cell), read from Google's ARCO-ERA5 copy of the Copernicus data (anonymous, no account).
* :func:`weather_observed_at_venue`: the observed weather a venue's games get: METAR at the nearest US
  airport for a US venue, ERA5 at the venue for every other venue (and for a US venue with no airport
  within ``max_station_km``). ``source`` / ``source_kind`` tell the two apart on every row.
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
by anyone for any lawful purpose". MOS forecasts and the METARs of federal ASOS stations (NWS / FAA)
are US Government works in the public domain; some US airports report through state- or airport-owned
AWOS, whose reports IEM redistributes under its own terms. **Non-US station
observations are never fetched**: they come from foreign weather services, and NOAA's ISD readme (the
product GHCNh replaces) says "the non-U.S. data in ISD are subject to WMO Resolution 40 restrictions,
and cannot be redistributed". Abroad, ERA5 stands in (owner decision 2026-12-15): Copernicus data,
licensed CC BY 4.0, which allows commercial use with the credit below. ARCO-ERA5's README asks
commercial users to acknowledge the Copernicus Climate Change Service, and researchers to cite
Carver and Merose (2023). :data:`ATTRIBUTION` holds the credit for each ``source``; never imply that
NOAA, the NWS, Iowa State, ECMWF, the European Commission or Google endorses SportsDataverse.
"""

from __future__ import annotations

import datetime as dt
import io
import math
import re
from functools import lru_cache
from typing import TYPE_CHECKING, Final

import polars as pl

from sportsdataverse._codegen_runtime import _excerpt, _text_body, _transport_errors, _where
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.venues import _era5
from sportsdataverse.venues.geo import _haversine_km

if TYPE_CHECKING:
    import pandas as pd

__all__ = [
    "weather_forecast_as_issued",
    "weather_observed",
    "weather_observed_at_venue",
    "weather_reanalysis",
    "weather_stations_nearest",
]

#: Credit to ship with each ``source`` value (parquet metadata, READMEs, API docs, pages that show it). Fill
#: ``{year}`` with the year of the data shown: ``ATTRIBUTION["era5_reanalysis"].format(year=2023)``.
ATTRIBUTION: Final[dict[str, str]] = {
    "metar_station": (
        "Weather observations: NOAA / National Weather Service and FAA ASOS reports via the Iowa Environmental"
        " Mesonet, Iowa State University; station list: NOAA NCEI GHCNh (CC0)."
    ),
    "iem_mos": (
        "Forecasts: NOAA / National Weather Service Model Output Statistics via the Iowa Environmental Mesonet,"
        " Iowa State University (public domain)."
    ),
    "era5_reanalysis": (
        "Contains modified Copernicus Climate Change Service information {year}: ERA5 hourly data on single"
        " levels (Hersbach et al., 2020), licensed under CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/)."
        " Neither the European Commission nor ECMWF is responsible for any use that may be made of the Copernicus"
        " information or data it contains. Accessed through ARCO-ERA5 (Carver and Merose, 2023),"
        " https://github.com/google-research/arco-era5."
    ),
}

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
#: ICAO prefixes of US airports (contiguous US, Alaska, Hawaii, Guam and the Marianas, Puerto Rico, the US
#: Virgin Islands): the only stations whose METARs are US Government works.
_US_ICAO_PREFIXES: Final = ("K", "PA", "PF", "PO", "PP", "PH", "PG", "TJ", "TI")
#: Venue countries whose games use US airport METARs: the US and the territories its airports above cover
#: (GHCNh codes them by territory: TJ* are PR, PG* are GU / MP, TI* are VI).
_US_COUNTRIES: Final = frozenset({"US", "PR", "GU", "MP", "VI"})
_ICAO_RE: Final = re.compile(r"[A-Z0-9]{4}")
#: ERA5 variables read per hour (ARCO-ERA5 names). Precipitation is the total over the hour ending at the
#: valid time; the gust is the instantaneous 10 m gust.
_ERA5_VARIABLES: Final = (
    "2m_temperature",
    "2m_dewpoint_temperature",
    "10m_u_component_of_wind",
    "10m_v_component_of_wind",
    "instantaneous_10m_wind_gust",
    "total_precipitation",
)
#: Most hours one :func:`weather_reanalysis` call reads (12 ranged GETs per hour).
_ERA5_MAX_HOURS: Final = 72
_MS_TO_KT: Final = 3600 / 1852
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
    "source_kind": pl.String(),
}

#: :func:`weather_reanalysis` and :func:`weather_observed_at_venue`: the observed columns plus the
#: distance from the venue to the station (METAR) or to the grid cell's center (ERA5).
VENUE_OBSERVED_SCHEMA: Final[dict[str, pl.DataType]] = {**OBSERVED_SCHEMA, "distance_km": pl.Float64()}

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
#: The NBM bulletins print ``q06`` / ``q12`` in hundredths of an inch, MOS as a category, so the two go to
#: different columns (NBM text card: Q06 = "6-hour QPF, 1/100 inches").
_NBM_MODELS: Final = frozenset({"NBS", "NBE"})
_QPF_HOURS: Final = ("6h", "12h")

FORECAST_SCHEMA: Final[dict[str, pl.DataType]] = {
    "station": pl.String(),
    "model": pl.String(),
    "runtime": _UTC,
    "available_at": _UTC,
    "issued_before": _UTC,
    "valid_time": _UTC,
    "lead_hours": pl.Int64(),
    **dict(_MOS_FIELDS.values()),
    **{f"qpf_{h}_in": pl.Float64() for h in _QPF_HOURS},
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
        | icao | String | ICAO id, e.g. ``KBUF``; for a US airport, the id the observed and forecast fetchers take (non-US rows are station metadata only) |
        | station_name | String | GHCNh station name |
        | state | String | two-letter code where GHCNh has one (a US state, or ``EN`` for England), else null |
        | country_iso | String | ISO 3166 alpha-2 country code; US airports are coded ``US``, ``PR``, ``GU``, ``MP`` or ``VI``; no other code is accepted by ``weather_observed`` (see the module notes on licenses) |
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
    """METAR observations at one US station for a UTC time window (``start`` <= valid time < ``end``).

    From the Iowa Environmental Mesonet ASOS / METAR archive: routine and special reports
    (``report_type`` 3 and 4; the 5-minute high-frequency rows are left out), as the station
    reported them. This is what happened, so it is ``weather_kind = "observed"``: never a pregame
    model feature (use :func:`weather_forecast_as_issued` for that). Only US airports are accepted:
    a non-US station's reports come from a foreign weather service and may not be redistributed (WMO
    Resolution 40), so it raises before any request; use :func:`weather_reanalysis` there. US ASOS data
    goes back to about 2000.

    IEM throttles each client to about one request per second; call it sequentially.

    Args:
        station: US ICAO id (``KBUF``, ``PHNL``, ``TJSJ``).
        start: Window start, timezone-aware.
        end: Window end (exclusive), timezone-aware, after ``start``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: One row per report, in time order; empty (same columns) when the station
        reported nothing in the window.

        | col_name | type | description |
        |---|---|---|
        | station | String | IEM station id (3 letters in the contiguous US, e.g. ``BUF``) |
        | valid_time | Datetime(us, UTC) | observation time |
        | lat | Float64 | station latitude, degrees |
        | lon | Float64 | station longitude, degrees |
        | elevation_m | Float64 | station elevation, meters |
        | temp_c | Float64 | air temperature, deg C |
        | dewpoint_c | Float64 | dew point, deg C |
        | rel_humidity_pct | Float64 | relative humidity, percent |
        | wind_dir_deg | Float64 | wind direction, degrees from north (0 when calm) |
        | wind_speed_kt | Float64 | wind speed, knots |
        | wind_gust_kt | Float64 | gust, knots; null when the station reported none (ERA5 rows carry one even in light wind) |
        | precip_1h_in | Float64 | precipitation since the previous routine report, inches; 0.0001 = trace |
        | wx_codes | String | present-weather codes (``-SN``, ``RA BR``) |
        | weather_kind | String | always ``observed`` |
        | source | String | always ``metar_station`` (credit in :data:`ATTRIBUTION`) |
        | source_kind | String | always ``observed_station`` |

    Raises:
        ValueError: A naive, pytz or reversed time window, or a station that is not a US ICAO id.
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
    station = _us_icao(station)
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
            pl.lit("metar_station").alias("source"),
            pl.lit("observed_station").alias("source_kind"),
        ],
        IEM_ASOS_URL,
    )
    return (
        typed.filter((pl.col("valid_time") >= start_utc) & (pl.col("valid_time") < end_utc))
        .sort("valid_time")
        .cast(OBSERVED_SCHEMA)
    )


def _us_icao(station: str) -> str:
    """``station`` as an upper-case US ICAO id; anything else raises before a request is made."""
    icao = (station or "").strip().upper()
    if not _ICAO_RE.fullmatch(icao) or not icao.startswith(_US_ICAO_PREFIXES):
        raise ValueError(
            f"{station!r} is not a US ICAO station id; non-US station reports are not used (WMO Resolution 40),"
            " use weather_reanalysis() at the venue instead"
        )
    return icao


def _hours(start_utc: dt.datetime, end_utc: dt.datetime) -> list[dt.datetime]:
    """Whole UTC hours ``h`` with ``start_utc <= h < end_utc``."""
    first = start_utc.replace(minute=0, second=0, microsecond=0)
    if first < start_utc:
        first += dt.timedelta(hours=1)
    return [first + dt.timedelta(hours=i) for i in range(math.ceil((end_utc - first) / dt.timedelta(hours=1)))]


def _rel_humidity(temp_c: float | None, dew_c: float | None) -> float | None:
    """Relative humidity in percent from temperature and dew point (Magnus, Alduchov and Eskridge 1996)."""
    if temp_c is None or dew_c is None:
        return None
    return 100.0 * math.exp(17.625 * dew_c / (243.04 + dew_c)) / math.exp(17.625 * temp_c / (243.04 + temp_c))


def _era5_row(cell: tuple[int, int, float, float], when: dt.datetime, distance_km: float) -> dict:
    """One hour of ERA5 at a grid cell, in the observed columns' units."""
    row, col, cell_lat, cell_lon = cell
    v = {name: _era5.read_cell(name, when, row, col) for name in _ERA5_VARIABLES}
    t, d = v["2m_temperature"], v["2m_dewpoint_temperature"]
    temp_c = None if t is None else t - 273.15
    dew_c = None if d is None else d - 273.15
    u, w = v["10m_u_component_of_wind"], v["10m_v_component_of_wind"]
    speed: float | None = None
    direction: float | None = None
    if u is not None and w is not None:
        speed = math.hypot(u, w)
        direction = 0.0 if speed == 0 else math.degrees(math.atan2(-u, -w)) % 360.0
    gust, precip = v["instantaneous_10m_wind_gust"], v["total_precipitation"]
    return {
        "station": None,
        "valid_time": when,
        "lat": cell_lat,
        "lon": cell_lon,
        "elevation_m": None,
        "temp_c": temp_c,
        "dewpoint_c": dew_c,
        "rel_humidity_pct": _rel_humidity(temp_c, dew_c),
        "wind_dir_deg": direction,
        "wind_speed_kt": None if speed is None else speed * _MS_TO_KT,
        "wind_gust_kt": None if gust is None else gust * _MS_TO_KT,
        "precip_1h_in": None if precip is None else max(precip, 0.0) / 0.0254,
        "wx_codes": None,
        "weather_kind": "observed",
        "source": "era5_reanalysis",
        "source_kind": "reanalysis",
        "distance_km": distance_km,
    }


def _era5_frame(lat: float, lon: float, start_utc: dt.datetime, end_utc: dt.datetime) -> pl.DataFrame:
    hours = _hours(start_utc, end_utc)
    if not hours:
        raise ValueError(f"no whole UTC hour in [{start_utc}, {end_utc}); ERA5 is hourly")
    if len(hours) > _ERA5_MAX_HOURS:
        raise ValueError(f"{len(hours)} hours requested; weather_reanalysis reads at most {_ERA5_MAX_HOURS}")
    cell = _era5.grid_cell(lat, lon)
    distance = pl.select(_haversine_km(pl.lit(lat), pl.lit(lon), pl.lit(cell[2]), pl.lit(cell[3]))).item()
    rows = [_era5_row(cell, h, distance) for h in hours]
    return pl.DataFrame(rows, schema=VENUE_OBSERVED_SCHEMA)


def _check_point(lat: float, lon: float) -> None:
    if not -90 <= lat <= 90 or not -180 <= lon <= 180:
        raise ValueError(f"lat/lon out of range: ({lat}, {lon})")


def weather_reanalysis(
    lat: float,
    lon: float,
    start: dt.datetime,
    end: dt.datetime,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Hourly ERA5 reanalysis at a point, for the whole UTC hours in ``start`` <= hour < ``end``.

    ERA5 (Copernicus Climate Change Service / ECMWF) at the nearest 0.25-degree grid cell (about 28 km
    north to south), read from Google's ARCO-ERA5 copy with two ranged GETs per variable and hour
    (12 per hour, at most 72 hours per call); no account. A reanalysis is a model's best estimate of
    what happened, not a measurement: ``source_kind = "reanalysis"``. Like any observed value it is
    never a pregame feature. ERA5 runs from 1940; the final data trail real time by about three
    months, the preliminary ERA5T by about a week (ERA5T values can still be revised), and an hour past
    the store's end raises.

    License: CC BY 4.0, commercial use allowed with the credit in ``ATTRIBUTION["era5_reanalysis"]``.

    Args:
        lat: Latitude in degrees (-90 to 90).
        lon: Longitude in degrees (-180 to 180).
        start: Window start, timezone-aware; a partial hour rounds up.
        end: Window end (exclusive), timezone-aware, after ``start``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: One row per hour, the :func:`weather_observed` columns plus ``distance_km``.

        | col_name | type | description |
        |---|---|---|
        | station | String | always null |
        | valid_time | Datetime(us, UTC) | the hour |
        | lat | Float64 | grid cell latitude, degrees |
        | lon | Float64 | grid cell longitude, degrees |
        | elevation_m | Float64 | always null |
        | temp_c | Float64 | 2 m temperature, deg C |
        | dewpoint_c | Float64 | 2 m dew point, deg C |
        | rel_humidity_pct | Float64 | relative humidity from those two (Magnus formula), percent |
        | wind_dir_deg | Float64 | 10 m wind direction it blows from, degrees (0 when calm) |
        | wind_speed_kt | Float64 | 10 m wind speed, knots |
        | wind_gust_kt | Float64 | instantaneous 10 m gust, knots; filled even in light wind, unlike a METAR's |
        | precip_1h_in | Float64 | total precipitation in the hour ending at valid_time, inches |
        | wx_codes | String | always null |
        | weather_kind | String | always ``observed`` |
        | source | String | always ``era5_reanalysis`` (credit in :data:`ATTRIBUTION`) |
        | source_kind | String | always ``reanalysis`` |
        | distance_km | Float64 | from (lat, lon) to the grid cell's center, km |

    Raises:
        ValueError: A coordinate out of range, a naive, pytz or reversed window, or over 72 hours.
        AssetFetchError: The store could not be reached, has no chunk for an hour, or holds a
            format this reader does not decode.

    Example:
        Quick start (Jaguars vs Bills at Tottenham Hotspur Stadium, kickoff 13:30 UTC)::

            from datetime import datetime, timezone
            from sportsdataverse.venues import weather_reanalysis
            df = weather_reanalysis(51.6043, -0.0664, datetime(2023, 10, 8, 13, tzinfo=timezone.utc),
                                    datetime(2023, 10, 8, 15, tzinfo=timezone.utc))

    See Also:
        * `ARCO-ERA5`_ -- the store and its license notes
        * `ERA5`_ -- the Copernicus dataset

    .. _ARCO-ERA5: https://github.com/google-research/arco-era5
    .. _ERA5: https://cds.climate.copernicus.eu/datasets/reanalysis-era5-single-levels
    """
    _check_point(lat, lon)
    start_utc, end_utc = _utc(start, "start"), _utc(end, "end")
    if end_utc <= start_utc:
        raise ValueError(f"end ({end_utc}) must be after start ({start_utc})")
    out = _era5_frame(float(lat), float(lon), start_utc, end_utc)
    return out.to_pandas() if return_as_pandas else out


def _nearest_us_stations(lat: float, lon: float, max_station_km: float, n: int = 3) -> list[tuple[str, float]]:
    """Up to ``n`` nearest US airports within ``max_station_km`` as (ICAO, distance), nearest first."""
    near = (
        _station_table()
        .filter(pl.col("country_iso").is_in(list(_US_COUNTRIES)))
        .filter(pl.any_horizontal(pl.col("icao").str.starts_with(p) for p in _US_ICAO_PREFIXES))
        .with_columns(_haversine_km(pl.lit(lat), pl.lit(lon), pl.col("lat"), pl.col("lon")).alias("distance_km"))
        .filter(pl.col("distance_km") <= max_station_km)
        .sort("distance_km", "icao")
        .head(n)
    )
    return list(zip(near["icao"].to_list(), near["distance_km"].to_list(), strict=True))


def _reported_near(reports: pl.DataFrame, lat: pl.Expr, lon: pl.Expr, max_station_km: float) -> pl.DataFrame:
    """``reports`` with ``distance_km`` from (``lat``, ``lon``) to where IEM places the station, the far ones dropped.

    IEM and GHCNh can disagree about an id. ``LRY`` was Lowry AFB in Denver and is now Harrisonville, Missouri, so the
    airport nearest Denver's stadium on GHCNh's list answers with weather from 900 km away. Only the position that comes
    with the report says where it was taken; a report without one is dropped.
    """
    return reports.with_columns(_haversine_km(lat, lon, pl.col("lat"), pl.col("lon")).alias("distance_km")).filter(
        pl.col("distance_km") <= max_station_km
    )


def _venue_frame(
    lat: float, lon: float, start_utc: dt.datetime, end_utc: dt.datetime, us: bool, km: float
) -> pl.DataFrame:
    """METARs from the nearest US airport that reported in the window, else ERA5 at the venue."""
    for icao, _ in _nearest_us_stations(lat, lon, km) if us else []:
        frame = _reported_near(_observed_frame(_us_icao(icao), start_utc, end_utc), pl.lit(lat), pl.lit(lon), km)
        if frame.height:
            return frame.select(list(VENUE_OBSERVED_SCHEMA)).cast(VENUE_OBSERVED_SCHEMA)
    return _era5_frame(lat, lon, start_utc, end_utc)


def weather_observed_at_venue(
    lat: float,
    lon: float,
    start: dt.datetime,
    end: dt.datetime,
    *,
    country_iso: str,
    max_station_km: float = 50.0,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """The observed weather for a venue: US airport METARs at home, ERA5 at the venue abroad.

    For a US venue (``country_iso`` ``US``, or the territories ``PR``, ``GU``, ``MP``, ``VI``), the METARs
    (:func:`weather_observed`) of the nearest US airport within ``max_station_km`` that reported in the window,
    trying up to three; a station that reports from farther away than that is skipped. Every other venue, and a
    US venue with no such airport, gets hourly ERA5 at the venue (:func:`weather_reanalysis`). Non-US stations
    are never fetched: their reports fall under WMO Resolution 40. Every row says which path made it: ``source``
    (``metar_station`` / ``era5_reanalysis``) and ``source_kind`` (``observed_station`` / ``reanalysis``), with
    ``distance_km`` from the venue to the station or grid cell.

    Args:
        lat: Venue latitude in degrees (-90 to 90).
        lon: Venue longitude in degrees (-180 to 180).
        start: Window start, timezone-aware.
        end: Window end (exclusive), timezone-aware, after ``start``.
        country_iso: The venue's ISO 3166 alpha-2 country, from the venue table (``US``, ``GB``, ``MX``).
        max_station_km: Farthest US airport to use before falling back to ERA5.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: The :func:`weather_reanalysis` columns (``station`` and ``elevation_m`` filled for
        METAR rows; ``wx_codes`` too).

    Raises:
        ValueError: A coordinate or window as in :func:`weather_reanalysis`, or an empty country.
        AssetFetchError: A source could not be reached or answered something unreadable.

    Example:
        A US venue (Highmark Stadium) and one abroad (Tottenham Hotspur Stadium)::

            from datetime import datetime, timedelta, timezone
            from sportsdataverse.venues import weather_observed_at_venue
            ko = datetime(2023, 1, 15, 18, tzinfo=timezone.utc)
            us = weather_observed_at_venue(42.7738, -78.7870, ko - timedelta(hours=1), ko + timedelta(hours=3),
                                           country_iso="US")
            ko = datetime(2023, 10, 8, 13, 30, tzinfo=timezone.utc)
            gb = weather_observed_at_venue(51.6043, -0.0664, ko - timedelta(hours=1), ko + timedelta(hours=3),
                                           country_iso="GB")

    See Also:
        * `IEM ASOS`_ -- US station reports
        * `ARCO-ERA5`_ -- the reanalysis used abroad

    .. _IEM ASOS: https://mesonet.agron.iastate.edu/request/download.phtml
    .. _ARCO-ERA5: https://github.com/google-research/arco-era5
    """
    _check_point(lat, lon)
    country = (country_iso or "").strip().upper()
    if not country:
        raise ValueError("country_iso is required: the venue's country decides the source")
    start_utc, end_utc = _utc(start, "start"), _utc(end, "end")
    if end_utc <= start_utc:
        raise ValueError(f"end ({end_utc}) must be after start ({start_utc})")
    out = _venue_frame(float(lat), float(lon), start_utc, end_utc, country in _US_COUNTRIES, max_station_km)
    return out.to_pandas() if return_as_pandas else out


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


def _split_qpf(frame: pl.DataFrame, model: str) -> pl.DataFrame:
    """NBM amounts (hundredths of an inch) to ``qpf_*_in``; MOS categories stay in ``qpf_*_cat``."""
    nbm = model in _NBM_MODELS
    cats = [f"qpf_{h}_cat" for h in _QPF_HOURS]
    empty = pl.lit(None, dtype=pl.Float64)
    return frame.with_columns(
        *((pl.col(c) / 100 if nbm else empty).alias(c.replace("_cat", "_in")) for c in cats),
        *((empty if nbm else pl.col(c)).alias(c) for c in cats),
    )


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
        | station | String | ICAO id, upper case, as IEM returns it |
        | model | String | IEM model name |
        | runtime | Datetime(us, UTC) | model cycle the forecast came from |
        | available_at | Datetime(us, UTC) | ``runtime`` + publish lag: earliest time the run counts as issued (an estimate) |
        | issued_before | Datetime(us, UTC) | the cutoff this frame was built for |
        | valid_time | Datetime(us, UTC) | time the forecast is for |
        | lead_hours | Int64 | ``valid_time - runtime`` in hours |
        | temp_f | Float64 | temperature, deg F |
        | dewpoint_f | Float64 | dew point, deg F |
        | cloud_cover | String | cloud category as the bulletin prints it (GFS: CL, FW, SC, BK, OV) |
        | sky_cover_pct | Float64 | NBM sky cover, percent |
        | wind_dir_deg | Float64 | wind direction, degrees |
        | wind_speed_kt | Float64 | wind speed, knots |
        | wind_gust_kt | Float64 | NBM gust, knots |
        | pop_6h_pct | Float64 | probability of precipitation in the 6 h ending at valid_time, percent |
        | pop_12h_pct | Float64 | probability of precipitation in the 12 h ending at valid_time, percent |
        | qpf_6h_cat | Float64 | MOS category (0 = none, higher = more) of the 6 h amount; null for NBS / NBE / LAV / MEX |
        | qpf_12h_cat | Float64 | MOS category (0 = none, higher = more) of the 12 h amount; null for NBS / NBE / LAV |
        | precip_type | String | precipitation type (R rain, S snow, Z freezing) |
        | qpf_6h_in | Float64 | NBS precipitation in the 6 h ending at valid_time, inches; null for every other model, NBE included |
        | qpf_12h_in | Float64 | NBS / NBE precipitation in the 12 h ending at valid_time, inches; null for every other model |
        | weather_kind | String | always ``forecast_as_issued`` |
        | source | String | always ``iem_mos`` |

    Raises:
        ValueError: An unknown model, a naive or pytz cutoff, an empty station or a lookback out
            of range.
        AssetFetchError: IEM could not be reached, refused the request, or returned malformed CSV
            or rows outside the requested station or model.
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
        _split_qpf(_as_issued(frame, model, cutoff, latest_only), model)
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
    if typed.filter(pl.col("station").ne_missing(station)).height:
        raise AssetFetchError(f"{_where(IEM_MOS_URL)} answered rows outside station={station}")
    foreign = typed.filter(pl.col("model").ne_missing(model))["model"].unique().to_list()
    if foreign:
        raise AssetFetchError(f"{_where(IEM_MOS_URL)} answered {foreign} rows to a model={model} request")
    return typed.filter(pl.col("runtime") >= cutoff - lookback).with_columns(
        (pl.col("runtime") + _MOS_PUBLISH_LAG[model]).alias("available_at"),
        pl.lit(cutoff).cast(_UTC).alias("issued_before"),
        ((pl.col("valid_time") - pl.col("runtime")).dt.total_hours()).alias("lead_hours"),
        pl.lit("forecast_as_issued").alias("weather_kind"),
        pl.lit("iem_mos").alias("source"),
    )
