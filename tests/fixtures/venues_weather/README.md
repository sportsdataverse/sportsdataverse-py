<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Venue weather fixtures](#venue-weather-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Venue weather fixtures

Real responses captured 2026-12-15 (21 requests in all, including format probes) for
`tests/venues/test_weather.py`. Requests were sequential, 1.5 s apart, built with the module's own `_asos_params` / `_mos_params`, so each file is the exact
answer to the request the code sends. No file was edited except the station list (trimmed, below).

| File | Request |
|---|---|
| `asos_KBUF_20230115T15_21Z.csv` | IEM `asos.py`, station `KBUF`, 2023-01-15 15:00-21:00Z (Bills vs Dolphins wild card, kickoff 18:00Z) |
| `mos_KBUF_GFS_before_20230115T18Z.csv` | IEM `mos.py`, `KBUF`, `GFS`, runs 2023-01-13 18Z to 2023-01-15 18Z |
| `mos_KBUF_GFS_before_20230114T18Z.csv` | IEM `mos.py`, `KBUF`, `GFS`, runs 2023-01-12 18Z to 2023-01-14 18Z (day-before cutoff) |
| `mos_KGRB_AVN_before_20021222T18Z.csv` | IEM `mos.py`, `KGRB`, `AVN`, runs 2002-12-20 18Z to 2002-12-22 18Z (AVN-era MOS) |
| `mos_KBUF_LAV_before_20230115T18Z.csv` | IEM `mos.py`, `KBUF`, `LAV` (LAMP), runs 2023-01-15 12Z to 18Z (IEM keeps only 12Z and 18Z this far back) |
| `mos_KBUF_NBS_before_20230115T18Z.csv` | IEM `mos.py`, `KBUF`, `NBS` (NBM), runs 2023-01-14 18Z to 2023-01-15 18Z (01/07/13/19Z kept) |
| `mos_EGLC_GFS_before_20231008T1330Z.csv` | IEM `mos.py`, `EGLC`, `GFS`: header only, no MOS abroad |
| `asos_KLRY_20231029T20_21Z.csv` | IEM `asos.py`, station `KLRY`, 2023-10-29 20:00-21:00Z (Chiefs at Broncos, kickoff 20:25Z); captured 2026-12-23 |
| `asos_KBJC_20231029T20_21Z.csv` | IEM `asos.py`, station `KBJC`, the same hour; captured 2026-12-23 |
| `ghcnh_station_list_trimmed.csv` | NCEI `ghcnh-station-list.csv` (38,870 rows), trimmed |

Note: IEM's `mos.py` treats `ets` as inclusive, so each MOS file holds the run whose model cycle
equals the cutoff (2023-01-15 18Z for an 18:00Z kickoff). That run was published hours after
kickoff; the tests use it to prove `weather_forecast_as_issued` never returns it.

**ERA5 (`era5/`).** The ranged GETs the ERA5 reader makes for grid cell (154, 0) = 51.5 N, 0.0 E (nearest
Tottenham Hotspur Stadium), recorded byte for byte through the module's own transport: the six variables
for 2023-10-08 13:00Z (Jaguars vs Bills kicked off 13:30Z), and `total_precipitation` for 2023-10-20 12:00Z (a
wet hour). For each, the blosc header and offset table (`0-271`) and the one compressed block holding the
cell. `index.json` maps `url Range` to the file and its HTTP status (206).

`oracle_cblosc.json` is the independent check: the same cells decoded by c-blosc (`numcodecs`) from the
whole chunks, not by the code under test. In development the hand-written reader matched c-blosc on every
one of the 1,038,240 cells of three whole chunks (all 8 blocks), and the store's `time` array maps chunk
1084933 to 2023-10-08 13:00Z (1900-01-01 epoch). Wind also matches Open-Meteo's ERA5 for the cell (6.0 kt,
234 deg; checked once, not committed).

Source: Google ARCO-ERA5 (`gs://gcp-public-data-arco-era5`), Copernicus ERA5, CC BY 4.0. Credit:
"Generated using Copernicus Climate Change Service information 2023. Neither the European Commission nor
ECMWF is responsible for any use that may be made of the Copernicus information or data it contains."

**Station list trim.** The header plus every row (with or without an ICAO id) within 25 km of
Highmark Stadium (42.7738, -78.7870), Tottenham Hotspur Stadium (51.6043, -0.0664), Lambeau Field
(44.5013, -88.0622) or Empower Field at Mile High (39.74389, -105.02), and every ICAO row within 150 km of
them: 142 rows, 118 with an ICAO id. The 39 Denver rows were added on 2026-12-23 from that day's list, which
still held the other 103 unchanged. Rows are byte-for-byte copies in their original order. Because every ICAO station within 150 km of each venue is
kept, the nearest stations found in the trimmed file are the nearest in the full list. The rows without
an ICAO id near Highmark (3) and Tottenham (5) are closer than the nearest airport, which is what the
ICAO filter test relies on.

**A reused id.** `LRY` was Lowry AFB in Denver, where GHCNh still places it (10.7 km from the stadium). IEM's `LRY`
is Harrisonville, Missouri, 918 km away: its reports carry their own position, which is what the reused-id test
relies on.

Sources: NOAA NCEI GHCNh station metadata (CC0); IEM ASOS and MOS archives for US stations (NWS / FAA
public-domain products; IEM asks for attribution). No non-US observation is committed: those fall under
WMO Resolution 40 (no redistribution), so the international case uses ERA5
(`era5/`) and a test that a non-US station id is refused before any request.

`test_observed_header_only_is_an_empty_window` uses only the header line of the KBUF ASOS capture (a cut
capture), and the refusal tests feed one-line HTML / error bodies to prove they raise; neither is data.
