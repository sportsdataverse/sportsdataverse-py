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
| `ghcnh_station_list_trimmed.csv` | NCEI `ghcnh-station-list.csv` (38,870 rows), trimmed |

Note: IEM's `mos.py` treats `ets` as inclusive, so each MOS file holds the run whose model cycle
equals the cutoff (2023-01-15 18Z for an 18:00Z kickoff). That run was published hours after
kickoff; the tests use it to prove `weather_forecast_as_issued` never returns it.

**Station list trim.** The header plus every row (with or without an ICAO id) within 25 km of
Highmark Stadium (42.7738, -78.7870), Tottenham Hotspur Stadium (51.6043, -0.0664) or Lambeau Field
(44.5013, -88.0622), and every ICAO row within 150 km of them: 103 rows, 88 with an ICAO id. Rows are
byte-for-byte copies in their original order. Because every ICAO station within 150 km of each venue is
kept, the nearest stations found in the trimmed file are the nearest in the full list. The rows without
an ICAO id near Highmark (3) and Tottenham (5) are closer than the nearest airport, which is what the
ICAO filter test relies on.

Sources: NOAA NCEI GHCNh station metadata (CC0); IEM ASOS and MOS archives for US stations (NWS / FAA
public-domain products; IEM asks for attribution). No non-US observation is committed: those fall under
WMO Resolution 40 (no redistribution), so the international case is a live-only test.

`test_observed_header_only_is_an_empty_window` uses only the header line of the KBUF ASOS capture (a cut
capture), and the refusal tests feed one-line HTML / error bodies to prove they raise; neither is data.
