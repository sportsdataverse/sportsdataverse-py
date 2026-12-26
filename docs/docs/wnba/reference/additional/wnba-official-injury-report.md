---
title: "WNBA — additional Python functions — WNBA Official Injury Report"
sidebar_label: "WNBA Official Injury Report"
sidebar_position: 6
description: "WNBA — additional Python functions — WNBA Official Injury Report — function reference in sdv-py, the SportsDataverse Python package."
---
# WNBA — additional Python functions — WNBA Official Injury Report

### wnba_injury_report {#wnba_injury_report}

`wnba_injury_report(date: 'dt.date | None' = None, report_time: 'dt.datetime | None' = None, *, return_as_pandas: 'bool' = False, proxy: 'Any' = None, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Fetch and parse an official WNBA injury report (2026-05-07 onward).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `date` | `date \| None` | `None` | Report date (US Eastern). Defaults to today. With no `report_time`, the LATEST published slot of that date is used (probing backwards through `wnba_injury_report_slots`, only slots up to now). A date with no report costs one request per slot, 96 for a whole day. |
| `report_time` | `datetime \| None` | `None` | An exact slot (naive US Eastern), e.g. `dt.datetime(2026, 6, 24, 17, 0)`. Overrides `date`. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |
| `proxy` | `Any` | `None` | Proxy configuration in the `requests` `proxies=` shape. |

**Returns**

The parsed report (see `parse_wnba_injury_report`).

| col_name | type | description |
|---|---|---|
| `report_datetime` | Datetime | US Eastern time the league published this report, read from the PDF title. |
| `game_date` | Date | Date of the game the row's player status applies to. |
| `game_time` | String | Scheduled tip as printed on the report, e.g. "07:30 (ET)"; the PDF carries no AM/PM. |
| `matchup` | String | Away@home team abbreviations, e.g. "MIN@WAS". |
| `away_team_abbr` | String | Away team abbreviation split from matchup (the league's own, e.g. "LVA", "NYL", "PDX"). |
| `home_team_abbr` | String | Home team abbreviation split from matchup (the league's own, e.g. "LVA", "NYL", "PDX"). |
| `team` | String | Full name of the team that filed the row, e.g. "Las Vegas Aces". |
| `player_name` | String | Player as printed, "Last, First" (no player id on the report); null on a team's NOT YET SUBMITTED row. |
| `current_status` | String | Out, Doubtful, Questionable, Probable or Available; null on a NOT YET SUBMITTED row. |
| `reason` | String | Reason for the status (e.g. "Injury/Illness - Right Calf; Strain"), or "NOT YET SUBMITTED" when the team has not filed. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The slot (or every slot of the date) is not published (S3's 403 `AccessDenied`). |
| `AssetFetchError` | Any other non-200 answer, an HTTP-200 body that is not a readable PDF, or a connection that fails after the retries. |
| `ImportError` | `pdfplumber` is not installed. |

**Example**

```python
import datetime as dt
from sportsdataverse.wnba import wnba_injury_report

df = wnba_injury_report(report_time=dt.datetime(2026, 6, 24, 17, 0))
print(df.shape)

# Latest report of a date

df = wnba_injury_report(dt.date(2026, 8, 28))

# Pandas output

df_pd = wnba_injury_report(dt.date(2026, 8, 28), return_as_pandas=True)
```

### wnba_injury_report_slots {#wnba_injury_report_slots}

`wnba_injury_report_slots(date: 'dt.date') -> 'list[dt.datetime]'`

Every slot the league's schedule allows on `date`, earliest first.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `date` | `date` |  | The report date (US Eastern). |

**Returns**

Naive US Eastern datetimes, every 15 minutes. Empty before the archive's first report (2026-05-07 09:45). Not every slot is published (the off-season, the All-Star break), so a slot is a candidate.

**Example**

```python
import datetime as dt
from sportsdataverse.wnba import wnba_injury_report_slots

len(wnba_injury_report_slots(dt.date(2026, 6, 24)))  # 96
```

### wnba_injury_report_url {#wnba_injury_report_url}

`wnba_injury_report_url(report_time: 'dt.datetime') -> 'str'`

The archive URL of the WNBA report published at `report_time` (US Eastern).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `report_time` | `datetime` |  | The quarter-hour slot, naive and in US Eastern time. |

**Returns**

The PDF URL. Whether that slot exists is only known by fetching it.

**Example**

```python
import datetime as dt
from sportsdataverse.wnba import wnba_injury_report_url

wnba_injury_report_url(dt.datetime(2026, 6, 24, 17, 0))
# '.../wnba_injury/Injury-Report_2026-06-24_05_00PM.pdf'
```
