---
title: Formula 1 — additional Python functions
sidebar_label: Additional functions
description: "Formula 1 — additional Python functions — additional functions in sdv-py, the SportsDataverse Python package."
sidebar_position: 50
---
# Formula 1 — additional Python functions

Hand-written wrappers, loaders, and helpers in `sportsdataverse.f1` that are not
generated API-endpoint wrappers (those have their own reference pages).

## Jolpica F1 API (Ergast-compatible)

### f1_laps {#f1_laps}

`f1_laps(season: 'str', round: 'str', *, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'Union[pl.DataFrame, pd.DataFrame]'`

Lap times of one race: one row per driver per lap (1996+), all pages.

Endpoint: `GET https://api.jolpi.ca/ergast/f1/{season}/{round}/laps.json`,
requested with `limit=100` and `offset` advanced page by page until
`MRData.total` timings have been read.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `str` |  | Four-digit season year, or `current`. |
| `round` | `str` |  | Round number within the season, or `last` / `next`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

A polars/pandas DataFrame with the `laps_page` columns (`season`, `round`, `race_*`, `lap_number`, `driver_id`, `position`, `time`), concatenated across pages; zero rows (same columns) when the race has no lap data (before 1996, or a round not yet run).

| col_name | type | description |
|---|---|---|
| `round` | Int64 | Round number of the race within the season (e.g., 1 for the season opener). |
| `season` | Int64 | Four-digit championship season year of the race (e.g., 2024). |
| `race_circuit_location_country` | String | Country where the race circuit is located (e.g., "Bahrain"). |
| `race_circuit_location_lat` | Float64 | Latitude of the race circuit in decimal degrees. |
| `race_circuit_location_locality` | String | City or locality where the race circuit is located (e.g., "Sakhir"). |
| `race_circuit_location_long` | Float64 | Longitude of the race circuit in decimal degrees. |
| `race_circuit_id` | String | Ergast/Jolpica identifier of the race circuit (e.g., "bahrain"). |
| `race_circuit_name` | String | Full name of the race circuit (e.g., "Bahrain International Circuit"). |
| `race_circuit_url` | String | Wikipedia URL of the race circuit. |
| `race_date` | String | Scheduled race date as a YYYY-MM-DD string. |
| `race_name` | String | Name of the Grand Prix (e.g., "Bahrain Grand Prix"). |
| `race_time` | String | Scheduled race start time in UTC as an HH:MM:SSZ string. |
| `race_url` | String | Wikipedia URL of the race. |
| `lap_number` | Int64 | Lap number of the timing row, counting from 1. |
| `driver_id` | String | Ergast/Jolpica identifier of the driver (e.g., "max_verstappen"). |
| `position` | Int64 | Driver's running position at the end of the lap. |
| `time` | String | Driver's lap time for this lap as an M:SS.sss string (e.g., "1:37.284"). |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | The Jolpica API returned 404 (unknown season or round). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body), or a page came back empty before `MRData.total` timings were read -- the answer is unknown, not empty. |

**Example**

```python
from sportsdataverse.f1 import f1_laps

df = f1_laps(2024, 1)
print(df.shape)  # (1129, 17) -- 12 requests

# Pipeline next step (one line)

import polars as pl

df.filter(pl.col("driver_id") == "max_verstappen").select("lap_number", "position", "time")
```
