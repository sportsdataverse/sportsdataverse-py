---
title: "Men's college basketball — additional Python functions — Bart Torvik T-Rank"
sidebar_label: "Bart Torvik T-Rank"
sidebar_position: 10
description: "Men's college basketball — additional Python functions — Bart Torvik T-Rank — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — Bart Torvik T-Rank

### torvik_ratings_daily {#torvik_ratings_daily}

`torvik_ratings_daily(year: 'int', *, as_of: 'datetime.date | None' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Bart Torvik's men's T-Rank ratings for each day the host archived, or as they stood on one date.

Endpoint: `GET https://barttorvik.com/timemachine/bundles/{year}_team_results_daily.zip`

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `year` | `int` |  | Season ending year (`2025` = the 2024-25 season), 2010 on. |
| `as_of` | `date \| None` | `None` | Keep, for each team, its latest row dated on or before this day (the ratings as of that date). Each row keeps its own `date`: a team with no row on `as_of` keeps its last earlier rank (2024-25 has every team on every day). The source does not say whether the file for a day already counts that day's games, so for a leak-free pregame comparison pass the day before the game. `None` returns every day. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per (`date`, `team`), or per `team` with `as_of`: `date` (`Date`), `rank`, `team` (Torvik's team name as of that date, e.g. "Texas A&M Commerce" in 2024-25 where the final file says "East Texas A&M"; map it with the MBB crosswalk), `conf`, `record`, `adjoe` / `adjde` (adjusted offensive / defensive efficiency, points per 100 possessions) with ranks, `barthag` (win probability against an average team) with rank, projected wins and losses, the strength-of-schedule columns, `wab` and `adjt` (adjusted tempo), as the host publishes them. A bundle covers the days the host archived, which need not start at the season's opener (2024-25: 2024-11-01 to 2025-04-10, every day; 2011-12: from 2012-01-31 only); `as_of` before the first one raises rather than returning nothing. The last day matches the season's final ratings file (`~sportsdataverse.mbb.torvik.torvik_ratings`) on every team's record; the efficiencies differ slightly (2024-25: median 0.014, 90th percentile 0.07 points of adjoe) because the host recomputes the final file.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `year` is before 2010, or the host answered 400 / 422. |
| `sportsdataverse.errors.NoDataError` | No bundle for that season (the host redirects to its front page, or answers 404), or `as_of` is before the bundle's first day. |
| `sportsdataverse.errors.AssetFetchError` | A connection failure, a 403 / 429 / 5xx, or a 200 that is not a readable one-CSV zip with `date` / `team` columns (empty, truncated, or the host's outage page). |

**Example**

```python
import datetime
from sportsdataverse.mbb.torvik_timemachine import torvik_ratings_daily

torvik_ratings_daily(2025, as_of=datetime.date(2025, 2, 1)).sort("rank").head()
```
