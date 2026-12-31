---
title: "Soccer (all) — additional Python functions — Football Charts open dataset (CC BY 4.0)"
sidebar_label: "Football Charts open dataset (CC BY 4.0)"
sidebar_position: 6
description: "Soccer (all) — additional Python functions — Football Charts open dataset (CC BY 4.0) — function reference in sdv-py, the SportsDataverse Python package."
---
# Soccer (all) — additional Python functions — Football Charts open dataset (CC BY 4.0)

### load_soccer_football_charts_matches {#load_soccer_football_charts_matches}

`load_soccer_football_charts_matches(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load full-time and half-time scores and goal minutes for 92 leagues, one row per match.

The file holds about the three most recent completed seasons of each league (2023 on), first tiers and many
lower ones. Play-offs decided after extra time or penalties are left out. There are no odds.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

pl.DataFrame | pd.DataFrame: one row per match, in the file's order.

| col_name | type | description |
|---|---|---|
| `league` | String | Short league code, such as 'premier' or 'spain1'. |
| `league_name` | String | League name, such as 'Primavera 1'. |
| `country` | String | Country of the league. |
| `season` | String | Season label: one year ('2025') for leagues played within a year, two ('2024-2025') for the rest. |
| `match_date` | Date | Date of the match, in UTC. |
| `time` | String | Kickoff time in UTC (HH:MM); null when unknown. |
| `kickoff_utc` | Datetime | Kickoff date and time in UTC; null when unknown. |
| `home_team` | String | Home team's name; the same team keeps one name within a league. |
| `away_team` | String | Away team's name; the same team keeps one name within a league. |
| `ht_result` | String | Half-time score as 'home:away'; null in a few matches. |
| `ft_result` | String | Full-time score as 'home:away'. |
| `home_goals` | Int64 | Home team's full-time goals. |
| `away_goals` | Int64 | Away team's full-time goals. |
| `total_goals` | Int64 | Both teams' full-time goals added up. |
| `result` | String | 'H' for a home win, 'D' for a draw, 'A' for an away win. |
| `first_goal_time` | Float64 | Minute of the first goal; null if there were no goals or the times were not recorded. |
| `all_goal_times` | String | Minutes of all goals as text, such as '12,45,78'; null or 'Not found' if there were no goals or the times were not recorded. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | If the record or the file is gone (404). |
| `AssetFetchError` | If Zenodo could not be read (a rate limit, a server error, a dropped connection), or the file does not match its checksum, is not a CSV, or lacks a column. |

**Example**

```python
from sportsdataverse.soccer import load_soccer_football_charts_matches
matches = load_soccer_football_charts_matches()
print(matches.shape)

# Home, draw and away shares by league

import polars as pl
matches.group_by("league").agg(pl.col("result").value_counts(normalize=True))
```
