---
title: Men's college hockey — additional Python functions
sidebar_label: Additional functions
description: "Men's college hockey — additional Python functions — additional functions in sdv-py, the SportsDataverse Python package."
sidebar_position: 50
---
# Men's college hockey — additional Python functions

Hand-written wrappers, loaders, and helpers in `sportsdataverse.hockey.mch` that are not
generated API-endpoint wrappers (those have their own reference pages).

## Models and calculators

### mch_ratings {#mch_ratings}

`mch_ratings(dates: 'list[str]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

MCH opponent-adjusted goal-margin ratings over a set of scoreboard dates.

Fetches `espn_mch_scoreboard` for each date in `dates`, concatenates
the completed games, and adjusts with
`sportsdataverse.hockey.college_hockey_ratings.college_hockey_ratings`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `dates` | `list[str]` |  | `YYYYMMDD` date strings to fetch (ESPN has no single "whole season" scoreboard endpoint; the caller supplies the date sweep -- see `tools/models/league_ports/capture_wch_and_scoreboards.py` for the sweep used to build the committed oracle fixture). |
| `return_as_pandas` | `bool` | `False` | Return pandas instead of polars. |

**Returns**

One row per team: `team_id, adj_off, adj_def, adj_net, raw_off, raw_def, games`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | ESPN team identifier taken from the scoreboard events, one row per team that appears in the fetched games. |
| `adj_off` | Float64 | Opponent-adjusted offensive rating in goals per game: the team's goals for, corrected for the strength of the defenses it faced and for home-ice edge. |
| `adj_def` | Float64 | Opponent-adjusted defensive rating in goals per game: the team's goals against, corrected for the strength of the offenses it faced and for home-ice edge. Lower is better. |
| `adj_net` | Float64 | Opponent-adjusted goal-margin rating for the team, built from its completed games on the scoreboard dates supplied, where higher is better. |
| `raw_off` | Float64 | Average goals scored per game across the team's fetched games, with no correction for opponent strength or home ice. |
| `raw_def` | Float64 | Average goals allowed per game across the team's fetched games, with no correction for opponent strength or home ice. |
| `games` | Int64 | Number of completed games for the team found on the scoreboard dates supplied, which feed its ratings. |

**Example**

```python
from sportsdataverse.hockey.mch import mch_ratings
ratings = mch_ratings(["20250118", "20250201"])
ratings.sort("adj_net", descending=True).head()
```
