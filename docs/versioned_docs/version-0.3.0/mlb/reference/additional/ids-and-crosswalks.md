---
title: "MLB — additional Python functions — IDs and crosswalks"
sidebar_label: "IDs and crosswalks"
sidebar_position: 17
description: "MLB — additional Python functions — IDs and crosswalks — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — IDs and crosswalks

### load_mlb_team_ids {#load_mlb_team_ids}

`load_mlb_team_ids(seasons: 'int | list[int] | range | None' = None, league: 'str | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load every major league team's id in each source, one row per team and season since 1871.

Built from the Lahman Baseball Database's teams table (`load_mlb_lahman_teams`), so `year_id` and
`team_id` join onto any `load_mlb_lahman_*` table and `team_id_retro` onto Retrosheet's.
`mlb_team_id` and `espn_team_id` belong to the club the franchise is today: the 1957 Brooklyn
Dodgers carry the Los Angeles Dodgers' ids. They are null for a franchise that folded.

Data by SABR and Sean Lahman, CC BY-SA 3.0: credit SABR, and anything adapted from it keeps that license.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int] \| range` | `None` | Season or seasons to keep. All of them when left out. |
| `league` | `str` | `None` | League to keep, as Lahman writes it: `"AL"`, `"NL"`, or an older or Negro League such as `"FL"` or `"NNL"`. All of them when left out. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

One row per team and season; no rows when nothing matches.

| col_name | type | description |
|---|---|---|
| `year_id` | Int64 | Season the row describes |
| `lg_id` | String | League the team played in that season |
| `team_id` | String | Lahman team id that season |
| `franch_id` | String | Lahman franchise id, the same through moves and renames |
| `name` | String | Team name that season |
| `team_id_br` | String | Team id Baseball-Reference uses |
| `team_id_retro` | String | Team id Retrosheet uses |
| `mlb_team_id` | Int64 | MLB Stats API and Statcast id of the club the franchise is today |
| `espn_team_id` | Int64 | ESPN id of the club the franchise is today |

**Example**

```python
from sportsdataverse.mlb import load_mlb_team_ids
load_mlb_team_ids(2025)

# One franchise through its moves

ids = load_mlb_team_ids()
ids.filter(ids["franch_id"] == "OAK")
```
