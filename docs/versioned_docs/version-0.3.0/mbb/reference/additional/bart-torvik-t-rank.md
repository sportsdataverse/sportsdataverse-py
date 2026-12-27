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
| `as_of` | `date \| None` | `None` | Keep, for each team, its latest row dated on or before this day (the ratings as of that date). Each row keeps its own `date`: a team with no row on `as_of` keeps its last earlier rank (2024-25 has every team on every day). A day's file already counts that day's games (2024-25: 314 teams are 1-0 or 0-1 on opening day, 2024-11-04), so for a leak-free pregame comparison pass the day before the game. `None` returns every day. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per (`date`, `team`), or per `team` with `as_of`: `date` (`Date`), `rank`, `team` (Torvik's team name as of that date, e.g. "Texas A&M Commerce" in 2024-25 where the final file says "East Texas A&M"; map it with the MBB crosswalk), `conf`, `record`, `adjoe` / `adjde` (adjusted offensive / defensive efficiency, points per 100 possessions) with ranks, `barthag` (win probability against an average team) with rank, projected wins and losses, the strength-of-schedule columns, `wab` and `adjt` (adjusted tempo), as the host publishes them. A bundle covers the days the host archived, which need not start at the season's opener (2024-25: 2024-11-01 to 2025-04-10, every day; 2011-12: from 2012-01-31 only); `as_of` before the first one raises rather than returning nothing. The last day matches the season's final ratings file (`~sportsdataverse.mbb.torvik.torvik_ratings`) on every team's record; the efficiencies differ slightly (2024-25: median 0.014, 90th percentile 0.07 points of adjoe) because the host recomputes the final file.

| col_name | type | description |
|---|---|---|
| `date` | Date | Day the ratings are dated. That day's games are already counted, so join a game to the day before. |
| `rank` | Int64 | T-Rank position on that day (national rank of barthag). |
| `team` | String | Torvik's team name as of that day, which can differ from the season's final file after a rename. |
| `conf` | String | Torvik conference abbreviation (e.g. B12, ACC, BE). |
| `record` | String | Overall win-loss record to date. |
| `adjoe` | Float64 | Adjusted offensive efficiency (points per 100 possessions vs an average defense). |
| `oe_rk` | Int64 | National rank of adjusted offensive efficiency. |
| `adjde` | Float64 | Adjusted defensive efficiency (points allowed per 100 possessions vs an average offense). |
| `de_rk` | Int64 | National rank of adjusted defensive efficiency. |
| `barthag` | Float64 | Torvik power rating: win probability vs an average team on a neutral floor. |
| `barthag_rk` | Int64 | National rank of barthag, repeated as shipped by the host (equal to rank). |
| `proj_w` | Float64 | Projected full-season wins. |
| `proj_l` | Float64 | Projected full-season losses. |
| `pro_con_w` | Float64 | Projected conference wins. |
| `pro_con_l` | Float64 | Projected conference losses. |
| `con_rec` | String | Conference win-loss record to date. |
| `sos` | Float64 | Strength of schedule faced to date. |
| `ncsos` | Float64 | Non-conference strength of schedule. |
| `consos` | Float64 | Conference strength of schedule. |
| `proj_sos` | Float64 | Projected full-season strength of schedule. |
| `proj_ncsos` | Float64 | Projected non-conference strength of schedule. |
| `proj_consos` | Float64 | Projected conference strength of schedule. |
| `elite_sos` | Float64 | Torvik's schedule strength against elite-level play; lower is harder (the opposite direction of sos). |
| `elite_ncsos` | Float64 | elite_sos over non-conference games only; lower is harder. |
| `opp_oe` | Float64 | Average opponent offensive efficiency. |
| `opp_de` | Float64 | Average opponent defensive efficiency. |
| `opp_proj_oe` | Float64 | Projected average opponent offensive efficiency. |
| `opp_proj_de` | Float64 | Projected average opponent defensive efficiency. |
| `con_adj_oe` | Float64 | Adjusted offensive efficiency in conference games only. |
| `con_adj_de` | Float64 | Adjusted defensive efficiency in conference games only. |
| `qual_o` | Float64 | Offensive efficiency vs quality (top-tier) opponents. |
| `qual_d` | Float64 | Defensive efficiency vs quality (top-tier) opponents. |
| `qual_barthag` | Float64 | Barthag computed from the quality-opponent efficiency splits. |
| `qual_games` | Int64 | Number of quality games underlying the qual_* splits. |
| `fun` | Float64 | Torvik's FUN style/entertainment index. |
| `con_pf` | Int64 | Points scored in conference play. |
| `con_pa` | Int64 | Points allowed in conference play. |
| `con_poss` | Float64 | Possessions played in conference play. |
| `con_oe` | Float64 | Raw offensive efficiency in conference play, in points per possession (con_pf / con_poss). |
| `con_de` | Float64 | Raw defensive efficiency in conference play, in points allowed per possession (con_pa / con_poss). |
| `con_sos_remain` | Float64 | Strength of the remaining conference schedule. |
| `conf_win_pct` | Float64 | Conference win share from con_rec, 0 to 1 (0 before the first conference game). |
| `wab` | Float64 | Wins above bubble (resume quality vs a bubble-level team). |
| `wab_rk` | Int64 | National rank of wins above bubble. |
| `fun_rk` | Int64 | National rank of the FUN index. |
| `adjt` | Float64 | Adjusted tempo (possessions per 40 minutes). |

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
