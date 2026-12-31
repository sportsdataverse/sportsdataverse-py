---
title: "CBA — CBA data API (data-server.cbaleague.com, China; encrypted bodies) — Player: defensive–shots"
sidebar_label: "Player: defensive–shots"
sidebar_position: 3
description: "CBA — CBA data API (data-server.cbaleague.com, China; encrypted bodies) — Player: defensive–shots — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# CBA — CBA data API (data-server.cbaleague.com, China; encrypted bodies) — Player: defensive–shots

**See also** (this API family):

- [CBA data](https://www.cbaleague.com/data/) — the Chinese Basketball Association data site whose API these wrappers read
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)

## cba_player_defensive

Season player defensive rates (one page).

**Endpoint URL:** `GET https://data-server.cbaleague.com/api/player-defensive-list`

**Valid URL:** [https://data-server.cbaleague.com/api/player-defensive-list?season=2025&matchTypeId=1&countRanger=1&playerRanger=1&teamId=29128&sort=3&rank=1&pageNumber=1&pageSize=100](https://data-server.cbaleague.com/api/player-defensive-list?season=2025&matchTypeId=1&countRanger=1&playerRanger=1&teamId=29128&sort=3&rank=1&pageNumber=1&pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = the 2025-26 season). The API takes the START year (2025), so cba_runtime sends season - 1. |
| `matchTypeId` | `match_type_id` |  |  | `Y` | Match type id: 1 regular season (default), 2 playoffs, 3 preseason, 4 all-star, 9 relegation play-off (cba_match_types). |
| `countRanger` | `count_ranger` |  |  | `Y` | How counting statistics scale: 1 per game (default), 2 season total, 3 per 36 minutes, 4 per 100 possessions. |
| `playerRanger` | `player_ranger` |  |  | `Y` | Which players: 1 all (default), 2 domestic (Chinese) only, 4 foreign only. |
| `teamId` | `team_id` |  |  | `Y` | Optional CBA team id (clubs, stable across seasons and renames) to list one team's players. |
| `sort` | `sort` |  |  | `Y` | Sort column code the site sends (3 is the default order); the API answers an empty body without it. |
| `rank` | `rank` |  |  | `Y` | Sort direction code the site sends (1 default); the API answers an empty body without it. |
| `pageNumber` | `page_number` |  |  | `Y` | Page number of the paged list, from 1. |
| `pageSize` | `page_size` |  |  | `Y` | Rows per page (the site uses 100). |

### Returns {#cba_player_defensive-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `age` | Int64 | Age in years in that season. |
| `blocked_rate` | Float64 | 盖帽率 block rate (site definition, as blockedPercentage). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `blocked_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 盖帽率 block rate (site definition, as blockedPercentage). |
| `blocked_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 盖帽率 block rate (site definition, as blockedPercentage). |
| `first_position` | String | Primary position label (Chinese; see position for the label set). Label glosses: C = 中锋; C/PF = 中锋/大前锋; F = 前锋; G = 后卫; PF = 大前锋; PF/C = 大前锋/中锋; PF/SF = 大前锋/小前锋; PG = 控球后卫; PG/SG = 控球后卫/得分后卫; SF = 小前锋; SF/PF = 小前锋/大前锋; SF/SG = 小前锋/得分后卫; SG = 得分后卫; SG/PG = 得分后卫/控球后卫; SG/SF = 得分后卫/小前锋; 中锋 = 中锋; 中锋/大前锋 = 中锋/大前锋; 前锋 = 前锋; 后卫 = 后卫; 大前锋 = 大前锋; 大前锋/中锋 = 大前锋/中锋; 大前锋/小前锋 = 大前锋/小前锋; 小前锋 = 小前锋; 小前锋/大前锋 = 小前锋/大前锋; 小前锋/得分后卫 = 小前锋/得分后卫; 得分后卫 = 得分后卫; 控球后卫 = 控球后卫; 控球后卫/得分后卫 = 控球后卫/得分后卫. |
| `fouls_rate` | Float64 | 犯规率 foul rate: defensive fouls per 100 possessions (site definition: 每百回合防守犯规数). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `fouls_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 犯规率 foul rate: defensive fouls per 100 possessions (site definition: 每百回合防守犯规数). |
| `fouls_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 犯规率 foul rate: defensive fouls per 100 possessions (site definition: 每百回合防守犯规数). |
| `is_color` | Int64 | Highlight flag, 1 or 2 (unverified meaning; the site uses it to color the row). |
| `minutes` | Int64 | Minutes played in the season (whole-season total, integer; cba_player_base gives the per-game average). |
| `nationality` | String | Nationality (Chinese country name; see the nationality code table for every value seen and its English name). Chinese country names seen: 中国 = China; 美国 = United States; 加拿大 = Canada; 法国 = France; 中国台湾 = Chinese Taipei; 伊朗 = Iran; 尼日利亚 = Nigeria; 约旦 = Jordan. |
| `number` | String | Jersey number as a string. |
| `play_times` | Int64 | Games played (场数), integer. |
| `player_id` | Int64 | playerId (key space: CBA persons, stable across seasons and clubs; 3-9 digits, older players have short ids (393433) and newer ones 100xxxxxx). Joins the player box routes, the season player lists and getPlayersByScheduleId. Not a team id. |
| `player_name` | String | Player name (Chinese). |
| `position` | String | Position label (Chinese). Eras differ: coarse 后卫 (guard) / 前锋 (forward) / 中锋 (center) in older seasons, five-way 控球后卫 (point guard) / 得分后卫 (shooting guard) / 小前锋 (small forward) / 大前锋 (power forward) / 中锋 (center) in newer ones; dual positions are joined with '/' (e.g. 小前锋/大前锋). Label glosses: C = 中锋; C/PF = 中锋/大前锋; F = 前锋; G = 后卫; PF = 大前锋; PF/C = 大前锋/中锋; PF/SF = 大前锋/小前锋; PG = 控球后卫; PG/SG = 控球后卫/得分后卫; SF = 小前锋; SF/PF = 小前锋/大前锋; SF/SG = 小前锋/得分后卫; SG = 得分后卫; SG/PG = 得分后卫/控球后卫; SG/SF = 得分后卫/小前锋; 中锋 = 中锋; 中锋/大前锋 = 中锋/大前锋; 前锋 = 前锋; 后卫 = 后卫; 大前锋 = 大前锋; 大前锋/中锋 = 大前锋/中锋; 大前锋/小前锋 = 大前锋/小前锋; 小前锋 = 小前锋; 小前锋/大前锋 = 小前锋/大前锋; 小前锋/得分后卫 = 小前锋/得分后卫; 得分后卫 = 得分后卫; 控球后卫 = 控球后卫; 控球后卫/得分后卫 = 控球后卫/得分后卫. |
| `position_num` | Float64 | Position as a number 1-5 (1 point guard, 2 shooting guard, 3 small forward, 4 power forward, 5 center); a fraction such as 4.5 averages a dual position; typed as float. |
| `rank` | String | Unobserved: null in every sample (a row-rank slot; the site numbers rows itself). |
| `rebounds_defensive_rate` | Float64 | 防守篮板率 defensive-rebound rate (site definition, as reboundsDefensivePercentage). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `rebounds_defensive_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 防守篮板率 defensive-rebound rate (site definition, as reboundsDefensivePercentage). |
| `rebounds_defensive_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 防守篮板率 defensive-rebound rate (site definition, as reboundsDefensivePercentage). |
| `rebounds_offensive_rate` | Float64 | 进攻篮板率 offensive-rebound rate (site definition, as reboundsOffensivePercentage). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `rebounds_offensive_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 进攻篮板率 offensive-rebound rate (site definition, as reboundsOffensivePercentage). |
| `rebounds_offensive_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 进攻篮板率 offensive-rebound rate (site definition, as reboundsOffensivePercentage). |
| `season` | Int64 | Season START year (2025 = the 2025-26 season). The sdv season key is the END year = season + 1; map at the boundary. |
| `seconds` | Int64 | Seconds played in the season (whole-season total, integer; cba_player_base gives the per-game average). |
| `steals_rate` | Float64 | 抢断率 steal rate (site definition, as stealsPercentage). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `steals_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 抢断率 steal rate (site definition, as stealsPercentage). |
| `steals_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 抢断率 steal rate (site definition, as stealsPercentage). |
| `team_cn_alias` | String | Team short name (Chinese) in that season. |
| `team_id` | Int64 | teamId (key space: CBA clubs; 5 digits 29115-29140 for the long-standing clubs, 9 digits for newer ones (100074683 = Ningbo); stable across seasons and club renames, but the display name changes with the sponsor: 29128 = 浙江广厦 'Zhejiang Guangsha' under many sponsor names, 浙江浙商证券 in 2025-26). Joins getTeam / teamList and the team and player routes. Not a player or schedule id. |

**`return_parsed=False`** — the raw DECRYPTED JSON (`list` or `dict`); a game route that answers an object also carries `_request` (the game id), and play-by-play is merged over every period into `{records, total}`.

### Raises {#cba_player_defensive-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The host answered 404, the game has no play-by-play (2009-10), or the team lists no player in that season. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unfinished game, a body that does not decrypt or an unencrypted error envelope, an empty body, a body for another game or season, a partial play-by-play set, a dead connection). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cba_player_defensive-example}

```python
cba_player_defensive(season=2026, team_id=29128)
```

## cba_player_shots

Season player shot-zone profile (one page).

**Endpoint URL:** `GET https://data-server.cbaleague.com/api/player-shoot-list`

**Valid URL:** [https://data-server.cbaleague.com/api/player-shoot-list?season=2025&matchTypeId=1&countRanger=1&playerRanger=1&teamId=29128&sort=3&rank=1&pageNumber=1&pageSize=100](https://data-server.cbaleague.com/api/player-shoot-list?season=2025&matchTypeId=1&countRanger=1&playerRanger=1&teamId=29128&sort=3&rank=1&pageNumber=1&pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = the 2025-26 season). The API takes the START year (2025), so cba_runtime sends season - 1. |
| `matchTypeId` | `match_type_id` |  |  | `Y` | Match type id: 1 regular season (default), 2 playoffs, 3 preseason, 4 all-star, 9 relegation play-off (cba_match_types). |
| `countRanger` | `count_ranger` |  |  | `Y` | How counting statistics scale: 1 per game (default), 2 season total, 3 per 36 minutes, 4 per 100 possessions. |
| `playerRanger` | `player_ranger` |  |  | `Y` | Which players: 1 all (default), 2 domestic (Chinese) only, 4 foreign only. |
| `teamId` | `team_id` |  |  | `Y` | Optional CBA team id (clubs, stable across seasons and renames) to list one team's players. |
| `sort` | `sort` |  |  | `Y` | Sort column code the site sends (3 is the default order); the API answers an empty body without it. |
| `rank` | `rank` |  |  | `Y` | Sort direction code the site sends (1 default); the API answers an empty body without it. |
| `pageNumber` | `page_number` |  |  | `Y` | Page number of the paged list, from 1. |
| `pageSize` | `page_size` |  |  | `Y` | Rows per page (the site uses 100). |

### Returns {#cba_player_shots-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `age` | Int64 | Age in years in that season. |
| `at_rim_made_rate` | Float64 | 篮下频率 at-rim frequency: restricted-area attempts per 100 possessions (site definition: 每百回合合理冲撞区内的出手数). A number (the API sends it as display text). |
| `at_rim_made_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 篮下频率 at-rim frequency: restricted-area attempts per 100 possessions (site definition: 每百回合合理冲撞区内的出手数). |
| `at_rim_made_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 篮下频率 at-rim frequency: restricted-area attempts per 100 possessions (site definition: 每百回合合理冲撞区内的出手数). |
| `first_position` | String | Primary position label (Chinese; see position for the label set). Label glosses: C = 中锋; C/PF = 中锋/大前锋; F = 前锋; G = 后卫; PF = 大前锋; PF/C = 大前锋/中锋; PF/SF = 大前锋/小前锋; PG = 控球后卫; PG/SG = 控球后卫/得分后卫; SF = 小前锋; SF/PF = 小前锋/大前锋; SF/SG = 小前锋/得分后卫; SG = 得分后卫; SG/PG = 得分后卫/控球后卫; SG/SF = 得分后卫/小前锋; 中锋 = 中锋; 中锋/大前锋 = 中锋/大前锋; 前锋 = 前锋; 后卫 = 后卫; 大前锋 = 大前锋; 大前锋/中锋 = 大前锋/中锋; 大前锋/小前锋 = 大前锋/小前锋; 小前锋 = 小前锋; 小前锋/大前锋 = 小前锋/大前锋; 小前锋/得分后卫 = 小前锋/得分后卫; 得分后卫 = 得分后卫; 控球后卫 = 控球后卫; 控球后卫/得分后卫 = 控球后卫/得分后卫. |
| `free_rate` | Float64 | 罚球频率 free-throw frequency: free-throw attempts per 100 possessions (site definition). A number (the API sends it as display text). |
| `free_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 罚球频率 free-throw frequency: free-throw attempts per 100 possessions (site definition). |
| `free_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 罚球频率 free-throw frequency: free-throw attempts per 100 possessions (site definition). |
| `hit_at_rim_made_rate` | Float64 | 篮下命中率 at-rim shooting percentage: restricted-area field-goal percentage (site definition). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `hit_at_rim_made_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 篮下命中率 at-rim shooting percentage: restricted-area field-goal percentage (site definition). |
| `hit_at_rim_made_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 篮下命中率 at-rim shooting percentage: restricted-area field-goal percentage (site definition). |
| `hit_free_rate` | Float64 | 罚球命中率 free-throw percentage. A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `hit_free_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 罚球命中率 free-throw percentage. |
| `hit_free_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 罚球命中率 free-throw percentage. |
| `hit_middle_rate` | Float64 | 中距离命中率 mid-range shooting percentage: percentage on two-point attempts outside the restricted area (site definition). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `hit_middle_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 中距离命中率 mid-range shooting percentage: percentage on two-point attempts outside the restricted area (site definition). |
| `hit_middle_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 中距离命中率 mid-range shooting percentage: percentage on two-point attempts outside the restricted area (site definition). |
| `hit_rate` | Float64 | 有效命中率 effective field-goal percentage: all field-goal attempts converted to two-point attempts (site definition: 球员所有运动战出手都折算为两分出手时的命中率). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `hit_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 有效命中率 effective field-goal percentage: all field-goal attempts converted to two-point attempts (site definition: 球员所有运动战出手都折算为两分出手时的命中率). |
| `hit_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 有效命中率 effective field-goal percentage: all field-goal attempts converted to two-point attempts (site definition: 球员所有运动战出手都折算为两分出手时的命中率). |
| `hit_three_rate` | Float64 | 三分命中率 three-point shooting percentage. A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `hit_three_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 三分命中率 three-point shooting percentage. |
| `hit_three_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 三分命中率 three-point shooting percentage. |
| `is_color` | Int64 | Highlight flag, 1 or 2 (unverified meaning; the site uses it to color the row). |
| `middle_rate` | Float64 | 中距离频率 mid-range frequency: two-point attempts outside the restricted area per 100 possessions (site definition). A number (the API sends it as display text). |
| `middle_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 中距离频率 mid-range frequency: two-point attempts outside the restricted area per 100 possessions (site definition). |
| `middle_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 中距离频率 mid-range frequency: two-point attempts outside the restricted area per 100 possessions (site definition). |
| `minutes` | Int64 | Minutes played in the season (whole-season total, integer; cba_player_base gives the per-game average). |
| `nationality` | String | Nationality (Chinese country name; see the nationality code table for every value seen and its English name). Chinese country names seen: 中国 = China; 美国 = United States; 加拿大 = Canada; 法国 = France; 中国台湾 = Chinese Taipei; 伊朗 = Iran; 尼日利亚 = Nigeria; 约旦 = Jordan. |
| `number` | String | Jersey number as a string. |
| `play_times` | Int64 | Games played (场数), integer. |
| `player_id` | Int64 | playerId (key space: CBA persons, stable across seasons and clubs; 3-9 digits, older players have short ids (393433) and newer ones 100xxxxxx). Joins the player box routes, the season player lists and getPlayersByScheduleId. Not a team id. |
| `player_name` | String | Player name (Chinese). |
| `position` | String | Position label (Chinese). Eras differ: coarse 后卫 (guard) / 前锋 (forward) / 中锋 (center) in older seasons, five-way 控球后卫 (point guard) / 得分后卫 (shooting guard) / 小前锋 (small forward) / 大前锋 (power forward) / 中锋 (center) in newer ones; dual positions are joined with '/' (e.g. 小前锋/大前锋). Label glosses: C = 中锋; C/PF = 中锋/大前锋; F = 前锋; G = 后卫; PF = 大前锋; PF/C = 大前锋/中锋; PF/SF = 大前锋/小前锋; PG = 控球后卫; PG/SG = 控球后卫/得分后卫; SF = 小前锋; SF/PF = 小前锋/大前锋; SF/SG = 小前锋/得分后卫; SG = 得分后卫; SG/PG = 得分后卫/控球后卫; SG/SF = 得分后卫/小前锋; 中锋 = 中锋; 中锋/大前锋 = 中锋/大前锋; 前锋 = 前锋; 后卫 = 后卫; 大前锋 = 大前锋; 大前锋/中锋 = 大前锋/中锋; 大前锋/小前锋 = 大前锋/小前锋; 小前锋 = 小前锋; 小前锋/大前锋 = 小前锋/大前锋; 小前锋/得分后卫 = 小前锋/得分后卫; 得分后卫 = 得分后卫; 控球后卫 = 控球后卫; 控球后卫/得分后卫 = 控球后卫/得分后卫. |
| `position_num` | Float64 | Position as a number 1-5 (1 point guard, 2 shooting guard, 3 small forward, 4 power forward, 5 center); a fraction such as 4.5 averages a dual position; typed as float. |
| `rank` | String | Unobserved: null in every sample (a row-rank slot; the site numbers rows itself). |
| `season` | Int64 | Season START year (2025 = the 2025-26 season). The sdv season key is the END year = season + 1; map at the boundary. |
| `seconds` | Int64 | Seconds played in the season (whole-season total, integer; cba_player_base gives the per-game average). |
| `team_cn_alias` | String | Team short name (Chinese) in that season. |
| `team_id` | Int64 | teamId (key space: CBA clubs; 5 digits 29115-29140 for the long-standing clubs, 9 digits for newer ones (100074683 = Ningbo); stable across seasons and club renames, but the display name changes with the sponsor: 29128 = 浙江广厦 'Zhejiang Guangsha' under many sponsor names, 浙江浙商证券 in 2025-26). Joins getTeam / teamList and the team and player routes. Not a player or schedule id. |
| `three_rate` | Float64 | 三分频率 three-point frequency: three-point attempts per 100 possessions (site definition). A number (the API sends it as display text). |
| `three_rate_rank` | Float64 | Color rank for the metric, a fraction 0-1 (1 = best, inverted for 'bad' statistics such as turnovers) that the site uses to color the cell (inferred from the sample values; the base population is not documented). Metric: 三分频率 three-point frequency: three-point attempts per 100 possessions (site definition). |
| `three_rate_sort` | Float64 | Unformatted numeric value behind the formatted string of the same metric (a fraction 0-1 for percentages), used by the site to sort the table. Metric: 三分频率 three-point frequency: three-point attempts per 100 possessions (site definition). |

**`return_parsed=False`** — the raw DECRYPTED JSON (`list` or `dict`); a game route that answers an object also carries `_request` (the game id), and play-by-play is merged over every period into `{records, total}`.

### Raises {#cba_player_shots-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The host answered 404, the game has no play-by-play (2009-10), or the team lists no player in that season. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unfinished game, a body that does not decrypt or an unencrypted error envelope, an empty body, a body for another game or season, a partial play-by-play set, a dead connection). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cba_player_shots-example}

```python
cba_player_shots(season=2026, team_id=29128)
```
