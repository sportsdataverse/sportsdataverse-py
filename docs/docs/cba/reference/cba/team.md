---
title: "CBA — CBA data API (data-server.cbaleague.com, China; encrypted bodies) — Team"
sidebar_label: "Team"
sidebar_position: 4
description: "CBA — CBA data API (data-server.cbaleague.com, China; encrypted bodies) — Team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# CBA — CBA data API (data-server.cbaleague.com, China; encrypted bodies) — Team

**See also** (this API family):

- [CBA data](https://www.cbaleague.com/data/) — the Chinese Basketball Association data site whose API these wrappers read
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)

## cba_team_options

The teams of one season as a select list: team id and the season's display name.

**Endpoint URL:** `GET https://data-server.cbaleague.com/api/com-code-tables/getTeam`

**Valid URL:** [https://data-server.cbaleague.com/api/com-code-tables/getTeam?type=2&season=2025](https://data-server.cbaleague.com/api/com-code-tables/getTeam?type=2&season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = the 2025-26 season). The API takes the START year (2025), so cba_runtime sends season - 1. |

### Returns {#cba_team_options-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `is_default` | Int64 | Default-selection flag: 2 = not the default on every row (the site prepends its own 'all teams' row, which this route does not send). |
| `key` | String | Team display name (Chinese) in the requested season; names change with the sponsor, the teamId does not. |
| `value` | String | teamId (key space: CBA clubs; 5 digits 29115-29140 for the long-standing clubs, 9 digits for newer ones (100074683 = Ningbo); stable across seasons and club renames, but the display name changes with the sponsor: 29128 = 浙江广厦 'Zhejiang Guangsha' under many sponsor names, 浙江浙商证券 in 2025-26). Joins getTeam / teamList and the team and player routes. Not a player or schedule id. Here a string of digits. |

**`return_parsed=False`** — the raw DECRYPTED JSON (`list` or `dict`); a game route that answers an object also carries `_request` (the game id), and play-by-play is merged over every period into `{records, total}`.

### Raises {#cba_team_options-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The host answered 404, the game has no play-by-play (2009-10), or the team lists no player in that season. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unfinished game, a body that does not decrypt or an unencrypted error envelope, an empty body, a body for another game or season, a partial play-by-play set, a dead connection). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cba_team_options-example}

```python
cba_team_options(season=2026)
```

## cba_teams

The current team list: logo, team id, club name and display name.

**Endpoint URL:** `GET https://data-server.cbaleague.com/api/teams/teamList`

**Valid URL:** [https://data-server.cbaleague.com/api/teams/teamList](https://data-server.cbaleague.com/api/teams/teamList)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#cba_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `club` | String | Empty string on every row; meaning unverified (a club-code slot the site leaves unused). |
| `team_cn_alias` | String | Current team name (Chinese short name, e.g. 北京控股 'Beijing Holdings'). Names change with the sponsor, the id does not; teamId -> English glossary in cba_glossary.yaml. |
| `team_id` | Int64 | teamId (key space: CBA clubs; 5 digits 29115-29140 for the long-standing clubs, 9 digits for newer ones (100074683 = Ningbo); stable across seasons and club renames, but the display name changes with the sponsor: 29128 = 浙江广厦 'Zhejiang Guangsha' under many sponsor names, 浙江浙商证券 in 2025-26). Joins getTeam / teamList and the team and player routes. Not a player or schedule id. |
| `team_logo` | String | Protocol-relative URL of the 300x300 team logo ('//image.cbaleague.com/cbaleague/teamlogo/300x300/<teamId>_300.png'). |

**`return_parsed=False`** — the raw DECRYPTED JSON (`list` or `dict`); a game route that answers an object also carries `_request` (the game id), and play-by-play is merged over every period into `{records, total}`.

### Raises {#cba_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The host answered 404, the game has no play-by-play (2009-10), or the team lists no player in that season. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unfinished game, a body that does not decrypt or an unencrypted error envelope, an empty body, a body for another game or season, a partial play-by-play set, a dead connection). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cba_teams-example}

```python
cba_teams()
```

## cba_team_roster

Squad of one team for one season: names, birth date, height, weight, nationality, position, jersey number.

**Endpoint URL:** `GET https://data-server.cbaleague.com/api/teams/{team_id}/seasons/{season}/players`

**Valid URL:** [https://data-server.cbaleague.com/api/teams/29128/seasons/2025/players](https://data-server.cbaleague.com/api/teams/29128/seasons/2025/players)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team_id` | `team_id` |  | `Y` |  | Team id (int), e.g. 29128; the key of cba_team_options. |
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = the 2025-26 season). The API takes the START year (2025), so cba_runtime sends season - 1. |

### Returns {#cba_team_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `age` | Int64 | Age in years as the site gives it; 0 in a few rows. Not checked against birth_date. |
| `birth_date` | String | Date of birth 'YYYY-MM-DD'. A public player bio field of the roster (kept; officials' and coaches' dates would be redacted by the capture). |
| `body_data` | String | JSON string of physical-testing results as the league stores it (wingspan, standing reach, vertical reach, hand size); null when there is no record. Many records hold only the player's name and ids. |
| `cn_alias` | String | Player short name (Chinese). |
| `cn_alias_show` | String | Display name (Chinese); '---' for a placeholder row. |
| `cn_name` | String | Player full name (Chinese; may include a first-name form for foreigners). |
| `first_name` | String | Name in Latin letters as registered: the full name on nearly every row, where last_name is empty. |
| `has_jpg` | String | Always null in every saved squad; meaning unverified. |
| `height` | Int64 | Height in cm (integer); 0 in a few rows means unknown. |
| `id` | Int64 | Internal row id of the (player, team, season) registration, a 19-digit integer beyond 2^53: read it as a string/int64, never as a JS number. Not the playerId. |
| `is_captain` | Boolean | Team captain flag; true in few rows, so most squads have none marked. |
| `is_injury` | Boolean | Injury flag; false in every saved row but one, so it is not maintained. |
| `is_three` | Int64 | Flag, 2 in nearly every row and 1 in the others; meaning unverified. |
| `last_name` | String | Family name in Latin letters; empty on nearly every row, see first_name. |
| `match_type_id` | Int64 | Match type id (1 = regular season) of the registration. |
| `nationality` | String | Nationality (Chinese country name; see the nationality code table for every value seen and its English name). Chinese country names seen: 中国 = China; 美国 = United States; 加拿大 = Canada; 法国 = France; 中国台湾 = Chinese Taipei; 伊朗 = Iran; 尼日利亚 = Nigeria; 约旦 = Jordan. |
| `number` | String | Jersey number as a string. |
| `player_cba_id` | Int64 | A registration id from the league's own system (e.g. 502672); 0 when unset (27 of 101 sampled rows). Not the playerId (unverified beyond that). |
| `player_id` | Int64 | playerId (key space: CBA persons, stable across seasons and clubs; 3-9 digits, older players have short ids (393433) and newer ones 100xxxxxx). Joins the player box routes, the season player lists and getPlayersByScheduleId. Not a team id. |
| `player_pic` | String | Absolute URL of the player's photo; null when there is none. |
| `position` | String | Playing position, nearly always the Chinese label (控球后卫 = point guard, 得分后卫 = shooting guard, 小前锋 = small forward, 大前锋 = power forward, 中锋 = center, 前锋 = forward, 后卫 = guard; pairs joined with '/'). |
| `position_description` | String | Playing position a second time: the Chinese label in two rows of three, a Latin code (PG, SG, SF, PF, C or a pair such as PG/SG) in the others. |
| `position_string` | Int64 | Position number, 0 to 5; 0 is rare. Meaning unverified beyond that. |
| `season` | Int64 | Season START year (2025 = the 2025-26 season). The sdv season key is the END year = season + 1; map at the boundary. |
| `season_id` | Int64 | Season start year of the registration; an older season than the season column in two saved rows. |
| `season_name` | String | Unobserved: null in every sample. |
| `season_year` | String | Unobserved: null in every sample. |
| `team_cba_id` | String | The team's id in the league's own register, as text: mostly the number of team_id, else a code (Te or NTe with digits) or another number. |
| `team_cn_alias` | String | Team short name (Chinese) in that season. |
| `team_cn_name` | String | Team full legal name (Chinese), e.g. 浙江广厦雄狮俱乐部浙商证券篮球队 'Zhejiang Guangsha Lions Club Zheshang Securities basketball team'. |
| `team_en_alias` | String | Team code or English city name as registered: a three-letter code on recent rows ('ZGL', 'SBW'), an English city name on older ones ('Guangdong', 'Sichuan'), '' when none. |
| `team_en_name` | String | Team English name as the league registers it (the sample reads 'GUANG SHA'). |
| `team_id` | Int64 | teamId (key space: CBA clubs; 5 digits 29115-29140 for the long-standing clubs, 9 digits for newer ones (100074683 = Ningbo); stable across seasons and club renames, but the display name changes with the sponsor: 29128 = 浙江广厦 'Zhejiang Guangsha' under many sponsor names, 浙江浙商证券 in 2025-26). Joins getTeam / teamList and the team and player routes. Not a player or schedule id. |
| `weight` | Int64 | Weight in kg (integer); 0 in a few rows means unknown. |

**`return_parsed=False`** — the raw DECRYPTED JSON (`list` or `dict`); a game route that answers an object also carries `_request` (the game id), and play-by-play is merged over every period into `{records, total}`.

### Raises {#cba_team_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The host answered 404, the game has no play-by-play (2009-10), or the team lists no player in that season. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unfinished game, a body that does not decrypt or an unencrypted error envelope, an empty body, a body for another game or season, a partial play-by-play set, a dead connection). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cba_team_roster-example}

```python
cba_team_roster(season=2026, team_id=29128)
```

## cba_team_counts

Team counts of one season, keyed by match type.

**Endpoint URL:** `GET https://data-server.cbaleague.com/api/team-count/season`

**Valid URL:** [https://data-server.cbaleague.com/api/team-count/season?season=2025](https://data-server.cbaleague.com/api/team-count/season?season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = the 2025-26 season). The API takes the START year (2025), so cba_runtime sends season - 1. |

### Returns {#cba_team_counts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `key` | String | Match type id as a string ('1' regular season, '2' playoffs); see getMatchType. |
| `value` | Int64 | Number of teams in that match type in the requested season (inferred: 20 for key '1' in 2025, equal to the 2025 getTeam list length; the playoff count is smaller). |

**`return_parsed=False`** — the raw DECRYPTED JSON (`list` or `dict`); a game route that answers an object also carries `_request` (the game id), and play-by-play is merged over every period into `{records, total}`.

### Raises {#cba_team_counts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The host answered 404, the game has no play-by-play (2009-10), or the team lists no player in that season. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unfinished game, a body that does not decrypt or an unencrypted error envelope, an empty body, a body for another game or season, a partial play-by-play set, a dead connection). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cba_team_counts-example}

```python
cba_team_counts(season=2026)
```

## cba_team_basic

A team's per-game averages or totals, one row per season of the team.

**Endpoint URL:** `GET https://data-server.cbaleague.com/api/teams/basic-data`

**Valid URL:** [https://data-server.cbaleague.com/api/teams/basic-data?targetId=29128&matchTypeId=1&statisticalDimension=1&selfOrOther=1](https://data-server.cbaleague.com/api/teams/basic-data?targetId=29128&matchTypeId=1&statisticalDimension=1&selfOrOther=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `targetId` | `team_id` |  | `Y` |  | Required. CBA team id (clubs, stable across seasons and renames). |
| `matchTypeId` | `match_type_id` |  |  | `Y` | Match type id: 1 regular season (default), 2 playoffs, 3 preseason, 4 all-star, 9 relegation play-off (cba_match_types). |
| `statisticalDimension` | `statistical_dimension` |  |  | `Y` | How counting columns are formatted: 1 per game (default), 2 season total, 3 and 4 per 100 possessions. |
| `selfOrOther` | `self_or_other` |  |  | `Y` | Whose statistics: 1 the team's own (default), 2 its opponents'. |

### Returns {#cba_team_basic-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `assists` | Float64 | Assists, formatted by statisticalDimension. A number (the API sends it as display text). |
| `blocked` | Float64 | Blocks, formatted by statisticalDimension. A number (the API sends it as display text). |
| `cba_rank` | String | Unobserved: null in every sample (a league-rank slot). |
| `field_goals` | Float64 | Field goals made, formatted by statisticalDimension. A number (the API sends it as display text). |
| `field_goals_attempted` | Float64 | Field goals attempted, formatted by statisticalDimension. A number (the API sends it as display text). |
| `field_goals_percentage_rate` | Float64 | Field-goal percentage. A FRACTION 0-1 (the API sends a percent string such as '39.4%'). |
| `fouls` | Float64 | Personal fouls, formatted by statisticalDimension. A number (the API sends it as display text). |
| `free_throws` | Float64 | Free throws made, formatted by statisticalDimension. A number (the API sends it as display text). |
| `free_throws_attempted` | Float64 | Free throws attempted, formatted by statisticalDimension. A number (the API sends it as display text). |
| `free_throws_percentage_rate` | Float64 | Free-throw percentage. A FRACTION 0-1 (the API sends a percent string such as '39.4%'). |
| `losses_number` | Int64 | Losses (负场). (as the API names it) |
| `points` | Float64 | Points, formatted by statisticalDimension (1 per-game average, 2 season total, 3 and 4 per 100 possessions: both give the same values, 120.1 = boutPoints). A number (the API sends it as display text). |
| `real_player_times` | Int64 | Games counted for the averages (实际场数 by its name); equals scheduleNumber in the sample except in short seasons (unverified). |
| `rebounds` | Float64 | Total rebounds, formatted by statisticalDimension. A number (the API sends it as display text). |
| `rebounds_defensive` | Float64 | Defensive rebounds, formatted by statisticalDimension. A number (the API sends it as display text). |
| `rebounds_offensive` | Float64 | Offensive rebounds, formatted by statisticalDimension. A number (the API sends it as display text). |
| `round` | Float64 | Possessions in the season (回合数) as a float (4074.09); identical for statisticalDimension 1-4. |
| `schedule_number` | Int64 | Games played in that season and match type (场数). |
| `schedule_season` | Int64 | Season START year (2025 = the 2025-26 season). The sdv season key is the END year = season + 1; map at the boundary. One row per season of the team. |
| `season` | String | Season label 'YYYY-YYYY' as a string ('2024-2025' = start year - end year; the sdv END year is the second one); scheduleSeason is the numeric START year. |
| `steals` | Float64 | Steals, formatted by statisticalDimension. A number (the API sends it as display text). |
| `team_id` | Int64 | teamId (key space: CBA clubs; 5 digits 29115-29140 for the long-standing clubs, 9 digits for newer ones (100074683 = Ningbo); stable across seasons and club renames, but the display name changes with the sponsor: 29128 = 浙江广厦 'Zhejiang Guangsha' under many sponsor names, 浙江浙商证券 in 2025-26). Joins getTeam / teamList and the team and player routes. Not a player or schedule id. |
| `team_name` | String | Team name (Chinese) in that season; changes with the sponsor (the sampled team 29128 has 9 different names across 20 seasons). Names change with the sponsor, the id does not; teamId -> English glossary in cba_glossary.yaml. |
| `three_point_attempted` | Float64 | Three-pointers attempted, formatted by statisticalDimension. A number (the API sends it as display text). |
| `three_point_goals` | Float64 | Three-pointers made, formatted by statisticalDimension. A number (the API sends it as display text). |
| `three_point_percentage_rate` | Float64 | Three-point percentage. A FRACTION 0-1 (the API sends a percent string such as '39.4%'). |
| `time` | Float64 | Team minutes per game (statisticalDimension 1) or in total (2). A number (the API sends it as display text). |
| `turnovers` | Float64 | Turnovers, formatted by statisticalDimension. A number (the API sends it as display text). |
| `win_number` | Int64 | Wins (胜场). (as the API names it) |
| `win_rate` | Float64 | Win rate (胜率). A FRACTION 0-1 (the API sends a percent string such as '39.4%'). |

**`return_parsed=False`** — the raw DECRYPTED JSON (`list` or `dict`); a game route that answers an object also carries `_request` (the game id), and play-by-play is merged over every period into `{records, total}`.

### Raises {#cba_team_basic-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The host answered 404, the game has no play-by-play (2009-10), or the team lists no player in that season. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unfinished game, a body that does not decrypt or an unencrypted error envelope, an empty body, a body for another game or season, a partial play-by-play set, a dead connection). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cba_team_basic-example}

```python
cba_team_basic(team_id=29128)
```

## cba_team_four

A team's four-factors table, one row per season of the team.

**Endpoint URL:** `GET https://data-server.cbaleague.com/api/teams/four-elements`

**Valid URL:** [https://data-server.cbaleague.com/api/teams/four-elements?targetId=29128&matchTypeId=1](https://data-server.cbaleague.com/api/teams/four-elements?targetId=29128&matchTypeId=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `targetId` | `team_id` |  | `Y` |  | Required. CBA team id (clubs, stable across seasons and renames). |
| `matchTypeId` | `match_type_id` |  |  | `Y` | Match type id: 1 regular season (default), 2 playoffs, 3 preseason, 4 all-star, 9 relegation play-off (cba_match_types). |

### Returns {#cba_team_four-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `effective_hit_rate` | Float64 | 有效命中率 effective field-goal percentage, in PERCENT as a number (53.6 = 53.6%) (site definition: 球队所有运动战出手都折算为两分出手时的命中率). |
| `effective_hit_rate_average` | String | Unobserved: null in every sample. When filled: league average of the metric. Metric: 有效命中率 effective field-goal percentage, in PERCENT as a number (53.6 = 53.6%) (site definition: 球队所有运动战出手都折算为两分出手时的命中率). |
| `effective_hit_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 有效命中率 effective field-goal percentage, in PERCENT as a number (53.6 = 53.6%) (site definition: 球队所有运动战出手都折算为两分出手时的命中率). |
| `effective_hit_sort` | Float64 | Unformatted fraction 0-1 behind effectiveHitRate. |
| `field_goals` | Int64 | Field goals made in the season (sum). |
| `field_goals_attempted` | Int64 | Field goals attempted in the season (sum). |
| `free_throw_rate` | Float64 | 罚球率 free-throw rate: free throws made relative to field-goal attempts, in percent as a number (site definition: 球队罚球命中数和运动战出手数的比值). |
| `free_throw_rate_average` | String | Unobserved: null in every sample. When filled: league average of the metric. Metric: 罚球率 free-throw rate: free throws made relative to field-goal attempts, in percent as a number (site definition: 球队罚球命中数和运动战出手数的比值). |
| `free_throw_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 罚球率 free-throw rate: free throws made relative to field-goal attempts, in percent as a number (site definition: 球队罚球命中数和运动战出手数的比值). |
| `free_throw_sort` | Float64 | Unformatted fraction 0-1 behind freeThrowRate. |
| `free_throws` | Int64 | Free throws made in the season (sum). |
| `loss_average` | Float64 | League-average losses; 0.0 in every sample. |
| `loss_num` | Int64 | Losses in that season. |
| `offensive_rebound_rate` | Float64 | 进攻篮板率 offensive-rebound rate: the team's offensive rebounds as a share of all offensive-rebound chances, in percent as a number (site definition). |
| `offensive_rebound_rate_average` | String | Unobserved: null in every sample. When filled: league average of the metric. Metric: 进攻篮板率 offensive-rebound rate: the team's offensive rebounds as a share of all offensive-rebound chances, in percent as a number (site definition). |
| `offensive_rebound_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 进攻篮板率 offensive-rebound rate: the team's offensive rebounds as a share of all offensive-rebound chances, in percent as a number (site definition). |
| `offensive_rebound_sort` | Float64 | Unformatted fraction 0-1 behind offensiveReboundRate. |
| `other_effective_hit_rate` | Float64 | The same measure for the team's OPPONENTS (the site's 'other' block): 有效命中率 effective field-goal percentage, in PERCENT as a number (53.6 = 53.6%) (site definition: 球队所有运动战出手都折算为两分出手时的命中率). |
| `other_effective_hit_rate_average` | String | Unobserved: null in every sample. When filled: league average of the metric. Metric: The same measure for the team's OPPONENTS (the site's 'other' block): 有效命中率 effective field-goal percentage, in PERCENT as a number (53.6 = 53.6%) (site definition: 球队所有运动战出手都折算为两分出手时的命中率). |
| `other_effective_hit_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: The same measure for the team's OPPONENTS (the site's 'other' block): 有效命中率 effective field-goal percentage, in PERCENT as a number (53.6 = 53.6%) (site definition: 球队所有运动战出手都折算为两分出手时的命中率). |
| `other_effective_hit_sort` | Float64 | Unformatted fraction 0-1 behind otherEffectiveHitRate. |
| `other_field_goals` | Int64 | Field goals made by the team's opponents (sum). |
| `other_field_goals_attempted` | Int64 | Field goals attempted by the opponents (sum). |
| `other_free_throw_rate` | Float64 | The same measure for the team's OPPONENTS (the site's 'other' block): 罚球率 free-throw rate: free throws made relative to field-goal attempts, in percent as a number (site definition: 球队罚球命中数和运动战出手数的比值). |
| `other_free_throw_rate_average` | String | Unobserved: null in every sample. When filled: league average of the metric. Metric: The same measure for the team's OPPONENTS (the site's 'other' block): 罚球率 free-throw rate: free throws made relative to field-goal attempts, in percent as a number (site definition: 球队罚球命中数和运动战出手数的比值). |
| `other_free_throw_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: The same measure for the team's OPPONENTS (the site's 'other' block): 罚球率 free-throw rate: free throws made relative to field-goal attempts, in percent as a number (site definition: 球队罚球命中数和运动战出手数的比值). |
| `other_free_throw_sort` | Float64 | Unformatted fraction 0-1 behind otherFreeThrowRate. |
| `other_free_throws` | Int64 | Free throws made by the opponents (sum). |
| `other_offensive_rebound_rate` | Float64 | The same measure for the team's OPPONENTS (the site's 'other' block): 进攻篮板率 offensive-rebound rate: the team's offensive rebounds as a share of all offensive-rebound chances, in percent as a number (site definition). |
| `other_offensive_rebound_rate_average` | String | Unobserved: null in every sample. When filled: league average of the metric. Metric: The same measure for the team's OPPONENTS (the site's 'other' block): 进攻篮板率 offensive-rebound rate: the team's offensive rebounds as a share of all offensive-rebound chances, in percent as a number (site definition). |
| `other_offensive_rebound_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: The same measure for the team's OPPONENTS (the site's 'other' block): 进攻篮板率 offensive-rebound rate: the team's offensive rebounds as a share of all offensive-rebound chances, in percent as a number (site definition). |
| `other_offensive_rebound_sort` | Float64 | Unformatted fraction 0-1 behind otherOffensiveReboundRate. |
| `other_points_hundred_round` | Float64 | 百回合失分 points allowed per 100 possessions (defensive rating): the opponents' points per 100 possessions. |
| `other_points_hundred_round_average` | Float64 | League average of the metric. Metric: 百回合失分 points allowed per 100 possessions (defensive rating): the opponents' points per 100 possessions. |
| `other_points_hundred_round_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 百回合失分 points allowed per 100 possessions (defensive rating): the opponents' points per 100 possessions. |
| `other_rebounds_defensive` | Int64 | Defensive rebounds by the opponents (sum). |
| `other_rebounds_offensive` | Int64 | Offensive rebounds by the opponents (sum). |
| `other_three_point_goals` | Int64 | Three-pointers made by the opponents (sum). |
| `other_turnovers` | Int64 | Turnovers by the opponents (sum). |
| `other_turnovers_rate` | Float64 | The same measure for the team's OPPONENTS (the site's 'other' block): 失误率 turnover rate: the share of the team's possessions ending in a turnover, in percent as a number (site definition). |
| `other_turnovers_rate_average` | String | Unobserved: null in every sample. When filled: league average of the metric. Metric: The same measure for the team's OPPONENTS (the site's 'other' block): 失误率 turnover rate: the share of the team's possessions ending in a turnover, in percent as a number (site definition). |
| `other_turnovers_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: The same measure for the team's OPPONENTS (the site's 'other' block): 失误率 turnover rate: the share of the team's possessions ending in a turnover, in percent as a number (site definition). |
| `other_turnovers_sort` | Float64 | Unformatted fraction 0-1 behind otherTurnoversRate. |
| `other_win_points_hundred_round` | Float64 | Net points per 100 possessions as seen from the opponents' side (the site's 'other' block). |
| `points_hundred_round` | Float64 | 百回合得分 points scored per 100 possessions (offensive rating). |
| `points_hundred_round_average` | Float64 | League average of the metric. Metric: 百回合得分 points scored per 100 possessions (offensive rating). |
| `points_hundred_round_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 百回合得分 points scored per 100 possessions (offensive rating). |
| `rhythm` | Float64 | 节奏 pace: possessions per 48 minutes (site definition: 每48分钟回合数). A number (the API sends it as display text). |
| `rhythm_num` | Float64 | Unobserved: null in every sample (a numeric form of the pace; the schedule-four-elements route fills it). Typed Float64 like the family's other routes. |
| `rhythm_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 节奏 pace: possessions per 48 minutes (site definition: 每48分钟回合数). |
| `round` | Float64 | Possessions in the season (回合数), a float such as 2606.36. |
| `round_jingque` | Float64 | Possessions in the season computed 'precisely' (精确回合数 by its name); equals round in the sample (unverified difference). |
| `schedule_season` | Int64 | Season START year (2025 = the 2025-26 season). The sdv season key is the END year = season + 1; map at the boundary. One row per season of the team. |
| `season` | Int64 | Season of the row ('2025' = the START year of 2025-26; sdv END year = value + 1); equals scheduleSeason. An integer (the API sends it as digit text). |
| `self_rebounds_defensive` | Int64 | Defensive rebounds by the team in the season (sum). |
| `self_rebounds_offensive` | Int64 | Offensive rebounds by the team in the season (sum). |
| `team_id` | Int64 | teamId (key space: CBA clubs; 5 digits 29115-29140 for the long-standing clubs, 9 digits for newer ones (100074683 = Ningbo); stable across seasons and club renames, but the display name changes with the sponsor: 29128 = 浙江广厦 'Zhejiang Guangsha' under many sponsor names, 浙江浙商证券 in 2025-26). Joins getTeam / teamList and the team and player routes. Not a player or schedule id. |
| `team_name` | String | Team name (Chinese) in that season; changes with the sponsor. Names change with the sponsor, the id does not; teamId -> English glossary in cba_glossary.yaml. |
| `three_point_goals` | Int64 | Three-pointers made in the season (sum). |
| `total_minute` | Int64 | Team minutes played in the season (sum, 1440 = 30 games x 48). |
| `total_other_points` | Int64 | Points the team's opponents scored in the season (sum). |
| `total_points` | Int64 | Points the team scored in the season (sum). |
| `turnovers` | Int64 | Turnovers in the season (sum). |
| `turnovers_rate` | Float64 | 失误率 turnover rate: the share of the team's possessions ending in a turnover, in percent as a number (site definition). |
| `turnovers_rate_average` | String | Unobserved: null in every sample. When filled: league average of the metric. Metric: 失误率 turnover rate: the share of the team's possessions ending in a turnover, in percent as a number (site definition). |
| `turnovers_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 失误率 turnover rate: the share of the team's possessions ending in a turnover, in percent as a number (site definition). |
| `turnovers_sort` | Float64 | Unformatted fraction 0-1 behind turnoversRate. |
| `win_num` | Int64 | Wins in that season (regular season for matchTypeId 1). |
| `win_points_hundred_round` | Float64 | 百回合净胜分 net points per 100 possessions. |
| `win_points_hundred_round_average` | Float64 | League average of the metric. Metric: 百回合净胜分 net points per 100 possessions. |
| `win_points_hundred_round_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 百回合净胜分 net points per 100 possessions. |
| `wine_average` | Float64 | League-average wins (field name sic); 0.0 in every sample. |

**`return_parsed=False`** — the raw DECRYPTED JSON (`list` or `dict`); a game route that answers an object also carries `_request` (the game id), and play-by-play is merged over every period into `{records, total}`.

### Raises {#cba_team_four-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The host answered 404, the game has no play-by-play (2009-10), or the team lists no player in that season. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unfinished game, a body that does not decrypt or an unencrypted error envelope, an empty body, a body for another game or season, a partial play-by-play set, a dead connection). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cba_team_four-example}

```python
cba_team_four(team_id=29128)
```

## cba_team_overview

A team's overview table (record, pace, per-100 ratings), one row per season of the team.

**Endpoint URL:** `GET https://data-server.cbaleague.com/api/team-match-datas/team-entirety-list`

**Valid URL:** [https://data-server.cbaleague.com/api/team-match-datas/team-entirety-list?teamId=29128&matchTypeId=1&pageNumber=1&pageSize=100](https://data-server.cbaleague.com/api/team-match-datas/team-entirety-list?teamId=29128&matchTypeId=1&pageNumber=1&pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  | `Y` |  | Required. CBA team id (clubs, stable across seasons and renames). |
| `matchTypeId` | `match_type_id` |  |  | `Y` | Match type id: 1 regular season (default), 2 playoffs, 3 preseason, 4 all-star, 9 relegation play-off (cba_match_types). |
| `pageNumber` | `page_number` |  |  | `Y` | Page number of the paged list, from 1. |
| `pageSize` | `page_size` |  |  | `Y` | Rows per page (the site uses 100). |

### Returns {#cba_team_overview-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `bout_no_points` | Float64 | 百回合失分 points allowed per 100 possessions (defensive rating), a float. |
| `bout_no_points_rank` | Float64 | Rank among the teams of that season for boutNoPoints (integer-valued float; direction undocumented). |
| `bout_no_points_sort` | Float64 | Unobserved: null in every sample (numeric value behind boutNoPoints). |
| `bout_point_sort` | Float64 | Unobserved: null in every sample (numeric value behind boutPoints). |
| `bout_points` | Float64 | 百回合得分 points scored per 100 possessions (offensive rating), a float (120.1). |
| `bout_points_rank` | Float64 | Rank among the teams of that season for boutPoints (integer-valued float; direction undocumented). |
| `bout_subtract_points` | Float64 | 百回合净胜分 net points per 100 possessions (boutPoints - boutNoPoints), a float. |
| `bout_subtract_points_rank` | Float64 | Rank among the teams of that season for boutSubtractPoints (integer-valued float). |
| `bout_subtract_points_sort` | Float64 | Unobserved: null in every sample (numeric value behind boutSubtractPoints). |
| `is_avg` | Int64 | Row kind: 2 on every sampled row = a team's own row (1 presumed league average, unobserved). |
| `loss_num` | Float64 | Losses in that season, a float. |
| `player_times` | Float64 | Games played, a float (42.0). |
| `rhythm` | Float64 | 节奏 pace: possessions per 48 minutes ('75.7'; site definition: 每48分钟回合数). A number (the API sends it as display text). |
| `rhythm_rank` | Float64 | Unobserved: null in every sample (a rank slot for pace). Typed Float64 like the family's other routes. |
| `season` | Int64 | Season START year (2025 = the 2025-26 season). The sdv season key is the END year = season + 1; map at the boundary. One row per season of the team. |
| `team_id` | Int64 | teamId (key space: CBA clubs; 5 digits 29115-29140 for the long-standing clubs, 9 digits for newer ones (100074683 = Ningbo); stable across seasons and club renames, but the display name changes with the sponsor: 29128 = 浙江广厦 'Zhejiang Guangsha' under many sponsor names, 浙江浙商证券 in 2025-26). Joins getTeam / teamList and the team and player routes. Not a player or schedule id. |
| `team_name` | String | Team name (Chinese) in that season; changes with the sponsor. Names change with the sponsor, the id does not; teamId -> English glossary in cba_glossary.yaml. |
| `win_num` | Float64 | Wins in that season (match type of the request), a number typed as float (33.0). |
| `win_rate` | Float64 | Win rate. A FRACTION 0-1 (the API sends a percent string such as '39.4%'). |

**`return_parsed=False`** — the raw DECRYPTED JSON (`list` or `dict`); a game route that answers an object also carries `_request` (the game id), and play-by-play is merged over every period into `{records, total}`.

### Raises {#cba_team_overview-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The host answered 404, the game has no play-by-play (2009-10), or the team lists no player in that season. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unfinished game, a body that does not decrypt or an unencrypted error envelope, an empty body, a body for another game or season, a partial play-by-play set, a dead connection). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cba_team_overview-example}

```python
cba_team_overview(team_id=29128)
```

## cba_team_shots

A team's shot-zone profile, one row per season of the team (zone splits from 2017-18).

**Endpoint URL:** `GET https://data-server.cbaleague.com/api/team-match-datas/team-shoot-list`

**Valid URL:** [https://data-server.cbaleague.com/api/team-match-datas/team-shoot-list?teamId=29128&matchTypeId=1&pageNumber=1&pageSize=100](https://data-server.cbaleague.com/api/team-match-datas/team-shoot-list?teamId=29128&matchTypeId=1&pageNumber=1&pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  | `Y` |  | Required. CBA team id (clubs, stable across seasons and renames). |
| `matchTypeId` | `match_type_id` |  |  | `Y` | Match type id: 1 regular season (default), 2 playoffs, 3 preseason, 4 all-star, 9 relegation play-off (cba_match_types). |
| `pageNumber` | `page_number` |  |  | `Y` | Page number of the paged list, from 1. |
| `pageSize` | `page_size` |  |  | `Y` | Rows per page (the site uses 100). |

### Returns {#cba_team_shots-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `bout_no_points_sort` | Float64 | Unobserved: null in every sample (numeric value behind 百回合失分 points allowed per 100 possessions). Typed Float64 like the family's other routes. |
| `bout_point_sort` | Float64 | Unobserved: null in every sample (numeric value behind 百回合得分 points per 100 possessions). Typed Float64 like the family's other routes. |
| `bout_subtract_points_sort` | Float64 | Unobserved: null in every sample (numeric value behind 百回合净胜分 net points per 100 possessions). Typed Float64 like the family's other routes. |
| `guard_field_goals_at_rim` | Float64 | 篮下占比 at-rim share: the share of field-goal attempts taken at the rim (inside the restricted area 合理冲撞区), for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle).. Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `guard_field_goals_at_rim_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 篮下占比 at-rim share: the share of field-goal attempts taken at the rim (inside the restricted area 合理冲撞区), for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `guard_field_goals_at_rim_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 篮下占比 at-rim share: the share of field-goal attempts taken at the rim (inside the restricted area 合理冲撞区), for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `guard_hit_at_rim_made_rate` | Float64 | 篮下命中率 at-rim shooting percentage, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle).. Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `guard_hit_at_rim_made_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 篮下命中率 at-rim shooting percentage, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `guard_hit_at_rim_made_rate_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 篮下命中率 at-rim shooting percentage, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `guard_hit_middle_rate` | Float64 | 中距离命中率 mid-range shooting percentage, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle).. Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `guard_hit_middle_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 中距离命中率 mid-range shooting percentage, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `guard_hit_middle_rate_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 中距离命中率 mid-range shooting percentage, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `guard_middle_rate` | Float64 | 中距离占比 mid-range share: the share of field-goal attempts that are two-pointers outside the restricted area, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle).. Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `guard_middle_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 中距离占比 mid-range share: the share of field-goal attempts that are two-pointers outside the restricted area, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `guard_middle_rate_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 中距离占比 mid-range share: the share of field-goal attempts that are two-pointers outside the restricted area, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `guard_real_point` | Float64 | 有效命中率 effective field-goal percentage (all field goals counted as two-point attempts), for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `guard_real_point_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 有效命中率 effective field-goal percentage (all field goals counted as two-point attempts), for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). |
| `guard_real_point_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 有效命中率 effective field-goal percentage (all field goals counted as two-point attempts), for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). |
| `guard_three_goals_rate` | Float64 | 三分命中率 three-point shooting percentage, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `guard_three_goals_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 三分命中率 three-point shooting percentage, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). |
| `guard_three_goals_rate_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 三分命中率 three-point shooting percentage, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). |
| `guard_three_rate` | Float64 | 三分占比 three-point share: the share of field-goal attempts that are three-pointers, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `guard_three_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 三分占比 three-point share: the share of field-goal attempts that are three-pointers, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). |
| `guard_three_rate_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 三分占比 three-point share: the share of field-goal attempts that are three-pointers, for the shots of the OPPONENTS against this team (守, defense; the 'guard' prefix is inferred from the site's 攻/防 offense/defense toggle). |
| `is_avg` | Int64 | Row kind: 2 on every sampled row = a team's own row; 1 is presumed to mark a league-average row but is unobserved. |
| `num` | Float64 | Games the profile covers (the site's 场数 'games'), e.g. 42.0; a number typed as float. |
| `offensive_field_goals_at_rim` | Float64 | 篮下占比 at-rim share: the share of field-goal attempts taken at the rim (inside the restricted area 合理冲撞区), for the team's own shots (攻, offense).. Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `offensive_field_goals_at_rim_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 篮下占比 at-rim share: the share of field-goal attempts taken at the rim (inside the restricted area 合理冲撞区), for the team's own shots (攻, offense). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `offensive_field_goals_at_rim_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 篮下占比 at-rim share: the share of field-goal attempts taken at the rim (inside the restricted area 合理冲撞区), for the team's own shots (攻, offense). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `offensive_hit_at_rim_made_rate` | Float64 | 篮下命中率 at-rim shooting percentage, for the team's own shots (攻, offense).. Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `offensive_hit_at_rim_made_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 篮下命中率 at-rim shooting percentage, for the team's own shots (攻, offense). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `offensive_hit_at_rim_made_rate_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 篮下命中率 at-rim shooting percentage, for the team's own shots (攻, offense). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `offensive_hit_middle_rate` | Float64 | 中距离命中率 mid-range shooting percentage, for the team's own shots (攻, offense).. Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `offensive_hit_middle_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 中距离命中率 mid-range shooting percentage, for the team's own shots (攻, offense). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `offensive_hit_middle_rate_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 中距离命中率 mid-range shooting percentage, for the team's own shots (攻, offense). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `offensive_middle_rate` | Float64 | 中距离占比 mid-range share: the share of field-goal attempts that are two-pointers outside the restricted area, for the team's own shots (攻, offense).. Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `offensive_middle_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 中距离占比 mid-range share: the share of field-goal attempts that are two-pointers outside the restricted area, for the team's own shots (攻, offense). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `offensive_middle_rate_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 中距离占比 mid-range share: the share of field-goal attempts that are two-pointers outside the restricted area, for the team's own shots (攻, offense). Null for the seasons 2006-2016 (sampled team 29128): the at-rim and mid-range zone splits start with 2017-18. |
| `offensive_real_point` | Float64 | 有效命中率 effective field-goal percentage (all field goals counted as two-point attempts), for the team's own shots (攻, offense). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `offensive_real_point_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 有效命中率 effective field-goal percentage (all field goals counted as two-point attempts), for the team's own shots (攻, offense). |
| `offensive_real_point_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 有效命中率 effective field-goal percentage (all field goals counted as two-point attempts), for the team's own shots (攻, offense). |
| `offensive_three_goals_rate` | Float64 | 三分命中率 three-point shooting percentage, for the team's own shots (攻, offense). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `offensive_three_goals_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 三分命中率 three-point shooting percentage, for the team's own shots (攻, offense). |
| `offensive_three_goals_rate_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 三分命中率 three-point shooting percentage, for the team's own shots (攻, offense). |
| `offensive_three_rate` | Float64 | 三分占比 three-point share: the share of field-goal attempts that are three-pointers, for the team's own shots (攻, offense). A FRACTION 0-1 (the API sends a percent string such as '39.4%'; the _sort column holds the same fraction). |
| `offensive_three_rate_rank` | Float64 | Rank among the teams of that season (integer-valued number; direction per metric undocumented). Metric: 三分占比 three-point share: the share of field-goal attempts that are three-pointers, for the team's own shots (攻, offense). |
| `offensive_three_rate_sort` | Float64 | Unformatted fraction 0-1 behind the formatted string of the metric. Metric: 三分占比 three-point share: the share of field-goal attempts that are three-pointers, for the team's own shots (攻, offense). |
| `season` | Int64 | Season START year (2025 = the 2025-26 season). The sdv season key is the END year = season + 1; map at the boundary. |
| `team_id` | Int64 | teamId (key space: CBA clubs; 5 digits 29115-29140 for the long-standing clubs, 9 digits for newer ones (100074683 = Ningbo); stable across seasons and club renames, but the display name changes with the sponsor: 29128 = 浙江广厦 'Zhejiang Guangsha' under many sponsor names, 浙江浙商证券 in 2025-26). Joins getTeam / teamList and the team and player routes. Not a player or schedule id. |
| `team_name` | String | Team name (Chinese) in that season; changes with the sponsor. Names change with the sponsor, the id does not; teamId -> English glossary in cba_glossary.yaml. |

**`return_parsed=False`** — the raw DECRYPTED JSON (`list` or `dict`); a game route that answers an object also carries `_request` (the game id), and play-by-play is merged over every period into `{records, total}`.

### Raises {#cba_team_shots-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The host answered 404, the game has no play-by-play (2009-10), or the team lists no player in that season. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unfinished game, a body that does not decrypt or an unencrypted error envelope, an empty body, a body for another game or season, a partial play-by-play set, a dead connection). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cba_team_shots-example}

```python
cba_team_shots(team_id=29128)
```
