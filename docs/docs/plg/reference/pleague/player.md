---
title: "P. LEAGUE+ — P. LEAGUE+ site (pleagueofficial.com, Taiwan) — Player"
sidebar_label: "Player"
sidebar_position: 2
description: "P. LEAGUE+ — P. LEAGUE+ site (pleagueofficial.com, Taiwan) — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# P. LEAGUE+ — P. LEAGUE+ site (pleagueofficial.com, Taiwan) — Player

**See also** (this API family):

- [P. LEAGUE+](https://pleagueofficial.com) — the league site whose pages and PHP routes these wrappers read
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)
- [wehoop](https://wehoop.sportsdataverse.org) — SportsDataverse women's basketball (R)

## pleague_player

One player's profile: names, club, jersey, position, height, weight and birthplace.

**Endpoint URL:** `GET https://pleagueofficial.com/player/{player_page_id}`

**Valid URL:** [https://pleagueofficial.com/player/1JbPozLB](https://pleagueofficial.com/player/1JbPozLB)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_page_id` | `player_page_id` |  | `Y` |  | Required. The 8-character page id of /player/{id} (e.g. '1JbPozLB' = Wang Da-Ming); ``player_page_id`` in pleague_stat_player, ``random_id`` in pleague_box_players from 2022-23 (unreliable before). |

### Returns {#pleague_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_page_id` | String | The 8-character page id of /player/{id} (e.g. '1JbPozLB'). The box random_id on 2022-23+ rows; NOT the box player_id. |
| `player_id` | Int64 | P. LEAGUE+ player-team membership id (the box player_id), read from the page's trackPlayer() call, e.g. 40 = Wang Da-Ming. NOT the 8-character page id. |
| `name_zh` | String | Player name as printed (Traditional Chinese, or a transliteration for foreign players). |
| `name_en` | String | Player name in Latin letters. |
| `team_zh` | String | Current team's short name in Traditional Chinese. |
| `team_en` | String | Current team's English name. |
| `jersey` | String | Shirt number as printed, a string ('0', '00' and '10' differ). |
| `position` | String | Position letter: G guard, F forward, C center. |
| `nickname` | String | Nickname (綽號); null when blank. |
| `tenure` | String | Years of service (年資) as the page prints it, with a prime character ('0‘'). |
| `height_cm` | Float64 | Height in centimeters (身高). |
| `weight_kg` | Float64 | Weight in kilograms (體重). |
| `birthplace_zh` | String | Birthplace in Traditional Chinese (出生地; a country for foreign players). The date of birth is dropped on purpose. |
| `status_zh` | String | Player status (身份): 洋將 = import (foreign player), 本土 = local (Taiwanese) player. |
| `education` | String | Education lines (學歷) as printed, joined with '; '. |

**`return_parsed=False`** — the raw record (`dict`): the page record, the box body as the site sends it, or the parsed play-by-play record, plus `_request` (kind and the season, stage, game or player asked for).

### Raises {#pleague_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The source has nothing for the request (an unknown game, a stage the season does not have, a game with no play-by-play or vendor data). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page or body for another game, an unfinished game, a body that does not match its game page, layout drift, a play-by-play phrase outside the observed vocabulary). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#pleague_player-example}

```python
pleague_player(player_page_id='1JbPozLB')
```

## pleague_players

Every player registered since 2020-21: names, last club, jersey, position, height, weight and first season.

**Endpoint URL:** `GET https://pleagueofficial.com/all-players`

**Valid URL:** [https://pleagueofficial.com/all-players](https://pleagueofficial.com/all-players)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#pleague_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_page_id` | String | The 8-character page id of /player/{id}, as pleague_player takes it. The box random_id is the same id on 2022-23 and later rows only. |
| `name_zh` | String | Player's name in Traditional Chinese. |
| `name_en` | String | Name in Latin letters as in the passport; null when the list has none. |
| `team_zh` | String | Club of the player's last registration, short name in Traditional Chinese; null when none is given. |
| `jersey` | String | Jersey number of the last registration, as text ('00' and '0' differ). |
| `position` | String | Position of the last registration: PG, SG, SF, PF, C, G or F, or two joined by '/'; null when not given. |
| `height_cm` | Float64 | Height in centimeters as the list shows it now, not that of a season. |
| `weight_kg` | Float64 | Weight in kilograms as the list shows it now, not that of a season. |
| `status_zh` | String | Whether the player is registered now: 現役 (active) or 非現役 (not active). |
| `seasons_played` | Int64 | Seasons since the first one, the season under way included, as the list counts them. It keeps growing for players who have left the league, so it is not the number of seasons played; null when not given. |
| `first_season` | Int64 | Season END year of the first season in the league (2021 = 2020-21); null when not given. |
| `remark_zh` | String | The list's remark, e.g. 退役 (retired); null on almost every row. |

**`return_parsed=False`** — the raw record (`dict`): the page record, the box body as the site sends it, or the parsed play-by-play record, plus `_request` (kind and the season, stage, game or player asked for).

### Raises {#pleague_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The source has nothing for the request (an unknown game, a stage the season does not have, a game with no play-by-play or vendor data). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page or body for another game, an unfinished game, a body that does not match its game page, layout drift, a play-by-play phrase outside the observed vocabulary). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#pleague_players-example}

```python
pleague_players()
```

## pleague_player_seasons

One player's season totals and per-game averages, league and East Asia Super League, with a career row.

**Endpoint URL:** `GET https://pleagueofficial.com/player/{player_page_id}`

**Valid URL:** [https://pleagueofficial.com/player/1JbPozLB](https://pleagueofficial.com/player/1JbPozLB)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_page_id` | `player_page_id` |  | `Y` |  | Required. The 8-character page id of /player/{id} (e.g. '1JbPozLB' = Wang Da-Ming); ``player_page_id`` in pleague_stat_player, ``random_id`` in pleague_box_players from 2022-23 (unreliable before). |

### Returns {#pleague_player_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_page_id` | String | The 8-character page id of /player/{id} (e.g. '1JbPozLB'). The box random_id on 2022-23+ rows; NOT the box player_id. |
| `competition` | String | Table block: plg (the league's tables) or easl (the East Asia Super League block, present only for players with games there). |
| `table` | String | totals (the 累計 table: season totals) or averages (the 平均 table: per game). |
| `season` | Int64 | Season END year of the slug; null on the career row. |
| `season_slug` | String | Season slug as printed ('2025-26'), or 'career' for the final totals / averages row. |
| `games` | Int64 | Games played (出賽). |
| `minutes` | String | Minutes 'mm:ss' (a season total in the totals table, a per-game average in the averages table). |
| `points` | Float64 | Points (total in the totals table, per game in the averages table; 得分). |
| `reb` | Float64 | Rebounds (total / per game; 籃板). |
| `ast` | Float64 | Assists (total / per game; 助攻). |
| `stl` | Float64 | Steals (total / per game; 抄截). |
| `blk` | Float64 | Blocks (total / per game; 阻攻). |
| `tov` | Float64 | Turnovers (total / per game; 失誤). |
| `pf` | Float64 | Personal fouls (total / per game; 犯規). |
| `fg2_made` | Float64 | 2-point makes: the first number of the page's '56 - 103' cell (total / per game). |
| `fg2_att` | Float64 | 2-point attempts: the second number of the cell. |
| `fg2_pct` | Float64 | 2-point percentage 0-100 ('54.4%' -> 54.4). |
| `fg3_made` | Float64 | 3-point makes (total / per game). |
| `fg3_att` | Float64 | 3-point attempts (total / per game). |
| `fg3_pct` | Float64 | 3-point percentage 0-100. |
| `ft_made` | Float64 | Free-throw makes (total / per game). |
| `ft_att` | Float64 | Free-throw attempts (total / per game). |
| `ft_pct` | Float64 | Free-throw percentage 0-100. |

**`return_parsed=False`** — the raw record (`dict`): the page record, the box body as the site sends it, or the parsed play-by-play record, plus `_request` (kind and the season, stage, game or player asked for).

### Raises {#pleague_player_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The source has nothing for the request (an unknown game, a stage the season does not have, a game with no play-by-play or vendor data). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page or body for another game, an unfinished game, a body that does not match its game page, layout drift, a play-by-play phrase outside the observed vocabulary). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#pleague_player_seasons-example}

```python
pleague_player_seasons(player_page_id='1JbPozLB')
```
