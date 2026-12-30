---
title: "P. LEAGUE+ — P. LEAGUE+ site (pleagueofficial.com, Taiwan) — Box"
sidebar_label: "Box"
sidebar_position: 1
description: "P. LEAGUE+ — P. LEAGUE+ site (pleagueofficial.com, Taiwan) — Box — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# P. LEAGUE+ — P. LEAGUE+ site (pleagueofficial.com, Taiwan) — Box

**See also** (this API family):

- [P. LEAGUE+](https://pleagueofficial.com) — the league site whose pages and PHP routes these wrappers read
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)
- [wehoop](https://wehoop.sportsdataverse.org) — SportsDataverse women's basketball (R)

## pleague_box_players

Player box score of one finished game: minutes, points, shooting splits, rebounds, assists, plus/minus, and the ratings from 2022-23; did-not-play rows included.

**Endpoint URL:** `GET https://pleagueofficial.com/api/boxscore.preciser.php`

**Valid URL:** [https://pleagueofficial.com/api/boxscore.preciser.php?gid=197](https://pleagueofficial.com/api/boxscore.preciser.php?gid=197)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gid` | `gid` |  | `Y` |  | Required. P. LEAGUE+ game id on the site: ONE global integer sequence over every stage and season (197 = the 2022-23 opener, 662 = the 2025-26 opener), e.g. 197; ``gid`` in pleague_schedule. Only finished games are served. |

### Returns {#pleague_box_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `gid` | Int64 | P. LEAGUE+ game id on the site: ONE global integer sequence over every stage and season (1-12 = 2020-21 pre-season, 13 = the 2020-21 opener, 197 = the 2022-23 opener, 662 = the 2025-26 opener), with gaps; a row id, not a count. The {gid} of /game/{gid}. |
| `side` | String | Which team the row belongs to: home or away. The box lists home first, the play-by-play and the schedule list away first. |
| `player_id` | Int64 | P. LEAGUE+ player-team membership id on the site (key space: the member id the player page passes to trackPlayer(), e.g. 40 = Lai Ting-En), cast to an integer. NOT the 8-character page id. Join box rows on it, never on the printed name. |
| `person_id` | String | Preciser person uuid (key space: the analytics vendor's persons): the join between a box row and a pleague_preciser_shots row. Present on played rows from 2022-23; null on 2020-21 and 2021-22 rows and did-not-play rows (the refs notes report some 2025-26 finals boxes without it; gid 716 has it). |
| `random_id` | String | The 8-character page id of /player/{id} (same space as player_page_id). Reliable from 2022-23 only: on 2020-21 and 2021-22 rows it is wrong for most players (gid 13 gives Lai Ting-En the page of Kao Kuo-Hao), so never join across eras on it. |
| `name_zh` | String | Player name as printed (Traditional Chinese, or a transliteration for foreign players). |
| `jersey` | String | Shirt number as printed, a string ('0', '00' and '10' differ). |
| `starter` | Boolean | True for a starter (the site's '〇' marker). Null on did-not-play rows. |
| `played` | Boolean | True when the player has court time; false on a 'DNP' (did not play) row, whose statistics are null. |
| `minutes` | String | Minutes played 'mm:ss'. Null on did-not-play rows. |
| `seconds` | Int64 | Playing time in whole seconds: the site's seconds column in 2020-21 and 2021-22, derived from minutes from 2022-23. Null on did-not-play rows. |
| `points` | Int64 | Points scored. Null on did-not-play rows. |
| `reb_off` | Int64 | Offensive rebounds. Null on did-not-play rows. |
| `reb_def` | Int64 | Defensive rebounds. Null on did-not-play rows. |
| `reb` | Int64 | Total rebounds (offensive plus defensive). Null on did-not-play rows. |
| `ast` | Int64 | Assists. Null on did-not-play rows. |
| `stl` | Int64 | Steals. Null on did-not-play rows. |
| `blk` | Int64 | Blocks made. Null on did-not-play rows. |
| `tov` | Int64 | Turnovers committed. Null on did-not-play rows. |
| `pf` | Int64 | Personal fouls committed. Null on did-not-play rows. |
| `plus_minus` | Int64 | Plus/minus: the team's points minus the opponent's while the player was on court (signed). Null on did-not-play rows. |
| `eff` | Int64 | Efficiency: points + rebounds + assists + steals + blocks - missed field goals - missed free throws - turnovers (verified on every 2020-21 and 2021-22 row). Null on did-not-play rows. |
| `fg2_made` | Int64 | 2-point field goals made, from the site's 'made-attempted' string. Null on did-not-play rows. |
| `fg2_att` | Int64 | 2-point field goals attempted, from the site's 'made-attempted' string. Null on did-not-play rows. |
| `fg2_pct` | Float64 | 2-point field-goal percentage, 0-100 (the site sends a number or a string). Null on did-not-play rows. |
| `fg3_made` | Int64 | 3-point field goals made, from the site's 'made-attempted' string. Null on did-not-play rows. |
| `fg3_att` | Int64 | 3-point field goals attempted, from the site's 'made-attempted' string. Null on did-not-play rows. |
| `fg3_pct` | Float64 | 3-point field-goal percentage, 0-100. Null on did-not-play rows. |
| `ft_made` | Int64 | Free throws made, from the site's 'made-attempted' string. Null on did-not-play rows. |
| `ft_att` | Int64 | Free throws attempted, from the site's 'made-attempted' string. Null on did-not-play rows. |
| `ft_pct` | Float64 | Free-throw percentage, 0-100. Null on did-not-play rows. |
| `efg_pct` | Float64 | Effective field-goal percentage 0-100, (FGM + 0.5 x 3PM) / FGA x 100 (verified). 2020-21 and 2021-22 rows only; null from 2022-23. |
| `ts_pct` | Float64 | True-shooting percentage 0-100, PTS / (2 x (FGA + 0.44 x FTA)) x 100 (verified). 2020-21 and 2021-22 rows only; null from 2022-23. |
| `usage_pct` | Float64 | Usage percentage as the site prints it, 0-100; the standard usage formula reproduces it on only 685 of 3,932 rows, so the formula is unverified. 2020-21 and 2021-22 rows only. |
| `position` | String | Position code on some 2020-21 and 2021-22 rows ('G' guard, 'F' forward, 'C' center); null on the rest and from 2022-23. |
| `ortg` | Float64 | Offensive rating: the team's points scored per 100 offensive possessions while the player was on court (2022-23 on; null before). Null on did-not-play rows. |
| `drtg` | Float64 | Defensive rating: the opponent's points per 100 of its possessions while the player was on court, lower is better (2022-23 on). Null on did-not-play rows. |
| `netrtg` | Float64 | Net rating, ortg minus drtg (exact on every checked row; 2022-23 on). Null on did-not-play rows. |
| `pace` | Float64 | Pace: 48 x the team's offensive possessions / minutes on court, the team's possessions per 48 minutes with this player on court (verified on 1,124 of 1,149 rows; 2022-23 on). Null on did-not-play rows. |
| `ast_ratio` | Float64 | Assist ratio 0-100: assists per 100 of the player's own plays. The common formula AST / (FGA + 0.5 x FTA + AST + TOV) reproduces it on 919 of 1,174 rows, so the exact formula is unverified (2022-23 on). |
| `to_ratio` | Float64 | Turnover ratio 0-100: turnovers per 100 of the player's own plays; same unverified formula family as ast_ratio (917 of 1,174 rows; 2022-23 on). |
| `off_possessions` | Int64 | The team's offensive possessions while the player was on court (the base of ortg; 2022-23 on). Null on did-not-play rows. |
| `opp_off_possessions` | Int64 | The opponent's offensive possessions while the player was on court (the base of drtg; 2022-23 on). Null on did-not-play rows. |
| `opp_pts_second_chance` | Int64 | Opponent second-chance points while the player was on court (2022-23 on). Null on did-not-play rows. |
| `opp_pts_fast_break` | Int64 | Opponent fast-break points while the player was on court (2022-23 on). Null on did-not-play rows. |
| `opp_pts_off_turnover` | Int64 | Opponent points off turnovers while the player was on court (2022-23 on). Null on did-not-play rows. |
| `opp_pts_paint` | Int64 | Opponent points in the paint while the player was on court (2022-23 on). Null on did-not-play rows. |

**`return_parsed=False`** — the raw record (`dict`): the page record (the refs capture shape), the box body as the site sends it, or the parsed play-by-play record, plus `_request` (kind and the season, stage, game or player asked for).

### Raises {#pleague_box_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The source has nothing for the request (an unknown game, a stage the season does not have, a game with no play-by-play or vendor data). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page or body for another game, an unfinished game, a body that does not match its game page, layout drift, a play-by-play phrase outside the observed vocabulary). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#pleague_box_players-example}

```python
pleague_box_players(gid=197)
```

## pleague_box_teams

Team totals of one finished game: the box score's total row, home then away.

**Endpoint URL:** `GET https://pleagueofficial.com/api/boxscore.preciser.php`

**Valid URL:** [https://pleagueofficial.com/api/boxscore.preciser.php?gid=197](https://pleagueofficial.com/api/boxscore.preciser.php?gid=197)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gid` | `gid` |  | `Y` |  | Required. P. LEAGUE+ game id on the site: ONE global integer sequence over every stage and season (197 = the 2022-23 opener, 662 = the 2025-26 opener), e.g. 197; ``gid`` in pleague_schedule. Only finished games are served. |

### Returns {#pleague_box_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `gid` | Int64 | P. LEAGUE+ game id on the site: ONE global integer sequence over every stage and season (1-12 = 2020-21 pre-season, 13 = the 2020-21 opener, 197 = the 2022-23 opener, 662 = the 2025-26 opener), with gaps; a row id, not a count. The {gid} of /game/{gid}. |
| `side` | String | Which team the row belongs to: home or away. The box lists home first, the play-by-play and the schedule list away first. |
| `minutes` | String | Team minutes 'mm:ss' ('240:00' = 5 players x 48 min; more with overtime). |
| `seconds` | Int64 | Team seconds on court (14400 = 240 minutes): the site's value in 2020-21 and 2021-22, derived from minutes from 2022-23. |
| `points` | Int64 | Team points; equals the final score (the runtime checks it). |
| `fg2_made` | Int64 | Team 2-point field goals made. |
| `fg2_att` | Int64 | Team 2-point field goals attempted. |
| `fg2_pct` | Float64 | Team 2-point percentage, 0-100. |
| `fg3_made` | Int64 | Team 3-point field goals made. |
| `fg3_att` | Int64 | Team 3-point field goals attempted. |
| `fg3_pct` | Float64 | Team 3-point percentage, 0-100. |
| `ft_made` | Int64 | Team free throws made. |
| `ft_att` | Int64 | Team free throws attempted. |
| `ft_pct` | Float64 | Team free-throw percentage, 0-100. |
| `reb` | Int64 | Team total rebounds, including team rebounds that no player row carries (so it can exceed the sum of the player rows). |
| `reb_off` | Int64 | Team offensive rebounds. |
| `reb_def` | Int64 | Team defensive rebounds. |
| `ast` | Int64 | Team assists in the game (the total row). |
| `stl` | Int64 | Team steals in the game. |
| `blk` | Int64 | Team blocks made in the game. |
| `tov` | Int64 | Team turnovers. |
| `pf` | Int64 | Team personal fouls. |
| `plus_minus` | Int64 | Sum of the players' plus/minus (2020-21 and 2021-22 only; null from 2022-23). |

**`return_parsed=False`** — the raw record (`dict`): the page record (the refs capture shape), the box body as the site sends it, or the parsed play-by-play record, plus `_request` (kind and the season, stage, game or player asked for).

### Raises {#pleague_box_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The source has nothing for the request (an unknown game, a stage the season does not have, a game with no play-by-play or vendor data). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page or body for another game, an unfinished game, a body that does not match its game page, layout drift, a play-by-play phrase outside the observed vocabulary). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#pleague_box_teams-example}

```python
pleague_box_teams(gid=197)
```
