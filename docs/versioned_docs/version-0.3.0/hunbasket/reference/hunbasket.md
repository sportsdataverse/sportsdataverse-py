---
title: Hungarian NB I/A — Hungarian NB I/A site (hunbasket.hu, men and women)
sidebar_label: Hungarian NB I/A site (hunbasket.hu, men and women)
description: "Hungarian NB I/A — Hungarian NB I/A site (hunbasket.hu, men and women) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Hungarian NB I/A — Hungarian NB I/A site (hunbasket.hu, men and women)

`sportsdataverse.basketball.hunbasket` — 12 endpoints.

> **Note:** Source: the Hungarian federation's league site, `hunbasket.hu` (HTML pages and its own shot-chart call).

> **Note:** The addresses shown here carry the END-year season; the reader turns them into the site's own, e.g. `/merkozes/x2526/hun/hun_123069`.

> **Note:** Schedules, standings and box scores reach back to 2008-09, plays to 2017-18, shot positions to 2021-22. A recent game can be on the site without its plays or shots; those calls raise `NoDataError`.

> **Note:** The plays log fouls by the player who drew them, never by the player who committed them. In 2017-18, 2018-19 and 2020-21 a blocked shot appears only as `blocked`, without a missed-shot row; in every season many games have no `blocked` rows although the box score counts blocks.

> **Note:** The site prints wrong periods when its clock runs on past the end of one. The reader sets the real period and checks it against the period scores; where they still differ `period` is null and a warning names the periods.

> **Note:** When the plays name a player by a stand-in id (`SPIh3`) or lack the end mark, the match page is read too and the player gets the box score's id. In a few games the site has one player under two ordinary ids; the plays then keep their own id, unless the match page was read for one of those two reasons.

> **Note:** The score on a `period_end` row can be behind hunbasket_periods when a late free throw is listed further down.

**See also** (this API family):

- [Hunbasket](https://hunbasket.hu) — the league site whose pages these wrappers read
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)
- [wehoop](https://wehoop.sportsdataverse.org) — SportsDataverse women's basketball (R)

## hunbasket_stages

Stages the site lists for one season: regular season, second phase, playoffs, relegation round, cups.

**Endpoint URL:** `GET https://hunbasket.hu/menetrend/{season}`

**Valid URL:** [https://hunbasket.hu/menetrend/2026?league=hun](https://hunbasket.hu/menetrend/2026?league=hun)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `league` | `league` |  |  | `Y` | League: ``hun`` (men's NB I/A) or ``whun`` (women's NB I/A). |

### Returns {#hunbasket_stages-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `stage` | String | Stage code, the `stage` argument of hunbasket_schedule and hunbasket_standings. |
| `stage_name` | String | Name of the stage in Hungarian. |
| `is_league` | Boolean | True for a stage of the league itself, false for a cup or another competition in the list. |
| `groups` | Int64 | How often the site lists the code. Above 1 it holds several groups and the site serves one. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_stages-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_stages-example}

```python
hunbasket_stages(season=2026)
```

## hunbasket_schedule

Every game of one season, played and unplayed, with clubs, score, arena and officials. Without `stage`, a game that a later stage lists again comes once, with the stage that has its date.

**Endpoint URL:** `GET https://hunbasket.hu/menetrend-teljes/{season}`

**Valid URL:** [https://hunbasket.hu/menetrend-teljes/2026?league=hun](https://hunbasket.hu/menetrend-teljes/2026?league=hun)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `league` | `league` |  |  | `Y` | League: ``hun`` (men's NB I/A) or ``whun`` (women's NB I/A). |
| `stage` | `stage` |  |  | `Y` | Stage code from hunbasket_stages, e.g. ``hun_ply`` (playoffs). Default: every league stage, one request each plus one for the list. |

### Returns {#hunbasket_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `stage` | String | Stage code: hun / whun is the regular season; a suffix names the part (_ply playoffs, _plo relegation). |
| `game_code` | String | The site's game key, e.g. hun_123069; unique together with season. |
| `game_no` | Int64 | Number inside game_code. In older seasons a number can come back in another season or stage. |
| `round` | String | Round number, or the playoff round in Hungarian (Negyeddöntő, Elődöntő, Döntő). Null when not printed. |
| `date` | Date | Date of the game in Hungary. Null when the site has none, as for some games between 2008-09 and 2012-13. |
| `time` | String | Tip-off as HH:MM, local time in Hungary. |
| `status` | String | final, scheduled, in_progress (a score that is level, or of a game dated today or later), or the site's own words when it prints neither a score nor its preview link. |
| `home_team_id` | Int64 | Club id of the home club, the same in every season. |
| `home_team` | String | Name of the home club as this page prints it; join on the id, the schedule and the game page can differ. |
| `home_score` | Int64 | Points of the home club. Null until the game starts; while it is played, possibly the score so far. |
| `away_team_id` | Int64 | Club id of the away club, the same in every season. |
| `away_team` | String | Name of the away club as this page prints it; join on the id, the schedule and the game page can differ. |
| `away_score` | Int64 | Points of the away club. Null until the game starts; while it is played, possibly the score so far. |
| `venue` | String | Arena name. Null when the site leaves it blank. |
| `referees` | String | Referees, separated by semicolons. Null when the site leaves it blank. |
| `commissioner` | String | Game commissioner (Ellenőr). Null when the site leaves it blank. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_schedule-example}

```python
hunbasket_schedule(season=2026)
```

## hunbasket_standings

Standings table of one stage of one season.

**Endpoint URL:** `GET https://hunbasket.hu/tabella/{season}`

**Valid URL:** [https://hunbasket.hu/tabella/2026?league=hun](https://hunbasket.hu/tabella/2026?league=hun)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `league` | `league` |  |  | `Y` | League: ``hun`` (men's NB I/A) or ``whun`` (women's NB I/A). |
| `stage` | `stage` |  |  | `Y` | Stage code from hunbasket_stages, e.g. ``hun_ply`` (playoffs). Default: the regular season. |

### Returns {#hunbasket_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `stage` | String | Stage code: hun / whun is the regular season; a suffix names the part (_ply playoffs, _plo relegation). |
| `rank` | Int64 | Place in the table. |
| `team_id` | Int64 | Club id, the same in every season; join on it, not on the name. |
| `team` | String | Club name that season. |
| `games` | Int64 | Number of games played. |
| `wins` | Int64 | Number of games won. |
| `losses` | Int64 | Number of games lost. |
| `table_points` | Int64 | Table points: 2 for a win, 1 for a loss, less any deduction. |
| `points_pct` | Float64 | Table points won as a share of those possible, 0-1 with two decimals. |
| `points_for` | Int64 | Points the club scored in total. |
| `points_against` | Int64 | Points allowed. |
| `streak` | String | Current streak: W or L and its length, e.g. W3. |
| `home_record` | String | Wins and losses at home, e.g. 12-1. |
| `away_record` | String | Wins and losses away, e.g. 11-2. |
| `last_five` | String | Wins and losses in the last five games, e.g. 3-2. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_standings-example}

```python
hunbasket_standings(season=2026)
```

## hunbasket_game

Header of one finished game: round, date, clubs, final score, arena and officials.

**Endpoint URL:** `GET https://hunbasket.hu/merkozes/{season}/{game_code}`

**Valid URL:** [https://hunbasket.hu/merkozes/2026/hun_123069](https://hunbasket.hu/merkozes/2026/hun_123069)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `game_code` | `game_code` |  | `Y` |  | Required. The site's game key, e.g. ``hun_123069`` or ``whun_ply_12``; ``game_code`` in hunbasket_schedule. It carries the league, so no ``league`` argument is needed. In older seasons a code can come back in another season, so pass the game's own ``season``. The site has no box score for the 12 playoff games of 2009-10 with a regular-season code (``hun_815`` to ``hun_826``): only hunbasket_schedule has them. |

### Returns {#hunbasket_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `stage` | String | Stage code: hun / whun is the regular season; a suffix names the part (_ply playoffs, _plo relegation). |
| `game_code` | String | The site's game key, e.g. hun_123069; unique together with season. |
| `game_no` | Int64 | Number inside game_code. In older seasons a number can come back in another season or stage. |
| `competition` | String | Competition name as the site prints it that season. |
| `round` | String | Round number, or the playoff round in Hungarian (Negyeddöntő, Elődöntő, Döntő). Null when not printed. |
| `date` | Date | Date of the game in Hungary. Null when the site has none, as for some games between 2008-09 and 2012-13. |
| `time` | String | Tip-off as HH:MM, local time in Hungary. |
| `home_team_id` | Int64 | Club id of the home club, the same in every season. |
| `home_team` | String | Name of the home club as this page prints it; join on the id, the schedule and the game page can differ. |
| `home_score` | Int64 | Points of the home club. |
| `away_team_id` | Int64 | Club id of the away club, the same in every season. |
| `away_team` | String | Name of the away club as this page prints it; join on the id, the schedule and the game page can differ. |
| `away_score` | Int64 | Points of the away club. |
| `overtimes` | Int64 | Number of overtimes played. |
| `venue` | String | Arena name. Null when the site leaves it blank. |
| `referees` | String | Referees, separated by semicolons. Null when the site leaves it blank. |
| `commissioner` | String | Game commissioner (Ellenőr). Null when the site leaves it blank. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_game-example}

```python
hunbasket_game(game_code='hun_123069', season=2026)
```

## hunbasket_periods

Points of each quarter and overtime of one finished game.

**Endpoint URL:** `GET https://hunbasket.hu/merkozes/{season}/{game_code}`

**Valid URL:** [https://hunbasket.hu/merkozes/2026/hun_123069](https://hunbasket.hu/merkozes/2026/hun_123069)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `game_code` | `game_code` |  | `Y` |  | Required. The site's game key, e.g. ``hun_123069`` or ``whun_ply_12``; ``game_code`` in hunbasket_schedule. It carries the league, so no ``league`` argument is needed. In older seasons a code can come back in another season, so pass the game's own ``season``. The site has no box score for the 12 playoff games of 2009-10 with a regular-season code (``hun_815`` to ``hun_826``): only hunbasket_schedule has them. |

### Returns {#hunbasket_periods-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `stage` | String | Stage code: hun / whun is the regular season; a suffix names the part (_ply playoffs, _plo relegation). |
| `game_code` | String | The site's game key, e.g. hun_123069; unique together with season. |
| `game_no` | Int64 | Number inside game_code. In older seasons a number can come back in another season or stage. |
| `period` | Int64 | Period: 1-4 are the quarters, 5 and up the overtimes. Null, with a warning, where the site contradicts itself. |
| `home_points` | Int64 | Points of the home club in the period. |
| `away_points` | Int64 | Points of the away club in the period. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_periods-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_periods-example}

```python
hunbasket_periods(game_code='hun_123069', season=2026)
```

## hunbasket_box_players

Player box score of one finished game.

**Endpoint URL:** `GET https://hunbasket.hu/merkozes/{season}/{game_code}`

**Valid URL:** [https://hunbasket.hu/merkozes/2026/hun_123069](https://hunbasket.hu/merkozes/2026/hun_123069)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `game_code` | `game_code` |  | `Y` |  | Required. The site's game key, e.g. ``hun_123069`` or ``whun_ply_12``; ``game_code`` in hunbasket_schedule. It carries the league, so no ``league`` argument is needed. In older seasons a code can come back in another season, so pass the game's own ``season``. The site has no box score for the 12 playoff games of 2009-10 with a regular-season code (``hun_815`` to ``hun_826``): only hunbasket_schedule has them. |

### Returns {#hunbasket_box_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `stage` | String | Stage code: hun / whun is the regular season; a suffix names the part (_ply playoffs, _plo relegation). |
| `game_code` | String | The site's game key, e.g. hun_123069; unique together with season. |
| `game_no` | Int64 | Number inside game_code. In older seasons a number can come back in another season or stage. |
| `side` | String | Which club the row belongs to: home or away. |
| `team_id` | Int64 | Club id, the same in every season; join on it, not on the name. |
| `team` | String | Club name that season. |
| `player_id` | String | The site's player id, mostly a letter and digits (A53266). Null on the team row. |
| `player_name` | String | Player name, family name first. Null on the team row. |
| `jersey` | String | Shirt number as text (0 and 00 differ). Null when the site leaves it blank. |
| `is_team` | Boolean | True for the row of rebounds, turnovers and fouls charged to the team, not to a player. |
| `starter` | Boolean | True for a player of the starting five. |
| `points` | Int64 | Points scored, from field goals and free throws. |
| `minutes` | Int64 | Minutes played, whole minutes. |
| `close_made` | Int64 | Close two-pointers made (közeli). In 2026-27 it seems to hold all two-pointers: the mid-range columns are 0. |
| `close_att` | Int64 | Close two-pointers attempted (közeli). In 2026-27 it seems to hold all two-pointers: the mid-range columns are 0. |
| `close_pct` | Float64 | Close two-point percentage, 0-100; 0 when there was no attempt. |
| `mid_made` | Int64 | Mid-range two-pointers made (középtávoli). In 2026-27 always 0 so far; see close_made. |
| `mid_att` | Int64 | Mid-range two-pointers attempted (középtávoli). In 2026-27 always 0 so far; see close_att. |
| `mid_pct` | Float64 | Mid-range percentage, 0-100; 0 when there was no attempt. |
| `fg3_made` | Int64 | Three-pointers made. |
| `fg3_att` | Int64 | Three-pointers attempted. |
| `fg3_pct` | Float64 | Three-point percentage, 0-100; 0 when there was no attempt. |
| `ft_made` | Int64 | Free throws made. |
| `ft_att` | Int64 | Free throws attempted. |
| `ft_pct` | Float64 | Free-throw percentage, 0-100; 0 when there was no attempt. |
| `reb_def` | Int64 | Defensive rebounds. |
| `reb_off` | Int64 | Offensive rebounds. |
| `reb_tot` | Int64 | Total rebounds. |
| `steals` | Int64 | Steals (labdaszerzés). |
| `turnovers` | Int64 | Turnovers (eladott labda). |
| `fouls` | Int64 | Fouls committed. |
| `fouls_drawn` | Int64 | Fouls drawn (kiharcolt fault). |
| `assists` | Int64 | Assists (gólpassz). |
| `blocks` | Int64 | Opponent shots blocked. |
| `blocks_against` | Int64 | Own shots blocked by an opponent. |
| `valuation` | Int64 | Valuation (VAL), the site's single-number rating of the box score line. |
| `off_rtg` | Float64 | Offensive rating as the site computes it; 0 in older seasons, where it is not computed. |
| `def_rtg` | Float64 | Defensive rating as the site computes it; 0 in older seasons, where it is not computed. |
| `ts_pct` | Float64 | True shooting percentage as the site prints it (TS%); 0 where it is not computed. |
| `efg_pct` | Float64 | Effective field-goal percentage as the site prints it (ES%); 0 where it is not computed. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_box_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_box_players-example}

```python
hunbasket_box_players(game_code='hun_123069', season=2026)
```

## hunbasket_box_teams

Team totals of one finished game.

**Endpoint URL:** `GET https://hunbasket.hu/merkozes/{season}/{game_code}`

**Valid URL:** [https://hunbasket.hu/merkozes/2026/hun_123069](https://hunbasket.hu/merkozes/2026/hun_123069)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `game_code` | `game_code` |  | `Y` |  | Required. The site's game key, e.g. ``hun_123069`` or ``whun_ply_12``; ``game_code`` in hunbasket_schedule. It carries the league, so no ``league`` argument is needed. In older seasons a code can come back in another season, so pass the game's own ``season``. The site has no box score for the 12 playoff games of 2009-10 with a regular-season code (``hun_815`` to ``hun_826``): only hunbasket_schedule has them. |

### Returns {#hunbasket_box_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `stage` | String | Stage code: hun / whun is the regular season; a suffix names the part (_ply playoffs, _plo relegation). |
| `game_code` | String | The site's game key, e.g. hun_123069; unique together with season. |
| `game_no` | Int64 | Number inside game_code. In older seasons a number can come back in another season or stage. |
| `side` | String | Which club the row belongs to: home or away. |
| `team_id` | Int64 | Club id, the same in every season; join on it, not on the name. |
| `team` | String | Club name that season. |
| `points` | Int64 | Points scored, from field goals and free throws. |
| `minutes` | Int64 | Minutes played, whole minutes. |
| `close_made` | Int64 | Close two-pointers made (közeli). In 2026-27 it seems to hold all two-pointers: the mid-range columns are 0. |
| `close_att` | Int64 | Close two-pointers attempted (közeli). In 2026-27 it seems to hold all two-pointers: the mid-range columns are 0. |
| `close_pct` | Float64 | Close two-point percentage, 0-100; 0 when there was no attempt. |
| `mid_made` | Int64 | Mid-range two-pointers made (középtávoli). In 2026-27 always 0 so far; see close_made. |
| `mid_att` | Int64 | Mid-range two-pointers attempted (középtávoli). In 2026-27 always 0 so far; see close_att. |
| `mid_pct` | Float64 | Mid-range percentage, 0-100; 0 when there was no attempt. |
| `fg3_made` | Int64 | Three-pointers made. |
| `fg3_att` | Int64 | Three-pointers attempted. |
| `fg3_pct` | Float64 | Three-point percentage, 0-100; 0 when there was no attempt. |
| `ft_made` | Int64 | Free throws made. |
| `ft_att` | Int64 | Free throws attempted. |
| `ft_pct` | Float64 | Free-throw percentage, 0-100; 0 when there was no attempt. |
| `reb_def` | Int64 | Defensive rebounds. |
| `reb_off` | Int64 | Offensive rebounds. |
| `reb_tot` | Int64 | Total rebounds. |
| `steals` | Int64 | Steals (labdaszerzés). |
| `turnovers` | Int64 | Turnovers (eladott labda). |
| `fouls` | Int64 | Fouls committed. |
| `fouls_drawn` | Int64 | Fouls drawn (kiharcolt fault). |
| `assists` | Int64 | Assists (gólpassz). |
| `blocks` | Int64 | Opponent shots blocked. |
| `blocks_against` | Int64 | Own shots blocked by an opponent. |
| `valuation` | Int64 | Valuation (VAL), the site's single-number rating of the box score line. |
| `off_rtg` | Float64 | Offensive rating as the site computes it; 0 in older seasons, where it is not computed. |
| `def_rtg` | Float64 | Defensive rating as the site computes it; 0 in older seasons, where it is not computed. |
| `ts_pct` | Float64 | True shooting percentage as the site prints it (TS%); 0 where it is not computed. |
| `efg_pct` | Float64 | Effective field-goal percentage as the site prints it (ES%); 0 where it is not computed. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_box_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_box_teams-example}

```python
hunbasket_box_teams(game_code='hun_123069', season=2026)
```

## hunbasket_pbp

Play-by-play of one finished game with the running score (2017-18 onward).

**Endpoint URL:** `GET https://hunbasket.hu/merkozes-esemenylista/{season}/{game_code}`

**Valid URL:** [https://hunbasket.hu/merkozes-esemenylista/2026/hun_123069](https://hunbasket.hu/merkozes-esemenylista/2026/hun_123069)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `game_code` | `game_code` |  | `Y` |  | Required. The site's game key, e.g. ``hun_123069`` or ``whun_ply_12``; ``game_code`` in hunbasket_schedule. It carries the league, so no ``league`` argument is needed. In older seasons a code can come back in another season, so pass the game's own ``season``. The site has no box score for the 12 playoff games of 2009-10 with a regular-season code (``hun_815`` to ``hun_826``): only hunbasket_schedule has them. |

### Returns {#hunbasket_pbp-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `stage` | String | Stage code: hun / whun is the regular season; a suffix names the part (_ply playoffs, _plo relegation). |
| `game_code` | String | The site's game key, e.g. hun_123069; unique together with season. |
| `game_no` | Int64 | Number inside game_code. In older seasons a number can come back in another season or stage. |
| `play_no` | Int64 | Order of the play in the game, from 1. |
| `period` | Int64 | Period: 1-4 are the quarters, 5 and up the overtimes. Null, with a warning, where the site contradicts itself. |
| `clock` | String | Time gone in the period as MM:SS, counting up. Null on period_end, game_end and impossible times. |
| `seconds_elapsed` | Int64 | Seconds gone in the period. Null where the site prints an impossible time. |
| `seconds_left` | Int64 | Seconds left in the period (10-minute quarters, 5-minute overtimes). |
| `home_score` | Int64 | Points of the home club after the play. |
| `away_score` | Int64 | Points of the away club after the play. |
| `side` | String | Club of the play: home or away. Null on period_end and game_end. |
| `team_id` | Int64 | Club id of the play. Null on period_end and game_end. |
| `player_id` | String | Player of the play; on a substitution, the one coming in. Null on a team play or when the site names nobody. |
| `player_name` | String | Name of that player as the play prints it, family name first. |
| `jersey` | String | Shirt number as text (0 and 00 differ). Null when the site leaves it blank. |
| `event_type` | String | made_2pt, missed_2pt, made_3pt, missed_3pt, made_ft, missed_ft, rebound_off, rebound_def, assist, turnover, steal, block, blocked, foul_drawn, substitution, timeout, period_end, game_end or other. |
| `shot_type` | String | two (a two-pointer the plays call close, which in practice is any but a dunk), mid_range, dunk, three or free_throw. Null on other plays. |
| `made` | Boolean | True for a made shot or free throw, false for a miss, null on other plays. |
| `points` | Int64 | Points of the play: 0, 1, 2 or 3. |
| `player_out_id` | String | On a substitution, the player going out. Null when that name has no other play in the game. |
| `player_out_name` | String | On a substitution, the name of the player going out. |
| `event_text` | String | The play in Hungarian as the site prints it. Rows that say only 2020, 9011 or 0 are typed other. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_pbp-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_pbp-example}

```python
hunbasket_pbp(game_code='hun_123069', season=2026)
```

## hunbasket_shots

Field-goal attempts of one finished game with court positions (2021-22 onward).

**Endpoint URL:** `GET https://hunbasket.hu/dobasterkep/{season}/{game_code}`

**Valid URL:** [https://hunbasket.hu/dobasterkep/2026/hun_123069](https://hunbasket.hu/dobasterkep/2026/hun_123069)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `game_code` | `game_code` |  | `Y` |  | Required. The site's game key, e.g. ``hun_123069`` or ``whun_ply_12``; ``game_code`` in hunbasket_schedule. It carries the league, so no ``league`` argument is needed. In older seasons a code can come back in another season, so pass the game's own ``season``. The site has no box score for the 12 playoff games of 2009-10 with a regular-season code (``hun_815`` to ``hun_826``): only hunbasket_schedule has them. |

### Returns {#hunbasket_shots-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `stage` | String | Stage code: hun / whun is the regular season; a suffix names the part (_ply playoffs, _plo relegation). |
| `game_code` | String | The site's game key, e.g. hun_123069; unique together with season. |
| `game_no` | Int64 | Number inside game_code. In older seasons a number can come back in another season or stage. |
| `shot_no` | Int64 | Order of the attempt in the game, from 1. |
| `play_no` | Int64 | play_no of the attempt in hunbasket_pbp. |
| `period` | Int64 | Period: 1-4 are the quarters, 5 and up the overtimes. Null, with a warning, where the site contradicts itself. |
| `clock` | String | Time gone in the period as MM:SS, counting up from 00:00. Null where the site prints an impossible time. |
| `seconds_elapsed` | Int64 | Seconds gone in the period. Null where the site prints an impossible time. |
| `seconds_left` | Int64 | Seconds left in the period (10-minute quarters, 5-minute overtimes). |
| `home_score` | Int64 | Points of the home club after the attempt. |
| `away_score` | Int64 | Points of the away club after the attempt. |
| `side` | String | Which club the row belongs to: home or away. |
| `team_id` | Int64 | Club id, the same in every season; join on it, not on the name. |
| `player_id` | String | The site's player id, a letter and digits (A53266), the same in every season. |
| `player_name` | String | Player name as the site prints it, family name first. |
| `jersey` | String | Shirt number as text (0 and 00 differ). Null when the site leaves it blank. |
| `shot_type` | String | two (any two-pointer but a dunk), dunk or three. |
| `shot_value` | Int64 | Points the attempt is worth: 2 or 3. |
| `made` | Boolean | True for a made shot, false for a miss. |
| `points` | Int64 | Points scored on the attempt. |
| `x` | Float64 | Court position along the length, 0-100 percent of the full court. Home shoots at the left basket. |
| `y` | Float64 | Court position across the width, 0-100 percent. Null, like x, where the chart gives no clear place, mostly dunks. |
| `chart_player_id` | String | Player id in the chart; in some games another id of the same player. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_shots-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_shots-example}

```python
hunbasket_shots(game_code='hun_123069', season=2026)
```

## hunbasket_roster

Roster of one club in one season.

**Endpoint URL:** `GET https://hunbasket.hu/csapat/{season}/{team_id}`

**Valid URL:** [https://hunbasket.hu/csapat/2026/9003?league=hun](https://hunbasket.hu/csapat/2026/9003?league=hun)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `team_id` | `team_id` |  | `Y` |  | Required. The site's club id, e.g. 9003 (Körmend); ``home_team_id`` in hunbasket_schedule. |
| `league` | `league` |  |  | `Y` | League: ``hun`` (men's NB I/A) or ``whun`` (women's NB I/A). |

### Returns {#hunbasket_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `team_id` | Int64 | Club id, the same in every season; join on it, not on the name. |
| `team` | String | Club name that season. |
| `player_id` | String | The site's player id, a letter and digits (A53266), the same in every season. |
| `player_name` | String | Player name as the site prints it, family name first. |
| `jersey` | String | Shirt number as text (0 and 00 differ). Null when the site leaves it blank. |
| `position` | String | Playing position: numbers 1-5 on a roster, Hungarian words on a player page. Null when the site leaves it blank. |
| `height_cm` | Int64 | Height in centimeters. Null when the site leaves it blank. |
| `birth_year` | Int64 | Year of birth. Null when the site leaves it blank. |
| `nationality` | String | Country code of the flag beside the name, e.g. HUN, USA. Null when the site leaves it blank. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_roster-example}

```python
hunbasket_roster(season=2026, team_id=9003)
```

## hunbasket_player

Profile of one player: club, position, height, birth year and nationality.

**Endpoint URL:** `GET https://hunbasket.hu/jatekos/{season}/{player_id}`

**Valid URL:** [https://hunbasket.hu/jatekos/2026/A53266?league=hun](https://hunbasket.hu/jatekos/2026/A53266?league=hun)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `player_id` | `player_id` |  | `Y` |  | Required. The site's player id, a letter and digits, e.g. ``A53266``; in hunbasket_box_players. |
| `league` | `league` |  |  | `Y` | League: ``hun`` (men's NB I/A) or ``whun`` (women's NB I/A). |

### Returns {#hunbasket_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `player_id` | String | The site's player id, a letter and digits (A53266), the same in every season. |
| `player_name` | String | Player name as the site prints it, family name first. |
| `jersey` | String | Shirt number as text (0 and 00 differ). Null when the site leaves it blank. |
| `team_id` | Int64 | Club id of the player in the season asked for. Null when the page's header names no club; hunbasket_player_career can still have it. |
| `team` | String | Club of the player in the season asked for. Null when the page's header names no club. |
| `position` | String | Playing position: numbers 1-5 on a roster, Hungarian words on a player page. Null when the site leaves it blank. |
| `height_cm` | Int64 | Height in centimeters. Null when the site leaves it blank. |
| `birth_year` | Int64 | Year of birth. Null when the site leaves it blank. |
| `nationality` | String | Country code of the flag beside the name, e.g. HUN, USA. Null when the site leaves it blank. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_player-example}

```python
hunbasket_player(player_id='A53266', season=2026)
```

## hunbasket_player_career

Season-by-season totals of one player, by club and part of the season. Empty for a player without statistics.

**Endpoint URL:** `GET https://hunbasket.hu/jatekos/{season}/{player_id}`

**Valid URL:** [https://hunbasket.hu/jatekos/2026/A53266?league=hun](https://hunbasket.hu/jatekos/2026/A53266?league=hun)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site's first season is 2008-09 (``season=2009``). |
| `player_id` | `player_id` |  | `Y` |  | Required. The site's player id, a letter and digits, e.g. ``A53266``; in hunbasket_box_players. |
| `league` | `league` |  |  | `Y` | League: ``hun`` (men's NB I/A) or ``whun`` (women's NB I/A). |

### Returns {#hunbasket_player_career-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `league` | String | League asked for: hun (men's NB I/A) or whun (women's NB I/A). |
| `player_id` | String | The site's player id, a letter and digits (A53266), the same in every season. |
| `player_name` | String | Player name as the site prints it, family name first. |
| `season` | Int64 | Season END year of the row (2026 = 2025-26). |
| `part` | String | Part of the season: regular, second_phase, playoff (relegation round included) or cup. |
| `competition` | String | Competition name as the site prints it that season. |
| `team_id` | Int64 | Club id, the same in every season; join on it, not on the name. |
| `team` | String | Club name that season. |
| `games` | Int64 | Number of games played. |
| `starts` | Int64 | Games in the starting five. |
| `points` | Int64 | Points scored, from field goals and free throws. |
| `minutes` | Int64 | Minutes played, whole minutes. |
| `fg2_made` | Int64 | Two-pointers made. |
| `fg2_att` | Int64 | Two-pointers attempted. |
| `fg2_pct` | Float64 | Two-point percentage, 0-100; 0 when there was no attempt. |
| `fg3_made` | Int64 | Three-pointers made. |
| `fg3_att` | Int64 | Three-pointers attempted. |
| `fg3_pct` | Float64 | Three-point percentage, 0-100; 0 when there was no attempt. |
| `ft_made` | Int64 | Free throws made. |
| `ft_att` | Int64 | Free throws attempted. |
| `ft_pct` | Float64 | Free-throw percentage, 0-100; 0 when there was no attempt. |
| `reb_def` | Int64 | Defensive rebounds. |
| `reb_off` | Int64 | Offensive rebounds. |
| `reb_tot` | Int64 | Total rebounds. |
| `steals` | Int64 | Steals (labdaszerzés). |
| `turnovers` | Int64 | Turnovers (eladott labda). |
| `fouls` | Int64 | Fouls committed. |
| `fouls_drawn` | Int64 | Fouls drawn (kiharcolt fault). |
| `assists` | Int64 | Assists (gólpassz). |
| `blocks` | Int64 | Opponent shots blocked. |
| `blocks_against` | Int64 | Own shots blocked by an opponent. |
| `valuation` | Int64 | Valuation (VAL), the site's single-number rating of the box score line. |

**`return_parsed=False`** — the page record (`dict`): one list of rows per frame the page feeds, plus `_request` (kind, season, league and the stage, game, club or player asked for).

### Raises {#hunbasket_player_career-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown game, club, player or season, a stage without a table, a game without plays or shots). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page of another game, season or stage, an unfinished game, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#hunbasket_player_career-example}

```python
hunbasket_player_career(player_id='A53266', season=2026)
```
