---
title: "Men's college basketball — KenPom (kenpom.com, subscription) — Other: conference_history–referee"
sidebar_label: "Other: conference_history–referee"
sidebar_position: 5
description: "Men's college basketball — KenPom (kenpom.com, subscription) — Other: conference_history–referee — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Men's college basketball — KenPom (kenpom.com, subscription) — Other: conference_history–referee

**See also** (this API family):

- [hoopR](https://hoopR.sportsdataverse.org) — R sister package; this is the port of its kp_* family
- [KenPom](https://kenpom.com) — data origin (subscription required)

## kenpom_conference_history

GET /confhistory.php - one conference's season-by-season history. Port of hoopR kp_confhistory().

**Endpoint URL:** `GET https://kenpom.com/confhistory.php`

**Valid URL:** [https://kenpom.com/confhistory.php?c=ACC](https://kenpom.com/confhistory.php?c=ACC)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `c` | `conf` |  | `Y` |  | KenPom conference abbreviation. |

### Returns {#kenpom_conference_history-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**player_table**

| col_name | type | description |
|---|---|---|
| `year` | Float64 | 4-digit year. |
| `rank` | Int64 | Rank. |
| `pace` | Float64 | Possessions per 48 minutes. |
| `o_rtg` | Float64 | O rtg. |
| `e_fg_pct` | Float64 | E field goals percentage (0-1 decimal). |
| `to_pct` | Float64 | To percentage (0-1 decimal). |
| `or_pct` | Float64 | Or percentage (0-1 decimal). |
| `ftr` | Float64 | Free-throw rate (offense). |
| `2_p_pct` | Float64 | Percentage of two-point field goal attempts made by the conference's teams that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `3_p_pct` | Float64 | Percentage of three-point field goal attempts made by the conference's teams that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `3_pa_pct` | Float64 | Share of the conference's field goal attempts that were three-pointers that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `a_pct` | Float64 | A percentage (0-1 decimal). |
| `blk_pct` | Float64 | Blocks percentage (0-1 decimal). |
| `stl_pct` | Float64 | Steals percentage (0-1 decimal). |
| `home_record` | String | Home win-loss record. |
| `bids` | Int64 | Bids. |
| `s16` | Int64 | S16. |
| `f4` | Int64 | F4. |
| `ch` | Int64 | Ch. |
| `reg_season_champ` | String | Reg season champ. |
| `tourney_champ` | String | Tourney champ. |
| `best_team` | String | Best team. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_conference_history-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_conference_history-example}

```python
kenpom_conference_history(conf='ACC')
```

## kenpom_trends

GET /trends.php - national Division I trends by season (tempo, efficiency, shooting, fouls). Port of hoopR kp_trends().

**Endpoint URL:** `GET https://kenpom.com/trends.php`

**Valid URL:** [https://kenpom.com/trends.php](https://kenpom.com/trends.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#kenpom_trends-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `efficiency` | Float64 | Efficiency. |
| `tempo` | Float64 | Tempo. |
| `e_fg_pct` | Float64 | E field goals percentage (0-1 decimal). |
| `to_pct` | Float64 | To percentage (0-1 decimal). |
| `or_pct` | Float64 | Or percentage (0-1 decimal). |
| `ft_rate` | Float64 | Ft rate. |
| `2_p_pct` | Float64 | Two-point field goal percentage across Division I for the season, on a 0 to 100 scale. |
| `3_p_pct` | Float64 | Three-point field goal percentage across Division I for the season, on a 0 to 100 scale. |
| `3_pa_pct` | Float64 | Share of field goal attempts taken from three-point range across Division I for the season, on a 0 to 100 scale. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `a_pct` | Float64 | A percentage (0-1 decimal). |
| `blk_pct` | Float64 | Blocks percentage (0-1 decimal). |
| `stl_pct` | Float64 | Steals percentage (0-1 decimal). |
| `nst_pct` | Float64 | Non-steal turnover percentage across Division I for the season, on a 0 to 100 scale. |
| `avg_ht` | Float64 | Average player height across Division I for the season, in inches. |
| `cont` | Float64 |  |
| `home_win_pct` | Float64 | Home win percentage (0-1 decimal). |
| `ppg` | Float64 | Points per game. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_trends-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_trends-example}

```python
kenpom_trends()
```

## kenpom_home_court_advantage

GET /hca.php - per-team home-court advantage estimates. Port of hoopR kp_hca().

**Endpoint URL:** `GET https://kenpom.com/hca.php`

**Valid URL:** [https://kenpom.com/hca.php](https://kenpom.com/hca.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#kenpom_home_court_advantage-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `hca` | String | Hca. |
| `hca_rk` | String | Hca rk. |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_pf` | String | Home minus road difference in the team's per-game personal foul margin over its last 60 home and road conference games; negative values favor the team at home. |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_pf_rk` | String | Rank of the team's home minus road difference in per-game personal foul margin, where 1 is the most negative difference. |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_pts` | String | Home minus road difference in the team's per-game point margin over its last 60 home and road conference games; higher means a bigger home edge. |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_pts_rk` | String | Rank of the team's home minus road difference in per-game point margin, where 1 is the largest difference. |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_nst` | String |  |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_nst_rk` | String |  |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_blk` | String | Home minus road difference in the team's per-game blocked shot margin over its last 60 home and road conference games; higher means a bigger home edge. |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_blk_rk` | String | Rank of the team's home minus road difference in per-game blocked shot margin, where 1 is the largest difference. |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_elev` | String | Elevation of the team's home location in feet, used as an input to the home-court advantage estimate. |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_elev_rk` | String | Rank of the team's home elevation, where 1 is the highest elevation. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_home_court_advantage-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_home_court_advantage-example}

```python
kenpom_home_court_advantage()
```

## kenpom_arenas

GET /arenas.php - arena reference (name, capacity, average attendance) by team. Port of hoopR kp_arenas().

**Endpoint URL:** `GET https://kenpom.com/arenas.php`

**Valid URL:** [https://kenpom.com/arenas.php?y=2025](https://kenpom.com/arenas.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_arenas-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 |  |
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `arena` | String | Arena. |
| `alternate` | Float64 | Alternate. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_arenas-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_arenas-example}

```python
kenpom_arenas(year=2025)
```

## kenpom_officials

GET /officials.php - referee ratings for one season. Port of hoopR kp_officials().

**Endpoint URL:** `GET https://kenpom.com/officials.php`

**Valid URL:** [https://kenpom.com/officials.php?y=2025](https://kenpom.com/officials.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_officials-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 | Referee's rank in the season's ratings, where 1 is the highest `rating`. |
| `name_faa` | String | Referee's name followed by a signed FAA number in the same string, such as Doug Sirmons -0.9. |
| `rating` | Float64 | Simple Rating System (SRS) value. |
| `gms` | Int64 | Gms. |
| `last_game` | String | Last game date or score string. |
| `last_game_rk` | String | Result of the referee's last game as text, with each team's rank, name and score, then the city and state in parentheses. |
| `last_game_rk_rk` | String | Label text for the box score and win probability links of the referee's last game, not a rank or a statistic. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_officials-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_officials-example}

```python
kenpom_officials(year=2025)
```

## kenpom_referee

GET /referee.php - one referee's game log and splits for a season. Port of hoopR kp_referee().

**Endpoint URL:** `GET https://kenpom.com/referee.php`

**Valid URL:** [https://kenpom.com/referee.php?r=714294&y=2025](https://kenpom.com/referee.php?r=714294&y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `r` | `referee` |  | `Y` |  | KenPom referee id - the `r=` value on an officials-table link. |
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_referee-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 | Sequence number of the game in the referee's game log for the season, with higher numbers for later games. |
| `date` | String | Date in YYYY-MM-DD format. |
| `time_et` | String | Time et. |
| `game` | String | Game. |
| `location` | String | Location. |
| `venue` | String | Venue name. |
| `venue_rk` | String |  |
| `thrill_score` | Float64 | Thrill score. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_referee-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_referee-example}

```python
kenpom_referee(referee=714294, year=2025)
```
