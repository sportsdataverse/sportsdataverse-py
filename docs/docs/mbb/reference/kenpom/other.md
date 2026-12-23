---
title: "Men's college basketball — KenPom (kenpom.com, subscription) — Other: ratings–conference_stats"
sidebar_label: "Other: ratings–conference_stats"
sidebar_position: 4
description: "Men's college basketball — KenPom (kenpom.com, subscription) — Other: ratings–conference_stats — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Men's college basketball — KenPom (kenpom.com, subscription) — Other: ratings–conference_stats

**See also** (this API family):

- [hoopR](https://hoopR.sportsdataverse.org) — R sister package; this is the port of its kp_* family
- [KenPom](https://kenpom.com) — data origin (subscription required)

## kenpom_ratings

GET /index.php - Pomeroy season ratings (AdjEM/AdjO/AdjD/AdjT plus SOS, one row per team). Port of hoopR kp_pomeroy_ratings().

**Endpoint URL:** `GET https://kenpom.com/index.php`

**Valid URL:** [https://kenpom.com/index.php?y=2025](https://kenpom.com/index.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year (2025 = the 2024-25 season). Data begins at 2002. |

### Returns {#kenpom_ratings-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `rk` | String | Rk. |
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `w_l` | String | W l. |
| `net_rtg` | String | Adjusted efficiency margin, `o_rtg` minus `d_rtg`, in points per 100 possessions; signed, and higher is better. |
| `o_rtg` | String | O rtg. |
| `o_rtg_rk` | String | O rtg rk. |
| `d_rtg` | String | Adjusted defensive efficiency, points allowed per 100 possessions adjusted for opponent; lower is better. |
| `d_rtg_rk` | String | National rank of the team's adjusted defensive efficiency (`d_rtg`), where 1 is the best defense. |
| `adj_t` | String | Adj t. |
| `adj_t_rk` | String | Adj t rk. |
| `luck` | String | Luck. |
| `luck_rk` | String | Luck rk. |
| `strength_of_schedule_net_rtg` | String | Strength of schedule as the opponents' net efficiency rating, in points per 100 possessions; higher means a tougher schedule. |
| `strength_of_schedule_net_rtg_rk` | String | National rank of the team's strength of schedule by `strength_of_schedule_net_rtg`, where 1 is the toughest schedule. |
| `strength_of_schedule_o_rtg` | String | Average adjusted offensive efficiency of the team's opponents, in points per 100 possessions; higher means tougher offenses faced. |
| `strength_of_schedule_o_rtg_rk` | String | National rank of opponents' offensive efficiency (`strength_of_schedule_o_rtg`), where 1 is the toughest set of offenses faced. |
| `strength_of_schedule_d_rtg` | String | Average adjusted defensive efficiency of the team's opponents, in points allowed per 100 possessions; lower means tougher defenses faced. |
| `strength_of_schedule_d_rtg_rk` | String | National rank of opponents' defensive efficiency (`strength_of_schedule_d_rtg`), where 1 is the toughest set of defenses faced. |
| `ncsos_net_rtg` | String | Non-conference strength of schedule as the opponents' net efficiency rating, in points per 100 possessions; higher means tougher. |
| `ncsos_net_rtg_rk` | String | National rank of the team's non-conference strength of schedule by `ncsos_net_rtg`, where 1 is the toughest. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_ratings-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_ratings-example}

```python
kenpom_ratings(year=2025)
```

## kenpom_efficiency

GET /summary.php - efficiency and tempo summary (adjusted and raw O/D/T, average possession length). Port of hoopR kp_efficiency().

**Endpoint URL:** `GET https://kenpom.com/summary.php`

**Valid URL:** [https://kenpom.com/summary.php?y=2025](https://kenpom.com/summary.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. Columns are narrower before 2010. |

### Returns {#kenpom_efficiency-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `off_rating_adjusted` | Float64 | Adjusted offensive rating: points scored per 100 possessions, adjusted for the opponents faced (higher is better). |
| `off_rating_adjusted_rk` | Float64 | Adjusted offensive rating minus the Division I average, in points per 100 possessions (e.g. 19.9). Not a rank: the rank is off_rating_adjusted_rk_rk. |
| `off_rating_adjusted_rk_rk` | Int64 | National rank of the adjusted offensive rating (1 = best). |
| `off_rating_raw` | Float64 | Raw offensive rating: points scored per 100 possessions, not adjusted for the opponents faced (higher is better). |
| `off_rating_raw_rk` | Int64 | National rank of the raw offensive rating (1 = best). |
| `def_rating_adjusted` | Float64 | Adjusted defensive rating: points allowed per 100 possessions, adjusted for the opponents faced (lower is better). |
| `def_rating_adjusted_rk` | Float64 | Adjusted defensive rating minus the Division I average, in points per 100 possessions (e.g. -10.4; negative is better). Not a rank: the rank is def_rating_adjusted_rk_rk. |
| `def_rating_adjusted_rk_rk` | Int64 | National rank of the adjusted defensive rating (1 = best). |
| `def_rating_raw` | Float64 | Raw defensive rating: points allowed per 100 possessions, not adjusted for the opponents faced (lower is better). |
| `def_rating_raw_rk` | Int64 | National rank of the raw defensive rating (1 = best). |
| `tempo_adjusted` | Float64 | Adjusted tempo: possessions per 40 minutes, adjusted for the opponents' pace (higher is faster). |
| `tempo_adjusted_rk` | Float64 | Adjusted tempo minus the Division I average, in possessions per 40 minutes (e.g. 7.8). Not a rank: the rank is tempo_adjusted_rk_rk. |
| `tempo_adjusted_rk_rk` | Int64 | National rank of the adjusted tempo (1 = fastest). |
| `tempo_raw` | Float64 | Raw tempo: possessions per 40 minutes, not adjusted for the opponents' pace. |
| `tempo_raw_rk` | Int64 | National rank of the raw tempo (1 = fastest). |
| `avg_poss_length_off` | Float64 | Avg poss length off. |
| `avg_poss_length_off_rk` | Int64 | Avg poss length off rk. |
| `avg_poss_length_def` | Float64 | Avg poss length def. |
| `avg_poss_length_def_rk` | Int64 | Avg poss length def rk. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_efficiency-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_efficiency-example}

```python
kenpom_efficiency(year=2025)
```

## kenpom_four_factors

GET /stats.php - four-factors rankings (eFG%, TO%, OR%, FTRate on offense and defense). Port of hoopR kp_fourfactors().

**Endpoint URL:** `GET https://kenpom.com/stats.php`

**Valid URL:** [https://kenpom.com/stats.php?y=2025](https://kenpom.com/stats.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_four_factors-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `adj_tempo` | Float64 | Adjusted tempo, the team's possessions per 40 minutes adjusted for opponent. |
| `adj_tempo_rk` | Int64 | National rank of the team's `adj_tempo`, where 1 is the fastest tempo. |
| `offense_adj_oe` | Float64 | Adjusted offensive efficiency, points scored per 100 possessions adjusted for opponent; higher is better. |
| `offense_adj_oe_rk` | Int64 | National rank of the team's `offense_adj_oe`, where 1 is the highest adjusted offensive efficiency. |
| `offense_e_fg_pct` | Float64 | Team's effective field goal percentage on offense, which gives extra weight to made threes, on a 0 to 100 scale. |
| `offense_e_fg_pct_rk` | Int64 | National rank of the team's `offense_e_fg_pct`, where 1 is the highest effective field goal percentage. |
| `offense_to_pct` | Float64 | Percentage of the team's offensive possessions that end in a turnover, on a 0 to 100 scale; lower is better. |
| `offense_to_pct_rk` | Int64 | National rank of the team's `offense_to_pct`, where 1 is the lowest turnover percentage. |
| `offense_or_pct` | Float64 | Percentage of available offensive rebounds the team grabs on its own missed shots, on a 0 to 100 scale. |
| `offense_or_pct_rk` | Int64 | National rank of the team's `offense_or_pct`, where 1 is the highest offensive rebounding percentage. |
| `offense_ft_rate` | Float64 | Team's free throw rate on offense, free throw attempts per 100 field goal attempts. |
| `offense_ft_rate_rk` | Int64 | National rank of the team's `offense_ft_rate`, where 1 is the highest free throw rate. |
| `defense_adj_de` | Float64 | Adjusted defensive efficiency, points allowed per 100 possessions adjusted for opponent; lower is better. |
| `defense_adj_de_rk` | Int64 | National rank of the team's `defense_adj_de`, where 1 is the lowest adjusted defensive efficiency, meaning the best defense. |
| `defense_e_fg_pct` | Float64 | Effective field goal percentage the team allows to opponents, on a 0 to 100 scale; lower is better. |
| `defense_e_fg_pct_rk` | Int64 | National rank of the team's `defense_e_fg_pct`, where 1 is the lowest effective field goal percentage allowed. |
| `defense_to_pct` | Float64 | Percentage of opponents' possessions that end in a turnover against the team's defense, on a 0 to 100 scale; higher is better. |
| `defense_to_pct_rk` | Int64 | National rank of the team's `defense_to_pct`, where 1 is the highest opponent turnover percentage. |
| `defense_or_pct` | Float64 | Percentage of available offensive rebounds the team allows opponents to grab, on a 0 to 100 scale; lower is better. |
| `defense_or_pct_rk` | Int64 | National rank of the team's `defense_or_pct`, where 1 is the lowest offensive rebounding percentage allowed. |
| `defense_ft_rate` | Float64 | Free throw rate allowed on defense, as opponents' free throw attempts per 100 field goal attempts; lower is better. |
| `defense_ft_rate_rk` | Int64 | National rank for `defense_ft_rate`, where 1 is the lowest free throw rate allowed. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_four_factors-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_four_factors-example}

```python
kenpom_four_factors(year=2025)
```

## kenpom_point_distribution

GET /pointdist.php - share of points scored from 2s, 3s and free throws, offense and defense. Port of hoopR kp_pointdist().

**Endpoint URL:** `GET https://kenpom.com/pointdist.php`

**Valid URL:** [https://kenpom.com/pointdist.php?y=2025](https://kenpom.com/pointdist.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_point_distribution-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `offense_ft` | Float64 | Percentage of the team's points scored from free throws, on a 0 to 100 scale. |
| `offense_ft_rk` | Int64 | Team's rank by `offense_ft`, where 1 is the highest share of points from free throws. |
| `offense_2_pt_fg` | Float64 | Percentage of the team's points scored from two-point field goals, on a 0 to 100 scale. |
| `offense_2_pt_fg_rk` | Int64 | Team's rank by `offense_2_pt_fg`, where 1 is the highest share of points from two-point field goals. |
| `offense_3_pt_fg` | Float64 | Percentage of the team's points scored from three-point field goals, on a 0 to 100 scale. |
| `offense_3_pt_fg_rk` | Int64 | Team's rank by `offense_3_pt_fg`, where 1 is the highest share of points from three-point field goals. |
| `defense_ft` | Float64 | Percentage of the points the team allowed that opponents scored from free throws, on a 0 to 100 scale. |
| `defense_ft_rk` | Int64 | Team's rank by `defense_ft`, where 1 is the highest share of points allowed from free throws. |
| `defense_2_pt_fg` | Float64 | Percentage of the points the team allowed that opponents scored from two-point field goals, on a 0 to 100 scale. |
| `defense_2_pt_fg_rk` | Int64 | Team's rank by `defense_2_pt_fg`, where 1 is the highest share of points allowed from two-point field goals. |
| `defense_3_pt_fg` | Float64 | Percentage of the points the team allowed that opponents scored from three-point field goals, on a 0 to 100 scale. |
| `defense_3_pt_fg_rk` | Int64 | Team's rank by `defense_3_pt_fg`, where 1 is the highest share of points allowed from three-point field goals. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_point_distribution-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_point_distribution-example}

```python
kenpom_point_distribution(year=2025)
```

## kenpom_height

GET /height.php - team height, effective height, experience, bench minutes and continuity. Port of hoopR kp_height().

**Endpoint URL:** `GET https://kenpom.com/height.php`

**Valid URL:** [https://kenpom.com/height.php?y=2025](https://kenpom.com/height.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. Columns are narrower before 2008. |

### Returns {#kenpom_height-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `avg_hgt` | String | Avg hgt. |
| `avg_hgt_rk` | String | Avg hgt rk. |
| `eff_hgt` | String | Eff hgt. |
| `eff_hgt_rk` | String | Eff hgt rk. |
| `c_hgt` | String | C hgt. |
| `c_hgt_rk` | String | C hgt rk. |
| `pf_hgt` | String | Pf hgt. |
| `pf_hgt_rk` | String | Pf hgt rk. |
| `sf_hgt` | String | Sf hgt. |
| `sf_hgt_rk` | String | Sf hgt rk. |
| `sg_hgt` | String | Sg hgt. |
| `sg_hgt_rk` | String | Sg hgt rk. |
| `pg_hgt` | String | Pg hgt. |
| `pg_hgt_rk` | String | Pg hgt rk. |
| `experience` | String | Years of professional experience. |
| `experience_rk` | String | Experience rk. |
| `bench` | String | Bench. |
| `bench_rk` | String | Bench rk. |
| `continuity` | String | Continuity. |
| `continuity_rk` | String | Continuity rk. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_height-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_height-example}

```python
kenpom_height(year=2025)
```

## kenpom_foul_trouble

GET /foul_trouble.php - team foul-trouble splits (minutes and efficiency with starters in foul trouble). Port of hoopR kp_foul_trouble().

**Endpoint URL:** `GET https://kenpom.com/foul_trouble.php`

**Valid URL:** [https://kenpom.com/foul_trouble.php?y=2025](https://kenpom.com/foul_trouble.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_foul_trouble-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `2_fp_pct` | Float64 | Percentage of the time starters spent in two-foul trouble that they were on the court (0 to 100), equal to `2_foul_time_on` divided by `2_foul_total_time`. |
| `2_fp_pct_rk` | Int64 | Team's rank by `2_fp_pct`, where 1 is the highest percentage. |
| `adj2_fp` | Float64 |  |
| `adj2_fp_rk` | Int64 | Team's rank by `adj2_fp`, where 1 is the highest value. |
| `2_foul_total_time` | String | Total time the team's starters spent in two-foul trouble, whether on the court or on the bench, as minutes:seconds. |
| `2_foul_total_time_rk` | Int64 | Team's rank by `2_foul_total_time`, where 1 is the most time. |
| `2_foul_time_on` | String | Time the team's starters stayed on the court while in two-foul trouble, as minutes:seconds. |
| `2_foul_time_on_rk` | Int64 | Team's rank by `2_foul_time_on`, where 1 is the most time. |
| `bench_pct` | Float64 | Bench percentage (0-1 decimal). |
| `bench_pct_rk` | Int64 | Bench pct rk. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_foul_trouble-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_foul_trouble-example}

```python
kenpom_foul_trouble(year=2025)
```

## kenpom_kpoy

GET /kpoy.php - KenPom Player of the Year standings and the game-MVP table. Port of hoopR kp_kpoy().

**Endpoint URL:** `GET https://kenpom.com/kpoy.php`

**Valid URL:** [https://kenpom.com/kpoy.php?y=2025](https://kenpom.com/kpoy.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_kpoy-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**kpoy_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 | Player's rank in the KenPom Player of the Year standings, where 1 is the highest `k_poy_rating`. |
| `player` | String | Player name. |
| `k_poy_rating` | Float64 | KenPom Player of the Year rating that orders the standings, where higher is better. |

**kpoy_table_2**

| col_name | type | description |
|---|---|---|
| `column_0` | Float64 | Player's rank in the KenPom game-MVP table, where 1 is the player with the most game MVPs. |
| `player` | String | Player name. |
| `game_mvp_s` | Int64 | Number of KenPom game MVP awards the player has earned. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_kpoy-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_kpoy-example}

```python
kenpom_kpoy(year=2025)
```

## kenpom_opponent_tracker

GET /opptracker.php - opponent tracker; side='o' for offense, 'd' for defense. Port of hoopR kp_opptracker().

**Endpoint URL:** `GET https://kenpom.com/opptracker.php`

**Valid URL:** [https://kenpom.com/opptracker.php?team=Duke&y=2025&t=o](https://kenpom.com/opptracker.php?team=Duke&y=2025&t=o)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team` | `team` |  | `Y` |  | KenPom team name, spelled as the site does. |
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. Columns are narrower before 2010. |
| `t` | `side` |  |  | `Y` | Side of the ball: 'o' (offense) or 'd' (defense). |

### Returns {#kenpom_opponent_tracker-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**conf_table**

| col_name | type | description |
|---|---|---|
| `date` | String | Date in YYYY-MM-DD format. |
| `team` | String | Team-side label or team identifier. |
| `result` | String | Result. |
| `adj_oe` | Float64 | Adjusted offensive efficiency. |
| `adj_oe_1` | Int64 | Opponent's national rank in `adj_oe`, where a lower number means a higher adjusted efficiency on the offensive view. |
| `e_fg_pct` | Float64 | E field goals percentage (0-1 decimal). |
| `e_fg_pct_1` | Int64 | Opponent's national rank in effective field goal percentage (`e_fg_pct`). |
| `to_pct` | Float64 | To percentage (0-1 decimal). |
| `to_pct_1` | Int64 | Opponent's national rank in turnover percentage (`to_pct`), where a lower number means fewer turnovers on the offensive view. |
| `or_pct` | Float64 | Or percentage (0-1 decimal). |
| `or_pct_1` | Int64 | Opponent's national rank in offensive rebounding percentage (`or_pct`). |
| `ftr` | Float64 | Free-throw rate (offense). |
| `ftr_1` | Int64 | Opponent's national rank in free-throw rate (`ftr`). |
| `2_p_pct` | Float64 | Opponent's two-point field goal percentage, on a 0 to 100 scale. |
| `2_p_pct_1` | Int64 | Opponent's national rank in two-point field goal percentage (`2_p_pct`). |
| `3_p_pct` | Float64 | Opponent's three-point field goal percentage, on a 0 to 100 scale. |
| `3_p_pct_1` | Int64 | Opponent's national rank in three-point field goal percentage (`3_p_pct`). |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `ft_pct_1` | Int64 | Opponent's national rank in free throw percentage (`ft_pct`). |
| `3_pa_pct` | Float64 | Share of the opponent's field goal attempts that are three-pointers, on a 0 to 100 scale, or the share it allows on the defensive view. |
| `3_pa_pct_1` | Int64 | Opponent's national rank in three-point attempt share (`3_pa_pct`). |
| `apl` | Float64 | Opponent's average possession length in seconds, for its offense or defense depending on `side`. |
| `apl_1` | Int64 | Opponent's national rank in average possession length (`apl`), where a lower number means shorter possessions. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_opponent_tracker-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_opponent_tracker-example}

```python
kenpom_opponent_tracker(team='Duke', year=2025, side='o')
```

## kenpom_box

GET /box.php - box-score detail for one game (per-team four factors, player lines, scoring runs). Port of hoopR kp_box().

**Endpoint URL:** `GET https://kenpom.com/box.php`

**Valid URL:** [https://kenpom.com/box.php?g=1097&y=2025](https://kenpom.com/box.php?g=1097&y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `g` | `game_id` |  | `Y` |  | KenPom game id - the `g=` value on a FanMatch game link. |
| `y` | `year` |  | `Y` |  | Season (4-digit ENDING year) the game belongs to. |

### Returns {#kenpom_box-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**linescore_table2**

| col_name | type | description |
|---|---|---|
| `column_0` | String | Name of the team whose scoring line the row gives, such as Duke. |
| `q1` | Int64 | Q1. |
| `q2` | Int64 | Q2. |
| `q3` | Int64 | Q3. |
| `q4` | Int64 | Q4. |
| `t` | Int64 | T. |

**table_1**

| col_name | type | description |
|---|---|---|
| `column_0` | String | Player's height in feet and inches, weight in pounds and class year, joined in one string such as 6-9 205 Fr. |
| `jersey` | String | Jersey number worn by the player. |
| `name` | String | Display name. |
| `min` | Int64 | Minutes played. |
| `o_rtg` | Int64 | O rtg. |
| `pct_ps` | Int64 | Percentage of the team's possessions the player used while on the court, on a 0 to 100 scale. |
| `pts` | Int64 | Points scored. |
| `2_pm_a` | String | Two-point field goals made and attempted by the player, joined by a hyphen, such as 4-8. |
| `3_pm_a` | String | Three-point field goals made and attempted by the player, joined by a hyphen, such as 5-7. |
| `ftm_a` | String | Free throws made and attempted by the player, joined by a hyphen, such as 2-4. |
| `or` | Int64 | Or. |
| `dr` | Int64 | Dr. |
| `a` | Int64 | A. |
| `to` | Int64 | To. |
| `blk` | Int64 | Blocks. |
| `stl` | Int64 | Steals. |
| `pf` | Int64 | Personal fouls. |
| `fd_s` | String | Fouls the player drew and, after the hyphen, how many of them were shooting fouls (KenPom's FD-S, e.g. 4-2). |

**table_2**

| col_name | type | description |
|---|---|---|
| `column_0` | String | Player's height in feet and inches, weight in pounds and class year, joined in one string such as 6-2 175 Sr. |
| `jersey` | String | Jersey number worn by the player. |
| `name` | String | Display name. |
| `min` | Int64 | Minutes played. |
| `o_rtg` | Int64 | O rtg. |
| `pct_ps` | Int64 | Percentage of the team's possessions the player used while on the court, on a 0 to 100 scale. |
| `pts` | Int64 | Points scored. |
| `2_pm_a` | String | Two-point field goals made and attempted, joined by a hyphen, such as 5-8. |
| `3_pm_a` | String | Three-point field goals made and attempted, joined by a hyphen, such as 2-4. |
| `ftm_a` | String | Free throws made and attempted, joined by a hyphen, such as 2-2. |
| `or` | Int64 | Or. |
| `dr` | Int64 | Dr. |
| `a` | Int64 | A. |
| `to` | Int64 | To. |
| `blk` | Int64 | Blocks. |
| `stl` | Int64 | Steals. |
| `pf` | Int64 | Personal fouls. |
| `fd_s` | String | Fouls the player drew and, after the hyphen, how many of them were shooting fouls (KenPom's FD-S, e.g. 4-2). |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_box-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_box-example}

```python
kenpom_box(game_id=1097, year=2025)
```

## kenpom_win_probability

GET /winprob.php - in-game win-probability table for one game. Port of hoopR kp_winprob().

**Endpoint URL:** `GET https://kenpom.com/winprob.php`

**Valid URL:** [https://kenpom.com/winprob.php?g=3577&y=2025](https://kenpom.com/winprob.php?g=3577&y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `g` | `game_id` |  | `Y` |  | KenPom game id. |
| `y` | `year` |  | `Y` |  | Season (4-digit ENDING year) the game belongs to. |

### Returns {#kenpom_win_probability-returns}

**`return_parsed=True`** (default) — A `dict` of three polars DataFrames that join on `game_id` and `year`: `winprob_dataset` (one row per possession change or score), `game_data` (one row: teams, score, venue and KenPom's game attributes with their ranks) and `runs` (one row per scoring run) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**winprob_dataset**

| col_name | type | description |
|---|---|---|
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `wp` | Float64 | Wp. |
| `time_left` | Float64 | Time left. |
| `visitor_score` | Int64 | Visitor score. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `visitor_scoring` | Int64 | Visitor scoring. |
| `home_scoring` | Int64 | Home team's scoring. |
| `possession_team` | String | Possession team. |
| `possession_number` | Int64 | Possession number. |
| `game_id` | Int64 | Unique game identifier. |
| `year` | Int64 | 4-digit year. |

**game_data**

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `year` | Int64 | 4-digit year. |
| `full_date` | String | Date in YYYY-MM-DD format. |
| `date` | String | Date in YYYY-MM-DD format. |
| `game_time` | String | Game start time. |
| `venue` | String | Venue name. |
| `city` | String | Venue city. |
| `team1` | String | Team 1 name. |
| `team1score` | Int64 | Team1score. |
| `team1_rk` | Int64 | Team1 rk. |
| `team2` | String | Team 2 name. |
| `team2score` | Int64 | Team2score. |
| `team2_rk` | Int64 | Team2 rk. |
| `dominance_season_rk` | Int64 | Dominance season rk. |
| `tension_season_rk` | Int64 | Tension season rk. |
| `excitement_season_rk` | Int64 | Excitement season rk. |
| `lead_changes_season_rk` | Int64 | Lead changes season rk. |
| `minimum_wp_season_rk` | Int64 | Minimum wp season rk. |
| `dominance_rk` | Int64 | Dominance rk. |
| `tension_rk` | Int64 | Tension rk. |
| `excitement_rk` | Int64 | Excitement rk. |
| `lead_changes_rk` | Int64 | Lead changes rk. |
| `minimum_wp_rk` | Int64 | Minimum wp rk. |
| `dominance` | Float64 | Dominance. |
| `tension` | Float64 | Tension. |
| `excitement` | Float64 | Excitement. |
| `favchg` | Int64 | Favchg. |
| `min_wp` | Float64 | Min wp. |

**runs**

| col_name | type | description |
|---|---|---|
| `start` | Float64 | Start. |
| `end` | Float64 | End. |
| `visitor` | Int64 | Visitor. |
| `home` | Int64 | Home. |
| `game_id` | Int64 | Unique game identifier. |
| `year` | Int64 | 4-digit year. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_win_probability-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_win_probability-example}

```python
kenpom_win_probability(game_id=3577, year=2025)
```

## kenpom_fan_match

GET /fanmatch.php - the FanMatch slate for one date (predictions, thrill score, results). Port of hoopR kp_fanmatch().

**Endpoint URL:** `GET https://kenpom.com/fanmatch.php`

**Valid URL:** [https://kenpom.com/fanmatch.php?d=2025-02-01](https://kenpom.com/fanmatch.php?d=2025-02-01)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `d` | `date` |  | `Y` |  | Slate date as YYYY-MM-DD. |

### Returns {#kenpom_fan_match-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**fanmatch_table**

| col_name | type | description |
|---|---|---|
| `game` | String | Game. |
| `prediction` | String | Pre-game prediction (favorite, score, win %). |
| `time` | String | Time / clock value. |
| `location` | String | Location. |
| `thrill_score` | Float64 | Thrill score. |
| `come_back` | Int64 | Largest deficit, in points, that the winning team overcame in the game. |
| `excite_ment` | Float64 | KenPom excitement score for the game as played, with higher values for more exciting games. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_fan_match-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_fan_match-example}

```python
kenpom_fan_match(date='2025-02-01')
```

## kenpom_coach_history

GET /history.php?c= - a coach's season-by-season history. Port of hoopR kp_coach_history().

**Endpoint URL:** `GET https://kenpom.com/history.php`

**Valid URL:** [https://kenpom.com/history.php?c=Jon+Scheyer](https://kenpom.com/history.php?c=Jon+Scheyer)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `c` | `coach` |  | `Y` |  | Coach name as KenPom spells it (e.g. 'Jon Scheyer'). |

### Returns {#kenpom_coach_history-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**player_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 | Season the row covers, as a four-digit year such as 2026. |
| `pre_rk` | String |  |
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `w_l` | String | W l. |
| `adj_t` | Float64 | Adj t. |
| `adj_o` | Float64 | Adj o. |
| `adj_d` | Float64 | Adj d. |
| `offense_e_fg_pct` | Float64 | Effective field goal percentage of the coach's team that season, counting made threes as 1.5 field goals, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `offense_to_pct` | Float64 | Percentage of the team's own possessions that ended in a turnover that season, on a 0 to 100 scale; lower is better. The rank is run on after the first decimal digit. |
| `offense_or_pct` | Float64 | Percentage of available offensive rebounds the coach's team grabbed that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `offense_ftr` | Float64 | Free throw rate of the coach's team that season, as free throw attempts per 100 field goal attempts. The rank is run on after the first decimal digit. |
| `offense_2_p_pct` | Float64 | Percentage of two-point attempts the coach's team made that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `offense_3_p_pct` | Float64 | Percentage of three-point attempts the coach's team made that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `offense_ft_pct` | Float64 | Percentage of free throws the coach's team made that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `offense_3_pa_pct` | Float64 | Percentage of the team's field goal attempts that were three-pointers that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `offense_a_pct` | Float64 | Percentage of the team's made field goals that were assisted that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `offense_apl` | Float64 | Average length of the team's offensive possessions that season, in seconds. The rank is run on after the first decimal digit. |
| `offense_2_pad` | Float64 | Average distance of the two-point attempts by the coach's team that season (KenPom's 2PAD, available since 2021). |
| `defense_e_fg_pct` | Float64 | Effective field goal percentage allowed to opponents that season, counting made threes as 1.5 field goals, on a 0 to 100 scale; lower is better. The rank is run on after the first decimal digit. |
| `defense_to_pct` | Float64 | Percentage of opponents' possessions that ended in a turnover that season, on a 0 to 100 scale; higher is better for the defense. The rank is run on after the first decimal digit. |
| `defense_or_pct` | Float64 | Percentage of available offensive rebounds that opponents grabbed that season, on a 0 to 100 scale; lower is better for the defense. The rank is run on after the first decimal digit. |
| `defense_ftr` | Float64 | Free throw rate allowed that season, as opponents' free throw attempts per 100 field goal attempts; lower is better. The rank is run on after the first decimal digit. |
| `defense_2_p_pct` | Float64 | Percentage of two-point attempts that opponents made that season, on a 0 to 100 scale; lower is better for the defense. The rank is run on after the first decimal digit. |
| `defense_3_p_pct` | Float64 | Percentage of three-point attempts that opponents made that season, on a 0 to 100 scale; lower is better for the defense. The rank is run on after the first decimal digit. |
| `defense_blk_pct` | Float64 | Percentage of opponents' two-point attempts that the coach's team blocked that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `defense_3_pa_pct` | Float64 | Percentage of opponents' field goal attempts that were three-pointers that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `defense_a_pct` | Float64 | Percentage of opponents' made field goals that were assisted against the coach's team that season, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `defense_apl` | Float64 | Average length of opponents' possessions against the coach's team that season, in seconds. The rank is run on after the first decimal digit. |
| `defense_2_pad` | Float64 | Average distance of the opponents' two-point attempts that season (KenPom's 2PAD, available since 2021). |
| `2_fp_pct` | Float64 |  |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_coach_history-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_coach_history-example}

```python
kenpom_coach_history(coach='Jon Scheyer')
```

## kenpom_program_ratings

GET /programs.php - program-level ratings across the full KenPom era. Port of hoopR kp_program_ratings().

**Endpoint URL:** `GET https://kenpom.com/programs.php`

**Valid URL:** [https://kenpom.com/programs.php](https://kenpom.com/programs.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#kenpom_program_ratings-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 | Rank of the program in the KenPom program ratings, where 1 is the highest-rated program. |
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `rtg` | Float64 | Rtg. |
| `kenpom_best` | Int64 | Program's best season KenPom ranking across the KenPom era, where 1 is the top rank. |
| `kenpom_best_1` | Int64 | Season, given as a four-digit year, in which the program had its best KenPom ranking. |
| `kenpom_worst` | Int64 | Program's worst season KenPom ranking across the KenPom era, where a larger number is a lower rank. |
| `kenpom_worst_1` | Int64 | Season, given as a four-digit year, in which the program had its worst KenPom ranking. |
| `kenpom_median` | Int64 | Program's median season KenPom ranking across the KenPom era, where lower is better. |
| `kenpom_top_10` | Int64 | Number of seasons in the KenPom era in which the program ranked in the KenPom top 10. |
| `kenpom_top_25` | Int64 | Number of seasons in the KenPom era in which the program ranked in the KenPom top 25. |
| `kenpom_top_50` | Int64 | Number of seasons in the KenPom era in which the program ranked in the KenPom top 50. |
| `ncaa_tourney_ch` | Int64 | Number of NCAA Tournament championships the program won in the KenPom era. |
| `ncaa_tourney_f4` | Int64 | Number of times the program reached the Final Four of the NCAA Tournament in the KenPom era. |
| `ncaa_tourney_s16` | Int64 | Number of times the program reached the Sweet 16 of the NCAA Tournament in the KenPom era. |
| `ncaa_tourney_r1` | Int64 | Number of times the program reached the first round (Round of 64) of the NCAA Tournament in the KenPom era. |
| `chg` | Int64 | Chg. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_program_ratings-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_program_ratings-example}

```python
kenpom_program_ratings()
```

## kenpom_archive_ratings

GET /archive.php - the Pomeroy ratings as they stood on a past date. Port of hoopR kp_pomeroy_archive_ratings().

**Endpoint URL:** `GET https://kenpom.com/archive.php`

**Valid URL:** [https://kenpom.com/archive.php?d=2025-02-01](https://kenpom.com/archive.php?d=2025-02-01)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `d` | `date` |  | `Y` |  | Snapshot date as YYYY-MM-DD. |

### Returns {#kenpom_archive_ratings-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `rk` | String | Rk. |
| `team` | String | Team-side label or team identifier. |
| `ratings_on_2025_02_01_conf` | String | Abbreviation of the team's conference in the ratings as of 2025-02-01, such as B12. |
| `ratings_on_2025_02_01_net_rtg` | String | Team's net rating as of 2025-02-01, its offensive rating minus its defensive rating in points per 100 possessions; higher is better. |
| `ratings_on_2025_02_01_o_rtg` | String | Team's offensive rating as of 2025-02-01, in points scored per 100 possessions; higher is better. |
| `ratings_on_2025_02_01_o_rtg_rk` | String | Team's national rank in offensive rating as of 2025-02-01, where 1 is the highest rating. |
| `ratings_on_2025_02_01_d_rtg` | String | Team's defensive rating as of 2025-02-01, in points allowed per 100 possessions; lower is better. |
| `ratings_on_2025_02_01_d_rtg_rk` | String | Team's national rank in defensive rating as of 2025-02-01, where 1 is the lowest (best) rating. |
| `ratings_on_2025_02_01_adj_t` | String | Team's adjusted tempo as of 2025-02-01, in possessions per 40 minutes; higher means a faster pace. |
| `ratings_on_2025_02_01_adj_t_rk` | String | Team's national rank in adjusted tempo as of 2025-02-01, where 1 is the fastest pace. |
| `final_2025_ratings_rk` | String | Team's overall rank in the final 2025 ratings, where 1 is the best team. |
| `final_2025_ratings_net_rtg` | String | Team's net rating in the final 2025 ratings, its offensive rating minus its defensive rating in points per 100 possessions; higher is better. |
| `final_2025_ratings_o_rtg` | String | Team's offensive rating in the final 2025 ratings, in points scored per 100 possessions; higher is better. |
| `final_2025_ratings_o_rtg_rk` | String | Team's national rank in offensive rating in the final 2025 ratings, where 1 is the highest rating. |
| `final_2025_ratings_d_rtg` | String | Team's defensive rating in the final 2025 ratings, in points allowed per 100 possessions; lower is better. |
| `final_2025_ratings_d_rtg_rk` | String | Team's national rank in defensive rating in the final 2025 ratings, where 1 is the lowest (best) rating. |
| `final_2025_ratings_adj_t` | String | Team's adjusted tempo in the final 2025 ratings, in possessions per 40 minutes; higher means a faster pace. |
| `final_2025_ratings_adj_t_rk` | String | Team's national rank in adjusted tempo in the final 2025 ratings, where 1 is the fastest pace. |
| `rk_chg` | String | Rk chg. |
| `em_chg` | String | Em chg. |
| `adj_t_chg` | String | Adj t chg. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_archive_ratings-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_archive_ratings-example}

```python
kenpom_archive_ratings(date='2025-02-01')
```

## kenpom_conference

GET /conf.php - one conference's season page (standings, efficiency, per-team splits). Port of hoopR kp_conf().

**Endpoint URL:** `GET https://kenpom.com/conf.php`

**Valid URL:** [https://kenpom.com/conf.php?c=ACC&y=2025](https://kenpom.com/conf.php?c=ACC&y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `c` | `conf` |  | `Y` |  | KenPom conference abbreviation (e.g. 'ACC', 'B10', 'SEC'). |
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_conference-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**conf_table**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `overall` | String | Overall pick number. |
| `conf` | String | character. |
| `net_rtg` | Float64 | Team's KenPom net rating, `o_rtg` minus `d_rtg`, in points per 100 possessions; higher is better. |
| `net_rtg_1` | Int64 | Team's national rank in `net_rtg`, where 1 is the highest net rating. |
| `o_rtg` | Float64 | O rtg. |
| `o_rtg_1` | Int64 | Team's national rank in `o_rtg`, where 1 is the highest offensive rating. |
| `d_rtg` | Float64 | Team's KenPom defensive rating, in points allowed per 100 possessions; lower is better. |
| `d_rtg_1` | Int64 | Team's national rank in `d_rtg`, where 1 is the lowest (best) defensive rating. |
| `adj_t` | Float64 | Adj t. |
| `adj_t_1` | Int64 | Team's national rank in adjusted tempo (`adj_t`), where 1 is the fastest. |
| `conf_sos` | Float64 | Conf sos. |
| `conf_sos_1` | Int64 | Team's rank within the conference for conference strength of schedule (`conf_sos`). |
| `conf_sos_1_rk` | String |  |
| `conf_sos_1_rk_rk` | String |  |
| `conf_sos_1_rk_rk_rk` | String |  |
| `ncaa_seed` | Int64 | Ncaa seed. |

**conf_table_2**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `oe` | Float64 | Raw offensive efficiency (points/100 poss). |
| `oe_1` | Int64 | Team's rank within the conference in offensive efficiency (`oe`), where 1 is the highest efficiency. |
| `e_fg_pct` | Float64 | E field goals percentage (0-1 decimal). |
| `e_fg_pct_1` | Int64 | Team's rank within the conference in effective field goal percentage (`e_fg_pct`), where 1 is the highest percentage. |
| `to_pct` | Float64 | To percentage (0-1 decimal). |
| `to_pct_1` | Int64 | Team's rank within the conference in offensive turnover percentage (`to_pct`), where 1 is the lowest turnover rate. |
| `or_pct` | Float64 | Or percentage (0-1 decimal). |
| `or_pct_1` | Int64 | Team's rank within the conference in offensive rebounding percentage (`or_pct`), where 1 is the highest percentage. |
| `ftr` | Float64 | Free-throw rate (offense). |
| `ftr_1` | Int64 | Team's rank within the conference in offensive free-throw rate (`ftr`), where 1 is the highest rate. |
| `2_p_pct` | Float64 | Team's two-point field goal percentage on offense, on a 0 to 100 scale. |
| `2_p_pct_1` | Int64 | Team's rank within the conference in two-point field goal percentage (`2_p_pct`), where 1 is the highest percentage. |
| `3_p_pct` | Float64 | Team's three-point field goal percentage on offense, on a 0 to 100 scale. |
| `3_p_pct_1` | Int64 | Team's rank within the conference in three-point field goal percentage (`3_p_pct`), where 1 is the highest percentage. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `ft_pct_1` | Int64 | Team's rank within the conference in free throw percentage (`ft_pct`), where 1 is the highest percentage. |
| `tempo` | Float64 | Tempo. |
| `tempo_1` | Int64 | Team's rank within the conference in tempo (`tempo`), where 1 is the fastest pace. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**conf_table_3**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `de` | Float64 | Raw defensive efficiency (points allowed/100 poss). |
| `de_1` | Int64 | Team's rank within the conference in defensive efficiency (`de`), where 1 is the fewest points allowed per 100 possessions. |
| `e_fg_pct` | Float64 | E field goals percentage (0-1 decimal). |
| `e_fg_pct_1` | Int64 | Team's rank within the conference in effective field goal percentage allowed (`e_fg_pct`), where 1 is the lowest. |
| `to_pct` | Float64 | To percentage (0-1 decimal). |
| `to_pct_1` | Int64 | Team's rank within the conference in turnover percentage forced on defense (`to_pct`), where 1 is the highest. |
| `or_pct` | Float64 | Or percentage (0-1 decimal). |
| `or_pct_1` | Int64 | Team's rank within the conference in offensive rebounding percentage allowed (`or_pct`), where 1 is the lowest. |
| `ftr` | Float64 | Free-throw rate (offense). |
| `ftr_1` | Int64 | Team's rank within the conference in free-throw rate allowed (`ftr`), where 1 is the lowest. |
| `2_p_pct` | Float64 | Two-point field goal percentage allowed to opponents, on a 0 to 100 scale; lower is better. |
| `2_p_pct_1` | Int64 | Team's rank within the conference in two-point field goal percentage allowed (`2_p_pct`), where 1 is the lowest. |
| `3_p_pct` | Float64 | Three-point field goal percentage allowed to opponents, on a 0 to 100 scale; lower is better. |
| `3_p_pct_1` | Int64 | Team's rank within the conference in three-point field goal percentage allowed (`3_p_pct`), where 1 is the lowest. |
| `blk_pct` | Float64 | Blocks percentage (0-1 decimal). |
| `blk_pct_1` | Int64 | Team's rank within the conference in block percentage (`blk_pct`), where 1 is the highest. |
| `stl_pct` | Float64 | Steals percentage (0-1 decimal). |
| `stl_pct_1` | Int64 | Team's rank within the conference in steal percentage (`stl_pct`), where 1 is the highest. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**conf_table_4**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank. |
| `player` | String | Player name. |

**conf_table_5**

| col_name | type | description |
|---|---|---|
| `stat` | String | Stat. |
| `value` | Float64 | Numeric or string value field. |
| `value_1` | Int64 |  |

**conf_table_6**

| col_name | type | description |
|---|---|---|
| `stat` | String | Stat. |
| `stat_rk` | String | Games counted toward the `stat` out of total conference games considered, the fraction behind the percentage in `value`, such as (113 of 180). |
| `value` | String | Numeric or string value field. |
| `value_1` | Int64 |  |

**conf_table_rank**

| col_name | type | description |
|---|---|---|
| `conference` | Int64 | Conference name. |
| `conference_1` | String | Name of the conference in the left half of the two-part ranking table, ranked 1 to 16, such as Southeastern Conference. |
| `rating` | Float64 | Simple Rating System (SRS) value. |
| `conference_2` | Float64 | Rank of the conference named in `conference_3`, from 17 to 31, continuing the ranking from the left half of the table; lower is better. |
| `conference_3` | String | Name of the conference in the right half of the two-part ranking table, ranked 17 to 31, such as Summit League. |
| `rating_1` | Float64 | Rating of the conference named in `conference_3`, on the same scale as `rating`; higher is better and values can be negative. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_conference-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_conference-example}

```python
kenpom_conference(conf='ACC', year=2025)
```

## kenpom_conference_stats

GET /confstats.php - league-wide conference comparison for one season. Port of hoopR kp_confstats().

**Endpoint URL:** `GET https://kenpom.com/confstats.php`

**Valid URL:** [https://kenpom.com/confstats.php?y=2025](https://kenpom.com/confstats.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_conference_stats-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**confrank_table**

| col_name | type | description |
|---|---|---|
| `conf` | String | character. |
| `eff` | Float64 | Eff. |
| `eff_1` | Int64 | Conference's national rank in `eff`, where 1 is the highest efficiency. |
| `tempo` | Float64 | Tempo. |
| `tempo_1` | Int64 | Conference's national rank in `tempo`, where 1 is the fastest tempo. |
| `e_fg_pct` | Float64 | E field goals percentage (0-1 decimal). |
| `e_fg_pct_1` | Int64 | Conference's national rank in effective field goal percentage (`e_fg_pct`), where 1 is the highest. |
| `to_pct` | Float64 | To percentage (0-1 decimal). |
| `to_pct_1` | Int64 | Conference's national rank in turnover percentage (`to_pct`), where 1 is the lowest turnover rate. |
| `or_pct` | Float64 | Or percentage (0-1 decimal). |
| `or_pct_1` | Int64 | Conference's national rank in offensive rebounding percentage (`or_pct`), where 1 is the highest. |
| `ftr` | Float64 | Free-throw rate (offense). |
| `ftr_1` | Int64 | Conference's national rank in free-throw rate (`ftr`). |
| `blk_pct` | Float64 | Blocks percentage (0-1 decimal). |
| `blk_pct_1` | Int64 | Conference's national rank in block percentage (`blk_pct`), where 1 is the highest. |
| `stl_pct` | Float64 | Steals percentage (0-1 decimal). |
| `stl_pct_1` | Int64 | Conference's national rank in steal percentage (`stl_pct`), where 1 is the highest. |
| `2_p_pct` | Float64 | Two-point field goal percentage for the conference, on a 0 to 100 scale. |
| `2_p_pct_1` | Int64 | Conference's national rank in two-point field goal percentage (`2_p_pct`), where 1 is the highest. |
| `3_p_pct` | Float64 | Three-point field goal percentage for the conference, on a 0 to 100 scale. |
| `3_p_pct_1` | Int64 | Conference's national rank in three-point field goal percentage (`3_p_pct`), where 1 is the highest. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `ft_pct_1` | Int64 | Conference's national rank in free throw percentage (`ft_pct`), where 1 is the highest. |
| `3_pa_pct` | Float64 | Percentage of the conference's field goal attempts that were three-pointers, on a 0 to 100 scale. |
| `3_pa_pct_1` | Int64 | Conference's national rank in the share of field goal attempts that were three-pointers (`3_pa_pct`), where 1 is the highest. |
| `a_pct` | Float64 | A percentage (0-1 decimal). |
| `a_pct_1` | Int64 | Conference's national rank in assist percentage (`a_pct`), where 1 is the highest. |
| `home_w_l` | String | Home team's wins losses. |
| `home_w_l_1` | Float64 | Home teams' winning percentage from the record in `home_w_l`, as a 0 to 1 decimal. |
| `home_w_l_2` | Int64 | Conference's national rank in home teams' winning percentage (`home_w_l_1`), where 1 is the highest. |
| `close` | String | Close. |
| `close_1` | Int64 | Conference's national rank in the percentage of games that were close (`close`), where 1 is the highest share. |
| `blowouts` | String | Blowouts. |
| `blowouts_1` | Int64 | Conference's national rank in the percentage of games that were blowouts (`blowouts`), where 1 is the highest share. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_conference_stats-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_conference_stats-example}

```python
kenpom_conference_stats(year=2025)
```
