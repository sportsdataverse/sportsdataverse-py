---
title: "Men's college basketball — KenPom (kenpom.com, subscription) — Game"
sidebar_label: "Game"
sidebar_position: 1
description: "Men's college basketball — KenPom (kenpom.com, subscription) — Game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Men's college basketball — KenPom (kenpom.com, subscription) — Game

**See also** (this API family):

- [hoopR](https://hoopR.sportsdataverse.org) — R sister package; this is the port of its kp_* family
- [KenPom](https://kenpom.com) — data origin (subscription required)

## kenpom_game_plan

GET /gameplan.php - a team's game-plan page (per-game four factors and personnel splits). Port of hoopR kp_gameplan().

**Endpoint URL:** `GET https://kenpom.com/gameplan.php`

**Valid URL:** [https://kenpom.com/gameplan.php?team=Duke&y=2025](https://kenpom.com/gameplan.php?team=Duke&y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team` | `team` |  | `Y` |  | KenPom team name, spelled as the site does. |
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_game_plan-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**schedule_table**

| col_name | type | description |
|---|---|---|
| `date` | String | Date in YYYY-MM-DD format. |
| `opponent` | Int64 | Opponent. |
| `opponent_rk` | String | Opponent rk. |
| `result` | String | Result. |
| `result_rk` | String | Game location code for the team, with `H` for a home game and `N` for a neutral-site game. |
| `pace` | Int64 | Possessions per 48 minutes. |
| `offense_eff` | Float64 | Points the team scored per 100 possessions in the game. |
| `offense_eff_1` | Int64 | Rank KenPom prints beside the offensive efficiency (`offense_eff`). |
| `offense_e_fg_pct` | Float64 | Team's effective field goal percentage in the game, counting made threes as 1.5 field goals, on a 0 to 100 scale. |
| `offense_to_pct` | Float64 | Percentage of the team's possessions in the game that ended in a turnover, on a 0 to 100 scale. |
| `offense_or_pct` | Float64 | Team's offensive rebounding percentage in the game, the share of available offensive rebounds it grabbed, on a 0 to 100 scale. |
| `offense_ftr` | Float64 | Team's free throw rate in the game, as free throw attempts per 100 field goal attempts. |
| `offense_2_p_pct` | String | Team's two-point field goals made and attempted in the game, as made-attempted text such as 24-34. |
| `offense_2_p_pct_1` | Float64 | Team's two-point field goal percentage in the game, on a 0 to 100 scale. |
| `offense_3_p_pct` | String | Team's three-point field goals made and attempted in the game, as made-attempted text such as 11-29. |
| `offense_3_p_pct_1` | Float64 | Team's three-point field goal percentage in the game, on a 0 to 100 scale. |
| `offense_3_pa_pct` | Float64 | Percentage of the team's field goal attempts in the game that were three-pointers, on a 0 to 100 scale. |
| `defense_eff` | Float64 | Points the team allowed per 100 possessions in the game; lower is better. |
| `defense_eff_1` | Int64 | Rank KenPom prints beside the defensive efficiency (`defense_eff`). |
| `defense_e_fg_pct` | Float64 | Opponent's effective field goal percentage in the game, counting made threes as 1.5 field goals, on a 0 to 100 scale. |
| `defense_to_pct` | Float64 | Percentage of the opponent's possessions in the game that ended in a turnover, on a 0 to 100 scale. |
| `defense_or_pct` | Float64 | Opponent's offensive rebounding percentage in the game, the share of its available offensive rebounds it grabbed, on a 0 to 100 scale. |
| `defense_ftr` | Float64 | Opponent's free throw rate in the game, as free throw attempts per 100 field goal attempts. |
| `defense_2_p_pct` | String | Opponent's two-point field goals made and attempted in the game, as made-attempted text such as 18-43. |
| `defense_2_p_pct_1` | Float64 | Opponent's two-point field goal percentage in the game, on a 0 to 100 scale. |
| `defense_3_p_pct` | String | Opponent three-pointers made and attempted in the game, as made-attempted text such as 3-14, not a percentage. |
| `defense_3_p_pct_1` | Float64 | Opponent three-point percentage in the game, on a 0 to 100 scale; lower means better defense. |
| `defense_3_pa_pct` | Float64 | Share of the opponent's field goal attempts in the game that were three-pointers, on a 0 to 100 scale. |

**table_1**

| col_name | type | description |
|---|---|---|
| `column_0` | String | Whose figures the row holds, the team's name or `D-I Avg` for the Division I average. |
| `pct_points_c` | Float64 | Percentage of points scored by centers, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_points_c_rk` | Int64 | National rank of the team's share of points scored by centers, with 1 the largest share; null for `D-I Avg`. |
| `pct_points_pf` | Float64 | Percentage of points scored by power forwards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_points_pf_rk` | Int64 | National rank of the team's share of points scored by power forwards, with 1 the largest share; null for `D-I Avg`. |
| `pct_points_sf` | Float64 | Percentage of points scored by small forwards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_points_sf_rk` | Int64 | National rank of the team's share of points scored by small forwards, with 1 the largest share; null for `D-I Avg`. |
| `pct_points_sg` | Float64 | Percentage of points scored by shooting guards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_points_sg_rk` | Int64 | National rank of the team's share of points scored by shooting guards, with 1 the largest share; null for `D-I Avg`. |
| `pct_points_pg` | Float64 | Percentage of points scored by point guards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_points_pg_rk` | Int64 | National rank of the team's share of points scored by point guards, with 1 the largest share; null for `D-I Avg`. |

**table_2**

| col_name | type | description |
|---|---|---|
| `column_0` | String | Whose figures the row holds, the team's name or `D-I Avg` for the Division I average. |
| `pct_off_rebs_c` | Float64 | Percentage of offensive rebounds grabbed by centers, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_off_rebs_c_rk` | Int64 | National rank of the team's share of offensive rebounds by centers, with 1 the largest share; null for `D-I Avg`. |
| `pct_off_rebs_pf` | Float64 | Percentage of offensive rebounds grabbed by power forwards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_off_rebs_pf_rk` | Int64 | National rank of the team's share of offensive rebounds by power forwards, with 1 the largest share; null for `D-I Avg`. |
| `pct_off_rebs_sf` | Float64 | Percentage of offensive rebounds grabbed by small forwards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_off_rebs_sf_rk` | Int64 | National rank of the team's share of offensive rebounds by small forwards, with 1 the largest share; null for `D-I Avg`. |
| `pct_off_rebs_sg` | Float64 | Percentage of offensive rebounds grabbed by shooting guards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_off_rebs_sg_rk` | Int64 | National rank of the team's share of offensive rebounds by shooting guards, with 1 the largest share; null for `D-I Avg`. |
| `pct_off_rebs_pg` | Float64 | Percentage of offensive rebounds grabbed by point guards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_off_rebs_pg_rk` | Int64 | National rank of the team's share of offensive rebounds by point guards, with 1 the largest share; null for `D-I Avg`. |

**table_3**

| col_name | type | description |
|---|---|---|
| `column_0` | String | Whose figures the row holds, the team's name or `D-I Avg` for the Division I average. |
| `pct_def_rebs_c` | Float64 | Percentage of defensive rebounds grabbed by centers, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_def_rebs_c_rk` | Int64 | National rank of the team's share of defensive rebounds by centers, with 1 the largest share; null for `D-I Avg`. |
| `pct_def_rebs_pf` | Float64 | Percentage of defensive rebounds grabbed by power forwards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_def_rebs_pf_rk` | Int64 | National rank of the team's share of defensive rebounds by power forwards, with 1 the largest share; null for `D-I Avg`. |
| `pct_def_rebs_sf` | Float64 | Percentage of defensive rebounds grabbed by small forwards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_def_rebs_sf_rk` | Int64 | National rank of the team's share of defensive rebounds by small forwards, with 1 the largest share; null for `D-I Avg`. |
| `pct_def_rebs_sg` | Float64 | Percentage of defensive rebounds grabbed by shooting guards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_def_rebs_sg_rk` | Int64 | National rank of the team's share of defensive rebounds by shooting guards, with 1 the largest share; null for `D-I Avg`. |
| `pct_def_rebs_pg` | Float64 | Percentage of defensive rebounds grabbed by point guards, on a 0 to 100 scale, for the group named in `column_0`. |
| `pct_def_rebs_pg_rk` | Int64 | National rank of the team's share of defensive rebounds by point guards, with 1 the largest share; null for `D-I Avg`. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_game_plan-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_game_plan-example}

```python
kenpom_game_plan(team='Duke', year=2025)
```

## kenpom_game_attributes

GET /game_attrs.php - season game leaderboards by attribute (excitement, comebacks, upsets, ...). Port of hoopR kp_game_attrs().

**Endpoint URL:** `GET https://kenpom.com/game_attrs.php`

**Valid URL:** [https://kenpom.com/game_attrs.php?y=2025&s=Excitement](https://kenpom.com/game_attrs.php?y=2025&s=Excitement)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |
| `s` | `attribute` |  |  | `Y` | Attribute slug, one of Excitement, Tension, Dominance, Comeback, MinWP, FanMatch, Upsets, Busts or Window (the page's own links, 2026-12-15); KenPom answers any other slug with the current season's Excitement list. |

### Returns {#kenpom_game_attributes-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 | Rank of the game on the leaderboard for the selected attribute, with 1 at the top. |
| `date` | String | Date in YYYY-MM-DD format. |
| `game` | String | Game. |
| `game_rk` | String | Label text for the game's box score and win probability links, such as box · win prob, not a ranking. |
| `location` | String | Location. |
| `location_rk` | String | Abbreviation of the conference associated with the game, such as SWAC, not a ranking of the location. |
| `value` | Float64 | Numeric or string value field. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_game_attributes-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_game_attributes-example}

```python
kenpom_game_attributes(year=2025, attribute='Excitement')
```
