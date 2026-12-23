---
title: "Men's college basketball — KenPom (kenpom.com, subscription) — Player"
sidebar_label: "Player"
sidebar_position: 2
description: "Men's college basketball — KenPom (kenpom.com, subscription) — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Men's college basketball — KenPom (kenpom.com, subscription) — Player

**See also** (this API family):

- [hoopR](https://hoopR.sportsdataverse.org) — R sister package; this is the port of its kp_* family
- [KenPom](https://kenpom.com) — data origin (subscription required)

## kenpom_player_stats

GET /playerstats.php - national player leaderboard for one metric. Port of hoopR kp_playerstats().

**Endpoint URL:** `GET https://kenpom.com/playerstats.php`

**Valid URL:** [https://kenpom.com/playerstats.php?y=2025&s=eFG](https://kenpom.com/playerstats.php?y=2025&s=eFG)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. Data begins at 2004. |
| `s` | `metric` |  | `Y` |  | Metric slug as KenPom spells it on the wire - one of ORtg, PctMin, eFG, PctPoss, PctShots, ORPct, DRPct, TORate, ARate, PctBlocks, FTRate, PctStls, TS, FCper40, FDper40, FG2Pct, FG3Pct, FTPct. (hoopR's kp_playerstats() takes the display labels - ORtg, Min, eFG, Poss, Shots, OR, DR, TO, ARate, Blk, FTRate, Stl, TS, FC40, FD40, 2P, 3P, FT - and maps them to these.) |
| `f` | `conf` |  |  | `Y` | Conference filter (KenPom abbreviation, e.g. 'ACC', 'B10'); omit for all of Division I. |
| `c` | `conf_only` |  |  | `Y` | Conference-games-only toggle: 'c' restricts the leaderboard to conference play. |

### Returns {#kenpom_player_stats-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `rk` | Int64 | Rk. |
| `player` | String | Player name. |
| `team` | String | Team-side label or team identifier. |
| `e_fg_pct` | Float64 | E field goals percentage (0-1 decimal). |
| `ht` | String | Listed height. |
| `wt` | Int64 | Listed weight (lbs). |
| `yr` | String | Yr. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_player_stats-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_player_stats-example}

```python
kenpom_player_stats(year=2025, metric='eFG')
```

## kenpom_player_career

GET /player.php - one player's career page (season-by-season stats and game log). Port of hoopR kp_player_career().

**Endpoint URL:** `GET https://kenpom.com/player.php`

**Valid URL:** [https://kenpom.com/player.php?p=51234](https://kenpom.com/player.php?p=51234)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `p` | `player_id` |  | `Y` |  | KenPom player id - the `p=` value on a player-page URL. |

### Returns {#kenpom_player_career-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**player_table**

| col_name | type | description |
|---|---|---|
| `column_0` | String | Season year run together with the player's listed position or positions, such as 2025SF·PF; null on split rows such as conference-only. |
| `column_0_rk` | String | Row label text, holding either the team name with surrounding rank and tournament text for a season row or the split name, such as vs. Tier A+B*. |
| `ht` | String | Listed height. |
| `wt` | Float64 | Listed weight (lbs). |
| `yr` | String | Yr. |
| `g` | Int64 | Games played. |
| `pct_min` | Float64 | Percentage of available team minutes the player was on the court (0-100). |
| `o_rtg` | Float64 | O rtg. |
| `pct_poss` | Float64 | Percentage of team possessions the player used while on the court (0-100). |
| `pct_shots` | Float64 | Percentage of the team's shots the player took while on the court (0-100). |
| `e_fg_pct` | Float64 | E field goals percentage (0-1 decimal). |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `or_pct` | Float64 | Or percentage (0-1 decimal). |
| `dr_pct` | Float64 | Dr percentage (0-1 decimal). |
| `a_rate` | Float64 | A rate. |
| `to_rate` | Float64 | To rate. |
| `blk_pct` | Float64 | Blocks percentage (0-1 decimal). |
| `stl_pct` | Float64 | Steals percentage (0-1 decimal). |
| `fc_40` | Float64 | Fouls committed per 40 minutes. |
| `fd_40` | Float64 | Fouls drawn per 40 minutes. |
| `ft_rate` | Float64 | Ft rate. |
| `ftm_a` | String | Free throws made and attempted, as made-attempted text such as 30-40. |
| `pct` | Float64 | Win percentage. |
| `2_pm_a` | String | Two-point field goals made and attempted, as made-attempted text such as 32-61. |
| `pct_1` | Float64 | Two-point field goal percentage (0-1 decimal), from the makes and attempts in `2_pm_a`. |
| `3_pm_a` | String | Three-point field goals made and attempted, as made-attempted text such as 20-66. |
| `pct_2` | Float64 | Three-point field goal percentage (0-1 decimal), from the makes and attempts in `3_pm_a`. |

**schedule_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Float64 |  |
| `column_0_rk` | String | Date of the game as abbreviated month and day without the year, such as Mar 13. |
| `column_0_rk_rk` | Float64 | KenPom ranking of the opponent, where a lower number is a better team. |
| `opponent` | String | Opponent. |
| `result` | String | Result. |
| `result_rk` | Float64 | Overtime marker for the game, with `OT` for one overtime and `2OT` for two; null when the game ended in regulation. |
| `site` | String | Where the game was played from the player's team's perspective: `Home`, `Away` or `Neutral`. |
| `site_rk` | String | Conference label for the game, with a `-T` suffix for conference tournament games, such as SEC-T. |
| `site_rk_rk` | Float64 | Reads `MVP` when the player was the MVP of the game, and is null otherwise. |
| `st` | Float64 | Bullet mark (•) when the player started the game, null when he did not. |
| `mp` | Float64 | Minutes played. |
| `o_rtg` | Int64 | O rtg. |
| `pct_ps` | Int64 | Percentage of the team's possessions the player used while on the floor, on a 0 to 100 scale. |
| `pts` | Float64 | Points scored. |
| `2_pt` | String | Two-point field goals made and attempted in the game, as made-attempted, such as 1-2. |
| `3_pt` | String | Three-point field goals made and attempted in the game, as made-attempted, such as 2-3. |
| `ft` | String | Free throws made and attempted in the game, as made-attempted, such as 3-4. |
| `or` | Float64 | Or. |
| `dr` | Float64 | Dr. |
| `a` | Float64 | A. |
| `to` | Float64 | To. |
| `blk` | Float64 | Blocks. |
| `stl` | Float64 | Steals. |
| `pf` | Float64 | Personal fouls. |
| `fd_s` | String | Fouls the player drew in the game and, after the hyphen, how many of them were shooting fouls (KenPom's FD-S, e.g. 4-2). |
| `fd_s_rk` | Float64 | Unlabeled cell KenPom leaves blank after FD-S in the game log; always null. |

**schedule_table_3**

| col_name | type | description |
|---|---|---|
| `column_0` | Float64 |  |
| `column_0_rk` | String | Date of the game as abbreviated month and day, without the year, such as Mar 15. |
| `column_0_rk_rk` | Float64 | Opponent's KenPom ranking, where 1 is the best team. |
| `opponent` | String | Opponent. |
| `result` | String | Result. |
| `result_rk` | Float64 | Overtime marker for the game, showing whether it went to one or more overtime periods. |
| `site` | String | Where the game was played from the player's team's perspective: `Home`, `Away` or `Semi-Home`. |
| `site_rk` | String | Conference label for the game, with a `-T` suffix for conference tournament games, such as BE-T. |
| `site_rk_rk` | String | Shows `MVP` when the player was named the game's most valuable player, and null otherwise. |
| `st` | String | Bullet mark (•) when the player started the game, and null when he did not. |
| `mp` | Float64 | Minutes played. |
| `o_rtg` | Int64 | O rtg. |
| `pct_ps` | Int64 | Percentage of the team's possessions the player used while on the court, on a 0 to 100 scale. |
| `pts` | Float64 | Points scored. |
| `2_pt` | String | Two-point field goals made and attempted in the game, as made-attempted, such as 2-4. |
| `3_pt` | String | Three-point field goals made and attempted in the game, as made-attempted, such as 5-7. |
| `ft` | String | Free throws made and attempted in the game, as made-attempted, such as 1-2. |
| `or` | Float64 | Or. |
| `dr` | Float64 | Dr. |
| `a` | Float64 | A. |
| `to` | Float64 | To. |
| `blk` | Float64 | Blocks. |
| `stl` | Float64 | Steals. |
| `pf` | Float64 | Personal fouls. |
| `fd_s` | String | Fouls the player drew in the game and, after the hyphen, how many of them were shooting fouls (KenPom's FD-S, e.g. 4-2). |
| `fd_s_rk` | Float64 | Unlabeled cell KenPom leaves blank after FD-S in the game log; always null. |

**schedule_table_4**

| col_name | type | description |
|---|---|---|
| `column_0` | Float64 |  |
| `column_0_rk` | String | Date the game was played, as abbreviated month and day without the year, such as Mar 8. |
| `column_0_rk_rk` | Float64 | Opponent's KenPom national ranking, where 1 is the best team. |
| `opponent` | String | Opponent. |
| `result` | String | Result. |
| `result_rk` | Float64 | Overtime label for the game, showing that it went to overtime and how many overtimes were played if more than one. |
| `site` | String | Where the game was played from the player's team's side: Home, Away or Neutral. |
| `site_rk` | String | Conference label for the game, with a `-T` suffix when it was a conference tournament game, such as P12-T. |
| `site_rk_rk` | String | Reads MVP when the player was KenPom's most valuable player of the game, and is null otherwise. |
| `st` | String | Bullet mark (•) when the player started the game, null when he did not. |
| `mp` | Float64 | Minutes played. |
| `o_rtg` | Float64 | O rtg. |
| `pct_ps` | Float64 | Percentage of the team's possessions the player used while on the court, on a 0 to 100 scale. |
| `pts` | Float64 | Points scored. |
| `2_pt` | String | Two-point field goals made and attempted in the game, as made-attempted, such as 5-10. |
| `3_pt` | String | Three-point field goals made and attempted in the game, as made-attempted, such as 1-3. |
| `ft` | String | Free throws made and attempted in the game, as made-attempted, such as 7-8. |
| `or` | Float64 | Or. |
| `dr` | Float64 | Dr. |
| `a` | Float64 | A. |
| `to` | Float64 | To. |
| `blk` | Float64 | Blocks. |
| `stl` | Float64 | Steals. |
| `pf` | Float64 | Personal fouls. |
| `fd_s` | String | Fouls the player drew in the game and, after the hyphen, how many of them were shooting fouls (KenPom's FD-S, e.g. 4-2). |
| `fd_s_rk` | Float64 | Unlabeled cell KenPom leaves blank after FD-S in the game log; always null. |

**schedule_table_5**

| col_name | type | description |
|---|---|---|
| `column_0` | Float64 |  |
| `column_0_rk` | String | Date of the game as abbreviated month and day without the year, such as Mar 9. |
| `column_0_rk_rk` | Float64 | Opponent's KenPom ranking, where 1 is the best team. |
| `opponent` | String | Opponent. |
| `result` | String | Result. |
| `result_rk` | String | Overtime marker for the game, such as OT for one overtime or 2OT for two. |
| `site` | String | Where the game was played from the player's team's perspective: Home, Away or Neutral. |
| `site_rk` | String | Conference label for the game, such as P12, with a -T suffix for a conference tournament game. |
| `site_rk_rk` | Float64 | Reads MVP when the player was named the most valuable player of the game, otherwise null. |
| `st` | String | Bullet mark (•) when the player started the game, null when he did not. |
| `mp` | Float64 | Minutes played. |
| `o_rtg` | Float64 | O rtg. |
| `pct_ps` | Float64 | Percentage of the team's possessions the player used while on the court, on a 0 to 100 scale. |
| `pts` | Float64 | Points scored. |
| `2_pt` | String | Two-point field goals made and attempted in the game, written made-attempted, such as 5-7. |
| `3_pt` | String | Three-point field goals made and attempted in the game, written made-attempted, such as 1-3. |
| `ft` | String | Free throws made and attempted in the game, written made-attempted, such as 4-5. |
| `or` | Float64 | Or. |
| `dr` | Float64 | Dr. |
| `a` | Float64 | A. |
| `to` | Float64 | To. |
| `blk` | Float64 | Blocks. |
| `stl` | Float64 | Steals. |
| `pf` | Float64 | Personal fouls. |
| `fd_s` | String | Fouls the player drew in the game and, after the hyphen, how many of them were shooting fouls (KenPom's FD-S, e.g. 4-2). |
| `fd_s_rk` | Float64 | Unlabeled cell KenPom leaves blank after FD-S in the game log; always null. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_player_career-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_player_career-example}

```python
kenpom_player_career(player_id=51234)
```
