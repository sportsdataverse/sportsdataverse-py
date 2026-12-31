---
title: "Men's college basketball — KenPom (kenpom.com, subscription) — Team"
sidebar_label: "Team"
sidebar_position: 3
description: "Men's college basketball — KenPom (kenpom.com, subscription) — Team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Men's college basketball — KenPom (kenpom.com, subscription) — Team

**See also** (this API family):

- [hoopR](https://hoopR.sportsdataverse.org) — R sister package; this is the port of its kp_* family
- [KenPom](https://kenpom.com) — data origin (subscription required)

## kenpom_team_stats

GET /teamstats.php - team shooting and style splits; side='o' for offense, 'd' for defense. Port of hoopR kp_teamstats().

**Endpoint URL:** `GET https://kenpom.com/teamstats.php`

**Valid URL:** [https://kenpom.com/teamstats.php?y=2025&od=o](https://kenpom.com/teamstats.php?y=2025&od=o)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |
| `od` | `side` |  |  | `Y` | Side of the ball: 'o' (offense, hoopR's default) or 'd' (defense). |

### Returns {#kenpom_team_stats-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `3_p_pct` | String | Three-point field goal percentage (0-100) for the offense or defense selected by `side`. |
| `3_p_pct_rk` | String | Team's rank in three-point field goal percentage (`3_p_pct`) for the side selected by `side`. |
| `2_p_pct` | String | Two-point field goal percentage (0-100) for the offense or defense selected by `side`. |
| `2_p_pct_rk` | String | Team's rank in two-point field goal percentage (`2_p_pct`) for the side selected by `side`. |
| `ft_pct` | String | Free throw percentage (0-1). |
| `ft_pct_rk` | String | Ft pct rk. |
| `blk_pct` | String | Blocks percentage (0-1 decimal). |
| `blk_pct_rk` | String | Blk pct rk. |
| `stl_pct` | String | Steals percentage (0-1 decimal). |
| `stl_pct_rk` | String | Stl pct rk. |
| `nst_pct` | String | Non-steal turnover percentage, on a 0 to 100 scale, as text, for the side selected by `side`. |
| `nst_pct_rk` | String | Team's rank in non-steal turnover percentage (`nst_pct`) for the side selected by `side`. |
| `2_p_dist` | String | Average distance of two-point shots, in feet, for the offense or defense selected by `side`. |
| `2_p_dist_rk` | String | Team's rank in average two-point shot distance (`2_p_dist`) for the side selected by `side`. |
| `a_pct` | String | A percentage (0-1 decimal). |
| `a_pct_rk` | String | A pct rk. |
| `3_pa_pct` | String | Percentage of field goal attempts that are three-pointers (0-100) for the offense or defense selected by `side`. |
| `3_pa_pct_rk` | String | Team's rank in the share of field goal attempts that are three-pointers (`3_pa_pct`) for the side selected by `side`. |
| `adj_oe` | String | Adjusted offensive efficiency. |
| `adj_oe_rk` | String | Adj oe rk. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_team_stats-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_team_stats-example}

```python
kenpom_team_stats(year=2025, side='o')
```

## kenpom_team

GET /team.php - a team's full season page. Returns EVERY table on it, so one call covers hoopR's kp_team_schedule(), kp_team_players() and kp_team_lineups(), which each fetch this same page separately -- plus kp_team_depth_chart(), recovered under a "depth_chart" key from an embedded script tag rather than a table (KenPom dropped the static depth-chart table; see kp_team_depth_chart()'s R source).

**Endpoint URL:** `GET https://kenpom.com/team.php`

**Valid URL:** [https://kenpom.com/team.php?team=Duke&y=2025](https://kenpom.com/team.php?team=Duke&y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team` | `team` |  | `Y` |  | KenPom team name, spelled as the site does (e.g. 'Duke', 'Michigan St.'). |
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. Lineup tables begin at 2011. |

### Returns {#kenpom_team-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**report_table**

| col_name | type | description |
|---|---|---|
| `category` | String | Category label. |
| `offense` | String |  |
| `defense` | String |  |
| `d_i_avg` | Float64 | Division I average for the statistic named in `category`, in that statistic's own units, for comparison with the team's `offense` and `defense` values. |

**schedule_table**

| col_name | type | description |
|---|---|---|
| `0` | String | Date of the game as weekday, month and day without a year, such as `Mon Nov 4`. |
| `1` | Int64 | KenPom national rank of the team whose page this is, listed for each game, where 1 is best. |
| `2` | Int64 | KenPom national rank of the opponent, where 1 is best. |
| `3` | String | Name of the opposing school. |
| `4` | String | Game result for the team, W or L followed by the final score with the winner's points first, such as `L, 77-72`. |
| `5` | Int64 | Pace of the game, in possessions. |
| `6` | String | Overtime marker for the game, such as `OT` or `2OT`; null when the game ended in regulation. |
| `7` | String | Where the game was played from the team's perspective: `Home`, `Away` or `Neutral`. |
| `8` | String | Team's overall win-loss record after the game, wins first, such as `2-1`. |
| `9` | String | Team's conference win-loss record after a conference game, wins first; null for other games. |
| `10` | String | Unlabeled last column. The page fills it with an image for the toughest games, which reads as null, so it holds text only on a heading row that spans the table. |

**player_table**

| col_name | type | description |
|---|---|---|
| `jersey` | String | Jersey number worn by the player. |
| `column_0_rk` | String | Player name, sometimes followed by `National Rank` label text, or a usage-group heading such as Go-to guys (>28% of possessions used). |
| `ht` | String | Listed height. |
| `wt` | Int64 | Listed weight (lbs). |
| `yr` | String | Yr. |
| `g` | Int64 | Games played. |
| `s` | Int64 | S. |
| `pct_min` | Float64 | Percentage of the team's minutes played by the player (0-100); null on usage-group heading rows. The national rank, when shown, is run on after the first decimal digit. |
| `o_rtg` | Float64 | O rtg. |
| `pct_poss` | Float64 | Percentage of team possessions the player used while on the court (0-100), the basis for the usage-group headings; null on heading rows. The national rank, when shown, is run on after the first decimal digit. |
| `pct_shots` | Float64 | Percentage of the team's shots the player took while on the court (0-100); null on usage-group heading rows. The national rank, when shown, is run on after the first decimal digit. |
| `e_fg_pct` | Float64 | E field goals percentage (0-1 decimal). |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `or_pct` | Float64 | Or percentage (0-1 decimal). |
| `dr_pct` | Float64 | Dr percentage (0-1 decimal). |
| `a_rate` | Float64 | A rate. |
| `to_rate` | Float64 | To rate. |
| `blk_pct` | Float64 | Blocks percentage (0-1 decimal). |
| `stl_pct` | Float64 | Steals percentage (0-1 decimal). |
| `fc_40` | Float64 | Fouls committed by the player per 40 minutes; null on usage-group heading rows. |
| `fd_40` | Float64 | Fouls drawn by the player per 40 minutes; null on usage-group heading rows. The national rank, when shown, is run on after the first decimal digit. |
| `ft_rate` | Float64 | Ft rate. |
| `ftm_a` | String | Free throws made and attempted, written as made-attempted, such as 179-213; null on usage-group heading rows. |
| `pct` | Float64 | Win percentage. |
| `2_pm_a` | String | Two-point field goals made and attempted, written as made-attempted, such as 187-362; null on usage-group heading rows. |
| `pct_1` | Float64 | Two-point field goal percentage (0-1 decimal), makes divided by attempts from `2_pm_a`; null on usage-group heading rows. The rank, when shown, is run on after the third decimal digit. |
| `3_pm_a` | String | Three-point field goals made and attempted, written as made-attempted, such as 52-135; null on usage-group heading rows. |
| `pct_2` | Float64 | Three-point field goal percentage (0-1 decimal), makes divided by attempts from `3_pm_a`; null on usage-group heading rows. The rank, when shown, is run on after the third decimal digit. |

**depth_chart**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `pct_pg` | Float64 | Percentage of the team's point guard playing time that went to the player, from 0 to 100. |
| `pct_sg` | Float64 | Percentage of the team's shooting guard playing time that went to the player, from 0 to 100. |
| `pct_sf` | Float64 | Percentage of the team's small forward playing time that went to the player, from 0 to 100. |
| `pct_pf` | Float64 | Percentage of the team's power forward playing time that went to the player, from 0 to 100. |
| `pct_c` | Float64 | Percentage of the team's center playing time that went to the player, from 0 to 100. |
| `name` | String | Display name. |
| `number` | String | Number. |
| `pct_poss` | Float64 | Percentage of the team's possessions the player used while on the court, on a 0 to 100 scale. |
| `fta` | Int64 | Free throw attempts. |
| `fg2_a` | Int64 | Two-point field goal attempts. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `height` | String | Player height (string e.g. '6-2' or inches). |
| `weight` | Int64 | Player weight in pounds. |
| `year` | String | 4-digit year. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_team-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_team-example}

```python
kenpom_team(team='Duke', year=2025)
```

## kenpom_team_players_expanded

GET /player-expanded.php - a team's expanded per-player table plus the minutes matrix. Covers hoopR's kp_team_player_stats() and kp_minutes_matrix() in one fetch.

**Endpoint URL:** `GET https://kenpom.com/player-expanded.php`

**Valid URL:** [https://kenpom.com/player-expanded.php?team=Duke&y=2025](https://kenpom.com/player-expanded.php?team=Duke&y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team` | `team` |  | `Y` |  | KenPom team name, spelled as the site does. |
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. Starts ('S') are available from 2014. |

### Returns {#kenpom_team_players_expanded-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**player_table**

| col_name | type | description |
|---|---|---|
| `jersey` | String | Jersey number worn by the player. |
| `column_0_rk` | String | Player name followed by national rank label text, or a usage-tier heading on divider rows, such as Go-to guys (>28% of possessions used). |
| `ht` | String | Listed height. |
| `wt` | Int64 | Listed weight (lbs). |
| `yr` | String | Yr. |
| `g` | Int64 | Games played. |
| `pct_min` | Float64 | Percentage of the team's available minutes the player was on the court (0-100). |
| `o_rtg` | String | O rtg. |
| `pct_poss` | String | Percentage of team possessions the player used while on the court (0-100), followed by national rank when shown. |
| `pct_shots` | String | Percentage of the team's shots the player took while on the court (0-100), followed by national rank when shown. |
| `e_fg_pct` | String | E field goals percentage (0-1 decimal). |
| `ts_pct` | String | True shooting percentage (0-1). |
| `or_pct` | Float64 | Or percentage (0-1 decimal). |
| `dr_pct` | String | Dr percentage (0-1 decimal). |
| `a_rate` | String | A rate. |
| `to_rate` | Float64 | To rate. |
| `blk_pct` | String | Blocks percentage (0-1 decimal). |
| `stl_pct` | String | Steals percentage (0-1 decimal). |
| `fc_40` | Float64 | Fouls committed by the player per 40 minutes. |
| `fd_40` | String | Fouls drawn by the player per 40 minutes, followed by national rank when shown. |
| `ft_rate` | String | Ft rate. |
| `ftm_a` | String | Free throws made and attempted, as made-attempted text such as 179-213. |
| `pct` | String | Win percentage. |
| `2_pm_a` | String | Two-point field goals made and attempted, as made-attempted text such as 187-362. |
| `pct_1` | Float64 | Two-point field goal percentage (0-1 decimal), from the makes and attempts in `2_pm_a`. |
| `3_pm_a` | String | Three-point field goals made and attempted, as made-attempted text such as 52-135. |
| `pct_2` | String | Three-point field goal percentage (0-1 decimal), from the makes and attempts in `3_pm_a`, followed by national rank when shown. |

**player_table_2**

| col_name | type | description |
|---|---|---|
| `jersey` | String | Jersey number worn by the player. |
| `column_0_rk` | String | Row label holding either a usage-tier heading, such as Go-to guys (>28% of possessions used), or a player's name with trailing rank text. |
| `ht` | String | Listed height. |
| `wt` | Int64 | Listed weight (lbs). |
| `yr` | String | Yr. |
| `g` | Int64 | Games played. |
| `pct_min` | String | Percentage of the team's minutes the player was on the floor (0-100), stored as text with a rank after the value when one is listed. |
| `o_rtg` | String | O rtg. |
| `pct_poss` | String | Percentage of the team's possessions the player used while on the court (0-100), stored as text with a rank after the value when one is listed. |
| `pct_shots` | String | Percentage of the team's shots the player took while on the court (0-100), stored as text with a rank after the value when one is listed. |
| `e_fg_pct` | String | E field goals percentage (0-1 decimal). |
| `ts_pct` | String | True shooting percentage (0-1). |
| `or_pct` | Float64 | Or percentage (0-1 decimal). |
| `dr_pct` | String | Dr percentage (0-1 decimal). |
| `a_rate` | String | A rate. |
| `to_rate` | Float64 | To rate. |
| `blk_pct` | String | Blocks percentage (0-1 decimal). |
| `stl_pct` | String | Steals percentage (0-1 decimal). |
| `fc_40` | Float64 | Fouls committed by the player per 40 minutes. |
| `fd_40` | String | Fouls drawn by the player per 40 minutes, stored as text with a rank after the value when one is listed. |
| `ft_rate` | String | Ft rate. |
| `ftm_a` | String | Free throws made and attempted, as made-attempted text such as 104-121. |
| `pct` | String | Win percentage. |
| `2_pm_a` | String | Two-point field goals made and attempted, as made-attempted text such as 110-192. |
| `pct_1` | String | Two-point field goal percentage (0-1 decimal), stored as text with a rank after the value when one is listed. |
| `3_pm_a` | String | Three-point field goals made and attempted, as made-attempted text such as 33-75. |
| `pct_2` | String | Three-point field goal percentage (0-1 decimal), stored as text with a rank after the value when one is listed. |

**minutes_table**

| col_name | type | description |
|---|---|---|
| `column_0` | String | Date of the game as weekday, month and day without the year, such as `Mon Nov 4`. |
| `column_0_rk` | Int64 | KenPom ranking of the opponent in the game, where 1 is the best. |
| `column_0_rk_rk` | String | Name of the opposing team in the game, such as `Kentucky`. |
| `column_0_rk_rk_rk` | String | Game result for the team as W or L followed by the final score with the winning score first, such as `L, 77-72`. |
| `caleb_foster` | Int64 | Minutes Caleb Foster played in the game. |
| `darren_harris` | Int64 | Minutes Darren Harris played in the game. |
| `isaiah_evans` | Int64 | Minutes Isaiah Evans played in the game. |
| `mason_gillis` | Int64 | Minutes Mason Gillis played in the game. |
| `sion_james` | Int64 | Minutes Sion James played in the game. |
| `tyrese_proctor` | Int64 | Minutes Tyrese Proctor played in the game. |
| `kon_knueppel` | Int64 | Minutes Kon Knueppel played in the game. |
| `cooper_flagg` | Int64 | Minutes Cooper Flagg played in the game. |
| `maliq_brown` | Int64 | Minutes Maliq Brown played in the game. |
| `patrick_ngongba` | Float64 |  |
| `khaman_maluach` | Int64 | Minutes Khaman Maluach played in the game. |
| `starting_lineup_number` | Int64 | Number KenPom gives the starting lineup the team used in the game. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_team_players_expanded-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_team_players_expanded-example}

```python
kenpom_team_players_expanded(team='Duke', year=2025)
```

## kenpom_team_history

GET /history.php?t= - a program's season-by-season history. Port of hoopR kp_team_history().

**Endpoint URL:** `GET https://kenpom.com/history.php`

**Valid URL:** [https://kenpom.com/history.php?t=Duke](https://kenpom.com/history.php?t=Duke)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `t` | `team` |  | `Y` |  | KenPom team name, spelled as the site does. |

### Returns {#kenpom_team_history-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**player_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 | Season the row covers, as a four-digit year. |
| `pre_rk` | String |  |
| `coach` | String | Coach. |
| `conf` | String | character. |
| `w_l` | String | W l. |
| `adj_t` | Float64 | Adj t. |
| `adj_o` | Float64 | Adj o. |
| `adj_d` | Float64 | Adj d. |
| `offense_e_fg_pct` | Float64 | Team's effective field goal percentage (0 to 100), with its rank run on after the first decimal digit. |
| `offense_to_pct` | Float64 | Percentage of the team's possessions ending in a turnover (0 to 100), with its rank run on after the first decimal digit. |
| `offense_or_pct` | Float64 | Percentage of available offensive rebounds the team grabbed (0 to 100), with its rank run on after the first decimal digit. |
| `offense_ftr` | Float64 | Team's free throw attempts per 100 field goal attempts, with its rank run on after the first decimal digit. |
| `offense_2_p_pct` | Float64 | Team's two-point field goal percentage (0 to 100), with its rank run on after the first decimal digit. |
| `offense_3_p_pct` | Float64 | Team's three-point field goal percentage (0 to 100), with its rank run on after the first decimal digit. |
| `offense_ft_pct` | Float64 | Team's free throw percentage (0 to 100), with its rank run on after the first decimal digit. |
| `offense_3_pa_pct` | Float64 | Percentage of the team's field goal attempts that were three-pointers (0 to 100), with its rank run on after the first decimal digit. |
| `offense_a_pct` | Float64 | Percentage of the team's made field goals that were assisted (0 to 100), with its rank run on after the first decimal digit. |
| `offense_apl` | Float64 | Average length of the team's offensive possessions in seconds, with its rank run on after the first decimal digit. |
| `offense_2_pad` | Float64 | Average distance of the team's two-point attempts (KenPom's 2PAD, available since the 2021 season). |
| `defense_e_fg_pct` | Float64 | Opponents' effective field goal percentage against the team (0 to 100), with the team's rank run on after the first decimal digit. |
| `defense_to_pct` | Float64 | Percentage of opponents' possessions ending in a turnover (0 to 100), with the team's rank run on after the first decimal digit. |
| `defense_or_pct` | Float64 | Percentage of available offensive rebounds that opponents grabbed (0 to 100), with the team's rank run on after the first decimal digit. |
| `defense_ftr` | Float64 | Opponents' free throw attempts per 100 field goal attempts, with the team's rank run on after the first decimal digit. |
| `defense_2_p_pct` | Float64 | Opponents' two-point field goal percentage against the team (0 to 100), with the team's rank run on after the first decimal digit. |
| `defense_3_p_pct` | Float64 | Opponents' three-point field goal percentage against the team (0 to 100), with the team's rank run on after the first decimal digit. |
| `defense_blk_pct` | Float64 | Percentage of opponents' two-point attempts the team blocked (0 to 100), with the team's rank run on after the first decimal digit. |
| `defense_3_pa_pct` | Float64 | Percentage of opponents' field goal attempts that were three-pointers (0 to 100), with the team's rank run on after the first decimal digit. |
| `defense_a_pct` | Float64 | Percentage of opponents' made field goals that were assisted, on a 0 to 100 scale. The rank is run on after the first decimal digit. |
| `defense_apl` | Float64 | Average length of opponents' possessions, in seconds. The rank is run on after the first decimal digit. |
| `defense_2_pad` | Float64 | Average distance of the opponents' two-point attempts (KenPom's 2PAD, available since the 2021 season). |
| `2_fp_pct` | Float64 | Percentage of the time the team's starters spent in two-foul trouble that season that they were on the court, on a 0 to 100 scale. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_team_history-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_team_history-example}

```python
kenpom_team_history(team='Duke')
```
