---
title: "NBA — additional Python functions — Analytics: nba_player–nba_pregame"
sidebar_label: "Analytics: nba_player–nba_pregame"
sidebar_position: 25
description: "NBA — additional Python functions — Analytics: nba_player–nba_pregame — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Analytics: nba_player–nba_pregame

### nba_player_season_ranks {#nba_player_season_ranks}

`nba_player_season_ranks(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

NBA player leaderboards: per-game, per-36 and shooting rates ranked over a minutes minimum.

One row per player over every regular-season game (All-Star weekend and the NBA Cup final are left out),
from ESPN's player box. A player is `qualified` with a quarter of the 48 minutes a game of a
full team-season to date (`min_minutes`: 984 minutes in a finished 82-game season). Only
qualified players are ranked, and each rate also needs its own sample: the games, minutes or attempts at
which it is half signal on odd / even games. `fg3_pct` never reaches that within a season, so it
is given without a rank.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (2026 is 2025-26). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, athlete_id)` (the ESPN id): `team_id` (the last game's team), `games`, `minutes`, `min_minutes`, `qualified`, then per game (`_pg`) minutes, points, rebounds, assists, steals, blocks, turnovers and threes made, the same per 36 minutes (`_per36`), `fg_pct` / `fg3_pct` / `ft_pct` / `efg_pct` / `ts_pct` as fractions and `usg_pct` in percent, each with `_n` (its games, minutes or attempts), `_rank` (1 is best; fewest for turnovers) and `_pct`. A season without a release returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `athlete_id` | Int64 | ESPN athlete id of the player, the join key to the player box score. |
| `team_id` | Int64 | ESPN team id of the player's last game of the season (a traded player has one row). |
| `games` | Int64 | Games played (the pros' regular season, every college game). |
| `minutes` | Float64 | Minutes played in those games. |
| `min_minutes` | Float64 | Minutes a player needs to be ranked: 0.25 x the minutes of a game without overtime (48 NBA, 40 elsewhere) x the typical team's games so far. |
| `qualified` | Boolean | True when minutes reach min_minutes; no other player has a rank. |
| `min_pg` | Float64 | Minutes per game played. |
| `min_pg_n` | Int64 | Games behind min_pg. |
| `min_pg_rank` | Float64 | Rank of min_pg in the league-season (1 best, average ties) among qualified players whose min_pg_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `min_pg_pct` | Float64 | Percentile of min_pg among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `pts_pg` | Float64 | Points per game played. |
| `pts_pg_n` | Int64 | Games behind pts_pg. |
| `pts_pg_rank` | Float64 | Rank of pts_pg in the league-season (1 best, average ties) among qualified players whose pts_pg_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `pts_pg_pct` | Float64 | Percentile of pts_pg among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `reb_pg` | Float64 | Rebounds per game played. |
| `reb_pg_n` | Int64 | Games behind reb_pg. |
| `reb_pg_rank` | Float64 | Rank of reb_pg in the league-season (1 best, average ties) among qualified players whose reb_pg_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `reb_pg_pct` | Float64 | Percentile of reb_pg among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `ast_pg` | Float64 | Assists per game played. |
| `ast_pg_n` | Int64 | Games behind ast_pg. |
| `ast_pg_rank` | Float64 | Rank of ast_pg in the league-season (1 best, average ties) among qualified players whose ast_pg_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `ast_pg_pct` | Float64 | Percentile of ast_pg among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `stl_pg` | Float64 | Steals per game played. |
| `stl_pg_n` | Int64 | Games behind stl_pg. |
| `stl_pg_rank` | Float64 | Rank of stl_pg in the league-season (1 best, average ties) among qualified players whose stl_pg_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `stl_pg_pct` | Float64 | Percentile of stl_pg among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `blk_pg` | Float64 | Blocks per game played. |
| `blk_pg_n` | Int64 | Games behind blk_pg. |
| `blk_pg_rank` | Float64 | Rank of blk_pg in the league-season (1 best, average ties) among qualified players whose blk_pg_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `blk_pg_pct` | Float64 | Percentile of blk_pg among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `tov_pg` | Float64 | Turnovers per game played. |
| `tov_pg_n` | Int64 | Games behind tov_pg. |
| `tov_pg_rank` | Float64 | Rank of tov_pg in the league-season (fewest first, average ties) among qualified players whose tov_pg_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `tov_pg_pct` | Float64 | Percentile of tov_pg among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `fg3m_pg` | Float64 | Three-pointers made per game played. |
| `fg3m_pg_n` | Int64 | Games behind fg3m_pg. |
| `fg3m_pg_rank` | Float64 | Rank of fg3m_pg in the league-season (1 best, average ties) among qualified players whose fg3m_pg_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `fg3m_pg_pct` | Float64 | Percentile of fg3m_pg among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `pts_per36` | Float64 | Points per 36 minutes. |
| `pts_per36_n` | Int64 | Minutes behind pts_per36. |
| `pts_per36_rank` | Float64 | Rank of pts_per36 in the league-season (1 best, average ties) among qualified players whose pts_per36_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `pts_per36_pct` | Float64 | Percentile of pts_per36 among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `reb_per36` | Float64 | Rebounds per 36 minutes. |
| `reb_per36_n` | Int64 | Minutes behind reb_per36. |
| `reb_per36_rank` | Float64 | Rank of reb_per36 in the league-season (1 best, average ties) among qualified players whose reb_per36_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `reb_per36_pct` | Float64 | Percentile of reb_per36 among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `ast_per36` | Float64 | Assists per 36 minutes. |
| `ast_per36_n` | Int64 | Minutes behind ast_per36. |
| `ast_per36_rank` | Float64 | Rank of ast_per36 in the league-season (1 best, average ties) among qualified players whose ast_per36_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `ast_per36_pct` | Float64 | Percentile of ast_per36 among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `stl_per36` | Float64 | Steals per 36 minutes. |
| `stl_per36_n` | Int64 | Minutes behind stl_per36. |
| `stl_per36_rank` | Float64 | Rank of stl_per36 in the league-season (1 best, average ties) among qualified players whose stl_per36_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `stl_per36_pct` | Float64 | Percentile of stl_per36 among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `blk_per36` | Float64 | Blocks per 36 minutes. |
| `blk_per36_n` | Int64 | Minutes behind blk_per36. |
| `blk_per36_rank` | Float64 | Rank of blk_per36 in the league-season (1 best, average ties) among qualified players whose blk_per36_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `blk_per36_pct` | Float64 | Percentile of blk_per36 among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `tov_per36` | Float64 | Turnovers per 36 minutes. |
| `tov_per36_n` | Int64 | Minutes behind tov_per36. |
| `tov_per36_rank` | Float64 | Rank of tov_per36 in the league-season (fewest first, average ties) among qualified players whose tov_per36_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `tov_per36_pct` | Float64 | Percentile of tov_per36 among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `fg3m_per36` | Float64 | Three-pointers made per 36 minutes. |
| `fg3m_per36_n` | Int64 | Minutes behind fg3m_per36. |
| `fg3m_per36_rank` | Float64 | Rank of fg3m_per36 in the league-season (1 best, average ties) among qualified players whose fg3m_per36_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `fg3m_per36_pct` | Float64 | Percentile of fg3m_per36 among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `fg_pct` | Float64 | Field goal percentage as a fraction: FGM / FGA. |
| `fg_pct_n` | Int64 | Field goal attempts behind fg_pct. |
| `fg_pct_rank` | Float64 | Rank of fg_pct in the league-season (1 best, average ties) among qualified players whose fg_pct_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `fg_pct_pct` | Float64 | Percentile of fg_pct among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `fg3_pct` | Float64 | Three-point percentage as a fraction: 3PM / 3PA. |
| `fg3_pct_n` | Int64 | Three-point attempts behind fg3_pct. |
| `fg3_pct_rank` | Float64 | Always null: three-point percentage is mostly noise over one season, so it is not ranked. |
| `fg3_pct_pct` | Float64 | Always null, as fg3_pct_rank. |
| `ft_pct` | Float64 | Free throw percentage as a fraction: FTM / FTA. |
| `ft_pct_n` | Int64 | Free throw attempts behind ft_pct. |
| `ft_pct_rank` | Float64 | Rank of ft_pct in the league-season (1 best, average ties) among qualified players whose ft_pct_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `ft_pct_pct` | Float64 | Percentile of ft_pct among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `efg_pct` | Float64 | Effective field goal percentage as a fraction: (FGM + 0.5 x 3PM) / FGA. |
| `efg_pct_n` | Int64 | Field goal attempts behind efg_pct. |
| `efg_pct_rank` | Float64 | Rank of efg_pct in the league-season (1 best, average ties) among qualified players whose efg_pct_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `efg_pct_pct` | Float64 | Percentile of efg_pct among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `ts_pct` | Float64 | True shooting percentage as a fraction: points / (2 x (FGA + 0.44 x FTA)). |
| `ts_pct_n` | Int64 | True shooting attempts (FGA + 0.44 x FTA) behind ts_pct. |
| `ts_pct_rank` | Float64 | Rank of ts_pct in the league-season (1 best, average ties) among qualified players whose ts_pct_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `ts_pct_pct` | Float64 | Percentile of ts_pct among the ranked players, 100 (n + 1 - rank) / (n + 1). |
| `usg_pct` | Float64 | Season usage in percent: 100 x sum(uses) / sum(minutes x team uses / (team minutes / 5)), uses = FGA + 0.44 FTA + TOV. |
| `usg_pct_n` | Int64 | Minutes of the games with a usage behind usg_pct. |
| `usg_pct_rank` | Float64 | Rank of usg_pct in the league-season (1 best, average ties) among qualified players whose usg_pct_n reaches its gate (split-half r = 0.5); null otherwise or with fewer than 10 ranked. |
| `usg_pct_pct` | Float64 | Percentile of usg_pct among the ranked players, 100 (n + 1 - rank) / (n + 1). |

**Example**

```python
from sportsdataverse.nba.nba_player_box_expected import nba_player_season_ranks
ranks = nba_player_season_ranks(2026)
ranks.sort("pts_pg_rank").select("athlete_id", "games", "pts_pg", "pts_pg_rank").head(10)
```

### nba_player_shot_zones {#nba_player_shot_zones}

`nba_player_shot_zones(seasons: 'int | list[int]', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Season shot profile by zone per player: rim / mid / corner 3 / above-the-break 3.

One row per player, team and season over the regular season (a traded player has a row per
team). Zones and the unlocated attempts are as in the module docstring.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, team_id, player_id)` (stats.nba.com ids, Int64) with `player_name`, `games`, `fga`, `fgm`, `unlocated_fga` and, for each zone `z` (`rim`, `mid`, `corner_3`, `above_break_3`), `{z}_fga`, `{z}_fgm`, `{z}_ast` (assisted makes), `{z}_fg_pct`, `{z}_freq` (share of the located attempts) and `{z}_ast_pct` (share of the makes assisted). The four `{z}_fga` plus `unlocated_fga` add up to `fga`. Every rate has `<m>_n` (its denominator), `<m>_rank` (1 = highest) and `<m>_pct` (the Weibull percentile), ranked within the season among players whose `<m>_n` reaches the rate's gate and null under ten players. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2026 is 2025-26). |
| `team_id` | Int64 | stats.nba.com team id. |
| `player_id` | Int64 | stats.nba.com player (person) id. |
| `player_name` | String | Player name as the shots release spells it. |
| `games` | Int64 | The player's regular-season games with at least one field-goal attempt for this team. |
| `fga` | Int64 | Field-goal attempts by the player (regular-season games). |
| `fgm` | Int64 | Field goals made by the player. |
| `unlocated_fga` | Int64 | Attempts by the player with no real location (the WNBA's 1997-2010 hoop-center placeholders; 0 elsewhere): counted in fga, in no zone. |
| `rim_fga` | Int64 | Attempts by the player at the rim (the restricted area: shot_distance under 4 ft). |
| `rim_fgm` | Int64 | Makes by the player at the rim (the restricted area: shot_distance under 4 ft). |
| `rim_ast` | Int64 | Assisted makes by the player at the rim (the restricted area: shot_distance under 4 ft). |
| `mid_fga` | Int64 | Attempts by the player in the mid zone (every other two: the paint outside the restricted area and the mid-range). |
| `mid_fgm` | Int64 | Makes by the player in the mid zone (every other two: the paint outside the restricted area and the mid-range). |
| `mid_ast` | Int64 | Assisted makes by the player in the mid zone (every other two: the paint outside the restricted area and the mid-range). |
| `corner_3_fga` | Int64 | Attempts by the player from the corner (a three from the baseline band, y_legacy <= 87.5, below the break). |
| `corner_3_fgm` | Int64 | Makes by the player from the corner (a three from the baseline band, y_legacy <= 87.5, below the break). |
| `corner_3_ast` | Int64 | Assisted makes by the player from the corner (a three from the baseline band, y_legacy <= 87.5, below the break). |
| `above_break_3_fga` | Int64 | Attempts by the player from above the break (every other three). |
| `above_break_3_fgm` | Int64 | Makes by the player from above the break (every other three). |
| `above_break_3_ast` | Int64 | Assisted makes by the player from above the break (every other three). |
| `rim_fg_pct` | Float64 | rim_fgm / rim_fga; null with no attempt. |
| `rim_freq` | Float64 | rim_fga / (fga - unlocated_fga): the zone's share of the located attempts (the four zones add up to 1); null with none. |
| `rim_ast_pct` | Float64 | Share of rim_fgm that were assisted, over the makes (every make's assist is in its description); null with none. |
| `mid_fg_pct` | Float64 | mid_fgm / mid_fga; null with no attempt. |
| `mid_freq` | Float64 | mid_fga / (fga - unlocated_fga): the zone's share of the located attempts (the four zones add up to 1); null with none. |
| `mid_ast_pct` | Float64 | Share of mid_fgm that were assisted, over the makes (every make's assist is in its description); null with none. |
| `corner_3_fg_pct` | Float64 | corner_3_fgm / corner_3_fga; null with no attempt. |
| `corner_3_freq` | Float64 | corner_3_fga / (fga - unlocated_fga): the zone's share of the located attempts (the four zones add up to 1); null with none. |
| `corner_3_ast_pct` | Float64 | Share of corner_3_fgm that were assisted, over the makes (every make's assist is in its description); null with none. |
| `above_break_3_fg_pct` | Float64 | above_break_3_fgm / above_break_3_fga; null with no attempt. |
| `above_break_3_freq` | Float64 | above_break_3_fga / (fga - unlocated_fga): the zone's share of the located attempts (the four zones add up to 1); null with none. |
| `above_break_3_ast_pct` | Float64 | Share of above_break_3_fgm that were assisted, over the makes (every make's assist is in its description); null with none. |
| `rim_fg_pct_n` | Int64 | Sample size of rim_fg_pct: rim_fga. |
| `rim_freq_n` | Int64 | Sample size of rim_freq: located attempts (fga - unlocated_fga). |
| `rim_ast_pct_n` | Int64 | Sample size of rim_ast_pct: makes in the zone. |
| `mid_fg_pct_n` | Int64 | Sample size of mid_fg_pct: mid_fga. |
| `mid_freq_n` | Int64 | Sample size of mid_freq: located attempts (fga - unlocated_fga). |
| `mid_ast_pct_n` | Int64 | Sample size of mid_ast_pct: makes in the zone. |
| `corner_3_fg_pct_n` | Int64 | Sample size of corner_3_fg_pct: corner_3_fga. |
| `corner_3_freq_n` | Int64 | Sample size of corner_3_freq: located attempts (fga - unlocated_fga). |
| `corner_3_ast_pct_n` | Int64 | Sample size of corner_3_ast_pct: makes in the zone. |
| `above_break_3_fg_pct_n` | Int64 | Sample size of above_break_3_fg_pct: above_break_3_fga. |
| `above_break_3_freq_n` | Int64 | Sample size of above_break_3_freq: located attempts (fga - unlocated_fga). |
| `above_break_3_ast_pct_n` | Int64 | Sample size of above_break_3_ast_pct: makes in the zone. |
| `rim_fg_pct_rank` | Float64 | Rank of rim_fg_pct within the season (the highest ranks 1; ties average), among players whose rim_fg_pct_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `rim_freq_rank` | Float64 | Rank of rim_freq within the season (the highest ranks 1; ties average), among players whose rim_freq_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `rim_ast_pct_rank` | Float64 | Rank of rim_ast_pct within the season (the highest ranks 1; ties average), among players whose rim_ast_pct_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `mid_fg_pct_rank` | Float64 | Rank of mid_fg_pct within the season (the highest ranks 1; ties average), among players whose mid_fg_pct_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `mid_freq_rank` | Float64 | Rank of mid_freq within the season (the highest ranks 1; ties average), among players whose mid_freq_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `mid_ast_pct_rank` | Float64 | Rank of mid_ast_pct within the season (the highest ranks 1; ties average), among players whose mid_ast_pct_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `corner_3_fg_pct_rank` | Float64 | Rank of corner_3_fg_pct within the season (the highest ranks 1; ties average), among players whose corner_3_fg_pct_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `corner_3_freq_rank` | Float64 | Rank of corner_3_freq within the season (the highest ranks 1; ties average), among players whose corner_3_freq_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `corner_3_ast_pct_rank` | Float64 | Rank of corner_3_ast_pct within the season (the highest ranks 1; ties average), among players whose corner_3_ast_pct_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `above_break_3_fg_pct_rank` | Float64 | Rank of above_break_3_fg_pct within the season (the highest ranks 1; ties average), among players whose above_break_3_fg_pct_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `above_break_3_freq_rank` | Float64 | Rank of above_break_3_freq within the season (the highest ranks 1; ties average), among players whose above_break_3_freq_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `above_break_3_ast_pct_rank` | Float64 | Rank of above_break_3_ast_pct within the season (the highest ranks 1; ties average), among players whose above_break_3_ast_pct_n reaches the rate's split-half gate (PLAYER_MIN_N); null under the gate, for a rate with no gate (never half signal), or with fewer than ten players ranked. |
| `rim_fg_pct_pct` | Float64 | Percentile of rim_fg_pct within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |
| `rim_freq_pct` | Float64 | Percentile of rim_freq within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |
| `rim_ast_pct_pct` | Float64 | Percentile of rim_ast_pct within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |
| `mid_fg_pct_pct` | Float64 | Percentile of mid_fg_pct within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |
| `mid_freq_pct` | Float64 | Percentile of mid_freq within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |
| `mid_ast_pct_pct` | Float64 | Percentile of mid_ast_pct within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |
| `corner_3_fg_pct_pct` | Float64 | Percentile of corner_3_fg_pct within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |
| `corner_3_freq_pct` | Float64 | Percentile of corner_3_freq within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |
| `corner_3_ast_pct_pct` | Float64 | Percentile of corner_3_ast_pct within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |
| `above_break_3_fg_pct_pct` | Float64 | Percentile of above_break_3_fg_pct within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |
| `above_break_3_freq_pct` | Float64 | Percentile of above_break_3_freq within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |
| `above_break_3_ast_pct_pct` | Float64 | Percentile of above_break_3_ast_pct within the season among the same ranked rows: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null when the rank is null. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"` (checked before any data is loaded). |

**Example**

```python
from sportsdataverse.nba.nba_shot_zone_profiles import nba_player_shot_zones
zones = nba_player_shot_zones(2025)
zones.sort("corner_3_fga", descending=True).select("player_name", "corner_3_fga", "corner_3_fg_pct").head()

# WNBA via ``league_id``

wnba = nba_player_shot_zones(2025, league_id="10")
```

### nba_player_war {#nba_player_war}

`nba_player_war(seasons: 'int | list[int]', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

WAR and VORP per player-season, from our BPM, RAPM and BOBAN (regular season).

Each rating is anchored to the team (its players' possession-weighted mean rating over the
season is the team's net rating / 5; it is a season constraint, not an estimate for each
five-man lineup) and centered on the league, so 0 is a league-average player. `vorp` is points per
100 team possessions above a replacement player over one team's season of possessions
(a full season of possessions at `R + 1` per 100 is a VORP of 1); `war` is wins above replacement. A replacement-level
player has 0, and a season's `war` adds up to the league's wins minus those of a team of
replacement players. `rating` / `war` are the mean of the three sources; `rating_<s>`
/ `war_<s>` are each one. The replacement level and points per win are fitted per league
(`~sportsdataverse._common.player_war.REPLACEMENT_LEVEL`,
`~sportsdataverse._common.player_war.PTS_PER_WIN`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, player_id)` (stats.nba.com ids, Int64): `player_name`, `team_id` (the team he played most possessions for), `teams` (how many he played for), `min`, `poss` (on-court possessions, offensive plus defensive over 2), `rating` and `rating_bpm` / `rating_rapm` / `rating_boban` (anchored, per 100), `vorp`, `war` with `war_lo` / `war_hi` (a nominal 90% interval from a bootstrap over each team-season's games: the sampling uncertainty of the team side and the playing time; it leaves out the uncertainty in the rating itself) and `war_bpm` / `war_rapm` / `war_boban` (the source spread), with `_rank` (1 = most), `_pct` and `_n` (possessions) for `vorp` and `war` among every player of the season. Sorted by season and `war`. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2026 is 2025-26; the WNBA season is its calendar year). |
| `player_id` | Int64 | stats.nba.com player id. |
| `player_name` | String | Player name, from the player impact release. |
| `team_id` | Int64 | stats.nba.com team id of the team they played the most possessions for. |
| `teams` | Int64 | How many teams they played for in the regular season. |
| `team_ids` | String | Every team they played for that season, comma-separated, most possessions first (the first is team_id); roster_tiers puts them on each. |
| `min` | Float64 | Regular-season minutes (the player impact release's). |
| `poss` | Float64 | On-court possessions, offensive plus defensive over 2, counted from the stats.nba.com possessions (every possession row, BB-D3's convention). The minutes basis of vorp and war. |
| `rating` | Float64 | Points per 100 possessions above a league-average player: the mean of rating_bpm, rating_rapm and rating_boban. |
| `rating_bpm` | Float64 | Our BPM per 100, team-anchored and centered: the release's bpm with its team constant repaired (minute-weighted team mean = net rating / 5, BPM 2.0's), minus the player's team mean, plus the team's net rating / 5, centered so the league's possession-weighted mean is 0. |
| `rating_rapm` | Float64 | Our prior-informed RAPM (adj_rapm) per 100, team-anchored and centered like rating_bpm. Only the net adj_rapm is read: the o_adj_rapm / d_adj_rapm split carries a +11 / -11 offset. |
| `rating_boban` | Float64 | Our BOBAN (boban_filtered_skill) per 100, team-anchored and centered like rating_bpm. |
| `vorp` | Float64 | Value over replacement player: (rating - R) * poss / the season's possessions per team, R the league's replacement level (REPLACEMENT_LEVEL; NBA -1.98, WNBA -3.18 per 100). On that scale a season of possessions at R + 1 is a VORP of 1. |
| `war` | Float64 | Wins above replacement: (rating - R) * poss / 100 / points per win (PTS_PER_WIN; NBA 31.56, WNBA 31.31). 0 at replacement level; a season's war adds up to the league's wins minus a team of replacement players' (.189 NBA 2024-25, .104 WNBA 2025). |
| `war_lo` | Float64 | Low end of the nominal 90% interval for war (5th percentile of 1000 bootstrap replicates, each team-season seeded on its own): each team-season's games resampled with replacement (a game's player possessions, team possessions and margin move together), then their possessions, the team net rating, the anchoring and the centering recomputed. The source ratings and the replacement level are held fixed, so this is the sampling uncertainty of the team side and the playing time and leaves out the uncertainty in the rating itself. The war_bpm / war_rapm / war_boban spread shows how far the sources disagree. Tested for WAR from adjusted RAPM alone, one of the three ratings war averages: with the rating refitted on each half of 2025 and 2026 (its prior on half of the season before), the gap between a player's two halves fell inside its 90% range for 50-52% of NBA and 69% of WNBA regulars (poss of at least 775 / 400 in each half), against 86-91% and 91-99% with the rating held fixed. The coverage of the published three-rating war is not known. |
| `war_hi` | Float64 | High end of the nominal 90% interval for war (95th percentile of the same 1000 game-resampled replicates as war_lo). Like war_lo, it leaves out the uncertainty in the rating itself. |
| `war_bpm` | Float64 | war from rating_bpm alone. Every source shares the league's replacement level, so war_bpm, war_rapm and war_boban add up to the same league total. |
| `war_rapm` | Float64 | war from rating_rapm alone. |
| `war_boban` | Float64 | war from rating_boban alone. BOBAN shrinks low-minute players toward average, so the replacement pool carries more war_boban than war_bpm (the replacement level is a box-score level). |
| `vorp_rank` | Float64 | Rank of vorp within the season among every player (1 = most; ties average); null under 10 players. |
| `war_rank` | Float64 | Rank of war within the season among every player (1 = most; ties average); null under 10 players. |
| `vorp_pct` | Float64 | Percentile of vorp within the season: 100 * (n + 1 - rank) / (n + 1), n the players ranked; null when the rank is null. |
| `war_pct` | Float64 | Percentile of war within the season: 100 * (n + 1 - rank) / (n + 1), n the players ranked; null when the rank is null. |
| `vorp_n` | Int64 | Sample size of vorp: on-court possessions, rounded. |
| `war_n` | Int64 | Sample size of war: on-court possessions, rounded. |
| `war_tier` | String | Depth-ladder tier by WAR percentile within the season's tier cohort, the players with on-court possessions of at least a tenth of the season's possessions per team (TIER_MIN_POSS_SHARE): Star (95 or more), Starter (80 to under 95), Rotation (50 to under 80), Bench (20 to under 50), Fringe (under 20), about the top 5%, then 15%, 30%, 30% and 20%, to within a player at each floor. The percentile is 100 * (n + 1 - rank) / (n + 1) among the cohort, not war_pct. Null under the possession floor (a call-up who barely played) and in a season whose cohort is under ten players. |
| `pts_pg` | Float64 | Points per game they played (minutes over 0), from the regular-season stats game logs. |
| `reb_pg` | Float64 | Rebounds per game they played (minutes over 0), from the regular-season stats game logs. |
| `ast_pg` | Float64 | Assists per game they played (minutes over 0), from the regular-season stats game logs. |
| `pts_pg_rank` | Float64 | Rank of pts_pg among the season's players with at least the games gate (1 game); 1 = most, ties averaged. Null under ten ranked players. |
| `reb_pg_rank` | Float64 | Rank of reb_pg among the season's players with at least the games gate (1 game); 1 = most, ties averaged. Null under ten ranked players. |
| `ast_pg_rank` | Float64 | Rank of ast_pg among the season's players with at least the games gate (1 game); 1 = most, ties averaged. Null under ten ranked players. |
| `pts_pg_pct` | Float64 | Percentile of pts_pg_rank: 100 * (n + 1 - rank) / (n + 1), n the ranked players. |
| `reb_pg_pct` | Float64 | Percentile of reb_pg_rank: 100 * (n + 1 - rank) / (n + 1), n the ranked players. |
| `ast_pg_pct` | Float64 | Percentile of ast_pg_rank: 100 * (n + 1 - rank) / (n + 1), n the ranked players. |
| `pts_pg_n` | Int64 | Games behind pts_pg: the games they played (0 with no box line). |
| `reb_pg_n` | Int64 | Games behind reb_pg: the games they played (0 with no box line). |
| `ast_pg_n` | Int64 | Games behind ast_pg: the games they played (0 with no box line). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"` (checked before any data is loaded). |

**Example**

```python
from sportsdataverse.nba.nba_player_war import nba_player_war
war = nba_player_war(2026)
war.select("player_name", "poss", "rating", "vorp", "war").head(10)

# WNBA via ``league_id``

wnba = nba_player_war(2025, league_id="10")
```

### nba_player_wowy {#nba_player_wowy}

`nba_player_wowy(seasons: 'int | list[int]', *, league_id: 'str' = '00', season_type: 'str' = 'regular-season', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

WOWY pairs: a team's season with two teammates together, apart and both off, per pair.

The definitions are in `sportsdataverse._common.player_on_off`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `season_type` | `str` | `'regular-season'` | `"regular-season"` (default), `"preseason"`, `"playoffs"` or `"play-in"`, matched to the schedule's `season_type`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, team_id, player_id_a, player_id_b)` (`player_id_a` the smaller id) for every pair of the team's players: for `_both` (together), `_a_only`, `_b_only` and `_neither` the `minutes`, `poss` / `opp_poss`, `pts` / `opp_pts`, `plus_minus` and `off_rtg` / `def_rtg` / `net_rtg`. The four splits' totals add up to the team's season; the ratings do not add. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `team_id` | Int64 | stats.nba.com team id. |
| `player_id_a` | Int64 | The first player of the pair, the smaller id. |
| `player_id_b` | Int64 | The second player of the pair, the larger id. |
| `minutes_both` | Float64 | Game-clock minutes of the team's season with both A and B on the floor. |
| `poss_both` | Int64 | The team's offensive possessions with both A and B on the floor (a possession belongs to the five on the floor when it starts). |
| `opp_poss_both` | Int64 | The team's defensive possessions with both A and B on the floor. |
| `pts_both` | Int64 | The team's points with both A and B on the floor, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts_both` | Int64 | The opponent's points with both A and B on the floor, credited as pts_both is. |
| `plus_minus_both` | Int64 | pts_both - opp_pts_both. |
| `off_rtg_both` | Float64 | Offensive rating with both A and B on the floor: pts_both per 100 poss_both; null with no possessions. |
| `def_rtg_both` | Float64 | Defensive rating with both A and B on the floor: opp_pts_both per 100 opp_poss_both; null with no possessions. |
| `net_rtg_both` | Float64 | Net rating with both A and B on the floor: off_rtg_both - def_rtg_both; null when either is null. |
| `minutes_a_only` | Float64 | Game-clock minutes of the team's season with A on the floor and B off. |
| `poss_a_only` | Int64 | The team's offensive possessions with A on the floor and B off (a possession belongs to the five on the floor when it starts). |
| `opp_poss_a_only` | Int64 | The team's defensive possessions with A on the floor and B off. |
| `pts_a_only` | Int64 | The team's points with A on the floor and B off, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts_a_only` | Int64 | The opponent's points with A on the floor and B off, credited as pts_a_only is. |
| `plus_minus_a_only` | Int64 | pts_a_only - opp_pts_a_only. |
| `off_rtg_a_only` | Float64 | Offensive rating with A on the floor and B off: pts_a_only per 100 poss_a_only; null with no possessions. |
| `def_rtg_a_only` | Float64 | Defensive rating with A on the floor and B off: opp_pts_a_only per 100 opp_poss_a_only; null with no possessions. |
| `net_rtg_a_only` | Float64 | Net rating with A on the floor and B off: off_rtg_a_only - def_rtg_a_only; null when either is null. |
| `minutes_b_only` | Float64 | Game-clock minutes of the team's season with B on the floor and A off. |
| `poss_b_only` | Int64 | The team's offensive possessions with B on the floor and A off (a possession belongs to the five on the floor when it starts). |
| `opp_poss_b_only` | Int64 | The team's defensive possessions with B on the floor and A off. |
| `pts_b_only` | Int64 | The team's points with B on the floor and A off, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts_b_only` | Int64 | The opponent's points with B on the floor and A off, credited as pts_b_only is. |
| `plus_minus_b_only` | Int64 | pts_b_only - opp_pts_b_only. |
| `off_rtg_b_only` | Float64 | Offensive rating with B on the floor and A off: pts_b_only per 100 poss_b_only; null with no possessions. |
| `def_rtg_b_only` | Float64 | Defensive rating with B on the floor and A off: opp_pts_b_only per 100 opp_poss_b_only; null with no possessions. |
| `net_rtg_b_only` | Float64 | Net rating with B on the floor and A off: off_rtg_b_only - def_rtg_b_only; null when either is null. |
| `minutes_neither` | Float64 | Game-clock minutes of the team's season with neither A nor B on the floor. |
| `poss_neither` | Int64 | The team's offensive possessions with neither A nor B on the floor (a possession belongs to the five on the floor when it starts). |
| `opp_poss_neither` | Int64 | The team's defensive possessions with neither A nor B on the floor. |
| `pts_neither` | Int64 | The team's points with neither A nor B on the floor, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts_neither` | Int64 | The opponent's points with neither A nor B on the floor, credited as pts_neither is. |
| `plus_minus_neither` | Int64 | pts_neither - opp_pts_neither. |
| `off_rtg_neither` | Float64 | Offensive rating with neither A nor B on the floor: pts_neither per 100 poss_neither; null with no possessions. |
| `def_rtg_neither` | Float64 | Defensive rating with neither A nor B on the floor: opp_pts_neither per 100 opp_poss_neither; null with no possessions. |
| `net_rtg_neither` | Float64 | Net rating with neither A nor B on the floor: off_rtg_neither - def_rtg_neither; null when either is null. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"` or `season_type` is not one of the four above. |

**Example**

```python
from sportsdataverse.nba.nba_player_on_off import nba_player_wowy
pairs = nba_player_wowy(2025)
pairs.filter(team_id=1610612738).head()
```

### nba_playoff_series {#nba_playoff_series}

`nba_playoff_series(seasons: 'int | list[int]', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Every postseason game keyed to its series, with the series score after it.

A series is every postseason game between one pair of teams in a season; play-in games are
not a series. `series_id` is `"{season}-{lower ESPN team id}-{higher}"`. `team_a` is
game 1's home team. A series is `decided` once its leader has the wins to clinch
(NBA: four, every round since 2003; WNBA: the Finals only, two through 2004, three 2005-2024,
four from 2025) or plays a later series that postseason.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per postseason game (ESPN `season_type` 3): `season`, `series_id`, `round` (1 = first round .. 4 = Finals, from ESPN's `type_abbreviation`; null where ESPN gives none), `round_code`, `round_name` (the game headline without "Game N"), `game_number` (the headline's "Game N"; tip-off order in a series with a headline lacking one), `game_id`, `game_date`, `completed`, the home and away `team_id` / `abbreviation` / `display_name` / `score`, `winner_team_id` (null until final), `team_a_id`, `team_b_id`, `team_a_wins` / `team_b_wins` (the series score after this game), and on every row of the series `series_games`, `decided` and `series_winner_team_id` (null until decided): the series' outcome as of the release, not as of that game, so they leak the result into an earlier game's row. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25; the WNBA season is its calendar year). |
| `series_id` | String | Series key: '{season}-{lower ESPN team id}-{higher ESPN team id}'. A pair of teams meets at most once per postseason, so the pair is the series. |
| `round` | Int64 | Round number from ESPN's type_abbreviation: 1 first round, 2 second round (NBA conference semifinals), 3 semifinals (NBA conference finals), 4 Finals; null where ESPN gives no round (older seasons). |
| `round_code` | String | ESPN's type_abbreviation for the round (RD16, QTR, SEMI, FINAL); null where it carries none. |
| `round_name` | String | The round as ESPN's game headline names it, without its 'Game N' (the latest game's headline in the series). |
| `game_number` | Int64 | Game number within the series: the "Game N" of the ESPN headline, so a game missing from the release leaves a gap; tip-off order for the whole series when one of its headlines has no number. |
| `game_id` | Int64 | ESPN game id of the series game (joins the ESPN schedule, summary and box score). |
| `game_date` | String | Game date (US). |
| `completed` | Boolean | True when the game is final. |
| `home_team_id` | Int64 | Home team's ESPN team id. |
| `home_abbreviation` | String | Home team's abbreviation. |
| `home_display_name` | String | Home team's display name. |
| `home_score` | Int64 | Home points (null before tip-off). |
| `away_team_id` | Int64 | Away team's ESPN team id. |
| `away_abbreviation` | String | Away team's abbreviation. |
| `away_display_name` | String | Away team's display name. |
| `away_score` | Int64 | Away points (null before tip-off). |
| `winner_team_id` | Int64 | The game winner's ESPN team id; null until the game is final. |
| `team_a_id` | Int64 | ESPN team id of game 1's home team (the side with home court). |
| `team_b_id` | Int64 | ESPN team id of the other side. |
| `team_a_wins` | Int64 | team_a's series wins after this game (finals up to and including it). |
| `team_b_wins` | Int64 | team_b's series wins after this game. |
| `series_games` | Int64 | Games listed in the series so far (played and scheduled); the same on every row of the series. |
| `decided` | Boolean | True once the series leader has the wins to clinch (NBA: four, every round since 2003; WNBA: the Finals only, two through 2004, three 2005-2024, four from 2025) or plays a later series that postseason. The final outcome as of the release, repeated on every row of the series, not as of that game: an earlier game's row already shows it, so never use it as a feature for that game. |
| `series_winner_team_id` | Int64 | The series winner's ESPN team id; null until decided. The final outcome as of the release, repeated on every row of the series, not as of that game: an earlier game's row already shows it, so never use it as a feature for that game. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"` (checked before any load). |

**Example**

```python
from sportsdataverse.nba.nba_playoff_series import nba_playoff_series
games = nba_playoff_series(2025)
games.filter(games["round"] == 4).select("game_number", "home_score", "away_score", "team_a_wins", "team_b_wins")
```

### nba_playoff_series_players {#nba_playoff_series_players}

`nba_playoff_series_players(seasons: 'int | list[int]', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Each player's totals and per-game line in each playoff series, against the player's regular season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per player who played (minutes above zero) in a final game of the series, keyed `(season, series_id, team_id, athlete_id)` with `athlete_display_name`: `games`, `min` and the summed counts as `nba_playoff_series_teams`; `<stat>_pg` per game for `min`, `pts`, `reb`, `ast`, `stl`, `blk`, `tov` and `fg3m`, plus `ts_pct` (`PTS / (2 * (FGA + 0.44 * FTA))`); `reg_games` and `reg_<stat>_pg` / `reg_ts_pct` over the player's regular season (every team played for, without the All-Star games and the Cup final; null with none); and `<stat>_pg_diff` / `ts_pct_diff`, series minus regular season.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25; the WNBA season is its calendar year). |
| `series_id` | String | Series key: '{season}-{lower ESPN team id}-{higher ESPN team id}'. A pair of teams meets at most once per postseason, so the pair is the series. |
| `team_id` | Int64 | ESPN team id of the player's team in the series. |
| `athlete_id` | Int64 | ESPN athlete id (joins the ESPN rosters and player box scores). |
| `athlete_display_name` | String | The player's name. |
| `games` | Int64 | Series games played (not marked did-not-play, with minutes or any box count). |
| `min` | Float64 | Total minutes in the series. |
| `pts` | Int64 | Total points in the series: the sum of the player's ESPN game boxes. |
| `fgm` | Int64 | Total field goals made in the series: the sum of the player's ESPN game boxes. |
| `fga` | Int64 | Total field goals attempted in the series: the sum of the player's ESPN game boxes. |
| `fg3m` | Int64 | Total three-pointers made in the series: the sum of the player's ESPN game boxes. |
| `fg3a` | Int64 | Total three-pointers attempted in the series: the sum of the player's ESPN game boxes. |
| `ftm` | Int64 | Total free throws made in the series: the sum of the player's ESPN game boxes. |
| `fta` | Int64 | Total free throws attempted in the series: the sum of the player's ESPN game boxes. |
| `oreb` | Int64 | Total offensive rebounds in the series: the sum of the player's ESPN game boxes. |
| `dreb` | Int64 | Total defensive rebounds in the series: the sum of the player's ESPN game boxes. |
| `reb` | Int64 | Total rebounds in the series: the sum of the player's ESPN game boxes. |
| `ast` | Int64 | Total assists in the series: the sum of the player's ESPN game boxes. |
| `stl` | Int64 | Total steals in the series: the sum of the player's ESPN game boxes. |
| `blk` | Int64 | Total blocks in the series: the sum of the player's ESPN game boxes. |
| `tov` | Int64 | Total turnovers in the series: the sum of the player's ESPN game boxes. |
| `pf` | Int64 | Total personal fouls in the series: the sum of the player's ESPN game boxes. |
| `min_pg` | Float64 | Minutes per series game played. |
| `pts_pg` | Float64 | Points per series game played. |
| `reb_pg` | Float64 | Total rebounds per series game played. |
| `ast_pg` | Float64 | Assists per series game played. |
| `stl_pg` | Float64 | Steals per series game played. |
| `blk_pg` | Float64 | Blocks per series game played. |
| `tov_pg` | Float64 | Turnovers per series game played. |
| `fg3m_pg` | Float64 | Three-pointers made per series game played. |
| `ts_pct` | Float64 | True shooting in the series: PTS / (2 * (FGA + 0.44 * FTA)); null with no attempts. |
| `reg_games` | Int64 | Regular-season games played (every team the player played for that season); null with none. |
| `reg_min_pg` | Float64 | Minutes per regular-season game played. |
| `reg_pts_pg` | Float64 | Points per regular-season game played. |
| `reg_reb_pg` | Float64 | Total rebounds per regular-season game played. |
| `reg_ast_pg` | Float64 | Assists per regular-season game played. |
| `reg_stl_pg` | Float64 | Steals per regular-season game played. |
| `reg_blk_pg` | Float64 | Blocks per regular-season game played. |
| `reg_tov_pg` | Float64 | Turnovers per regular-season game played. |
| `reg_fg3m_pg` | Float64 | Three-pointers made per regular-season game played. |
| `reg_ts_pct` | Float64 | True shooting over the player's regular season. |
| `min_pg_diff` | Float64 | min_pg - reg_min_pg: the series against the player's regular season (positive is up). |
| `pts_pg_diff` | Float64 | pts_pg - reg_pts_pg: the series against the player's regular season (positive is up). |
| `reb_pg_diff` | Float64 | reb_pg - reg_reb_pg: the series against the player's regular season (positive is up). |
| `ast_pg_diff` | Float64 | ast_pg - reg_ast_pg: the series against the player's regular season (positive is up). |
| `stl_pg_diff` | Float64 | stl_pg - reg_stl_pg: the series against the player's regular season (positive is up). |
| `blk_pg_diff` | Float64 | blk_pg - reg_blk_pg: the series against the player's regular season (positive is up). |
| `tov_pg_diff` | Float64 | tov_pg - reg_tov_pg: the series against the player's regular season (positive is up). |
| `fg3m_pg_diff` | Float64 | fg3m_pg - reg_fg3m_pg: the series against the player's regular season (positive is up). |
| `ts_pct_diff` | Float64 | ts_pct - reg_ts_pct. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |

**Example**

```python
from sportsdataverse.nba.nba_playoff_series import nba_playoff_series_players
p = nba_playoff_series_players(2025)
p.filter(p["series_id"] == "2025-11-25").sort("pts_pg_diff", descending=True).head()
```

### nba_playoff_series_teams {#nba_playoff_series_teams}

`nba_playoff_series_teams(seasons: 'int | list[int]', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Each team's record and box totals in each playoff series: the sum of its game boxes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

Two rows per series with a final game, keyed `(season, series_id, team_id)` with `opponent_team_id` and `team_abbreviation`: `games`, `wins`, `losses`, `pts`, `opp_pts` and the summed counts `fgm`, `fga`, `fg3m`, `fg3a`, `ftm`, `fta`, `oreb`, `dreb`, `reb`, `ast`, `stl`, `blk`, `tov`, `pf` over the series' final games.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25; the WNBA season is its calendar year). |
| `series_id` | String | Series key: '{season}-{lower ESPN team id}-{higher ESPN team id}'. A pair of teams meets at most once per postseason, so the pair is the series. |
| `team_id` | Int64 | ESPN team id of the row's team (joins the ESPN schedule and team box scores). |
| `opponent_team_id` | Int64 | The opponent's ESPN team id. |
| `team_abbreviation` | String | Team abbreviation. |
| `games` | Int64 | Final games in the series. |
| `wins` | Int64 | Games the team won in the series, counting its final games only. |
| `losses` | Int64 | Games the team lost in the series, counting its final games only. |
| `opp_pts` | Int64 | Opponent points over the series' final games. |
| `pts` | Int64 | Total points over the series' final games: the sum of the team's ESPN game boxes. |
| `fgm` | Int64 | Total field goals made over the series' final games: the sum of the team's ESPN game boxes. |
| `fga` | Int64 | Total field goals attempted over the series' final games: the sum of the team's ESPN game boxes. |
| `fg3m` | Int64 | Total three-pointers made over the series' final games: the sum of the team's ESPN game boxes. |
| `fg3a` | Int64 | Total three-pointers attempted over the series' final games: the sum of the team's ESPN game boxes. |
| `ftm` | Int64 | Total free throws made over the series' final games: the sum of the team's ESPN game boxes. |
| `fta` | Int64 | Total free throws attempted over the series' final games: the sum of the team's ESPN game boxes. |
| `oreb` | Int64 | Total offensive rebounds over the series' final games: the sum of the team's ESPN game boxes. |
| `dreb` | Int64 | Total defensive rebounds over the series' final games: the sum of the team's ESPN game boxes. |
| `reb` | Int64 | Total rebounds over the series' final games: the sum of the team's ESPN game boxes. |
| `ast` | Int64 | Total assists over the series' final games: the sum of the team's ESPN game boxes. |
| `stl` | Int64 | Total steals over the series' final games: the sum of the team's ESPN game boxes. |
| `blk` | Int64 | Total blocks over the series' final games: the sum of the team's ESPN game boxes. |
| `tov` | Int64 | Total turnovers over the series' final games: the sum of the team's ESPN game boxes. |
| `pf` | Int64 | Total personal fouls over the series' final games: the sum of the team's ESPN game boxes. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |

**Example**

```python
from sportsdataverse.nba.nba_playoff_series import nba_playoff_series_teams
nba_playoff_series_teams(2025).sort("pts", descending=True).head()
```

### nba_playtype_ratings {#nba_playtype_ratings}

`nba_playtype_ratings(season: 'str', *, league_id: 'str' = '00', off_team: 'Optional[pl.DataFrame]' = None, def_team: 'Optional[pl.DataFrame]' = None, schedule: 'Optional[pl.DataFrame]' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Season play-type-adjusted offensive/defensive team ratings.

Fetches (or uses injected) Synergy offensive/defensive team frames plus the
league schedule, computes raw per-type efficiency
(`raw_playtype_efficiency`), opponent-adjusts it
(`adjust_playtype_efficiency`), then rolls up to one row per team.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `str` |  | Season string, e.g. `"2023-24"`. |
| `league_id` | `str` | `'00'` | `"00"` NBA (default), `"10"` WNBA, `"20"` G-League. |
| `off_team` | `Optional[DataFrame]` | `None` | Injected Synergy offensive team frame (bypasses the live fetch -- used for tests / oracle fixtures). |
| `def_team` | `Optional[DataFrame]` | `None` | Injected Synergy defensive team frame. |
| `schedule` | `Optional[DataFrame]` | `None` | Injected `team_id`/`opp_team_id` schedule frame. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team: `team_id` (Int64), `adj_off`/`adj_def`/`adj_net` (Float64) roll-ups, plus per-type wide columns `adj_off_ppp_<playtype>`/`adj_def_ppp_<playtype>`/`off_freq_<playtype>` (Float64) for each play type present in the data. `adj_off = Σ_t off_freq_t · adj_off_ppp_t · 100` (symmetric for `adj_def` off `def_freq_t`); `adj_net = adj_off - adj_def`. Returns a zero-row frame with the base roll-up schema when the upstream fetch is empty (sparse-coverage leagues never raise).

No returns table is published for this function: no capture: it reads stats.nba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Example**

```python
from sportsdataverse.nba import nba_playtype_ratings
r = nba_playtype_ratings("2023-24")
print(r.sort("adj_off", descending=True).head(10))

# Injected offline (oracle / test) path

r = nba_playtype_ratings("2023-24", off_team=off_df, def_team=def_df, schedule=sched_df)

# Pipeline next step

r.filter(pl.col("adj_net") > 0).sort("adj_net", descending=True)
```

### nba_possession_rate_rows {#nba_possession_rate_rows}

`nba_possession_rate_rows(possessions: 'pl.DataFrame', schedule: 'pl.DataFrame', *, league_id: 'str' = '00', season_type: 'str' = 'regular-season') -> 'pl.DataFrame'`

Map `nba_stats_possessions` rows onto the team-season-rates possession frame.

Keeps the games of `schedule` whose `season_type` matches, takes the home team from the
schedule, and sets each possession's start clock to the previous possession's end clock in the
period (the period length for the first one). Points come from the made-shot counts. A game
whose first period runs past 15 minutes is played in two 20-minute halves (the WNBA through
2005): its periods are 20 minutes, `late` starts with the 2nd half and period 3 is overtime.

`neutral_site` comes from `sportsdataverse.nba.nba_neutral_site`: the 2020 bubbles and
the curated games abroad and NBA Cup knockout games in Las Vegas, by stats `game_id`. The
stats schedule has no neutral-site or venue column, and ESPN's `neutral_site` misses most of
them (it marks the 2023-24 Cup semifinals False).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | `load_nba_stats_possessions` / `load_wnba_stats_possessions` rows. |
| `schedule` | `DataFrame` |  | `load_nba_stats_schedules` / `load_wnba_stats_schedules` rows (`game_id`, `season_type`, `home_team_id`). |
| `league_id` | `str` | `'00'` | `"00"` NBA (12-minute quarters) or `"10"` WNBA (10-minute quarters). |
| `season_type` | `str` | `'regular-season'` | The schedule `season_type` to keep: `"regular-season"` (the default, stats.nba.com's "Regular Season"; NBA Cup group and knockout games count, the Cup final does not), `"preseason"`, `"playoffs"` or `"play-in"`. |

**Returns**

One row per possession in `~sportsdataverse._common.team_season_rates.RATE_ROWS_SCHEMA`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends. |
| `game_id` | String | stats.nba.com game id. |
| `period` | Int64 | Period of the possession; overtimes follow the last regulation period. |
| `possession_number` | Int64 | Order of the possession in the game. |
| `late` | Boolean | True in the last regulation period (the 4th quarter; the 2nd half of a two-halves game) or an overtime: the periods the clutch window can fall in. |
| `start_clock` | Float64 | Seconds left in the period when the possession starts (when the previous possession ended). |
| `end_clock` | Float64 | Seconds left in the period when the possession ends. |
| `offense_team_id` | Int64 | stats.nba.com id of the team with the ball. |
| `defense_team_id` | Int64 | stats.nba.com id of the team on defense. |
| `offense_is_home` | Boolean | True when the offense is the (nominal) home team; it signs the running score for the clutch margin. |
| `neutral_site` | Boolean | True for a 2020 bubble game (the NBA restart at Walt Disney World, the WNBA season at IMG Academy) and for the curated neutral-site games (regular-season games abroad, NBA Cup knockout games in Las Vegas), from nba_neutral_site; False otherwise. |
| `points` | Int64 | Points the offense scored on the possession, from its made shots and free throws (2 * fg2m + 3 * fg3m + ftm). |
| `fga` | Float64 | Offense field-goal attempts on the possession. |
| `fgm` | Float64 | Offense field goals made on the possession. |
| `fg3m` | Float64 | Offense three-pointers made on the possession. |
| `fta` | Float64 | Offense free-throw attempts on the possession. |
| `ftm` | Float64 | Offense free throws made on the possession. |
| `oreb` | Float64 | Offense offensive rebounds on the possession. |
| `dreb` | Float64 | Defense defensive rebounds on the possession (the other half of the offensive-rebound chances). |
| `tov` | Float64 | Offense turnovers on the possession. |
| `ff_poss` | Float64 | Turnover-rate denominator: 1 per possession. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`, or `season_type` is not one of the four above. |

**Example**

```python
from sportsdataverse.nba.nba_loaders import load_nba_stats_possessions, load_nba_stats_schedules
from sportsdataverse.nba.nba_team_season_rates import nba_possession_rate_rows
rows = nba_possession_rate_rows(load_nba_stats_possessions(2025), load_nba_stats_schedules(2025))
```

### nba_pregame_projections {#nba_pregame_projections}

`nba_pregame_projections(season: 'int', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Rated pregame projection for every ESPN game of an NBA / WNBA season, as of each game's date.

The number the game page's pregame card prints: the closed form on each team's
`team_strength` before the game; see the module docstring for the model and the as-of
boundary.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | The season, named by the year it ends (`2026` is 2025-26); the WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per game of the season in the ESPN schedule release (scheduled games included; a row the release labels with another season is dropped): `season`, `game_id`, `game_date`, `as_of_date` (the ratings use regular-season possessions dated strictly before it), `home_team_id` / `away_team_id` (ESPN ids, Int32), `neutral_site`, `stats_game_id`, each side's `rating` (`adj_net_rtg`, per 100), `rank` (`adj_net_rtg_rank`), `games` and `pace`, `hfa` (points, 0 at a neutral site), `exp_home_margin` (points) and `rated_home_prob`. The ratings and prediction are null for a game with no stats match or a side with no rating yet. Then the in-game WP prior (BB-D25, see the module docstring): `wp_prior_home_rating` / `wp_prior_away_rating` (per 100) and their ranks, `wp_prior_poss`, `wp_prior_hfa` (points, 0 at a neutral site), `wp_prior_margin_sd`, `wp_prior_exp_home_margin` and `wp_prior_home_prob`; null for a game with no stats match. The ranks are also null before any team is rated (opening day of a season with no prior season released).

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season, named by the year it ends (2027 is 2026-27; the WNBA season is its calendar year). |
| `game_id` | Int32 | ESPN game id (Int32). |
| `game_date` | Date | Game date (ESPN schedule). |
| `as_of_date` | Date | The ratings use the completed games dated strictly before this date: the game's date, or the day after the last completed game for a game not yet reached. |
| `home_team_id` | Int32 | ESPN home team id (Int32). |
| `away_team_id` | Int32 | ESPN away team id (Int32). |
| `neutral_site` | Boolean | Neutral-site flag; a neutral game gets no home term. |
| `stats_game_id` | String | The stats.nba.com / stats.wnba.com game id matched on date and team names; null for a game with no match (All-Star games, the WNBA Commissioner's Cup final). |
| `home_rating` | Float64 | Home team's team_strength adj_net_rtg before the game: the possession ridge over the regular-season possessions dated before as_of_date, points per 100 over an average opponent on a neutral court. |
| `away_rating` | Float64 | Away team's adj_net_rtg before the game, on the same basis. |
| `home_rank` | Float64 | Home team's adj_net_rtg_rank as of the date (team_strength's rank: 1 = best, among teams with at least half the most games). |
| `away_rank` | Float64 | Away team's adj_net_rtg_rank as of the date. |
| `home_games` | Int64 | Home team's regular-season games behind its rating. |
| `away_games` | Int64 | Away team's games behind its rating. |
| `home_pace` | Float64 | Home team's team_strength pace (possessions per 48 minutes NBA, 40 WNBA) as of the date. |
| `away_pace` | Float64 | Away team's pace as of the date. |
| `hfa` | Float64 | Home-court term in points (the league's fitted hfa: 2.184 NBA, 1.184 WNBA), 0 at a neutral site. |
| `exp_home_margin` | Float64 | Expected home margin in points, the producer's closed form on the two ratings (positive favors the home team). |
| `rated_home_prob` | Float64 | Pregame home win probability, Phi(exp_home_margin / margin_sd) with the league's fitted margin_sd; null when a side has no rating. |
| `wp_prior_home_rating` | Float64 | In-game WP prior (BB-D25, nba_rated_priors): the home team's adj_net_rtg in the season sim's game model before the game, points per 100, shrunk toward last season's regressed rating (0 = average, which an unrated team is). |
| `wp_prior_away_rating` | Float64 | In-game WP prior: the away team's game-model adj_net_rtg before the game, on the same basis. |
| `wp_prior_home_rank` | Float64 | Home team's rank by wp_prior_home_rating among the game model's teams as of the date (1 = best; tied teams share the better, smaller rank); null before any team is rated (opening day with no prior season). |
| `wp_prior_away_rank` | Float64 | Away team's rank by wp_prior_away_rating as of the date. |
| `wp_prior_poss` | Float64 | In-game WP prior: the game model's possessions per team per game as of the date (last season's before any game; 100 on opening day when no previous season is released). |
| `wp_prior_hfa` | Float64 | In-game WP prior: the game model's home term in points, 2 x its per-100 home term x wp_prior_poss / 100; 0 at a neutral site. It is refit every day, so it is noisy in a season's first days. |
| `wp_prior_margin_sd` | Float64 | In-game WP prior: the probit scale of a game's margin in points (the season sim's). |
| `wp_prior_exp_home_margin` | Float64 | In-game WP prior's expected home margin in points: (wp_prior_home_rating - wp_prior_away_rating) x wp_prior_poss / 100 + wp_prior_hfa. |
| `wp_prior_home_prob` | Float64 | The pregame home win probability the in-game win-probability booster starts from when there is no line (BB-D25): Phi(wp_prior_exp_home_margin / wp_prior_margin_sd). Null only for a game with no stats match. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |

**Example**

```python
from sportsdataverse.nba.nba_pregame_projection import nba_pregame_projections
out = nba_pregame_projections(2026)
out.select("game_id", "game_date", "exp_home_margin", "rated_home_prob").head()

# WNBA

nba_pregame_projections(2025, league_id="10")
```
