---
title: "Women's college basketball — additional Python functions — Analytics: wbb_live–wbb_situational"
sidebar_label: "Analytics: wbb_live–wbb_situational"
sidebar_position: 17
description: "Women's college basketball — additional Python functions — Analytics: wbb_live–wbb_situational — function reference in sdv-py, the SportsDataverse Python package."
---
# Women's college basketball — additional Python functions — Analytics: wbb_live–wbb_situational

### wbb_live_stints {#wbb_live_stints}

`wbb_live_stints(plays: 'pl.DataFrame', player_box: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Every player's stretches on the floor so far in a women's college game, from ESPN's plays.

The women's twin of `~sportsdataverse.mbb.mbb_live_stints.mbb_live_stints`, which has the rules. Over 600 games
of 2025-26 it left out 0.8% of the clock, and a player's minutes were within one of the box's 98% of the time.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame` |  | The game's plays (`~sportsdataverse.wbb.wbb_play_by_play.helper_wbb_play_by_play`), or `~sportsdataverse.wbb.wbb_loaders.load_wbb_pbp` rows of any number of games. |
| `player_box` | `DataFrame` |  | The same games' player box, for the starters: `~sportsdataverse.wbb.wbb_player_box.helper_wbb_player_box` with `allow_partial=True` during a game, or `~sportsdataverse.wbb.wbb_loaders.load_wbb_player_boxscore`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per player and stint, with the columns of `~sportsdataverse.mbb.mbb_live_stints.mbb_live_stints`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2027 is 2026-27). |
| `game_id` | Int64 | ESPN game id, as in the play-by-play. |
| `team_id` | Int64 | ESPN team id of the player's side. |
| `opp_team_id` | Int64 | The opponent's ESPN team id. |
| `athlete_id` | Int64 | ESPN athlete id of the player on the floor. |
| `stint_number` | Int64 | The stint's place among the player's stints in the game, from 1 in game order. |
| `period` | Int64 | Period of the stint (a stint never spans a period end). |
| `clock_in` | Float64 | Seconds left in the period when the player came on. |
| `clock_out` | Float64 | Seconds left in the period when they went off, or at the latest play while they are still on. |
| `seconds` | Float64 | Game-clock seconds of the stint. |
| `minutes` | Float64 | Game-clock minutes of the stint (seconds / 60). |
| `pts` | Int64 | The team's points during the stint, each scoring play credited to the five on the floor at it (a free throw to the five at its foul). |
| `opp_pts` | Int64 | The opponent's points during the stint, credited as pts is. |
| `plus_minus` | Int64 | The stint's +/-: pts - opp_pts. |
| `on_floor` | Boolean | True on the stint a player is in at the latest play of a game that has not ended. |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If either frame lacks a column the walk reads. |

**Example**

```python
import polars as pl
from sportsdataverse.wbb import (
    espn_wbb_pbp, helper_wbb_play_by_play, helper_wbb_player_box, wbb_live_stints,
)
game = espn_wbb_pbp(401912976, return_parsed=False)
stints = wbb_live_stints(helper_wbb_play_by_play(game), helper_wbb_player_box(game, allow_partial=True))
stints.filter(pl.col("on_floor") == True).select("team_id", "athlete_id", "seconds", "plus_minus")
```

### wbb_matchup_stints {#wbb_matchup_stints}

`wbb_matchup_stints(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college matchup stints: per game, each stretch with the same ten players on the floor.

Delegates to `sportsdataverse.mbb.mbb_game_stints.mbb_matchup_stints` with `league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, game_id, stint_number)`: the teams, `period`, `clock_in` / `clock_out`, `seconds` / `minutes`, each side's five players, `home_pts` / `away_pts`, `home_poss` / `away_poss` and `n_actions`. A period's stints add up to its length.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends. |
| `game_id` | String | Game id (the NCAA contest id in college, the stats.nba.com game id in the pros). |
| `home_team_id` | Int64 | Home team id (ESPN team id in college; null for a non-Division I side, which has none). |
| `away_team_id` | Int64 | Away team id (ESPN team id in college; null for a non-Division I side, which has none). |
| `stint_number` | Int64 | The matchup stint's place in the game, 1 for the first: a new stint starts when either side's five or the period changes. |
| `period` | Int64 | Period of the stint. |
| `clock_in` | Float64 | Period clock (seconds left) when the stint began: where the previous stint of the period ended, or the period's full length. |
| `clock_out` | Float64 | Period clock (seconds left) when the stint ended. |
| `seconds` | Float64 | Seconds the stint lasted, rounded to 6 places; a period's stints add up to its length, and a stint always has time on it (a substitution's 0-second half-made lineups fold into the next). |
| `minutes` | Float64 | `seconds` / 60. |
| `home_player_1` | String | Home on-floor player 1 of 5 (player ids sorted; null where fewer than five are known). |
| `home_player_2` | String | Home on-floor player 2 of 5 (player ids sorted; null where fewer than five are known). |
| `home_player_3` | String | Home on-floor player 3 of 5 (player ids sorted; null where fewer than five are known). |
| `home_player_4` | String | Home on-floor player 4 of 5 (player ids sorted; null where fewer than five are known). |
| `home_player_5` | String | Home on-floor player 5 of 5 (player ids sorted; null where fewer than five are known). |
| `away_player_1` | String | Away on-floor player 1 of 5 (player ids sorted; null where fewer than five are known). |
| `away_player_2` | String | Away on-floor player 2 of 5 (player ids sorted; null where fewer than five are known). |
| `away_player_3` | String | Away on-floor player 3 of 5 (player ids sorted; null where fewer than five are known). |
| `away_player_4` | String | Away on-floor player 4 of 5 (player ids sorted; null where fewer than five are known). |
| `away_player_5` | String | Away on-floor player 5 of 5 (player ids sorted; null where fewer than five are known). |
| `home_pts` | Int64 | Points the home side scored in the stint. |
| `away_pts` | Int64 | Points the away side scored in the stint. |
| `home_poss` | Int64 | Home possessions started in the stint. |
| `away_poss` | Int64 | Away possessions started in the stint. |
| `n_actions` | Int64 | Stint rows (actions) in the stint. |

**Example**

```python
from sportsdataverse.wbb import wbb_matchup_stints
wbb_matchup_stints(2025).head()
```

### wbb_official_seasons {#wbb_official_seasons}

`wbb_official_seasons(seasons: 'int | list[int]', *, season_type: 'int | None' = 2, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college official season profiles: games, fouls and FTA per game, pace and home splits.

One row per official and season over the completed games of `season_type` the official
worked. `fouls_per_game` and `fta_per_game` are both teams' totals from ESPN's team box;
`pace` is possessions (FGA - ORB + TOV + 0.475 FTA, the college free-throw weight, averaged over the
two teams) per 40 minutes, over the games' minutes including overtime; `home_win_pct` and
`home_minus_away_fouls` (home fouls less away fouls, per game) leave out neutral-site
games. Every rate has `<m>_n`, the games it is computed over. The release keys officials by
ESPN's `official_id`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). |
| `season_type` | `int \| None` | `2` | ESPN's season type: `2` regular season (default), `3` postseason; `None` keeps every type. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, official)`: `season`, `official_id` (Int64), `official_name`, `games`, `fouls_per_game`, `fta_per_game`, `pace`, `home_win_pct` and `home_minus_away_fouls`, each rate with its `_n`. A season without an officials release returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `official_id` | Int64 | ESPN official id where the officials release carries one (WNBA, WBB); null where it has names only (NBA, MBB). |
| `official_name` | String | Official's name, whitespace-normalized; the key when official_id is null. |
| `games` | Int64 | Completed games of the season type the officials table lists the official on. |
| `fouls_per_game` | Float64 | Both teams' fouls per game (ESPN team box fouls), over fouls_per_game_n games. |
| `fouls_per_game_n` | Int64 | Games with a two-team box behind fouls_per_game. |
| `fta_per_game` | Float64 | Both teams' free-throw attempts per game, over fta_per_game_n games. |
| `fta_per_game_n` | Int64 | Games with a two-team box behind fta_per_game. |
| `pace` | Float64 | Possessions (FGA - ORB + TOV + 0.44 FTA, averaged over the two teams) per regulation length (48 minutes NBA, 40 otherwise), over the games' minutes including overtime. |
| `pace_n` | Int64 | Games with a box possession estimate and a known last period behind pace. |
| `home_win_pct` | Float64 | Share of the official's non-neutral-site games with a recorded winner that the home team won. |
| `home_win_pct_n` | Int64 | Non-neutral-site games with a recorded home winner behind home_win_pct. |
| `home_minus_away_fouls` | Float64 | Home team's fouls minus the away team's, per non-neutral-site game. |
| `home_minus_away_fouls_n` | Int64 | Non-neutral-site games with a two-team box behind home_minus_away_fouls. |

**Example**

```python
from sportsdataverse.wbb.wbb_official_seasons import wbb_official_seasons
refs = wbb_official_seasons(2026)
refs.sort("fouls_per_game", descending=True).select("official_name", "games", "fouls_per_game").head()
```

### wbb_play_styles {#wbb_play_styles}

`wbb_play_styles(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college player play-style archetypes: box, shot and lineup-role features (BB-D20).

Delegates to `sportsdataverse.mbb.mbb_play_style.mbb_play_styles` with `league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons (2025+). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per qualifying `(player_id, season, team_id)`: the ESPN ids, `player`, `min` and the `archetype`, `cluster`, `dist_to_center`, `second_archetype` and `margin`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | ESPN athlete id of the player, as text (the box and shots releases' athlete id). |
| `season` | Int64 | Season (2026 is 2025-26). |
| `team_id` | String | ESPN team id of the team the player-season belongs to, as text. |
| `player` | String | Player's display name on ESPN. |
| `min` | Float64 | Season minutes; the qualifier is a quarter of the season's most minutes. |
| `archetype` | String | Play-style archetype: the label of the nearest frozen KMeans center to the player-season's within-season z-scored box, shot and lineup-role features. |
| `cluster` | Int64 | Index of the archetype's center in the bundled artifact (0-based). |
| `dist_to_center` | Float64 | Euclidean distance (z-space) to the archetype's center; small means a prototypical example. |
| `second_archetype` | String | The next-nearest archetype, the style a hybrid leans toward. |
| `margin` | Float64 | Distance to the second center minus distance to the nearest; small means a hybrid. |

**Example**

```python
from sportsdataverse.wbb import wbb_play_styles
wbb_play_styles(2026).group_by("archetype").len()
```

### wbb_player_game_expected_box {#wbb_player_game_expected_box}

`wbb_player_game_expected_box(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college points, rebounds and assists per player-game against his season, per minute and usage-adjusted.

For every played player-game: `<s>_base` is his season per-minute rate times the game's
minutes; `<s>_exp` scales that by the game's usage and minutes against his season's
(a Poisson model fitted on earlier seasons, scored on later held-out ones). Both use the
season without this game (over every game of the season), so a game is never in its own baseline.
`<s>_exp` is null before the model's first held-out season and where a usage is unknown.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (2026 is 2025-26). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(game_id, athlete_id)`: `season`, `season_type`, `team_id`, `minutes`, `usg_pct`, `pts` / `reb` / `ast`, the season-without-the-game `rate_games` / `rate_minutes` / `rate_usg_pct`, and `pts_base` / `reb_base` / `ast_base` / `pts_exp` / `reb_exp` / `ast_exp`. A season without a release returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `season_type` | Int64 | ESPN season type of the game (2 regular season, 3 postseason, 5 NBA play-in). |
| `game_id` | Int64 | ESPN game id, the join key to the schedule and the player box score. |
| `team_id` | Int64 | ESPN team id of the player's team in the game. |
| `athlete_id` | Int64 | ESPN athlete id of the player, the join key to the player box score. |
| `minutes` | Float64 | Minutes played in the game (above 0: a player who did not play has no row). |
| `usg_pct` | Float64 | Usage: 100 x uses x (team minutes / 5) / (minutes x team uses), uses = FGA + 0.44 FTA + TOV, the team sums over that team-game's players; null where a player of the team-game lacks a count. |
| `pts` | Int64 | Points in the game. |
| `reb` | Int64 | Rebounds in the game. |
| `ast` | Int64 | Assists in the game. |
| `rate_games` | Int64 | Games of the season without this one (the pros' regular season, every college game) that the expectations read. |
| `rate_minutes` | Float64 | Minutes of those games. |
| `rate_usg_pct` | Float64 | Season usage without this game: 100 x sum(uses) / sum(minutes x team uses / (team minutes / 5)); null where no game of it has a usage. |
| `pts_base` | Float64 | Expected points at the per-minute rate: the season-without-this-game points per minute times the game's minutes; null when that season has no minutes. |
| `reb_base` | Float64 | Expected rebounds at the per-minute rate, as pts_base. |
| `ast_base` | Float64 | Expected assists at the per-minute rate, as pts_base. |
| `pts_exp` | Float64 | Usage-adjusted expected points: pts_base x exp(a + b_usg ln(usg_pct / rate_usg_pct) + b_min ln(minutes / rate minutes per game)), a Poisson fit on earlier seasons (sportsdataverse._common.player_box_expected); null before the model's first held-out season or without both usages. |
| `reb_exp` | Float64 | Usage-adjusted expected rebounds, as pts_exp. |
| `ast_exp` | Float64 | Usage-adjusted expected assists, as pts_exp. |

**Example**

```python
import polars as pl
from sportsdataverse.wbb.wbb_player_box_expected import wbb_player_game_expected_box
games = wbb_player_game_expected_box(2026)
games.with_columns((pl.col("pts") - pl.col("pts_exp")).alias("pts_vs_exp")).sort("pts_vs_exp").tail()
```

### wbb_player_on_off {#wbb_player_on_off}

`wbb_player_on_off(seasons: 'int | list[int]', *, min_poss: 'int' = 200, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college player on/off: each player's team with her on the floor and without her.

Delegates to `sportsdataverse.mbb.mbb_player_on_off.mbb_player_on_off` with
`league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `min_poss` | `int` | `200` | The rank gate, offensive plus defensive possessions both on and off the floor (default 200). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, team_id, player_id)`: `games`, `team_games`, the `_on` and `_off` totals and ratings, `<rating>_diff`, the ranks and the sample sizes. `poss_on + poss_off` is the team's possessions. See the mbb core for the definitions.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `team_id` | Int64 | ESPN team id; a non-D1 team has none and gets no rows. |
| `player_id` | String | stats.ncaa.org player id (there is no NCAA-to-ESPN player crosswalk yet). |
| `games` | Int64 | Games the player was on the floor for the team. |
| `team_games` | Int64 | Games the team played in the season (with play-by-play and possessions); games well short of it marks a player who missed time or was with the team for part of the season. |
| `minutes_on` | Float64 | Game-clock minutes of the team's season with the player on the floor. |
| `poss_on` | Int64 | The team's offensive possessions with the player on the floor (a possession belongs to the five on the floor when it starts). |
| `opp_poss_on` | Int64 | The team's defensive possessions with the player on the floor. |
| `pts_on` | Int64 | The team's points with the player on the floor, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts_on` | Int64 | The opponent's points with the player on the floor, credited as pts_on is. |
| `plus_minus_on` | Int64 | pts_on - opp_pts_on. |
| `off_rtg_on` | Float64 | Offensive rating with the player on the floor: pts_on per 100 poss_on; null with no possessions. |
| `def_rtg_on` | Float64 | Defensive rating with the player on the floor: opp_pts_on per 100 opp_poss_on; null with no possessions. |
| `net_rtg_on` | Float64 | Net rating with the player on the floor: off_rtg_on - def_rtg_on; null when either is null. |
| `minutes_off` | Float64 | Game-clock minutes with the player off the floor: the rest of the team's season, the games they missed included (and, for a player traded or signed mid-season, the games before they joined or after they left). |
| `poss_off` | Int64 | The team's offensive possessions with the player off the floor: the rest of the team's season, the games they missed included (and, for a player traded or signed mid-season, the games before they joined or after they left) (a possession belongs to the five on the floor when it starts). |
| `opp_poss_off` | Int64 | The team's defensive possessions with the player off the floor: the rest of the team's season, the games they missed included (and, for a player traded or signed mid-season, the games before they joined or after they left). |
| `pts_off` | Int64 | The team's points with the player off the floor: the rest of the team's season, the games they missed included (and, for a player traded or signed mid-season, the games before they joined or after they left), each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts_off` | Int64 | The opponent's points with the player off the floor: the rest of the team's season, the games they missed included (and, for a player traded or signed mid-season, the games before they joined or after they left), credited as pts_off is. |
| `plus_minus_off` | Int64 | pts_off - opp_pts_off. |
| `off_rtg_off` | Float64 | Offensive rating with the player off the floor: the rest of the team's season, the games they missed included (and, for a player traded or signed mid-season, the games before they joined or after they left): pts_off per 100 poss_off; null with no possessions. |
| `def_rtg_off` | Float64 | Defensive rating with the player off the floor: the rest of the team's season, the games they missed included (and, for a player traded or signed mid-season, the games before they joined or after they left): opp_pts_off per 100 opp_poss_off; null with no possessions. |
| `net_rtg_off` | Float64 | Net rating with the player off the floor: the rest of the team's season, the games they missed included (and, for a player traded or signed mid-season, the games before they joined or after they left): off_rtg_off - def_rtg_off; null when either is null. |
| `off_rtg_diff` | Float64 | On-off offensive rating: off_rtg_on - off_rtg_off; null when either is null. |
| `def_rtg_diff` | Float64 | On-off defensive rating: def_rtg_on - def_rtg_off; null when either is null. |
| `net_rtg_diff` | Float64 | On-off net rating: net_rtg_on - net_rtg_off; null when either is null. |
| `off_rtg_on_rank` | Float64 | Rank of off_rtg_on within the season, league-wide (1 = best, highest first, ties averaged), among players with at least min_poss possessions (offense plus defense) both on and off the floor (default 200), whose off_rtg_on_n is at least 240 offensive possessions on the floor (the sample at which the rate was, on the fit seasons, half signal, rate_gates); null under that gate or below 10 qualifiers. |
| `def_rtg_on_rank` | Float64 | Rank of def_rtg_on within the season, league-wide (1 = best, lowest first, ties averaged), among players with at least min_poss possessions (offense plus defense) both on and off the floor (default 200), whose def_rtg_on_n is at least 590 defensive possessions on the floor (the sample at which the rate was, on the fit seasons, half signal, rate_gates); null under that gate or below 10 qualifiers. |
| `net_rtg_on_rank` | Float64 | Rank of net_rtg_on within the season, league-wide (1 = best, highest first, ties averaged), among players with at least min_poss possessions (offense plus defense) both on and off the floor (default 200), whose net_rtg_on_n is at least 600 possessions on the floor (offense plus defense) (the sample at which the rate was, on the fit seasons, half signal, rate_gates); null under that gate or below 10 qualifiers. |
| `off_rtg_diff_rank` | Float64 | Rank of off_rtg_diff within the season, league-wide (1 = best, highest first, ties averaged), among players with at least min_poss possessions (offense plus defense) both on and off the floor (default 200), and never for off_rtg_diff: its reliability never comes near half signal on a season's sample (rate_gates); null under that gate or below 10 qualifiers. |
| `def_rtg_diff_rank` | Float64 | Rank of def_rtg_diff within the season, league-wide (1 = best, lowest first, ties averaged), among players with at least min_poss possessions (offense plus defense) both on and off the floor (default 200), and never for def_rtg_diff: its reliability never comes near half signal on a season's sample (rate_gates); null under that gate or below 10 qualifiers. |
| `net_rtg_diff_rank` | Float64 | Rank of net_rtg_diff within the season, league-wide (1 = best, highest first, ties averaged), among players with at least min_poss possessions (offense plus defense) both on and off the floor (default 200), and never for net_rtg_diff: its reliability never comes near half signal on a season's sample (rate_gates); null under that gate or below 10 qualifiers. |
| `off_rtg_on_pct` | Float64 | Percentile of off_rtg_on among the same qualified players: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null where the rank is. |
| `def_rtg_on_pct` | Float64 | Percentile of def_rtg_on among the same qualified players: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null where the rank is. |
| `net_rtg_on_pct` | Float64 | Percentile of net_rtg_on among the same qualified players: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null where the rank is. |
| `off_rtg_diff_pct` | Float64 | Percentile of off_rtg_diff among the same qualified players: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null where the rank is. |
| `def_rtg_diff_pct` | Float64 | Percentile of def_rtg_diff among the same qualified players: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null where the rank is. |
| `net_rtg_diff_pct` | Float64 | Percentile of net_rtg_diff among the same qualified players: 100 * (n + 1 - rank) / (n + 1), n the number ranked; null where the rank is. |
| `off_rtg_on_n` | Int64 | Sample size of off_rtg_on: poss_on. |
| `def_rtg_on_n` | Int64 | Sample size of def_rtg_on: opp_poss_on. |
| `net_rtg_on_n` | Int64 | Sample size of net_rtg_on: poss_on + opp_poss_on. |
| `off_rtg_off_n` | Int64 | Sample size of off_rtg_off: poss_off. |
| `def_rtg_off_n` | Int64 | Sample size of def_rtg_off: opp_poss_off. |
| `net_rtg_off_n` | Int64 | Sample size of net_rtg_off: poss_off + opp_poss_off. |
| `off_rtg_diff_n` | Int64 | Sample size of off_rtg_diff: the smaller of off_rtg_on_n and off_rtg_off_n. |
| `def_rtg_diff_n` | Int64 | Sample size of def_rtg_diff: the smaller of def_rtg_on_n and def_rtg_off_n. |
| `net_rtg_diff_n` | Int64 | Sample size of net_rtg_diff: the smaller of net_rtg_on_n and net_rtg_off_n. |

**Example**

```python
from sportsdataverse.wbb import wbb_player_on_off
wbb_player_on_off(2025).sort("net_rtg_diff_rank").head()
```

### wbb_player_season_box_rates {#wbb_player_season_box_rates}

`wbb_player_season_box_rates(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college per-36 points, rebounds and assists per player-season, ranked, with the season usage.

Over every game of the season, from ESPN's player box. `pts_per36` / `reb_per36` /
`ast_per36` are 36 x the total / minutes, each with `_n` (the minutes) and
`_rank` / `_pct` among the season's players whose minutes reach the rate's gate (the
minutes at which it is half signal on odd / even games). `usg_pct` is the season usage
(FGA + 0.44 FTA + TOV over the team's while on the floor), not ranked.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (2026 is 2025-26). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, athlete_id)` (the ESPN id): `team_id` (his last game's team), `games`, `minutes`, `pts` / `reb` / `ast`, `usg_pct` with `usg_pct_n`, and the three per-36 rates with `_n` / `_rank` / `_pct`. A season without a release returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `athlete_id` | Int64 | ESPN athlete id of the player, the join key to the player box score. |
| `team_id` | Int64 | ESPN team id of the player's last game of the season (a traded player has one row). |
| `games` | Int64 | Games played (the pros' regular season, every college game). |
| `minutes` | Float64 | Minutes played in those games. |
| `pts` | Int64 | Points in those games. |
| `reb` | Int64 | Rebounds in those games. |
| `ast` | Int64 | Assists in those games. |
| `usg_pct` | Float64 | Season usage: 100 x sum(uses) / sum(minutes x team uses / (team minutes / 5)), uses = FGA + 0.44 FTA + TOV; not ranked. |
| `usg_pct_n` | Int64 | Minutes of the games with a usage behind usg_pct. |
| `pts_per36` | Float64 | Points per 36 minutes: 36 x pts / minutes. |
| `pts_per36_n` | Int64 | Minutes behind pts_per36. |
| `reb_per36` | Float64 | Rebounds per 36 minutes: 36 x reb / minutes. |
| `reb_per36_n` | Int64 | Minutes behind reb_per36. |
| `ast_per36` | Float64 | Assists per 36 minutes: 36 x ast / minutes. |
| `ast_per36_n` | Int64 | Minutes behind ast_per36. |
| `pts_per36_rank` | Float64 | Rank of pts_per36 in the league-season (1 best, average ties) among players whose minutes reach its gate (split-half r = 0.5); null under the gate or with fewer than 10 qualifiers. |
| `pts_per36_pct` | Float64 | Percentile of pts_per36 among the same qualifiers, 100 (n + 1 - rank) / (n + 1). |
| `reb_per36_rank` | Float64 | Rank of reb_per36 in the league-season (1 best, average ties) among players whose minutes reach its gate (split-half r = 0.5); null under the gate or with fewer than 10 qualifiers. |
| `reb_per36_pct` | Float64 | Percentile of reb_per36 among the same qualifiers, 100 (n + 1 - rank) / (n + 1). |
| `ast_per36_rank` | Float64 | Rank of ast_per36 in the league-season (1 best, average ties) among players whose minutes reach its gate (split-half r = 0.5); null under the gate or with fewer than 10 qualifiers. |
| `ast_per36_pct` | Float64 | Percentile of ast_per36 among the same qualifiers, 100 (n + 1 - rank) / (n + 1). |

**Example**

```python
from sportsdataverse.wbb.wbb_player_box_expected import wbb_player_season_box_rates
rates = wbb_player_season_box_rates(2026)
rates.sort("pts_per36_rank").select("athlete_id", "minutes", "pts_per36", "pts_per36_pct").head()
```

### wbb_player_season_ranks {#wbb_player_season_ranks}

`wbb_player_season_ranks(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college basketball player leaderboards: per-game, per-36 and shooting rates ranked over a minutes minimum.

One row per player over every game, postseason included,
from ESPN's player box. A player is `qualified` with a quarter of the 40 minutes a game of a
full team-season to date (`min_minutes`: 320 minutes in 2025-26). Only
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
from sportsdataverse.wbb.wbb_player_box_expected import wbb_player_season_ranks
ranks = wbb_player_season_ranks(2026)
ranks.sort("pts_pg_rank").select("athlete_id", "games", "pts_pg", "pts_pg_rank").head(10)
```

### wbb_player_shot_zones {#wbb_player_shot_zones}

`wbb_player_shot_zones(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college season shot profile by zone per player: rim / mid / corner 3 / above-the-break 3.

Delegates to `sportsdataverse.mbb.mbb_shot_zone_profiles.mbb_player_shot_zones` with
`league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, team_id, player_id)`: `games`, `fga`, `fgm`, `unlocated_fga`, each zone's attempts, makes, assisted makes, `_fg_pct` / `_freq` / `_ast_pct` and the `_n` / `_rank` / `_pct` columns. See the mbb core for the definitions.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `team_id` | Int64 | The team's ESPN team id (Int64). |
| `player_id` | String | stats.ncaa.org player id (text). |
| `player_name` | String | Player name as the shots release spells it. |
| `games` | Int64 | The player's games with at least one field-goal attempt for this team. |
| `fga` | Int64 | Field-goal attempts by the player (games). |
| `fgm` | Int64 | Field goals made by the player. |
| `unlocated_fga` | Int64 | Attempts by the player with no real location (the WNBA's 1997-2010 hoop-center placeholders; 0 elsewhere): counted in fga, in no zone. |
| `rim_fga` | Int64 | Attempts by the player at the rim (under 4 ft, the shot chart's rim zone). |
| `rim_fgm` | Int64 | Makes by the player at the rim (under 4 ft, the shot chart's rim zone). |
| `rim_ast` | Int64 | Assisted makes by the player at the rim (under 4 ft, the shot chart's rim zone). |
| `mid_fga` | Int64 | Attempts by the player in the mid zone (every other two: the chart's paint and mid-range). |
| `mid_fgm` | Int64 | Makes by the player in the mid zone (every other two: the chart's paint and mid-range). |
| `mid_ast` | Int64 | Assisted makes by the player in the mid zone (every other two: the chart's paint and mid-range). |
| `corner_3_fga` | Int64 | Attempts by the player from the corner (a three with \|x\| >= 21 ft and \|y\| <= 9 ft, the baseline band). |
| `corner_3_fgm` | Int64 | Makes by the player from the corner (a three with \|x\| >= 21 ft and \|y\| <= 9 ft, the baseline band). |
| `corner_3_ast` | Int64 | Assisted makes by the player from the corner (a three with \|x\| >= 21 ft and \|y\| <= 9 ft, the baseline band). |
| `above_break_3_fga` | Int64 | Attempts by the player from above the break (every other three). |
| `above_break_3_fgm` | Int64 | Makes by the player from above the break (every other three). |
| `above_break_3_ast` | Int64 | Assisted makes by the player from above the break (every other three). |
| `rim_fg_pct` | Float64 | rim_fgm / rim_fga; null with no attempt. |
| `rim_freq` | Float64 | rim_fga / (fga - unlocated_fga): the zone's share of the located attempts (the four zones add up to 1); null with none. |
| `rim_ast_pct` | Float64 | Share of rim_fgm that were assisted, over the makes linked to a play-by-play row (whose assist is known); null with none. |
| `mid_fg_pct` | Float64 | mid_fgm / mid_fga; null with no attempt. |
| `mid_freq` | Float64 | mid_fga / (fga - unlocated_fga): the zone's share of the located attempts (the four zones add up to 1); null with none. |
| `mid_ast_pct` | Float64 | Share of mid_fgm that were assisted, over the makes linked to a play-by-play row (whose assist is known); null with none. |
| `corner_3_fg_pct` | Float64 | corner_3_fgm / corner_3_fga; null with no attempt. |
| `corner_3_freq` | Float64 | corner_3_fga / (fga - unlocated_fga): the zone's share of the located attempts (the four zones add up to 1); null with none. |
| `corner_3_ast_pct` | Float64 | Share of corner_3_fgm that were assisted, over the makes linked to a play-by-play row (whose assist is known); null with none. |
| `above_break_3_fg_pct` | Float64 | above_break_3_fgm / above_break_3_fga; null with no attempt. |
| `above_break_3_freq` | Float64 | above_break_3_fga / (fga - unlocated_fga): the zone's share of the located attempts (the four zones add up to 1); null with none. |
| `above_break_3_ast_pct` | Float64 | Share of above_break_3_fgm that were assisted, over the makes linked to a play-by-play row (whose assist is known); null with none. |
| `rim_fg_pct_n` | Int64 | Sample size of rim_fg_pct: rim_fga. |
| `rim_freq_n` | Int64 | Sample size of rim_freq: located attempts (fga - unlocated_fga). |
| `rim_ast_pct_n` | Int64 | Sample size of rim_ast_pct: makes linked to a play-by-play row in the zone. |
| `mid_fg_pct_n` | Int64 | Sample size of mid_fg_pct: mid_fga. |
| `mid_freq_n` | Int64 | Sample size of mid_freq: located attempts (fga - unlocated_fga). |
| `mid_ast_pct_n` | Int64 | Sample size of mid_ast_pct: makes linked to a play-by-play row in the zone. |
| `corner_3_fg_pct_n` | Int64 | Sample size of corner_3_fg_pct: corner_3_fga. |
| `corner_3_freq_n` | Int64 | Sample size of corner_3_freq: located attempts (fga - unlocated_fga). |
| `corner_3_ast_pct_n` | Int64 | Sample size of corner_3_ast_pct: makes linked to a play-by-play row in the zone. |
| `above_break_3_fg_pct_n` | Int64 | Sample size of above_break_3_fg_pct: above_break_3_fga. |
| `above_break_3_freq_n` | Int64 | Sample size of above_break_3_freq: located attempts (fga - unlocated_fga). |
| `above_break_3_ast_pct_n` | Int64 | Sample size of above_break_3_ast_pct: makes linked to a play-by-play row in the zone. |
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

**Example**

```python
from sportsdataverse.wbb import wbb_player_shot_zones
wbb_player_shot_zones(2025).sort("rim_fga", descending=True).head()
```

### wbb_player_war {#wbb_player_war}

`wbb_player_war(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college WAR and VORP per player-season, from our box BPM.

Delegates to `sportsdataverse.mbb.mbb_player_war.mbb_player_war` with
`league="womens"`. Box BPM covers every D1 team from 2017 (about 80 teams in 2014-2016).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, player_id)` of a D1 team: `player_name`, `team_id`, `teams`, `min`, `poss`, `rating`, `vorp`, `war` and the `_rank` / `_pct` / `_n` columns. See the mbb core for the definitions.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `player_id` | String | The player's ESPN athlete id, as text (the box-score id the college player-value models key on). |
| `player_name` | String | Player name, from the box score. |
| `team_id` | String | ESPN team id of the Division I team they played the most possessions for. |
| `teams` | Int64 | How many Division I teams they played for. |
| `team_ids` | String | Every team they played for that season, comma-separated, most possessions first (the first is team_id); roster_tiers puts them on each. |
| `conference_id` | String | ESPN conference id of team_id that season (college_teams over the schedule release); null for a team the schedule gives no Division I conference. |
| `min` | Float64 | Minutes in the season's box scores. |
| `poss` | Float64 | Possessions: minutes / 40 * the team's adjusted tempo (mbb_team_ratings adj_tempo, possessions per 40 minutes). College has no published on-court possessions for every game. The minutes basis of vorp and war. |
| `rating` | Float64 | Points per 100 possessions above an average Division I player: box BPM (mbb_box_bpm, model 1 of the player-value spine), re-anchored to the team (team mean = adjusted efficiency margin minus the D1 mean, / 5) and centered so the D1 possession-weighted mean is 0. |
| `vorp` | Float64 | Value over replacement player: (rating - R) * poss / the season's possessions per D1 team, R the league's replacement level (REPLACEMENT_LEVEL; MBB -1.66, WBB -1.99 per 100). A season of possessions at R + 1 is a VORP of 1. |
| `war` | Float64 | Wins above replacement against an average D1 schedule: (rating - R) * poss / 100 / points per win (PTS_PER_WIN; MBB 38.91, WBB 47.10). 0 at replacement level; a replacement team wins about .35. |
| `war_lo` | Float64 | Low end of the nominal 90% interval for war (5th percentile of 1000 bootstrap replicates, each team-season seeded on its own): each team-season's games resampled with replacement (a game's player possessions, team possessions and margin move together), then their possessions, the team net rating, the anchoring and the centering recomputed. The source ratings and the replacement level are held fixed, so this is the sampling uncertainty of the team side and the playing time (in college the replicate's adjusted net rating is the adjusted rating plus the change in the raw one). It leaves out the uncertainty in box BPM itself; no column gives that, and the coverage has not been tested. |
| `war_hi` | Float64 | High end of the nominal 90% interval for war (95th percentile of the same 1000 game-resampled replicates as war_lo). Like war_lo, it leaves out the uncertainty in the rating itself. |
| `vorp_rank` | Float64 | Rank of vorp within the season among every player (1 = most; ties average); null under 10 players. |
| `war_rank` | Float64 | Rank of war within the season among every player (1 = most; ties average); null under 10 players. |
| `vorp_pct` | Float64 | Percentile of vorp within the season: 100 * (n + 1 - rank) / (n + 1), n the players ranked; null when the rank is null. |
| `war_pct` | Float64 | Percentile of war within the season: 100 * (n + 1 - rank) / (n + 1), n the players ranked; null when the rank is null. |
| `vorp_n` | Int64 | Sample size of vorp: on-court possessions, rounded. |
| `war_n` | Int64 | Sample size of war: on-court possessions, rounded. |
| `war_tier` | String | Depth-ladder tier by WAR percentile within the season's tier cohort, the players with on-court possessions of at least a tenth of the season's possessions per team (TIER_MIN_POSS_SHARE): Star (95 or more), Starter (80 to under 95), Rotation (50 to under 80), Bench (20 to under 50), Fringe (under 20), about the top 5%, then 15%, 30%, 30% and 20%, to within a player at each floor. The percentile is 100 * (n + 1 - rank) / (n + 1) among the cohort, not war_pct. Null under the possession floor (a call-up who barely played) and in a season whose cohort is under ten players. |
| `war_tier_conf` | String | war_tier's ladder within the season's conference (their team_id's), over the same possession floor: Star (95 or more), Starter (80 to under 95), Rotation (50 to under 80), Bench (20 to under 50), Fringe (under 20). Null under the floor, with no conference, or in a conference whose cohort is under ten players. |
| `pts_pg` | Float64 | Points per game they played (minutes over 0), from the ESPN box rows of their Division I games. |
| `reb_pg` | Float64 | Rebounds per game they played (minutes over 0), from the ESPN box rows of their Division I games. |
| `ast_pg` | Float64 | Assists per game they played (minutes over 0), from the ESPN box rows of their Division I games. |
| `pts_pg_rank` | Float64 | Rank of pts_pg among the season's players with at least the games gate (1 game); 1 = most, ties averaged. Null under ten ranked players. |
| `reb_pg_rank` | Float64 | Rank of reb_pg among the season's players with at least the games gate (2 games); 1 = most, ties averaged. Null under ten ranked players. |
| `ast_pg_rank` | Float64 | Rank of ast_pg among the season's players with at least the games gate (2 games); 1 = most, ties averaged. Null under ten ranked players. |
| `pts_pg_pct` | Float64 | Percentile of pts_pg_rank: 100 * (n + 1 - rank) / (n + 1), n the ranked players. |
| `reb_pg_pct` | Float64 | Percentile of reb_pg_rank: 100 * (n + 1 - rank) / (n + 1), n the ranked players. |
| `ast_pg_pct` | Float64 | Percentile of ast_pg_rank: 100 * (n + 1 - rank) / (n + 1), n the ranked players. |
| `pts_pg_n` | Int64 | Games behind pts_pg: the games they played (0 with no box line). |
| `reb_pg_n` | Int64 | Games behind reb_pg: the games they played (0 with no box line). |
| `ast_pg_n` | Int64 | Games behind ast_pg: the games they played (0 with no box line). |

**Example**

```python
from sportsdataverse.wbb import wbb_player_war
wbb_player_war(2025).select("player_name", "rating", "war").head()
```

### wbb_player_wowy {#wbb_player_wowy}

`wbb_player_wowy(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college WOWY pairs: a team's season with two teammates together, apart and both off.

Delegates to `sportsdataverse.mbb.mbb_player_on_off.mbb_player_wowy` with
`league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, team_id, player_id_a, player_id_b)`: the `_both`, `_a_only`, `_b_only` and `_neither` totals, which add up to the team's season, and ratings (not additive: recompute them from summed totals). See the mbb core for the definitions.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `team_id` | Int64 | ESPN team id; a non-D1 team has none and gets no rows. |
| `player_id_a` | String | The first player of the pair, the smaller id as a string. |
| `player_id_b` | String | The second player of the pair, the larger id as a string. |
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

**Example**

```python
from sportsdataverse.wbb import wbb_player_wowy
wbb_player_wowy(2025).sort("minutes_both", descending=True).head()
```

### wbb_situational_lineup {#wbb_situational_lineup}

`wbb_situational_lineup(seasons: 'int | list[int]', *, top_n: 'int' = 25, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college five-man unit splits by situation.

Delegates to `sportsdataverse.mbb.mbb_situational.mbb_situational_lineup` with `league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). |
| `top_n` | `int` | `25` | As `wbb_situational_team`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, team_id, lineup_id, family, split)` with the columns of `sportsdataverse.nba.nba_situational.nba_situational_lineup` (String player ids).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `team_id` | Int64 | ESPN team id of the team (Int64). |
| `lineup_id` | String | The five player ids of the unit on the floor as the possession starts, sorted and joined with '-' (BB-D4's id). |
| `player_1` | String | Player 1 of the unit, in lineup_id order. |
| `player_2` | String | Player 2 of the unit, in lineup_id order. |
| `player_3` | String | Player 3 of the unit, in lineup_id order. |
| `player_4` | String | Player 4 of the unit, in lineup_id order. |
| `player_5` | String | Player 5 of the unit, in lineup_id order. |
| `family` | String | The split family: all, clutch, period, half, garbage, score, venue, opponent or play_type (college has no second-chance flag, so no chance family); within a family the splits add up to the all row. |
| `split` | String | The split: all; clutch / not_clutch; p1..p4 / ot (p1, p2 for halves); h1 / h2 / ot; garbage_time / not_garbage_time; leading / tied / trailing; home / away / neutral; vs_top / vs_rest; transition / half_court. |
| `games` | Int64 | Games with at least one possession in the split (does not add up across a family). |
| `minutes` | Float64 | Game-clock minutes of the split's possessions (seconds / 60). |
| `seconds` | Float64 | Game-clock seconds of the split's possessions: each possession's start clock minus its end clock. |
| `poss` | Int64 | Offensive possessions in the split. |
| `opp_poss` | Int64 | Defensive possessions in the split. |
| `pts` | Int64 | Points scored on the offensive possessions. |
| `opp_pts` | Int64 | Points allowed on the defensive possessions. |
| `plus_minus` | Int64 | Plus-minus over the split: pts - opp_pts. |
| `off_rtg` | Float64 | Offensive rating: pts per 100 poss; null with no offensive possessions. |
| `def_rtg` | Float64 | Defensive rating: opp_pts per 100 opp_poss; null with no defensive possessions. |
| `net_rtg` | Float64 | Net rating: off_rtg - def_rtg; null when either is null. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: poss. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: opp_poss. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: poss + opp_poss. |

**Example**

```python
from sportsdataverse.wbb import wbb_situational_lineup
wbb_situational_lineup(2026).filter(split="transition").sort("poss", descending=True).head()
```
