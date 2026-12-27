---
title: "NFL dataset loaders — Advanced stats: st–team"
sidebar_label: "Advanced stats: st–team"
sidebar_position: 2
description: "NFL dataset loaders — Advanced stats: st–team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Advanced stats: st–team

## load_nfl_adv_st_blocks

Release: [espn_nfl_adv_st_blocks](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_blocks) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_st_blocks/adv_st_blocks_{season}.parquet`

:::caution[Coverage]
One row per (game, blocking team, player) for every named punt or field-goal block: the st_blocks section of sdv-py's football.usage_box.create_usage_box. A game with no named block has no row, so a season holds a few dozen rows. player_id is cast to Int64. Published 2005-2026 (no 2002-2004 asset); a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_st_blocks-returns}

| col_name | type | description |
|---|---|---|
| `def_pos_team_id` | Int64 | ESPN team id of the team that made the block (Int64): the punt's return team for a punt block, the play's defense for a field-goal block. |
| `def_pos_team` | String | Display name of the team in def_pos_team_id, resolved by the producer from the game header's competitors. |
| `player_id` | Int64 | ESPN athlete id of the blocker, cast to Int64 by the loader (published as a numeric String); null when the play named him without an id, the row then keyed on the name. |
| `player_name` | String | Blocker's name as the play carries it (abbreviated text names such as "G.Rousseau" are common). |
| `punt_blocks` | Int64 | Punts the player blocked in the game (credited as the punt-block player). |
| `fg_blocks` | Int64 | Field-goal attempts the player blocked in the game (credited as the field-goal-block player). |
| `blocks` | Int64 | punt_blocks plus fg_blocks. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_st_blocks(seasons=2026)
```

## load_nfl_adv_st_kickers

Release: [espn_nfl_adv_st_kickers](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_kickers) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_st_kickers/adv_st_kickers_{season}.parquet`

:::caution[Coverage]
One row per (game, kicking team, kicker): the st_kickers section of sdv-py's football.usage_box.create_usage_box over the kickoffs, field goals and extra points that stood; a kicker's plays merge into one row when his id or name matches across them. player_id is cast to Int64. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005)); 2002-2004 lack kickoff yardage, blocked kicks and extra points (kickoff touchbacks and returns allowed are filled), and about a quarter of their rows have no player_id; those carry a team abbreviation or city in player_name (e.g. "SF", "Chicago"). A season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_st_kickers-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the kicking team, the kicker's own team (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id, resolved by the producer from the game header's competitors. |
| `player_id` | Int64 | ESPN athlete id of the kicker, cast to Int64 by the loader (published as a numeric String); null when every play named him without an id (abbreviated text names such as "C.Boswell"; about a quarter of 2002-2004 rows, 7-15% from 2014), the row then keyed on the name. |
| `player_name` | String | Kicker's name as the plays carry it, full or abbreviated (e.g. "J.Karty"). |
| `kickoffs` | Int64 | Kickoffs by the kicker that stood. |
| `kickoff_yards` | Float64 | Kickoff distance (yds_kickoff) summed over those kickoffs. 0 or null on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `kickoff_touchbacks` | Int64 | Kickoffs that resulted in a touchback. |
| `kickoff_onside` | Int64 | Onside kicks attempted by the kicker. 0 or null on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `kickoff_out_of_bounds` | Int64 | Kickoffs that went out of bounds. 0 or null on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `kickoff_returns_allowed` | Int64 | Kickoffs that were returned: not a touchback, onside kick, out of bounds or fair catch, and with a named returner. |
| `kickoff_return_yards_allowed` | Float64 | Return yards on the returned kickoffs. 0 or null on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `kickoff_return_tds_allowed` | Int64 | Returned kickoffs taken back for a touchdown; 0 or null on every 2002-2004 row, and 0 on every row of 2016 and 2019-2022 although the NFL had kickoff-return touchdowns then, so those seasons undercount them. |
| `kickoff_epa` | Float64 | Play EPA summed over the kickoffs from the kicking side (the play EPA negated, since the receiving team is the possession team on a kickoff). |
| `fg_attempts` | Int64 | Field-goal attempts by the kicker that stood. |
| `fg_made` | Int64 | Field goals made by the kicker. |
| `fg_long` | Float64 | Longest field goal made in the game, in yards (yds_fg); null when he made none. |
| `fg_blocked` | Int64 | Field-goal attempts that were blocked (a blocker is named or the result says blocked). Null on every kicker row of a game with no field-goal attempt. 0 or null on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `fg_0_39_attempts` | Int64 | Field-goal attempts from under 40 yards. Null on every kicker row of a game with no field-goal attempt. |
| `fg_0_39_made` | Int64 | Field goals made from under 40 yards. Null on every kicker row of a game with no field-goal attempt. |
| `fg_40_49_attempts` | Int64 | Field-goal attempts from 40 to 49 yards. Null on every kicker row of a game with no field-goal attempt. |
| `fg_40_49_made` | Int64 | Field goals made from 40 to 49 yards. Null on every kicker row of a game with no field-goal attempt. |
| `fg_50_plus_attempts` | Int64 | Field-goal attempts from 50 yards or more. Null on every kicker row of a game with no field-goal attempt. |
| `fg_50_plus_made` | Int64 | Field goals made from 50 yards or more. Null on every kicker row of a game with no field-goal attempt. |
| `fg_epa` | Float64 | Play EPA summed over the kicker's field-goal attempts (the kicking team has possession). Null on every kicker row of a game with no field-goal attempt. |
| `xp_attempts` | Int64 | Extra-point kick attempts by the kicker that stood. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `xp_made` | Int64 | Extra-point kicks made by the kicker. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `kickoff_avg` | Float64 | kickoff_yards / kickoffs; null with no kickoffs, and 0 in 2002-2004 where kickoff yardage is missing. |
| `kickoff_touchback_rate` | Float64 | kickoff_touchbacks / kickoffs; null with no kickoffs. |
| `kickoff_return_avg_allowed` | Float64 | kickoff_return_yards_allowed / kickoff_returns_allowed; null with no returns allowed, and 0 in 2002-2004 where return yardage is missing. |
| `fg_pct` | Float64 | fg_made / fg_attempts as a 0-to-1 fraction; null with no attempts. |
| `xp_pct` | Float64 | xp_made / xp_attempts as a 0-to-1 fraction; null with no attempts, so null on every 2002-2004 row. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_st_kickers(seasons=2026)
```

## load_nfl_adv_st_punters

Release: [espn_nfl_adv_st_punters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_punters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_st_punters/adv_st_punters_{season}.parquet`

:::caution[Coverage]
One row per (game, punting team, punter): the st_punters section of sdv-py's football.usage_box.create_usage_box over the punts that stood; net punting is gross yards minus return yards minus 20 per touchback. player_id is cast to Int64. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005)); 2002-2004 carry punt counts, returns and EPA but no punt yardage or outcomes, so their gross and net columns read 0 or below. A season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_st_punters-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the punting team, the punter's own team (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id, resolved by the producer from the game header's competitors. |
| `player_id` | Int64 | ESPN athlete id of the punter, cast to Int64 by the loader (published as a numeric String); null when the plays named him without an id, the row then keyed on the name. |
| `player_name` | String | Punter's name as the plays carry it. |
| `punts` | Int64 | Punts by the punter that stood. |
| `punt_yards` | Float64 | Gross punt distance (yds_punted) summed over the punts. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `punt_long` | Float64 | Longest punt in the game, in yards; 0 or null on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `punt_touchbacks` | Int64 | Punts that resulted in a touchback. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `punt_inside_20` | Int64 | Punts that landed inside the receiving team's 20: yards to the end zone at the snap minus punt distance between 0 and 20, touchbacks excluded. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `punt_fair_catches` | Int64 | Punts that were fair caught. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `punt_downed` | Int64 | Punts downed by the coverage team. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `punt_out_of_bounds` | Int64 | Punts that went out of bounds. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `punt_blocked` | Int64 | Punts by the punter that were blocked. |
| `punt_returns_allowed` | Int64 | Punts that were returned: not a touchback, fair catch, downed, out of bounds or blocked, and with a named returner. |
| `punt_return_yards_allowed` | Float64 | Return yards on the returned punts. |
| `punt_return_tds_allowed` | Int64 | Returned punts taken back for a touchdown; 0 on every row of 2015-2017 and 2020-2021 although the NFL had punt-return touchdowns then, so those seasons undercount them. |
| `punt_epa` | Float64 | Play EPA summed over the punts (the punting team is the possession team on a punt, so this reads from the punter's side). |
| `punt_avg` | Float64 | punt_yards / punts, the gross punting average; null with no punts. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `punt_net_yards` | Float64 | punt_yards minus punt_return_yards_allowed minus 20 yards per touchback; 0 or negative in 2002-2004, where gross yardage is missing. |
| `punt_net_avg` | Float64 | punt_net_yards / punts, the net punting average; null with no punts, and 0 or negative in 2002-2004. |
| `punt_inside_20_rate` | Float64 | punt_inside_20 / punts; null with no punts. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `punt_return_avg_allowed` | Float64 | punt_return_yards_allowed / punt_returns_allowed; null with no returns allowed. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_st_punters(seasons=2026)
```

## load_nfl_adv_st_returners

Release: [espn_nfl_adv_st_returners](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_returners) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_st_returners/adv_st_returners_{season}.parquet`

:::caution[Coverage]
One row per (game, returning team, returner): the st_returners section of sdv-py's football.usage_box.create_usage_box; a return counts when the kick stood, was not a touchback, fair catch, out of bounds, onside, downed or blocked, and names a returner. player_id is cast to Int64. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005)); kick_return_tds is 0 on every row of 2016 and 2019-2022 and punt_return_tds on every row of 2015-2017 and 2020-2021, so those seasons undercount return touchdowns. A season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_st_returners-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the returning team, the returner's own team (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id, resolved by the producer from the game header's competitors. |
| `player_id` | Int64 | ESPN athlete id of the returner, cast to Int64 by the loader (published as a numeric String); null when the plays named him without an id, the row then keyed on the name. |
| `player_name` | String | Returner's name as the plays carry it. |
| `kick_returns` | Int64 | Kickoff returns by the returner (kickoffs that were not a touchback, onside kick, out of bounds or fair catch). |
| `kick_return_yards` | Float64 | Kickoff return yards (yds_kickoff_return) summed over the returns. |
| `kick_return_long` | Float64 | Longest kickoff return in the game, in yards; null when he had no kickoff return. |
| `kick_return_tds` | Int64 | Kickoff returns that scored a touchdown; 0 on every row of 2016 and 2019-2022 although the NFL had kickoff-return touchdowns then, so those seasons undercount them. |
| `kick_return_epa` | Float64 | Play EPA summed over the kickoff returns (the returning team is the possession team on a kickoff, so this reads from the returner's side). |
| `punt_returns` | Int64 | Punt returns by the returner (punts that were not a touchback, fair catch, downed, out of bounds or blocked). |
| `punt_return_yards` | Float64 | Punt return yards (yds_punt_return) summed over the returns. |
| `punt_return_long` | Float64 | Longest punt return in the game, in yards; null when he had no punt return. |
| `punt_return_tds` | Int64 | Punt returns that scored a touchdown. Null on every returner row of a game with no returned punt; 0 on every row of 2015-2017 and 2020-2021 although the NFL had punt-return touchdowns then, so those seasons undercount them. |
| `punt_return_epa` | Float64 | Play EPA summed over the punt returns, negated so it reads from the return team's side (the punting team is the possession team on a punt). Null on every returner row of a game with no returned punt. |
| `kick_return_avg` | Float64 | kick_return_yards / kick_returns; null with no kickoff returns. |
| `punt_return_avg` | Float64 | punt_return_yards / punt_returns; null with no punt returns. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_st_returners(seasons=2026)
```

## load_nfl_adv_st_team

Release: [espn_nfl_adv_st_team](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_team) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_st_team/adv_st_team_{season}.parquet`

:::caution[Coverage]
One row per (game, team): the st_team section of sdv-py's football.usage_box.create_usage_box, the team's own kicking, punting and returns plus the coverage and blocks against it, over special-teams plays that stood. The *_blocks_by pair is null on both rows of a game with no blocked punt or field goal. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005); punt yardage, punt touchbacks and field-goal blocks are 0 in 2002-2004); a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_st_team-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the team the row describes (its own kicking, punting and returns, plus what it allowed) (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id, resolved by the producer from the game header's competitors. |
| `kickoffs` | Int64 | Kickoffs by the team that stood. |
| `kickoff_touchbacks` | Int64 | The team's kickoffs that resulted in a touchback. |
| `kickoff_returns_allowed` | Int64 | The team's kickoffs that were returned: not a touchback, onside kick, out of bounds or fair catch, and with a named returner. |
| `kickoff_return_yards_allowed` | Float64 | Return yards allowed on the team's returned kickoffs. |
| `kickoff_return_tds_allowed` | Int64 | The team's kickoffs returned for a touchdown; 0 on every row of 2016 and 2019-2022 although the NFL had kickoff-return touchdowns then, so those seasons undercount them. |
| `kickoff_epa` | Float64 | Play EPA summed over the team's kickoffs from the kicking side (the play EPA negated, since the receiving team is the possession team on a kickoff). |
| `kick_returns` | Int64 | Kickoffs the team returned (the opponent's kickoff_returns_allowed). |
| `kick_return_yards` | Float64 | Kickoff return yards (yds_kickoff_return) summed over the team's returns. |
| `kick_return_tds` | Int64 | The team's kickoff returns that scored a touchdown; 0 on every row of 2016 and 2019-2022 although the NFL had kickoff-return touchdowns then, so those seasons undercount them. |
| `kick_return_epa` | Float64 | Play EPA summed over the team's kickoff returns (the returning team is the possession team on a kickoff). |
| `punts` | Int64 | Punts by the team that stood. |
| `punt_yards` | Float64 | Gross punt distance (yds_punted) summed over the team's punts. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `punt_touchbacks` | Int64 | The team's punts that resulted in a touchback. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `punts_blocked` | Int64 | The team's punts that were blocked. |
| `punt_returns_allowed` | Int64 | The team's punts that were returned: not a touchback, fair catch, downed, out of bounds or blocked, and with a named returner. |
| `punt_return_yards_allowed` | Float64 | Return yards allowed on the team's returned punts. |
| `punt_return_tds_allowed` | Int64 | The team's punts returned for a touchdown; 0 on every row of 2015-2017 and 2020-2021 although the NFL had punt-return touchdowns then, so those seasons undercount them. |
| `punt_epa` | Float64 | Play EPA summed over the team's punts (the punting team is the possession team on a punt). |
| `punt_returns` | Int64 | Punts the team returned. |
| `punt_return_yards` | Float64 | Punt return yards (yds_punt_return) summed over the team's returns. |
| `punt_return_tds` | Int64 | The team's punt returns that scored a touchdown. Null on both rows of a game with no returned punt; 0 on every row of 2015-2017 and 2020-2021 although the NFL had punt-return touchdowns then, so those seasons undercount them. |
| `punt_return_epa` | Float64 | Play EPA summed over the team's punt returns, negated so it reads from the return team's side. Null on both rows of a game with no returned punt. |
| `fg_attempts` | Int64 | The team's field-goal attempts that stood. |
| `fg_made` | Int64 | The team's field goals made. |
| `fgs_blocked` | Int64 | The team's field-goal attempts that were blocked. Null on both rows of a game with no field-goal attempt; 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `fg_epa` | Float64 | Play EPA summed over the team's field-goal attempts. Null on both rows of a game with no field-goal attempt. |
| `punt_net_yards` | Float64 | punt_yards minus punt_return_yards_allowed minus 20 yards per touchback; 0 or negative in 2002-2004, where gross yardage is missing. |
| `kickoff_touchback_rate` | Float64 | kickoff_touchbacks / kickoffs; null with no kickoffs. |
| `kickoff_return_avg_allowed` | Float64 | kickoff_return_yards_allowed / kickoff_returns_allowed; null with no returns allowed. |
| `punt_net_avg` | Float64 | punt_net_yards / punts, the net punting average; null with no punts. |
| `punt_return_avg_allowed` | Float64 | punt_return_yards_allowed / punt_returns_allowed; null with no returns allowed. |
| `kick_return_avg` | Float64 | kick_return_yards / kick_returns; null with no kickoff returns. |
| `punt_return_avg` | Float64 | punt_return_yards / punt_returns; null with no punt returns. |
| `fg_pct` | Float64 | fg_made / fg_attempts as a 0-to-1 fraction; null with no attempts. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |
| `punt_blocks_by` | Int64 | Opponent punts the team blocked. Null on both rows of a game with no blocked punt or field goal. |
| `fg_blocks_by` | Int64 | Opponent field-goal attempts the team blocked. Null on both rows of a game with no blocked punt or field goal; 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |

```python
load_nfl_adv_st_team(seasons=2026)
```

## load_nfl_adv_tackles

Release: [espn_nfl_adv_tackles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_tackles) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_tackles/adv_tackles_{season}.parquet`

:::caution[Coverage]
One row per (game, defense, tackler): the tackles section of sdv-py's football.usage_box.create_usage_box, from ESPN play participants (tackler / assist ids), which the NFL feed carries from 2014. The build passes no game roster, so a tackle is credited to the play's defense even when the tackler played for the other side. player_id is cast to Int64. Published 2014-2026; a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_tackles-returns}

| col_name | type | description |
|---|---|---|
| `def_pos_team_id` | Int64 | ESPN team id of the play's defense (Int64). The NFL build passes no game roster, so every tackle stays with the play's defense: a punt-coverage tackle, or an offensive player's tackle after a turnover, is listed under the opponent's id. |
| `def_pos_team` | String | Display name of the team in def_pos_team_id, resolved by the producer from the game header's competitors. |
| `player_id` | Int64 | ESPN athlete id of the tackler from the play participants' tackler / assist lists, cast to Int64 by the loader (published as a numeric String). |
| `tackles` | Int64 | Solo tackles credited to the player in the play participants (tackler_player_ids), special-teams and penalty plays included. |
| `assists` | Int64 | Assisted tackles credited to the player in the play participants (assisted_by_player_ids). |
| `scrimmage_tackle_points` | Float64 | Tackle points (1 per solo tackle, 0.5 per assist) on standing scrimmage snaps only (kickoff, punt and field-goal coverage and plays a penalty wiped out are left out); with no roster, a tackle after a turnover still counts here under the play's defense. tackle_share's numerator. |
| `tackle_points` | Float64 | tackles plus 0.5 times assists, every credit. |
| `team_tackle_points` | Float64 | tackle_points summed over every player credited to the same defense in the game, special-teams tackles included. |
| `team_scrimmage_tackle_points` | Float64 | scrimmage_tackle_points summed over every player credited to the same defense in the game; tackle_share's denominator. |
| `tackle_share` | Float64 | scrimmage_tackle_points / team_scrimmage_tackle_points, the player's share of his defense's scrimmage tackle points in the game; null when that total is 0. |
| `player_name` | String | Tackler's name from the participant rows of the game; null when the participants carried no name for him. |
| `position_group` | String | Position group (QB, RB, WR, TE, OL, DL, LB, DB, ST) from the participants' ESPN position ids; null when no participant row in the game carried one. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_tackles(seasons=2026)
```

## load_nfl_adv_team_usage

Release: [espn_nfl_adv_team_usage](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_team_usage) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_team_usage/adv_team_usage_{season}.parquet`

:::caution[Coverage]
One row per (game, offense): the team_usage section of sdv-py's football.usage_box.create_usage_box over the offense's standing scrimmage plays, with red-zone (20 or fewer yards to go) and scoring-opportunity (40 or fewer) efficiency; the load_nfl_usage_teams season table sums these rows. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005); the rz / so points columns are 0 in 2002-2004); a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_team_usage-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the offense (possession team) the row describes (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id (e.g. "Kansas City Chiefs"), resolved by the producer from the game header's competitors. |
| `plays` | Int64 | Standing scrimmage plays the offense ran in the game (plays a penalty nullified are excluded). |
| `rushes` | Int64 | Rush plays among the standing scrimmage plays. |
| `targets` | Int64 | Pass plays with a targeted receiver (the target flag), named or not. |
| `completions` | Int64 | Completed passes among the standing scrimmage plays. |
| `touches` | Int64 | Standing scrimmage plays that were a rush or a completed pass, a play flagged as both counting once; the team_touches of the game's player rows. |
| `first_downs` | Int64 | Standing scrimmage plays that created a first down (first_down_created); every touchdown run or catch is one. |
| `touchdowns` | Int64 | Standing scrimmage plays that scored an offensive touchdown (defensive return scores excluded). |
| `explosive_plays` | Int64 | Plays flagged EPA_explosive: a pass with EPA of 2.4 or more, a rush with 1.8 or more. |
| `successful_plays` | Int64 | Plays with positive EPA (EPA_success). |
| `epa` | Float64 | Play EPA summed over the standing scrimmage plays. |
| `third_down_opportunities` | Int64 | Standing third-down scrimmage plays with a known distance plus third-down kneels. Kneels count only as attempts and are excluded from expected conversions. |
| `third_down_conversions` | Int64 | Third-down plays that produced a first down or an offensive touchdown. |
| `third_down_expected` | Float64 | Expected third-down conversions: sdv-py's bundled NFL third-down conversion curve (rate by yards to go, 1 to 25+) summed over the third-down plays. One curve for seasons up to 2014, another from 2015. |
| `rz_plays` | Int64 | Standing scrimmage plays snapped in the red zone (20 or fewer yards to the end zone). Null when the offense ran no red-zone play in the game. |
| `rz_successes` | Int64 | Red-zone plays with positive EPA. Null when the offense ran no red-zone play in the game. |
| `rz_epa` | Float64 | Play EPA summed over the red-zone plays. Null when the offense ran no red-zone play in the game. |
| `rz_touchdowns` | Int64 | Red-zone plays that scored an offensive touchdown. Null when the offense ran no red-zone play in the game. |
| `rz_targets` | Int64 | Red-zone pass plays with a targeted receiver. Null when the offense ran no red-zone play in the game. |
| `rz_rushes` | Int64 | Red-zone rush plays. Null when the offense ran no red-zone play in the game. |
| `rz_touches` | Int64 | Red-zone rushes plus completions; the team_rz_touches of the game's player rows. 0, not null, when the offense ran no red-zone play in the game. |
| `rz_trips` | Int64 | Drives with at least one standing red-zone scrimmage play. Null when the offense ran no red-zone play in the game. |
| `rz_points` | Float64 | Drive points (touchdown 7, field goal 3, from ESPN's drive result) summed over the drives that reached the red zone. Null when the offense ran no red-zone play in the game. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `rz_touchdown_rate` | Float64 | rz_touchdowns / rz_trips, touchdowns per red-zone trip. Null when the offense ran no red-zone play in the game. |
| `rz_points_per_trip` | Float64 | rz_points / rz_trips. Null when the offense ran no red-zone play in the game. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `rz_success_rate` | Float64 | rz_successes / rz_plays. Null when the offense ran no red-zone play in the game. |
| `rz_epa_per_play` | Float64 | rz_epa / rz_plays. Null when the offense ran no red-zone play in the game. |
| `so_plays` | Int64 | Standing scrimmage plays snapped in scoring-opportunity territory (40 or fewer yards to the end zone). Null when the offense ran no play in scoring-opportunity territory in the game. |
| `so_successes` | Int64 | Scoring-opportunity plays with positive EPA. Null when the offense ran no play in scoring-opportunity territory in the game. |
| `so_epa` | Float64 | Play EPA summed over the scoring-opportunity plays. Null when the offense ran no play in scoring-opportunity territory in the game. |
| `so_touchdowns` | Int64 | Scoring-opportunity plays that scored an offensive touchdown. Null when the offense ran no play in scoring-opportunity territory in the game. |
| `so_targets` | Int64 | Scoring-opportunity pass plays with a targeted receiver. Null when the offense ran no play in scoring-opportunity territory in the game. |
| `so_rushes` | Int64 | Scoring-opportunity rush plays. Null when the offense ran no play in scoring-opportunity territory in the game. |
| `so_touches` | Int64 | Scoring-opportunity rushes plus completions. 0, not null, when the offense ran no play in scoring-opportunity territory in the game. |
| `so_trips` | Int64 | Drives with at least one standing scrimmage play snapped at the opponent's 40 or closer. Null when the offense ran no play in scoring-opportunity territory in the game. |
| `so_points` | Float64 | Drive points (touchdown 7, field goal 3, from ESPN's drive result) summed over the drives that reached the opponent's 40. Null when the offense ran no play in scoring-opportunity territory in the game. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `so_touchdown_rate` | Float64 | so_touchdowns / so_trips, touchdowns per scoring-opportunity trip. Null when the offense ran no play in scoring-opportunity territory in the game. |
| `so_points_per_trip` | Float64 | so_points / so_trips. Null when the offense ran no play in scoring-opportunity territory in the game. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `so_success_rate` | Float64 | so_successes / so_plays. Null when the offense ran no play in scoring-opportunity territory in the game. |
| `so_epa_per_play` | Float64 | so_epa / so_plays. Null when the offense ran no play in scoring-opportunity territory in the game. |
| `success_rate` | Float64 | successful_plays / plays, a 0-to-1 share; null with no plays. |
| `explosive_rate` | Float64 | explosive_plays / plays; null with no plays. |
| `epa_per_play` | Float64 | epa / plays; null with no plays. |
| `third_down_rate` | Float64 | third_down_conversions / third_down_opportunities; null with no third downs. |
| `third_down_over_expected` | Float64 | third_down_conversions minus third_down_expected, conversions above the distance-adjusted expectation. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_team_usage(seasons=2026)
```

## load_nfl_adv_turnover

Release: [espn_nfl_adv_turnover](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_turnover) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_turnover/adv_turnover_{season}.parquet`

:::caution[Coverage]
One row per (game, team), both teams of every game: the turnover section of sdv-py's NFLPlayProcess.create_box_score. turnovers, Int and fumbles_lost take ESPN's official team box (present on every published row) over the play-by-play counts kept in the *_pbp columns, and the gained-side columns are the opponent's lost-side values. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005); special-teams turnovers and pass breakups are 0 in 2002-2004); a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_turnover-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the team the row describes, its giveaways and takeaways (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id, resolved by the producer from the game header's competitors. |
| `turnovers` | Int64 | Turnovers the team lost: ESPN's team box turnovers where the box has it, else turnovers_pbp. |
| `st_turnovers_lost` | Int64 | Fumbles the team lost on special-teams plays, from the play-by-play. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `Int` | Int64 | Interceptions the team threw: ESPN's team box interceptions where present, else Int_pbp. |
| `fumbles_lost` | Int64 | Fumbles the team lost, special teams included: ESPN's team box fumblesLost where present, else fumbles_lost_pbp. |
| `pass_breakups` | Int64 | The team's scrimmage passes that the opposing defense broke up (the pass_breakup flag on its offensive plays). 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `total_fumbles` | Int64 | Fumbles and muffs by the team on every play, special teams included, charged to the team that put the ball on the ground. |
| `fumbles_recovered` | Int64 | Of total_fumbles, the ones the team kept (not lost to the opponent). |
| `team_id` | Int64 | ESPN team id of the team (Int64), the same value as pos_team_id; the producer's name resolution does not touch it. |
| `turnovers_pbp` | Int64 | Turnovers the team lost, counted from the play-by-play (interceptions plus lost fumbles), kept to reconcile with the ESPN-sourced turnovers. |
| `Int_pbp` | Int64 | Interceptions thrown, counted from the play-by-play, kept alongside the ESPN-sourced Int. |
| `fumbles_lost_pbp` | Int64 | Lost fumbles, counted from the play-by-play, kept alongside the ESPN-sourced fumbles_lost. |
| `espn_sourced` | Boolean | True when ESPN's official team box for the game had a row for this team, so its turnover totals replaced the play-by-play counts; True on every row of every published season. |
| `passes_defended` | Int64 | Passes defended against this team's throws: the opponent's passesDefended from ESPN's player box, which in the NFL already counts interceptions. Null where the box has none (the 2007-2012 Pro Bowl rows). |
| `expected_turnovers` | Float64 | 0.5 times total_fumbles plus 0.22 times passes_defended (pass_breakups plus Int when passes_defended is null). |
| `expected_turnover_margin` | Float64 | The opponent's expected_turnovers minus this team's; positive means the team was expected to win the turnover battle. |
| `turnover_margin` | Int64 | The opponent's turnovers minus this team's. |
| `turnover_luck` | Float64 | 5 times (turnover_margin minus expected_turnover_margin): points of scoring luck credited to turnovers. |
| `takeaways` | Int64 | Turnovers the team gained, the opponent's turnovers. |
| `st_turnovers_gained` | Int64 | Special-teams turnovers the team gained, the opponent's st_turnovers_lost. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `fumble_recoveries_gained` | Int64 | Opponent fumbles the team gained, the opponent's fumbles_lost. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_turnover(seasons=2026)
```

## load_nfl_adv_team

Release: [espn_nfl_adv_team](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_team) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_team/adv_team_{season}.parquet`

:::caution[Coverage]
One row per (game, offense): the team section of the advanced box score, with success, explosiveness, EPA, scoring opportunities, havoc allowed, penalties and turnovers, computed from ESPN's plays. The NFL twin of load_cfb_adv_team. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed). The 2026 file holds preseason games as well, so filter on season_type.
:::

### Returns {#load_nfl_adv_team-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the offense (possession team) the row describes (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id (e.g. "Kansas City Chiefs"), resolved by the producer from the game header's competitors. |
| `penalties` | Int64 | Number of penalties assessed against the team. |
| `penalty_yards` | Int64 | Net penalty yardage assessed against the team; can be negative when enforcement moved the team forward on balance. |
| `first_downs` | Int64 | First downs the team gained, the sum of its passing, rushing and penalty parts. Each play counts once. A touchdown that reached the line to gain counts; a goal-to-go touchdown does not. The usage tables' `first_downs` counts only scrimmage plays that stood. |
| `passing_first_downs` | Int64 | Part of `first_downs` gained by yards on pass plays, touchdowns included unless goal-to-go. |
| `rushing_first_downs` | Int64 | Part of `first_downs` gained by yards on every play that is not a pass, touchdowns included unless goal-to-go. |
| `penalty_first_downs` | Int64 | Part of `first_downs` awarded by a penalty on a play that did not gain the line itself. |
| `rushing_highlight_yards_per_opp` | Float64 | Highlight yards per rushing opportunity. |
| `total_pen_yards` | Int64 | Total penalty yards assessed. |
| `EPA_penalty` | Float64 | Total EPA attributed to penalties. |
| `penalty_first_downs_created` | Int64 | Accepted penalties that awarded the team a first down. The same play can also count in `first_downs_created`; see `penalty_first_downs`. |
| `penalty_first_downs_created_rate` | Float64 | Share of the flagged plays with the team in possession, special teams included, on which an accepted penalty awarded a first down. |
| `special_teams_plays` | Int64 | Number of special-teams plays. |
| `EPA_sp` | Float64 | Total special-teams EPA, ESPN's abbreviated field for the same phase. |
| `EPA_special_teams` | Float64 | Total EPA generated on special-teams plays. |
| `field_goals` | Int64 | Number of field-goal attempts. |
| `EPA_fg` | Float64 | Total EPA on field-goal attempts. |
| `punt_plays` | Int64 | Number of punt plays. |
| `EPA_punt` | Float64 | Total EPA on punt plays. |
| `kickoff_plays` | Int64 | Number of kickoff plays. |
| `EPA_kickoff` | Float64 | Total EPA on kickoff plays. |
| `rushes` | Int64 | Number of designed rushing attempts (sacks and kneel-downs excluded); the per-rush rates (`yards_per_rush`, `EPA_rushing_per_play`, `rushing_first_downs_created_rate`) divide by it. |
| `rush_yards` | Float64 | Yards the team gained on designed rushes (sacks and kneel-downs excluded). |
| `yards_per_rush` | Float64 | Yards gained per rushing attempt. |
| `rushing_power_rate` | Float64 | Share of carries that were power rushing attempts. |
| `rushing_first_downs_created` | Int64 | Rush plays that gave the team a first down, by yards or by penalty. `rushing_first_downs` is the part by yards. |
| `rushing_first_downs_created_rate` | Float64 | Share of rush plays counted in `rushing_first_downs_created`. |
| `EPA_rushing_overall` | Float64 | Total EPA on rush plays. |
| `EPA_rushing_per_play` | Float64 | EPA per rush play. |
| `EPA_explosive_rushing` | Int64 | Count of explosive rush plays. A play count, not an EPA total. |
| `EPA_explosive_rushing_rate` | Float64 | Explosive-play rate on rush plays, over ESPN's qualifying-play denominator. |
| `EPA_non_explosive_rushing` | Float64 | Total EPA on rush plays with explosive plays excluded. |
| `EPA_non_explosive_rushing_per_play` | Float64 | EPA per rush play with explosive plays excluded. |
| `rushing_attempts` | Int64 | Rushes as the box score counts them, kneel-downs included (Int64); rushes counts scrimmage rushes only. |
| `rushing_yards` | Float64 | Rushing yards as the box score counts them, kneel-downs included; rush_yards counts scrimmage rushes only. |
| `passes` | Int64 | Number of pass plays the team ran. |
| `pass_yards` | Float64 | Total yards the team gained on pass plays. |
| `pass_yards_net` | Float64 | Net passing yards: pass_yards plus sack_yards (sack_yards is zero or negative). |
| `sack_yards` | Float64 | Yards lost to sacks, as a negative number or 0. |
| `yards_per_pass` | Float64 | Yards per pass attempt: pass_yards / passes, sacks left out of the yards. |
| `yards_per_dropback` | Float64 | Net yards per pass play: pass_yards_net / passes, sacks taken off the yards. |
| `passing_first_downs_created` | Int64 | Pass plays that gave the team a first down, by yards or by penalty. `passing_first_downs` is the part by yards. |
| `passing_first_downs_created_rate` | Float64 | Share of pass plays counted in `passing_first_downs_created`. |
| `EPA_passing_overall` | Float64 | Total EPA on pass plays. |
| `EPA_passing_per_play` | Float64 | EPA per pass play. |
| `EPA_explosive_passing` | Int64 | Count of explosive pass plays. A play count, not an EPA total. |
| `EPA_explosive_passing_rate` | Float64 | Explosive-play rate on pass plays, over ESPN's qualifying-play denominator. |
| `EPA_non_explosive_passing` | Float64 | Total EPA on pass plays with explosive plays excluded. |
| `EPA_non_explosive_passing_per_play` | Float64 | EPA per pass play with explosive plays excluded. |
| `scrimmage_plays` | Int64 | Number of plays from scrimmage (rushes plus passes), excluding special teams. |
| `EPA_overall_off` | Float64 | Total offensive EPA for the team. Duplicated exactly by EPA_overall_offense in every published season checked -- prefer one and ignore the other. |
| `EPA_overall_offense` | Float64 | Total offensive EPA. An exact duplicate of EPA_overall_off. |
| `EPA_per_play` | Float64 | Offensive EPA per play. |
| `EPA_non_explosive` | Float64 | Total EPA with explosive plays excluded, isolating the team's routine-down production. |
| `EPA_non_explosive_per_play` | Float64 | EPA per play with explosive plays excluded. |
| `EPA_explosive` | Int64 | Count of explosive plays, per ESPN's advanced box score. Despite the EPA_ prefix this is a play COUNT, not an EPA total. |
| `EPA_explosive_rate` | Float64 | Explosive-play rate. Note this is NOT EPA_explosive divided by EPA_plays -- ESPN divides by its own smaller qualifying-play count, so deriving it yourself will not reproduce this value. |
| `passes_rate` | Float64 | Share of the team's plays from scrimmage that were pass plays. |
| `off_yards` | Int64 | Offensive yards gained from scrimmage. |
| `total_off_yards` | Int64 | Total offensive yards across all plays. |
| `yards_per_play` | Float64 | Yards gained per play. |
| `EPA_plays` | Int64 | Number of plays ESPN's advanced box score scored for the team. |
| `total_yards` | Int64 | Total yards the team gained across all plays. |
| `EPA_overall_total` | Float64 | Total EPA across all phases, which is why it differs from the offense-only EPA_overall_off. |
| `rushes_rate` | Float64 | Share of the team's plays from scrimmage that were rush plays. |
| `first_downs_created` | Int64 | Scrimmage plays that gave the team a first down, by yards or by penalty. `first_downs` also counts the penalty first downs of plays that were no snap. |
| `first_downs_created_rate` | Float64 | Share of the team's scrimmage plays counted in `first_downs_created`. |
| `EPA_rushing_power` | Float64 | Total EPA on power rushing situations, as classified by ESPN's advanced box score. |
| `EPA_rushing_power_per_play` | Float64 | EPA per play on power rushing situations. |
| `rushing_power_success` | Int64 | Count of power rushing attempts that gained the yardage needed. An integer count, not a rate -- the rate is published separately as rushing_power_success_rate. |
| `rushing_power_success_rate` | Float64 | Share of power rushing attempts that succeeded. |
| `rushing_power` | Int64 | Count of power rushing attempts, in short-yardage situations as classified by ESPN's advanced box score. |
| `rushing_stuff` | Int64 | Count of stuffed rushing attempts. |
| `rushing_stuff_rate` | Float64 | Share of the team's carries that were stuffed at or behind the line of scrimmage. |
| `rushing_stopped` | Int64 | Count of rushing attempts stopped at or behind the line of scrimmage. |
| `rushing_stopped_rate` | Float64 | Share of carries stopped at or behind the line of scrimmage. |
| `rushing_opportunity` | Int64 | Count of rushing opportunities -- carries that reached ESPN's opportunity threshold. |
| `rushing_opportunity_rate` | Float64 | Share of carries that qualified as rushing opportunities. |
| `rushing_highlight` | Int64 | Highlight yards -- rushing yardage credited to the back rather than the offensive line. |
| `rushing_highlight_rate` | Float64 | Share of rushing yardage that was highlight (back-credited) yardage. |
| `rushing_highlight_yards` | Float64 | Total highlight yards the team accumulated -- the yardage credited to ball carriers rather than the line. The per-carry figure is rushing_highlight_yards_per_opp. |
| `line_yards` | Float64 | Line yards -- the portion of rushing yardage credited to the offensive line under the standard rushing decomposition. ESPN applies its own qualifying threshold for the yardage split. |
| `line_yards_per_carry` | Float64 | Line yards per rushing attempt. |
| `second_level_yards` | Float64 | Second-level yards -- rushing yardage earned just beyond the line of scrimmage. |
| `open_field_yards` | Float64 | Open-field yards -- rushing yardage earned well downfield, past the second level. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_team(seasons=2026)
```
