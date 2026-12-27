---
title: "NBA dataset loaders — Game"
sidebar_label: "Game"
sidebar_position: 1
description: "NBA dataset loaders — Game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Game

## load_nba_game_rosters

Release: [espn_nba_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_game_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_game_rosters/game_rosters_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/game_rosters.md)
### Returns {#load_nba_game_rosters-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `game_id` | Int32 | Unique game identifier. |
| `team_id` | Int32 | Unique team identifier. |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `home_away` | String | Game venue label ('home' or 'away'). |
| `athlete_id` | Int32 | Unique athlete identifier (ESPN). |
| `athlete_uid` | String | ESPN athlete UID (universal identifier). |
| `athlete_guid` | String | ESPN athlete GUID. |
| `athlete_display_name` | String | Athlete display name (full). |
| `athlete_short_name` | String | Athlete short display name. |
| `athlete_first_name` | String | Player's given (first) name as listed on the game roster. It can be null, and in the 2002 season release it is null on every row. |
| `athlete_last_name` | String | Player's family (last) name as listed on the game roster. It can be null, and in the 2002 season release it is null on every row. |
| `athlete_jersey` | String | Athlete jersey number. |
| `athlete_position` | String | Athlete position. |
| `athlete_headshot` | String | URL of the player's headshot image. |
| `starter` | Boolean | TRUE if the player was in the starting lineup; FALSE otherwise. |
| `did_not_play` | Boolean | True when ESPN lists the player and they did not play. Some rows are false for a player with no minutes; the player box score has the minutes. |
| `active` | Boolean | True for the players ESPN has on the floor when the game ended, normally five a team. It does not mean active for the game: a player who finished on the bench is false. Nobody is marked before 2002, nor in more than half of the 2002 team-games. |
| `ejected` | Boolean | TRUE if the player was ejected from the game. |
| `reason` | String | ESPN's reason for not playing, such as an injury. Read it only when did_not_play is true: ESPN writes COACH'S DECISION for nearly every player who did play. Empty before 2013. |

```python
load_nba_game_rosters(seasons=2002)
```

## load_nba_game_team_splits

Release: [espn_nba_game_team_splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_game_team_splits) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_game_team_splits/game_team_splits_{season}.parquet`

:::caution[Coverage]
One row per team and NBA game, built from ESPN's play-by-play by sportsdataverse.nba.team_game_splits: transition and half court, second chances, points off turnovers, shot zones and scoring runs. A game ESPN has no plays for has no row, and seasons before 2007 are not published because their plays miss too much of the scoring. 2016 is left out too: ESPN's plays lack about one basket per team-game that season. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_game_team_splits-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int32 | ESPN game id, the join key to the play-by-play and box-score frames. |
| `season` | Int32 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `team_id` | Int32 | ESPN team id, the join key to the team box score. |
| `points` | Int64 | Every point the team scored, from the play-by-play's running score (the score so far in a live game). |
| `possessions` | Int64 | Counted possessions: runs of one offense in the play-by-play (a field-goal attempt, a non-technical free throw, a turnover or a rebound names the offense); about 3% below the box estimate in the pros. |
| `ppp` | Float64 | Points per possession, points / possessions (ORtg / 100); null with no possessions. |
| `non_possession_points` | Int64 | Points scored while the opponent had the ball (technical free throws), so the split families add up to points minus this. |
| `avg_possession_seconds` | Float64 | Mean game clock from the change of possession to the possession's last event. |
| `transition_poss` | Int64 | Count of transition possessions: a live start (after a made shot, a defensive rebound or a steal; not a period's first) with the first field-goal attempt within 8 seconds (pros) or 10 (college) of the change of possession and no timeout between. |
| `transition_pts` | Int64 | Points scored on the transition possessions. |
| `transition_ppp` | Float64 | Points per transition possession; null with none. |
| `half_court_poss` | Int64 | Count of half-court possessions: every possession that is not transition. |
| `half_court_pts` | Int64 | Points scored on the half-court possessions. |
| `half_court_ppp` | Float64 | Points per half-court possession; null with none. |
| `second_chance_poss` | Int64 | Count of second-chance possessions: those with an offensive rebound (not the dead-ball one between two free throws of a trip, after a technical free throw, or with no time left). |
| `second_chance_pts` | Int64 | Points scored on the second-chance possessions. |
| `second_chance_ppp` | Float64 | Points per second-chance possession; null with none. |
| `first_chance_poss` | Int64 | Count of first-chance possessions: those with no offensive rebound. |
| `first_chance_pts` | Int64 | Points scored on the first-chance possessions. |
| `first_chance_ppp` | Float64 | Points per first-chance possession; null with none. |
| `tov` | Int64 | Turnovers counted from the plays (team turnovers included). |
| `live_tov` | Int64 | Live-ball turnovers: those with a steal credited (the steal in the turnover text, or college's own Steal play next to it). |
| `dead_tov` | Int64 | Dead-ball turnovers: tov - live_tov. |
| `tov_pct` | Float64 | Turnovers per counted possession; null with no possessions. |
| `pts_off_live_tov` | Int64 | Points the team scored on possessions that started from the opponent's live-ball turnovers. |
| `pts_off_dead_tov` | Int64 | Points the team scored on possessions that started from the opponent's dead-ball turnovers. |
| `fga` | Int64 | Field-goal attempts on the plays. |
| `fgm` | Int64 | Field goals made on the plays. |
| `rim_fga` | Int64 | Attempts: twos under 4 feet from the rim (play coordinates). |
| `rim_fgm` | Int64 | Makes: twos under 4 feet from the rim (play coordinates). |
| `rim_fg_pct` | Float64 | Field-goal percentage: twos under 4 feet from the rim (play coordinates); null with no attempts. |
| `mid_fga` | Int64 | Attempts: located twos 4 feet or more from the rim. |
| `mid_fgm` | Int64 | Makes: located twos 4 feet or more from the rim. |
| `mid_fg_pct` | Float64 | Field-goal percentage: located twos 4 feet or more from the rim; null with no attempts. |
| `fg2_unlocated_fga` | Int64 | Attempts: twos without a play location. |
| `fg2_unlocated_fgm` | Int64 | Makes: twos without a play location. |
| `fg2_unlocated_fg_pct` | Float64 | Field-goal percentage: twos without a play location; null with no attempts. |
| `fg3_fga` | Int64 | Attempts: threes. |
| `fg3_fgm` | Int64 | Makes: threes (three-point field goals made). |
| `fg3_fg_pct` | Float64 | Field-goal percentage: threes; null with no attempts. |
| `corner3_fga` | Int64 | Attempts: located threes at or below 8.75 feet above the rim line (y_legacy 87.5). |
| `corner3_fgm` | Int64 | Makes: located threes at or below 8.75 feet above the rim line (y_legacy 87.5). |
| `corner3_fg_pct` | Float64 | Field-goal percentage: located threes at or below 8.75 feet above the rim line (y_legacy 87.5); null with no attempts. |
| `above_break3_fga` | Int64 | Attempts: located threes above the break. |
| `above_break3_fgm` | Int64 | Makes: located threes above the break. |
| `above_break3_fg_pct` | Float64 | Field-goal percentage: located threes above the break; null with no attempts. |
| `fg3_unlocated_fga` | Int64 | Attempts: threes without a play location. |
| `fg3_unlocated_fgm` | Int64 | Makes: threes without a play location. |
| `fg3_unlocated_fg_pct` | Float64 | Field-goal percentage: threes without a play location; null with no attempts. |
| `layup_dunk_fga` | Int64 | Attempts: shots whose play type names a layup or a dunk. |
| `layup_dunk_fgm` | Int64 | Makes: shots whose play type names a layup or a dunk. |
| `layup_dunk_fg_pct` | Float64 | Field-goal percentage: shots whose play type names a layup or a dunk; null with no attempts. |
| `rim_rate` | Float64 | Share of field-goal attempts at the rim, rim_fga / fga. |
| `fg3a_rate` | Float64 | Share of field-goal attempts from three, fg3_fga / fga. |
| `avg_fg2_distance` | Float64 | Mean distance in feet of the located two-point attempts. |
| `assisted_fgm` | Int64 | Made field goals whose play text credits an assist. |
| `assisted_share` | Float64 | Share of made field goals that were assisted, assisted_fgm / fgm. |
| `fta` | Int64 | Free-throw attempts on the plays (technicals included). |
| `ftm` | Int64 | Free throws made on the plays. |
| `ft_rate` | Float64 | Free-throw rate, fta / fga. |
| `bench_points` | Int64 | Points by players the box does not mark as starters; null without a starter flag. |
| `largest_lead` | Int64 | The team's biggest lead in points (0 if never ahead). |
| `max_run` | Int64 | The team's biggest unanswered scoring run in points. |
| `sc_poss` | Int64 | Possessions with an offensive rebound (equals team_game_splits' second_chance_poss). |
| `sc_fga` | Int64 | Second-chance field-goal attempts: the offense's attempts after its first offensive rebound of the possession (a missed end-of-period heave left out, as the box leaves it out). |
| `sc_fgm` | Int64 | Second-chance field goals made. |
| `sc_fg3a` | Int64 | Second-chance three-point attempts. |
| `sc_fg3m` | Int64 | Second-chance threes made. |
| `sc_fta` | Int64 | Second-chance free-throw attempts (the offense's technical free throws in the window included). |
| `sc_ftm` | Int64 | Second-chance free throws made. |
| `sc_fg_pts` | Int64 | Second-chance field-goal points: 2 * sc_fgm + sc_fg3m. |
| `sc_ft_pts` | Int64 | Second-chance free-throw points: sc_ftm. |
| `sc_pts` | Int64 | Second-chance points from the running score: the rise of the offense's highest score so far on each play after its first offensive rebound, to the end of the possession. The basketball game story's second_chance_points. |
| `sc_ast` | Int64 | Assisted second-chance field goals (the make's text credits an assist and names the passer, athlete_id_2); a player's are the passes the player made. |
| `sc_pts_unattributed` | Int64 | sc_pts - sc_fg_pts - sc_ft_pts: 0 unless the feed's running score and its plays disagree (a stale or corrected score row). |
| `sc_fg_pct` | Float64 | sc_fgm / sc_fga; null without an attempt. |
| `sc_fg3_pct` | Float64 | sc_fg3m / sc_fg3a; null without an attempt. |
| `sc_ft_pct` | Float64 | sc_ftm / sc_fta; null without an attempt. |
| `sc_ppp` | Float64 | Second-chance points per second-chance possession, sc_pts / sc_poss; null without one. |
| `opp_sc_poss` | Int64 | The opponent's sc_poss. |
| `opp_sc_fga` | Int64 | The opponent's sc_fga. |
| `opp_sc_fgm` | Int64 | The opponent's sc_fgm. |
| `opp_sc_fg3a` | Int64 | The opponent's sc_fg3a. |
| `opp_sc_fg3m` | Int64 | The opponent's sc_fg3m. |
| `opp_sc_fta` | Int64 | The opponent's sc_fta. |
| `opp_sc_ftm` | Int64 | The opponent's sc_ftm. |
| `opp_sc_fg_pts` | Int64 | The opponent's sc_fg_pts. |
| `opp_sc_ft_pts` | Int64 | The opponent's sc_ft_pts. |
| `opp_sc_pts` | Int64 | The opponent's sc_pts. |
| `opp_sc_ast` | Int64 | The opponent's sc_ast. |
| `opp_sc_fg_pct` | Float64 | The opponent's sc_fg_pct. |
| `opp_sc_ppp` | Float64 | The opponent's sc_ppp. |

```python
load_nba_game_team_splits(seasons=2026)
```

## load_nba_game_player_splits

Release: [espn_nba_game_player_splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_game_player_splits) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_game_player_splits/game_player_splits_{season}.parquet`

:::caution[Coverage]
One row per player and NBA game, built from ESPN's play-by-play by sportsdataverse.nba.player_game_splits: shots by zone, how many were assisted, second-chance and transition scoring, and rates per 100 possessions. A game without plays or without a box score has no row, and seasons before 2007 are not published because their plays miss too much of the scoring. 2016 is left out too: ESPN's plays lack about one basket per team-game that season. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_game_player_splits-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int32 | ESPN game id, the join key to the play-by-play and box-score frames. |
| `season` | Int32 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `athlete_id` | Int32 | ESPN athlete id, the join key to the player box score. |
| `team_id` | Int32 | ESPN team id, the join key to the team box score. |
| `minutes` | Float64 | Minutes from the player box (null without a box). |
| `est_possessions` | Float64 | Estimated possessions on the floor: the team's counted possessions times the player's share of the team's minutes (minutes / (team minutes / 5)); not an on-court count. |
| `points` | Int64 | Points from the player's made shots and free throws on the plays. |
| `fga` | Int64 | Field-goal attempts. |
| `fgm` | Int64 | Field goals made. |
| `assisted_fgm` | Int64 | Made field goals whose play text credits an assist. |
| `assisted_share` | Float64 | Share of the player's makes that were assisted. |
| `rim_fga` | Int64 | Attempts at the rim (twos under 4 feet). |
| `rim_fgm` | Int64 | Makes at the rim. |
| `rim_assisted_fgm` | Int64 | Assisted makes at the rim. |
| `rim_assisted_share` | Float64 | Share of makes at the rim that were assisted; null with none. |
| `fg3a` | Int64 | Three-point attempts. |
| `fg3m` | Int64 | Threes made (three-point field goals). |
| `fg3_assisted_fgm` | Int64 | Assisted threes. |
| `fg3_assisted_share` | Float64 | Share of made threes that were assisted; null with none. |
| `assists` | Int64 | Made field goals crediting the player as the passer. |
| `rebounds` | Int64 | Rebounds credited to the player on the plays (team rebounds excluded). |
| `tov` | Int64 | Turnovers credited to the player. |
| `live_tov` | Int64 | The player's turnovers with a steal credited. |
| `pts_per100` | Float64 | Points per 100 estimated possessions; null without minutes or with no counted team possessions yet. |
| `ast_per100` | Float64 | Assists per 100 estimated possessions; null without minutes or with no counted team possessions yet. |
| `reb_per100` | Float64 | Rebounds per 100 estimated possessions; null without minutes or with no counted team possessions yet. |
| `tov_per100` | Float64 | Turnovers per 100 estimated possessions; null without minutes or with no counted team possessions yet. |
| `sc_fga` | Int64 | Second-chance field-goal attempts: the offense's attempts after its first offensive rebound of the possession (a missed end-of-period heave left out, as the box leaves it out). |
| `sc_fgm` | Int64 | Second-chance field goals made. |
| `sc_fg3a` | Int64 | Second-chance three-point attempts. |
| `sc_fg3m` | Int64 | Second-chance threes made. |
| `sc_fta` | Int64 | Second-chance free-throw attempts (the offense's technical free throws in the window included). |
| `sc_ftm` | Int64 | Second-chance free throws made. |
| `sc_fg_pts` | Int64 | Second-chance field-goal points: 2 * sc_fgm + sc_fg3m. |
| `sc_ft_pts` | Int64 | Second-chance free-throw points: sc_ftm. |
| `sc_pts` | Int64 | The player's second-chance points: sc_fg_pts + sc_ft_pts. |
| `sc_ast` | Int64 | Assisted second-chance field goals (the make's text credits an assist and names the passer, athlete_id_2); a player's are the passes the player made. |
| `sc_fg_pct` | Float64 | sc_fgm / sc_fga; null without an attempt. |

```python
load_nba_game_player_splits(seasons=2026)
```

## load_nba_game_stints

Release: [nba_game_stints](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_game_stints) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_game_stints/nba_game_stints_{season}.parquet`

:::caution[Coverage]
One row per player stint, a stretch of one period with the player on the floor: the clock at both ends, points and possessions of each side, and the player's own box score in it. Built from stats.nba.com's play-by-play by hoopR-nba-stats-data. season is the END year, so 2026 is 2025-26.
:::

### Returns {#load_nba_game_stints-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `opp_team_id` | Int64 | The opponent's team id. |
| `player_id` | Int64 | stats.nba.com player (person) id. |
| `stint_number` | Int64 | The stint's place among the player's stints in the game, from 1 in game order. A stint is a run of consecutive actions of one period with them on the floor. |
| `period` | Int64 | Period of the stint (a stint never spans a period end). |
| `clock_in` | Float64 | Period clock (seconds left) when the stint began: the clock at the action before their first. |
| `clock_out` | Float64 | Period clock (seconds left) when the stint ended: the clock at their last action. |
| `seconds` | Float64 | Game-clock seconds of the stint: the clock that ran into each of its actions. |
| `minutes` | Float64 | Game-clock minutes of the stint (seconds / 60). |
| `poss` | Int64 | Offensive possessions that started during the stint (each counted on the lineup at the action that starts it). |
| `opp_poss` | Int64 | Defensive possessions that started during the stint, counted as poss is. |
| `pts` | Int64 | The team's points during the stint, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts` | Int64 | The opponent's points during the stint, credited as pts is. |
| `plus_minus` | Int64 | The stint's +/-: pts - opp_pts. |
| `points` | Int64 | Points the player scored: 2 or 3 per made field goal and 1 per made free throw, their own, on the stint's actions. |
| `fgm` | Int64 | Field goals made, their own, on the stint's actions. |
| `fga` | Int64 | Field goals attempted, their own, on the stint's actions. |
| `fg3m` | Int64 | Three-pointers made, their own, on the stint's actions. |
| `fg3a` | Int64 | Three-pointers attempted, their own, on the stint's actions. |
| `ftm` | Int64 | Free throws made, their own, on the stint's actions. |
| `fta` | Int64 | Free throws attempted, their own, on the stint's actions. |
| `oreb` | Int64 | Offensive rebounds (a team rebound is no player's), their own, on the stint's actions. |
| `dreb` | Int64 | Defensive rebounds (a team rebound is no player's), their own, on the stint's actions. |
| `reb` | Int64 | Total rebounds in the stint: oreb + dreb. |
| `ast` | Int64 | Assists: made field goals the play-by-play credits them as the passer on, their own, on the stint's actions. |
| `stl` | Int64 | Steals, their own, on the stint's actions. |
| `blk` | Int64 | Blocked shots, their own, on the stint's actions. |
| `tov` | Int64 | Turnovers (a team turnover is no player's), their own, on the stint's actions. |
| `pf` | Int64 | Personal fouls (technicals are not counted), their own, on the stint's actions. |

```python
load_nba_game_stints(seasons=2026)
```

## load_nba_game_units

Release: [nba_game_units](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_game_units) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_game_units/nba_game_units_{season}.parquet`

:::caution[Coverage]
One row per game, team and unit of one to five players (n_players): its minutes, possessions and points for and against in that game, with shooting and four-factor rates. Keep n_players 5 for full lineups. Built from stats.nba.com's play-by-play by hoopR-nba-stats-data. season is the END year, so 2026 is 2025-26.
:::

### Returns {#load_nba_game_units-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `opp_team_id` | Int64 | The opponent's team id. |
| `n_players` | Int64 | Unit size: 1 to 5 players. |
| `lineup_id` | String | The unit's player ids, sorted and joined with '-'. |
| `player_1` | Int64 | Player 1 of the unit, in lineup_id order; null past n_players. |
| `player_2` | Int64 | Player 2 of the unit, in lineup_id order; null past n_players. |
| `player_3` | Int64 | Player 3 of the unit, in lineup_id order; null past n_players. |
| `player_4` | Int64 | Player 4 of the unit, in lineup_id order; null past n_players. |
| `player_5` | Int64 | Player 5 of the unit, in lineup_id order; null past n_players. |
| `minutes` | Float64 | Game-clock minutes the unit's players were all on the floor together (seconds / 60). |
| `seconds` | Float64 | Game-clock seconds the unit's players were all on the floor together. |
| `poss` | Int64 | Offensive possessions with the unit on the floor (a possession counts for the five on the floor when it starts). |
| `opp_poss` | Int64 | Defensive possessions with the unit on the floor, counted as poss is. |
| `pts` | Int64 | The team's points with the unit on the floor, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts` | Int64 | The opponent's points with the unit on the floor, credited as pts is. |
| `plus_minus` | Int64 | The unit's +/- in the game: pts - opp_pts. |
| `off_rtg` | Float64 | Offensive rating: pts per 100 poss. Null with a zero denominator. |
| `def_rtg` | Float64 | Defensive rating: opp_pts per 100 opp_poss. Null with a zero denominator. |
| `net_rtg` | Float64 | Net rating: off_rtg - def_rtg; null when either is null. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. Null with a zero denominator. |
| `tov_pct` | Float64 | Turnovers per offensive possession, as a fraction. Null with a zero denominator. |
| `orb_pct` | Float64 | Offensive-rebound rate: own offensive rebounds over own offensive rebounds plus the opponent's defensive rebounds. Null with a zero denominator. |
| `ft_rate` | Float64 | Free-throw rate: FTA / FGA. Null with a zero denominator. |
| `opp_efg_pct` | Float64 | The opponent's effective field-goal percentage with the unit on the floor. Null with a zero denominator. |
| `opp_tov_pct` | Float64 | The opponent's turnovers per defensive possession, as a fraction. Null with a zero denominator. |
| `opp_orb_pct` | Float64 | The opponent's offensive-rebound rate with the unit on the floor. Null with a zero denominator. |
| `opp_ft_rate` | Float64 | The opponent's free-throw rate: FTA / FGA. Null with a zero denominator. |
| `rim_rate` | Float64 | Share of the unit's field-goal attempts at the rim (a two under 4 feet). Null with a zero denominator. |
| `mid_rate` | Float64 | Share of the unit's field-goal attempts that are other twos (mid-range). Null with a zero denominator. |
| `fg3_rate` | Float64 | Share of the unit's field-goal attempts that are threes. Null with a zero denominator. |
| `rim_pct` | Float64 | Field-goal percentage at the rim, as a fraction. Null with a zero denominator. |
| `mid_pct` | Float64 | Mid-range field-goal percentage, as a fraction. Null with a zero denominator. |
| `fg3_pct` | Float64 | Three-point percentage, as a fraction. Null with a zero denominator. |
| `opp_rim_rate` | Float64 | Share of the opponent's field-goal attempts at the rim with the unit on the floor. Null with a zero denominator. |
| `opp_mid_rate` | Float64 | Share of the opponent's field-goal attempts that are mid-range twos. Null with a zero denominator. |
| `opp_fg3_rate` | Float64 | Share of the opponent's field-goal attempts that are threes. Null with a zero denominator. |
| `opp_rim_pct` | Float64 | The opponent's field-goal percentage at the rim. Null with a zero denominator. |
| `opp_mid_pct` | Float64 | The opponent's mid-range field-goal percentage with the unit on the floor. Null with a zero denominator. |
| `opp_fg3_pct` | Float64 | The opponent's three-point percentage with the unit on the floor. Null with a zero denominator. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: poss. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: opp_poss. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: poss + opp_poss. |
| `efg_pct_n` | Int64 | Sample size of efg_pct: the unit's field-goal attempts. |
| `tov_pct_n` | Int64 | Sample size of tov_pct: poss. |
| `orb_pct_n` | Int64 | Sample size of orb_pct: the unit's offensive-rebound chances. |
| `ft_rate_n` | Int64 | Sample size of ft_rate: the unit's field-goal attempts. |
| `opp_efg_pct_n` | Int64 | Sample size of opp_efg_pct: the opponent's field-goal attempts. |
| `opp_tov_pct_n` | Int64 | Sample size of opp_tov_pct: opp_poss. |
| `opp_orb_pct_n` | Int64 | Sample size of opp_orb_pct: the opponent's offensive-rebound chances. |
| `opp_ft_rate_n` | Int64 | Sample size of opp_ft_rate: the opponent's field-goal attempts. |
| `rim_rate_n` | Int64 | Sample size of rim_rate: the unit's field-goal attempts. |
| `mid_rate_n` | Int64 | Sample size of mid_rate: the unit's field-goal attempts. |
| `fg3_rate_n` | Int64 | Sample size of fg3_rate: the unit's field-goal attempts. |
| `rim_pct_n` | Int64 | Sample size of rim_pct: the unit's rim attempts. |
| `mid_pct_n` | Int64 | Sample size of mid_pct: the unit's mid-range attempts. |
| `fg3_pct_n` | Int64 | Sample size of fg3_pct: the unit's three-point attempts. |
| `opp_rim_rate_n` | Int64 | Sample size of opp_rim_rate: the opponent's field-goal attempts. |
| `opp_mid_rate_n` | Int64 | Sample size of opp_mid_rate: the opponent's field-goal attempts. |
| `opp_fg3_rate_n` | Int64 | Sample size of opp_fg3_rate: the opponent's field-goal attempts. |
| `opp_rim_pct_n` | Int64 | Sample size of opp_rim_pct: the opponent's rim attempts. |
| `opp_mid_pct_n` | Int64 | Sample size of opp_mid_pct: the opponent's mid-range attempts. |
| `opp_fg3_pct_n` | Int64 | Sample size of opp_fg3_pct: the opponent's three-point attempts. |

```python
load_nba_game_units(seasons=2026)
```

## load_nba_game_on_off

Release: [nba_game_on_off](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_game_on_off) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_game_on_off/nba_game_on_off_{season}.parquet`

:::caution[Coverage]
One row per player and game: the team's points and possessions with the player on the floor and off it. Built from stats.nba.com's play-by-play by hoopR-nba-stats-data. season is the END year, so 2026 is 2025-26.
:::

### Returns {#load_nba_game_on_off-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `opp_team_id` | Int64 | The opponent's team id. |
| `player_id` | Int64 | stats.nba.com player (person) id. |
| `minutes_on` | Float64 | Game-clock minutes of the team's game with the player on the floor. |
| `poss_on` | Int64 | The team's offensive possessions with the player on the floor (a possession belongs to the five on the floor when it starts). |
| `opp_poss_on` | Int64 | The team's defensive possessions with the player on the floor. |
| `pts_on` | Int64 | The team's points with the player on the floor, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts_on` | Int64 | The opponent's points with the player on the floor, credited as pts_on is. |
| `plus_minus_on` | Int64 | pts_on - opp_pts_on. |
| `off_rtg_on` | Float64 | Offensive rating with the player on the floor: pts_on per 100 poss_on; null with no possessions. |
| `def_rtg_on` | Float64 | Defensive rating with the player on the floor: opp_pts_on per 100 opp_poss_on; null with no possessions. |
| `net_rtg_on` | Float64 | Net rating with the player on the floor: off_rtg_on - def_rtg_on; null when either is null. |
| `minutes_off` | Float64 | Game-clock minutes of the team's game with the player off the floor (the rest of the team's game). |
| `poss_off` | Int64 | The team's offensive possessions with the player off the floor (the rest of the team's game) (a possession belongs to the five on the floor when it starts). |
| `opp_poss_off` | Int64 | The team's defensive possessions with the player off the floor (the rest of the team's game). |
| `pts_off` | Int64 | The team's points with the player off the floor (the rest of the team's game), each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts_off` | Int64 | The opponent's points with the player off the floor (the rest of the team's game), credited as pts_off is. |
| `plus_minus_off` | Int64 | pts_off - opp_pts_off. |
| `off_rtg_off` | Float64 | Offensive rating with the player off the floor (the rest of the team's game): pts_off per 100 poss_off; null with no possessions. |
| `def_rtg_off` | Float64 | Defensive rating with the player off the floor (the rest of the team's game): opp_pts_off per 100 opp_poss_off; null with no possessions. |
| `net_rtg_off` | Float64 | Net rating with the player off the floor (the rest of the team's game): off_rtg_off - def_rtg_off; null when either is null. |
| `off_rtg_diff` | Float64 | On-off offensive rating: off_rtg_on - off_rtg_off; null when either is null. |
| `def_rtg_diff` | Float64 | On-off defensive rating: def_rtg_on - def_rtg_off; null when either is null. |
| `net_rtg_diff` | Float64 | On-off net rating: net_rtg_on - net_rtg_off; null when either is null. |
| `off_rtg_on_n` | Int64 | Sample size of off_rtg_on: poss_on. |
| `def_rtg_on_n` | Int64 | Sample size of def_rtg_on: opp_poss_on. |
| `net_rtg_on_n` | Int64 | Sample size of net_rtg_on: poss_on + opp_poss_on. |
| `off_rtg_off_n` | Int64 | Sample size of off_rtg_off: poss_off. |
| `def_rtg_off_n` | Int64 | Sample size of def_rtg_off: opp_poss_off. |
| `net_rtg_off_n` | Int64 | Sample size of net_rtg_off: poss_off + opp_poss_off. |
| `off_rtg_diff_n` | Int64 | Sample size of off_rtg_diff: the smaller of off_rtg_on_n and off_rtg_off_n. |
| `def_rtg_diff_n` | Int64 | Sample size of def_rtg_diff: the smaller of def_rtg_on_n and def_rtg_off_n. |
| `net_rtg_diff_n` | Int64 | Sample size of net_rtg_diff: the smaller of net_rtg_on_n and net_rtg_off_n. |

```python
load_nba_game_on_off(seasons=2026)
```
