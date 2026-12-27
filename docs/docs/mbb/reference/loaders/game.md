---
title: "MBB dataset loaders — Game"
sidebar_label: "Game"
sidebar_position: 1
description: "MBB dataset loaders — Game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MBB dataset loaders — Game

## load_mbb_game_rosters

Release: [espn_mens_college_basketball_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_game_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_game_rosters/game_rosters_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-mbb-data/blob/main/docs/datasets/game_rosters.md)
### Returns {#load_mbb_game_rosters-returns}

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
| `athlete_first_name` | String | Player's first (given) name. It is null on every row of the 2025 file; use athlete_display_name instead. |
| `athlete_last_name` | String | Player's last (family) name. It is null on every row of the 2025 file; use athlete_display_name instead. |
| `athlete_jersey` | String | Athlete jersey number. |
| `athlete_position` | String | Listed position of the player. |
| `athlete_headshot` | String | URL of the player's ESPN headshot image, whose filename is the athlete_id (verified equal for all 190,365 non-null rows in 2025); null when ESPN publishes no photo for that player. |
| `starter` | Boolean | TRUE if the player was in the starting lineup; FALSE otherwise. |
| `did_not_play` | Boolean | True when ESPN lists the player and they did not play. Some rows are false for a player with no minutes; the player box score has the minutes. Not usable in 2002 to 2004, when it is true on nearly every row; in later seasons it is also true for many players in games ESPN has no box score for. |
| `active` | Boolean | From 2026, true for the players ESPN has on the floor when the game ended, normally five a team; a player who finished on the bench is false. It does not mean active for the game. Not usable before 2026: only part of the games are marked before 2014, 2014 to 2024 are false on every row and 2025 is almost all null. |
| `ejected` | Boolean | TRUE if the player was ejected from the game. |
| `reason` | String | Empty in every season: ESPN gives no reason in men's college games. |

```python
load_mbb_game_rosters(seasons=2025)
```

## load_mbb_game_team_splits

Release: [espn_mens_college_basketball_game_team_splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_game_team_splits) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_game_team_splits/game_team_splits_{season}.parquet`

:::caution[Coverage]
One row per team and men's college game, built from ESPN's play-by-play by sportsdataverse.nba.team_game_splits: transition and half court, second chances, points off turnovers, shot zones and scoring runs. A game ESPN has no plays for has no row, and seasons before 2011 are not published because their plays miss too much of the scoring. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_mbb_game_team_splits-returns}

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
load_mbb_game_team_splits(seasons=2026)
```

## load_mbb_game_player_splits

Release: [espn_mens_college_basketball_game_player_splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_game_player_splits) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_game_player_splits/game_player_splits_{season}.parquet`

:::caution[Coverage]
One row per player and men's college game, built from ESPN's play-by-play by sportsdataverse.nba.player_game_splits: shots by zone, how many were assisted, second-chance and transition scoring, and rates per 100 possessions. A game without plays or without a box score has no row, and seasons before 2011 are not published because their plays miss too much of the scoring. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_mbb_game_player_splits-returns}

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
load_mbb_game_player_splits(seasons=2026)
```
