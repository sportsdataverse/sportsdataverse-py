---
title: "NFL dataset loaders — Other: passing–game_officials"
sidebar_label: "Other: passing–game_officials"
sidebar_position: 18
description: "NFL dataset loaders — Other: passing–game_officials — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Other: passing–game_officials

## load_nfl_passing

Release: [nfl_passing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_passing) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_passing/passing_{season}.parquet`

:::caution[Coverage]
One row per passer and regular season: EPA per play, success rate, CPOE, sacks and the EPA and CPOE composite, with ranks and percentiles among passers with at least 14 dropbacks per team game. Built by nfl-data from ESPN's play-by-play; 1999 to 2002 come largely from nflverse-data plays (CC BY 4.0). season is the starting calendar year.
:::

### Returns {#load_nfl_passing-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | ESPN team id (Int64) of the team the player's plays were for, via nfl-data's vendored crosswalk; a player traded mid-season has one row per team. |
| `pos_team` | String | nflverse abbreviation of the team (the current franchise: a relocated club's old seasons read LV, LAC, LA). |
| `team_name` | String | Team name, today's rather than the season's (e.g. 'Atlanta Falcons'). |
| `division` | String | Division of the team (e.g. 'NFC South'): today's alignment, not re-dated for 1999-2001. |
| `conference` | String | 'AFC' or 'NFC' (today's alignment). |
| `season` | Int64 | Season (Int64), keyed by its starting calendar year; regular season only. |
| `player_id` | String | ESPN athlete id of the player; negative when the plays are filed to the team. |
| `passer_player_name` | String | Display name of the passer -- the FIRST participant in that role on the play. |
| `plays` | UInt32 | Passing plays counted in the season totals. |
| `games` | UInt32 | Number of games counted. |
| `team_games` | UInt32 | Games the team played, used as the per-game denominator. |
| `TEPA` | Float64 | Total EPA summed over every play. |
| `yards` | Float64 | Total passing yards for the season. |
| `success` | Float64 | Success rate over the passer's dropbacks (completions, incompletions, sacks and interceptions), like EPAplay. A sack keeps its own success value; an interception is never a success. |
| `comp` | Float64 | Completed passes. |
| `att` | Float64 | Pass attempts thrown. |
| `passing_td` | Float64 | Passing touchdowns. |
| `sacked` | Float64 | Times the passer was sacked. |
| `sack_yds` | Float64 | Yards lost to sacks. |
| `pass_int` | Float64 | Interceptions thrown. |
| `dropbacks` | Float64 | Dropbacks taken by the passer. |
| `comppct` | Float64 | Completion percentage. |
| `sack_adj_yards` | Float64 | Passing yards adjusted for sack yardage lost. |
| `EPAplay` | Float64 | EPA generated per play. |
| `yardsdropback` | Float64 | Yards per dropback. |
| `detmer` | Float64 | Detmer rating -- the composite passing-efficiency measure this pipeline publishes, named for the college passing-efficiency tradition. |
| `detmergame` | Float64 | Detmer rating expressed per game. |
| `playsgame` | Float64 | Plays per game. |
| `EPAgame` | Float64 | EPA generated per game. |
| `yardsplay` | Float64 | Yards per play. |
| `yardsgame` | Float64 | Yards per game. |
| `cpoe` | Float64 | Completion percentage over expected, in percentage points: the average over the dropbacks that have one. |
| `qb_epa_play` | Float64 | Average nflverse qb_epa per dropback, which credits the passer up to the point of a receiver's fumble. |
| `cpoe_n` | Int64 | Sample size of cpoe: dropbacks with a completion probability. |
| `qb_epa_play_n` | Int64 | Sample size of qb_epa_play: dropbacks with a qb_epa. |
| `epa_cpoe_composite` | Float64 | Average of the z-scores of EPAplay and cpoe among passers clearing the leaderboard minimum of 14 dropbacks per team game; null below it. |
| `dispersion_games` | Int64 | Games with at least one dropback by the passer: the sample the dispersion columns (EPAplay_sd, EPAplay_p10, EPAplay_p90, boom_rate, bust_rate) are computed over. Those five are null below 3 games. |
| `EPAplay_sd` | Float64 | Population standard deviation (ddof=0) of the passer's per-game EPA per play (a game's EPA summed over the passer's dropbacks, divided by those dropbacks), across dispersion_games. Null when dispersion_games is below 3. |
| `EPAplay_p10` | Float64 | 10th percentile (the floor) of the passer's per-game EPA per play (a game's EPA summed over the passer's dropbacks, divided by those dropbacks), across dispersion_games; linear interpolation (R type 7). Null when dispersion_games is below 3. |
| `EPAplay_p90` | Float64 | 90th percentile (the ceiling) of the passer's per-game EPA per play (a game's EPA summed over the passer's dropbacks, divided by those dropbacks), across dispersion_games; linear interpolation (R type 7). Null when dispersion_games is below 3. |
| `boom_rate` | Float64 | Share of dispersion_games in which the passer's EPA per play was more than one EPAplay_sd ABOVE their own unweighted per-game mean (not the play-weighted EPAplay). Strict, so a player whose games are all equal is neither a boom nor a bust. Null when dispersion_games is below 3. |
| `bust_rate` | Float64 | Share of dispersion_games in which the passer's EPA per play was more than one EPAplay_sd BELOW their own unweighted per-game mean (not the play-weighted EPAplay). Strict, so a player whose games are all equal is neither a boom nor a bust. Null when dispersion_games is below 3. |
| `TEPA_rank` | Float64 | Rank of the passer's total EPA summed over every play among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `EPAgame_rank` | Float64 | Rank of the passer's EPA generated per game among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `EPAplay_rank` | Float64 | Rank of the passer's EPA generated per play among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `success_rank` | Float64 | Rank of the passer's success rate across their plays among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `comppct_rank` | Float64 | Rank of the passer's completion percentage among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `yards_rank` | Float64 | Rank of the passer's total yards among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `yardsplay_rank` | Float64 | Rank of the passer's yards per play among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `yardsgame_rank` | Float64 | Rank of the passer's yards per game among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `sack_adj_yards_rank` | Float64 | Rank of the passer's passing yards adjusted for sack yardage lost among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `yardsdropback_rank` | Float64 | Rank of the passer's yards per dropback among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `detmer_rank` | Float64 | Rank of the passer's detmer rating -- the composite passing-efficiency measure this pipeline publishes, named for the college passing-efficiency tradition among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `detmergame_rank` | Float64 | Rank of the passer's detmer rating expressed per game among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `passing_td_rank` | Float64 | Ordinal rank of the player's passing touchdowns among qualifying players that season; ties share a fractional rank. |
| `pass_int_rank` | Float64 | Ordinal rank of the player's interceptions thrown among qualifying players that season; ties share a fractional rank. |
| `sacked_rank` | Float64 | Ordinal rank of the player's times sacked among qualifying players that season; ties share a fractional rank. |
| `cpoe_rank` | Float64 | Rank of the passer's completion percentage over expected among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best; null below it. |
| `qb_epa_play_rank` | Float64 | Rank of the passer's QB EPA per dropback among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best; null below it. |
| `epa_cpoe_composite_rank` | Float64 | Rank of the passer's EPA and CPOE composite among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best; null below it. |
| `boom_rate_rank` | Float64 | Rank of the passer's boom rate (share of games more than one standard deviation above their own per-game EPA per play) among passers clearing the leaderboard minimum of 14 dropbacks per team game, where 1 is best. |
| `TEPA_pct` | Float64 | Percentile position (0-100) of the player's total EPA among qualifying players that season. |
| `EPAgame_pct` | Float64 | Percentile position (0-100) of the player's EPA per game among qualifying players that season. |
| `EPAplay_pct` | Float64 | Percentile position (0-100) of the player's EPA per play among qualifying players that season. |
| `success_pct` | Float64 | Percentile position (0-100) of the player's success rate among qualifying players that season. |
| `comppct_pct` | Float64 | Percentile position (0-100) of the player's completion percentage among qualifying players that season. |
| `yards_pct` | Float64 | Percentile position (0-100) of the player's yards among qualifying players that season. |
| `yardsplay_pct` | Float64 | Percentile position (0-100) of the player's yards per play among qualifying players that season. |
| `yardsgame_pct` | Float64 | Percentile position (0-100) of the player's yards per game among qualifying players that season. |
| `sack_adj_yards_pct` | Float64 | Percentile position (0-100) of the player's sack-adjusted yards among qualifying players that season. |
| `yardsdropback_pct` | Float64 | Percentile position (0-100) of the player's yards per dropback among qualifying players that season. |
| `detmer_pct` | Float64 | Percentile position (0-100) of the player's Detmer rating among qualifying players that season. |
| `detmergame_pct` | Float64 | Percentile position (0-100) of the player's Detmer rating per game among qualifying players that season. |
| `passing_td_pct` | Float64 | Percentile position (0-100) of the player's passing touchdowns among qualifying players that season. |
| `pass_int_pct` | Float64 | Percentile position (0-100) of the player's interceptions thrown among qualifying players that season. |
| `sacked_pct` | Float64 | Percentile position (0-100) of the player's times sacked among qualifying players that season. |
| `cpoe_pct` | Float64 | Percentile (0-100) of the passer's completion percentage over expected among passers clearing the leaderboard minimum of 14 dropbacks per team game; null below it. |
| `qb_epa_play_pct` | Float64 | Percentile (0-100) of the passer's QB EPA per dropback among passers clearing the leaderboard minimum of 14 dropbacks per team game; null below it. |
| `epa_cpoe_composite_pct` | Float64 | Percentile (0-100) of the passer's EPA and CPOE composite among passers clearing the leaderboard minimum of 14 dropbacks per team game; null below it. |
| `boom_rate_pct` | Float64 | Percentile (0-100) of boom rate (share of games more than one standard deviation above their own per-game EPA per play) among passers clearing the leaderboard minimum of 14 dropbacks per team game, where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, and null rows are excluded from the denominator. |
| `EPAplay_n` | Int64 | Sample size behind EPAplay: the number of dropbacks (completions, incompletions, sacks and interceptions) the passer's value is computed over. 0 where EPAplay is null. |
| `yardsdropback_n` | Int64 | Sample size behind yardsdropback: the number of dropbacks (completions, incompletions, sacks and interceptions) the passer's value is computed over. 0 where yardsdropback is null. |
| `success_n` | Int64 | Sample size behind success: the number of dropbacks (completions, incompletions, sacks and interceptions) the passer's value is computed over. 0 where success is null. |
| `comppct_n` | Int64 | Sample size behind comppct: the number of throws (including interceptions, excluding sacks) the passer's value is computed over. 0 where comppct is null. |
| `yardsplay_n` | Int64 | Sample size behind yardsplay: the number of completions and incompletions (interceptions and sacks excluded) the passer's value is computed over. 0 where yardsplay is null. nfl-data's nfl_passing table counts its yardsplay_n over pass attempts instead: interceptions included, sacks still excluded. |
| `detmer_n` | Int64 | Sample size behind detmer: the number of games the passer's value is computed over. 0 where detmer is null. |
| `detmergame_n` | Int64 | Sample size behind detmergame: the number of games the passer's value is computed over. 0 where detmergame is null. |
| `EPAgame_n` | Int64 | Sample size behind EPAgame: the number of games the passer's value is computed over. 0 where EPAgame is null. |
| `yardsgame_n` | Int64 | Sample size behind yardsgame: the number of games the passer's value is computed over. 0 where yardsgame is null. |
| `playsgame_n` | Int64 | Sample size behind playsgame: the number of games the passer's value is computed over. 0 where playsgame is null. |
| `fbs_class` | String | Always 'NFL': the college tables' Power / Group classification column, kept so a filter shared with the college tables works. |
| `position_group` | String | Position group from the season's ESPN roster (espn_cfb_rosters position_abbreviation): QB; RB (RB and FB); WR; TE; other for any other listed position. Null when the player is not on the season roster, is listed without a position ('-'), or is listed under two different groups. The cohort of the _pos_pct columns. |
| `TEPA_pos_pct` | Float64 | Percentile (0-100) of total EPA summed over every play among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `EPAgame_pos_pct` | Float64 | Percentile (0-100) of EPA generated per game among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `EPAplay_pos_pct` | Float64 | Percentile (0-100) of EPA generated per play among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `success_pos_pct` | Float64 | Percentile (0-100) of success rate across their plays among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `comppct_pos_pct` | Float64 | Percentile (0-100) of completion percentage among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `yards_pos_pct` | Float64 | Percentile (0-100) of total yards among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `yardsplay_pos_pct` | Float64 | Percentile (0-100) of yards per play among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `yardsgame_pos_pct` | Float64 | Percentile (0-100) of yards per game among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `sack_adj_yards_pos_pct` | Float64 | Percentile (0-100) of passing yards adjusted for sack yardage lost among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `yardsdropback_pos_pct` | Float64 | Percentile (0-100) of yards per dropback among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `detmer_pos_pct` | Float64 | Percentile (0-100) of detmer rating -- the composite passing-efficiency measure this pipeline publishes, named for the college passing-efficiency tradition among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `detmergame_pos_pct` | Float64 | Percentile (0-100) of detmer rating expressed per game among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `passing_td_pos_pct` | Float64 | Percentile (0-100) of passing touchdowns among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `pass_int_pos_pct` | Float64 | Percentile (0-100) of interceptions thrown among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `sacked_pos_pct` | Float64 | Percentile (0-100) of times sacked among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |
| `cpoe_pos_pct` | Float64 | Percentile (0-100) of the passer's completion percentage over expected among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group; null below it. |
| `qb_epa_play_pos_pct` | Float64 | Percentile (0-100) of the passer's QB EPA per dropback among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group; null below it. |
| `epa_cpoe_composite_pos_pct` | Float64 | Percentile (0-100) of the passer's EPA and CPOE composite among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group; null below it. |
| `boom_rate_pos_pct` | Float64 | Percentile (0-100) of boom rate (share of games more than one standard deviation above their own per-game EPA per play) among passers clearing the leaderboard minimum of 14 dropbacks per team game at the same position group (position_group), where higher is better. Direction is already encoded in the matching rank, so a lower-is-better metric also scores high when it is good. The best of n scores 100 * n / (n + 1), less in a tie, so never 100. Null when the metric is null, when position_group is null, or when fewer than 10 qualifiers in the group have the metric. Rows with a null metric are excluded from the denominator. |

```python
load_nfl_passing(seasons=2026)
```

## load_nfl_play_participants

Release: [espn_nfl_play_participants](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_play_participants) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_play_participants/play_participants_{season}.parquet`

:::caution[Coverage]
One row per play (unique game_id, play_id) with the players ESPN credits in each role: the first player of a role, and every player of it as a JSON list in text. Seasons 2014 to 2024 also carry five downed_by_* columns ESPN no longer sends (as published, ids as text), and earlier files lack the roles ESPN added later. Built by nfl-data. season is the starting calendar year.
:::

### Returns {#load_nfl_play_participants-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id (Int64). |
| `play_id` | Int64 | ESPN play id (Int64), unique within the game; joins to the ESPN NFL play-by-play. |
| `kicker_player_name` | String | Display name of the kicker -- the FIRST participant in that role on the play. |
| `returner_player_name` | String | Display name of the player returning the kick or punt -- the FIRST participant in that role on the play. |
| `tackler_player_name` | String | Display name of a defender credited with the tackle -- the FIRST participant in that role on the play. |
| `rusher_player_name` | String | Display name of the ball carrier on a rush -- the FIRST participant in that role on the play. |
| `assisted_by_player_name` | String | Display name of a defender credited with an assisted tackle -- the FIRST participant in that role on the play. |
| `passer_player_name` | String | Display name of the passer -- the FIRST participant in that role on the play. |
| `receiver_player_name` | String | Display name of the targeted receiver -- the FIRST participant in that role on the play. |
| `penalized_player_name` | String | Display name of the penalized player -- the FIRST participant in that role on the play. |
| `sacked_by_player_name` | String | Display name of a defender credited with the sack -- the FIRST participant in that role on the play. |
| `punter_player_name` | String | Display name of the punter -- the FIRST participant in that role on the play. |
| `other_player_name` | String | Display name of a participant ESPN lists with no more exact role: the first one listed on the play. ESPN lists this role from 2025. |
| `pass_defender_player_name` | String | Display name of the defender credited with defending the pass -- the FIRST participant in that role on the play. |
| `scorer_player_name` | String | Display name of the player credited with the score -- the FIRST participant in that role on the play. |
| `pat_scorer_player_name` | String | Display name of the player credited with the point-after score -- the FIRST participant in that role on the play. |
| `snapper_player_name` | String | Display name of the long snapper: the first one listed on the play. ESPN lists this role from 2024. |
| `holder_player_name` | String | Display name of the holder on the kick: the first one listed on the play. ESPN lists this role from 2024. |
| `kicker_player_id` | Int64 | ESPN athlete id of the kicker -- the FIRST participant in that role on the play. |
| `returner_player_id` | Int64 | ESPN athlete id of the player returning the kick or punt -- the FIRST participant in that role on the play. |
| `tackler_player_id` | Int64 | ESPN athlete id of a defender credited with the tackle -- the FIRST participant in that role on the play. |
| `rusher_player_id` | Int64 | ESPN athlete id of the ball carrier on a rush -- the FIRST participant in that role on the play. |
| `assisted_by_player_id` | Int64 | ESPN athlete id of a defender credited with an assisted tackle -- the FIRST participant in that role on the play. |
| `passer_player_id` | Int64 | ESPN athlete id of the passer -- the FIRST participant in that role on the play. |
| `receiver_player_id` | Int64 | ESPN athlete id of the targeted receiver -- the FIRST participant in that role on the play. |
| `penalized_player_id` | Int64 | ESPN athlete id of the penalized player -- the FIRST participant in that role on the play. |
| `sacked_by_player_id` | Int64 | ESPN athlete id of a defender credited with the sack -- the FIRST participant in that role on the play. |
| `punter_player_id` | Int64 | ESPN athlete id of the punter -- the FIRST participant in that role on the play. |
| `other_player_id` | Int64 | ESPN athlete id of a participant ESPN lists with no more exact role: the first one listed on the play. ESPN lists this role from 2025. |
| `pass_defender_player_id` | Int64 | ESPN athlete id of the defender credited with defending the pass -- the FIRST participant in that role on the play. |
| `scorer_player_id` | Int64 | ESPN athlete id of the player credited with the score -- the FIRST participant in that role on the play. |
| `pat_scorer_player_id` | Int64 | ESPN athlete id of the player credited with the point-after score -- the FIRST participant in that role on the play. |
| `snapper_player_id` | Int64 | ESPN athlete id of the long snapper: the first one listed on the play. ESPN lists this role from 2024. |
| `holder_player_id` | Int64 | ESPN athlete id of the holder on the kick: the first one listed on the play. ESPN lists this role from 2024. |
| `kicker_position_id` | Int64 | ESPN position id of the kicker -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `returner_position_id` | Int64 | ESPN position id of the player returning the kick or punt -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `tackler_position_id` | Int64 | ESPN position id of a defender credited with the tackle -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `rusher_position_id` | Int64 | ESPN position id of the ball carrier on a rush -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `assisted_by_position_id` | Int64 | ESPN position id of a defender credited with an assisted tackle -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `passer_position_id` | Int64 | ESPN position id of the passer -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `receiver_position_id` | Int64 | ESPN position id of the targeted receiver -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `penalized_position_id` | Int64 | ESPN position id of the penalized player -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `sacked_by_position_id` | Int64 | ESPN position id of a defender credited with the sack -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `punter_position_id` | Int64 | ESPN position id of the punter -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `other_position_id` | Int64 | ESPN position id of a participant ESPN lists with no more exact role: the first one listed on the play. ESPN lists this role from 2025. |
| `pass_defender_position_id` | Int64 | ESPN position id of the defender credited with defending the pass -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `scorer_position_id` | Int64 | ESPN position id of the player credited with the score -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `pat_scorer_position_id` | Int64 | ESPN position id of the player credited with the point-after score -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `snapper_position_id` | Int64 | ESPN position id of the long snapper: the first one listed on the play. ESPN lists this role from 2024. |
| `holder_position_id` | Int64 | ESPN position id of the holder on the kick: the first one listed on the play. ESPN lists this role from 2024. |
| `kicker_player_names` | String | List of the display names of EVERY participant credited as the kicker on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `returner_player_names` | String | List of the display names of EVERY participant credited as the player returning the kick or punt on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `tackler_player_names` | String | List of the display names of EVERY participant credited as a defender credited with the tackle on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `rusher_player_names` | String | List of the display names of EVERY participant credited as the ball carrier on a rush on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `assisted_by_player_names` | String | List of the display names of EVERY participant credited as a defender credited with an assisted tackle on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `passer_player_names` | String | List of the display names of EVERY participant credited as the passer on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `receiver_player_names` | String | List of the display names of EVERY participant credited as the targeted receiver on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `penalized_player_names` | String | List of the display names of EVERY participant credited as the penalized player on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `sacked_by_player_names` | String | List of the display names of EVERY participant credited as a defender credited with the sack on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `punter_player_names` | String | List of the display names of EVERY participant credited as the punter on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `other_player_names` | String | Display names of every player listed in this role on the play (a participant ESPN lists with no more exact role), as a JSON list in one text value. ESPN lists this role from 2025. |
| `pass_defender_player_names` | String | List of the display names of EVERY participant credited as the defender credited with defending the pass on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `scorer_player_names` | String | List of the display names of EVERY participant credited as the player credited with the score on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `pat_scorer_player_names` | String | List of the display names of EVERY participant credited as the player credited with the point-after score on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `snapper_player_names` | String | Display names of every player listed in this role on the play (the long snapper), as a JSON list in one text value. ESPN lists this role from 2024. |
| `holder_player_names` | String | Display names of every player listed in this role on the play (the holder on the kick), as a JSON list in one text value. ESPN lists this role from 2024. |
| `kicker_player_ids` | String | List of the athlete ids of EVERY participant credited as the kicker on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `returner_player_ids` | String | List of the athlete ids of EVERY participant credited as the player returning the kick or punt on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `tackler_player_ids` | String | List of the athlete ids of EVERY participant credited as a defender credited with the tackle on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `rusher_player_ids` | String | List of the athlete ids of EVERY participant credited as the ball carrier on a rush on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `assisted_by_player_ids` | String | List of the athlete ids of EVERY participant credited as a defender credited with an assisted tackle on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `passer_player_ids` | String | List of the athlete ids of EVERY participant credited as the passer on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `receiver_player_ids` | String | List of the athlete ids of EVERY participant credited as the targeted receiver on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `penalized_player_ids` | String | List of the athlete ids of EVERY participant credited as the penalized player on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `sacked_by_player_ids` | String | List of the athlete ids of EVERY participant credited as a defender credited with the sack on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `punter_player_ids` | String | List of the athlete ids of EVERY participant credited as the punter on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `other_player_ids` | String | ESPN athlete ids of every player listed in this role on the play (a participant ESPN lists with no more exact role), as a JSON list in one text value. ESPN lists this role from 2025. |
| `pass_defender_player_ids` | String | List of the athlete ids of EVERY participant credited as the defender credited with defending the pass on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `scorer_player_ids` | String | List of the athlete ids of EVERY participant credited as the player credited with the score on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `pat_scorer_player_ids` | String | List of the athlete ids of EVERY participant credited as the player credited with the point-after score on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `snapper_player_ids` | String | ESPN athlete ids of every player listed in this role on the play (the long snapper), as a JSON list in one text value. ESPN lists this role from 2024. |
| `holder_player_ids` | String | ESPN athlete ids of every player listed in this role on the play (the holder on the kick), as a JSON list in one text value. ESPN lists this role from 2024. |
| `season` | Int64 | Season (Int64), keyed by its starting calendar year. |
| `week` | Int64 | Week of the season as ESPN numbers it (Int64); it starts again at 1 in the postseason. |
| `season_type` | Int64 | ESPN season type (Int64): 1 preseason, 2 regular season, 3 postseason. |
| `nflverse_game_id` | String | nflverse game id (e.g. '2026_01_DAL_PHI'); null on the Pro Bowl, which nflverse does not list. |
| `recoverer_player_name` | String | Display name of the player who recovered the fumble -- the FIRST participant in that role on the play. |
| `fumbler_player_name` | String | Display name of the first (primary) player who fumbled on the play, from ESPN's per-play participants. |
| `forced_by_player_name` | String | Display name of the defender who forced the fumble -- the FIRST participant in that role on the play. |
| `recoverer_player_id` | Int64 | ESPN athlete id of the player who recovered the fumble -- the FIRST participant in that role on the play. |
| `fumbler_player_id` | Int64 | ESPN athlete id of the first (primary) player who fumbled on the play. |
| `forced_by_player_id` | Int64 | ESPN athlete id of the defender who forced the fumble -- the FIRST participant in that role on the play. |
| `recoverer_position_id` | Int64 | ESPN position id of the player who recovered the fumble -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `fumbler_position_id` | Int64 | ESPN position id of the fumbler -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `forced_by_position_id` | Int64 | ESPN position id of the defender who forced the fumble -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `recoverer_player_names` | String | List of the display names of EVERY participant credited as the player who recovered the fumble on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `fumbler_player_names` | String | Display names of every player who fumbled on the play, as a list. |
| `forced_by_player_names` | String | List of the display names of EVERY participant credited as the defender who forced the fumble on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `recoverer_player_ids` | String | List of the athlete ids of EVERY participant credited as the player who recovered the fumble on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `fumbler_player_ids` | String | ESPN athlete ids of every player who fumbled on the play, as a list. |
| `forced_by_player_ids` | String | List of the athlete ids of EVERY participant credited as the defender who forced the fumble on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `pat_passer_player_name` | String | Display name of the passer on the point-after attempt -- the FIRST participant in that role on the play. |
| `pat_passer_player_id` | Int64 | ESPN athlete id of the passer on the point-after attempt -- the FIRST participant in that role on the play. |
| `pat_passer_position_id` | Int64 | ESPN position id of the passer on the point-after attempt -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `pat_passer_player_names` | String | List of the display names of EVERY participant credited as the passer on the point-after attempt on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `pat_passer_player_ids` | String | List of the athlete ids of EVERY participant credited as the passer on the point-after attempt on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `blocker_player_name` | String | Display name of the player ESPN credits as the blocker -- the FIRST participant in that role on the play. ESPN almost never credits one: 2 plays in the whole 2026 file. |
| `blocker_player_id` | Int64 | ESPN athlete id of the player ESPN credits as the blocker -- the FIRST participant in that role on the play. ESPN almost never credits one: 2 plays in the whole 2026 file. |
| `blocker_position_id` | Int64 | ESPN position id of the player ESPN credits as the blocker -- the FIRST participant in that role on the play, as listed in the game's participants. ESPN almost never credits one: 2 plays in the whole 2026 file. |
| `blocker_player_names` | String | List of the display names of EVERY participant ESPN credits as the blocker on the play. ESPN almost never credits one: 2 plays in the whole 2026 file. |
| `blocker_player_ids` | String | List of the athlete ids of EVERY participant ESPN credits as the blocker on the play. ESPN almost never credits one: 2 plays in the whole 2026 file. |
| `pat_rusher_player_name` | String | Display name of the player who ran for the conversion after a touchdown: the first one listed on the play. A season's file has it only when one was tried. |
| `pat_rusher_player_id` | Int64 | ESPN athlete id of the player who ran for the conversion after a touchdown: the first one listed on the play. A season's file has it only when one was tried. |
| `pat_rusher_position_id` | Int64 | ESPN position id of the player who ran for the conversion after a touchdown: the first one listed on the play. A season's file has it only when one was tried. |
| `pat_rusher_player_names` | String | Display names of every player listed in this role on the play (the player who ran for the conversion after a touchdown), as a JSON list in one text value. A season's file has it only when one was tried. |
| `pat_rusher_player_ids` | String | ESPN athlete ids of every player listed in this role on the play (the player who ran for the conversion after a touchdown), as a JSON list in one text value. A season's file has it only when one was tried. |

```python
load_nfl_play_participants(seasons=2026)
```

## load_nfl_injury_report

Release: [nfl_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_injuries) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_injuries/injuries_{season}.parquet`

:::caution[Coverage]
The weekly NFL injury report, one row per player, team and week, with each practice day. Same feed as nflverse's load_nfl_injuries, with nflverse's names for the shared columns, plus the practice_1 to practice_4 dates and statuses. The feed lacks some playoff rounds: 2013 has no Super Bowl, 2023 stops after the wild card round, and 2024 has no divisional round (load_nfl_injuries has that one). Built daily in season by nfl-data.
:::

### Returns {#load_nfl_injury_report-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), its starting calendar year. |
| `game_type` | String | Part of the season: REG, WC, DIV, CON or SB. |
| `week` | Int64 | Week number in nflverse's count (Int64); the playoffs follow on from the regular season. |
| `team` | String | Team's nflverse code. |
| `gsis_id` | String | The player's GSIS id (String, e.g. 00-0039808). |
| `position` | String | Player's position. |
| `full_name` | String | Player's full name. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `report_primary_injury` | String | Main injury on the game status report. |
| `report_secondary_injury` | String | Second injury on the game status report. |
| `report_status` | String | Game status: Out, Doubtful, Questionable or, before 2016, Probable. Null for a player with no designation. |
| `practice_primary_injury` | String | Main injury on the practice report. |
| `practice_secondary_injury` | String | Second injury on the practice report. |
| `practice_status` | String | How much the player practiced on the last practice day of the week. |
| `practice_1_date` | Date | Date of the player's first listed practice day that week (Date), which is not always the team's first; null where the feed gives none. |
| `practice_1_status` | String | How much the player practiced on practice_1_date. |
| `practice_2_date` | Date | Date of the player's second listed practice day that week (Date), which is not always the team's second; null where the feed gives none. |
| `practice_2_status` | String | How much the player practiced on practice_2_date. |
| `practice_3_date` | Date | Date of the player's third listed practice day that week (Date), which is not always the team's third; null where the feed gives none. |
| `practice_3_status` | String | How much the player practiced on practice_3_date. |
| `practice_4_date` | Date | Date of the player's fourth listed practice day that week (Date), which is not always the team's fourth; null where the feed gives none. Rarely filled. |
| `practice_4_status` | String | How much the player practiced on practice_4_date. |

```python
load_nfl_injury_report(seasons=2026)
```

## load_nfl_game_officials

Release: [nfl_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_officials) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_officials/officials_{season}.parquet`

:::caution[Coverage]
One row per official per NFL game with the position worked. Crews come from ESPN's game summaries and, where ESPN's is short or repeats a position, from nflverse; source says which. Before 2002 most games list only the referee, and a few have no row. load_nfl_officials reads nflverse's table. Built daily in season by nfl-data.
:::

### Returns {#load_nfl_game_officials-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), its starting calendar year. |
| `season_type` | String | Part of the season: REG or POST. |
| `week` | Int64 | Week number (Int64). |
| `game_id` | Int64 | ESPN game id (Int64). |
| `nflverse_game_id` | String | nflverse game id ("2026_01_NE_SEA"). |
| `home_team` | String | Home team's nflverse code. |
| `away_team` | String | Away team's nflverse code. |
| `official_name` | String | The official's full name. |
| `position` | String | Position worked (Referee, Umpire, Line Judge, ...). Replay Official and Video Operator appear on nflverse crews only, so crew size depends on source. Down Judge is Head Linesman on nflverse crews before 2017. |
| `position_id` | Int64 | ESPN's id of the position (Int64); null on nflverse rows. |
| `crew_order` | Int64 | Place in ESPN's crew list (Int64); null on nflverse rows. |
| `official_id` | String | nflverse's id of the official (OFF and four digits), matched by name within the game; null where none matched. |
| `jersey_number` | Int64 | The official's jersey number (Int64), from nflverse; null where it gives none or no nflverse official matched. |
| `source` | String | Where the game's crew comes from: espn or nflverse. |

```python
load_nfl_game_officials(seasons=2026)
```
