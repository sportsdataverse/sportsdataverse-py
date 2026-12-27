---
title: "NFL dataset loaders — Advanced stats: defensive–specialists"
sidebar_label: "Advanced stats: defensive–specialists"
sidebar_position: 1
description: "NFL dataset loaders — Advanced stats: defensive–specialists — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Advanced stats: defensive–specialists

## load_nfl_adv_defensive

Release: [espn_nfl_adv_defensive](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_defensive) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_defensive/adv_defensive_{season}.parquet`

:::caution[Coverage]
One row per (game, defense): the defensive section of sdv-py's NFLPlayProcess.create_box_score, which nfl-data runs per game over the processed plays; counts cover scrimmage plays only (no special teams, kneel-downs or plays typed Penalty). Published 2002-2026; 2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005), while 2002-2004 come from ESPN's terse early feed and carry no pass breakups. A season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_defensive-returns}

| col_name | type | description |
|---|---|---|
| `def_pos_team_id` | Int64 | ESPN team id of the defense the row describes (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `def_pos_team` | String | Display name of the team in def_pos_team_id (e.g. "Pittsburgh Steelers"), resolved by the producer from the game header's competitors. |
| `scrimmage_plays` | Int64 | Scrimmage plays the defense faced in the game: special-teams plays, kneel-downs and plays ESPN types as Penalty are left out. |
| `TFL` | Int64 | Tackles for loss: scrimmage plays the defense held to negative yardage (statYardage below 0 on a non-special-teams play not typed Penalty), plus every sack. |
| `TFL_pass` | Int64 | TFL restricted to pass plays, so it counts sacks and passes stopped behind the line of scrimmage. |
| `TFL_rush` | Int64 | TFL restricted to rush plays: rushes the defense stopped for negative yardage. |
| `havoc_total` | Int64 | Scrimmage plays with a havoc event by this defense: a tackle for loss (sacks included), an interception, a forced fumble or a pass breakup. |
| `havoc_total_rate` | Float64 | havoc_total divided by scrimmage_plays, a 0-to-1 share of the snaps faced. |
| `fumbles` | Int64 | Scrimmage plays whose text says a fumble was "forced by" a defender. The NFL play text rarely uses that phrase (31 nonzero rows of 13,490 across 2002-2026), so this undercounts forced fumbles; see load_nfl_adv_defensive_players.forced_fumbles. |
| `def_int` | Int64 | Interceptions the defense made on scrimmage plays (ESPN play types Interception Return and Interception Return Touchdown). |
| `drive_stopped_rate` | Float64 | Percentage (0 to 100) of the opponent's drives, one vote per drive, whose ESPN drive result names a punt, fumble, interception (INT / INT TD) or turnover on downs. |
| `num_pass_plays` | Int64 | Scrimmage pass plays the defense faced, sacks included (a sack is a pass play); the denominator of havoc_total_pass_rate and sacks_rate. |
| `havoc_total_pass` | Int64 | Havoc events (tackle for loss, sack, interception, forced fumble or pass breakup) on the pass plays the defense faced. |
| `havoc_total_pass_rate` | Float64 | havoc_total_pass divided by num_pass_plays, a 0-to-1 share. |
| `sacks` | Int64 | Sacks the defense recorded on scrimmage pass plays. |
| `sacks_rate` | Float64 | sacks divided by num_pass_plays, a 0-to-1 share of the pass plays faced. |
| `pass_breakups` | Int64 | Pass plays the defense broke up: the text says "broken up by", or an incompletion names a defender (nflfastR's pass_defense_1 rule). 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `havoc_total_rush` | Int64 | Havoc events on the rush plays the defense faced; in practice the rushes stopped for loss, so it matches TFL_rush. |
| `havoc_total_rush_rate` | Float64 | havoc_total_rush divided by the scrimmage rush plays the defense faced (that count is not published), a 0-to-1 share. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_defensive(seasons=2026)
```

## load_nfl_adv_defensive_players

Release: [espn_nfl_adv_defensive_players](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_defensive_players) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_defensive_players/adv_defensive_players_{season}.parquet`

:::caution[Coverage]
One row per (game, defending team, player name): per-player defensive events from sdv-py's football.box.build_defensive_players_box. Players are keyed by the name the play text or participants carry (no player id), so one player can appear under two spellings across games, and a stat column is null on every row of a game in which nobody recorded that stat. Published 2002-2026; 2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005), while the 2002-2004 assets lack the sacks, sacks_yards, pass_breakups and forced_fumbles columns. A season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_defensive_players-returns}

| col_name | type | description |
|---|---|---|
| `def_pos_team_id` | Int64 | ESPN team id of the defender's team (Int64): the play's defense for sacks, breakups and interceptions, the team that forced or recovered the fumble for the fumble columns. |
| `def_pos_team` | String | Display name of the team in def_pos_team_id (e.g. "Pittsburgh Steelers"), resolved by the producer from the game header's competitors. |
| `player_name` | String | Defender's name as the play text or participants carry it (e.g. "B.Cisse" or "Trevis Gipson"); the row key, since the table has no player id. |
| `sacks` | Float64 | Sacks credited to the defender (Float64); a split sack with a second named sacker credits 0.5 to each. Null on every row of a game in which no defender recorded it, 0 when another defender in the game did. Absent from the 2002-2004 assets. |
| `sacks_yards` | Float64 | Yards lost by the offense on the defender's sacks (negative), halved on a split sack. Null on every row of a game in which no defender recorded it, 0 when another defender in the game did. Absent from the 2002-2004 assets. |
| `pass_breakups` | Int64 | Passes the defender defensed: plays whose text says "broken up by" him, or incompletions that name him as the defender. Null on every row of a game in which no defender recorded it, 0 when another defender in the game did. Absent from the 2002-2004 assets. |
| `interceptions` | Int64 | Passes the defender intercepted. Null on every row of a game in which no defender recorded it, 0 when another defender in the game did. |
| `interceptions_yards` | Int64 | Return yards on the defender's interceptions (yds_int_return). Null on every row of a game in which no defender recorded it, 0 when another defender in the game did. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |
| `forced_fumbles` | Int64 | Fumbles the defender forced, credited to the team opposite the fumbling side (so a coverage player forcing a return fumble counts for the kicking team). Null on every row of a game in which no defender recorded it, 0 when another defender in the game did. Absent from the 2002-2004 assets. |
| `fumble_recoveries` | Int64 | Takeaway fumble recoveries: fumbles the defender recovered from the other team (own-team recoveries are left out). Null on every row of a game in which no defender recorded it, 0 when another defender in the game did. |
| `fumble_recoveries_yards` | Int64 | Return yards on the defender's fumble recoveries (yds_fumble_return). It is 0 on every non-null row of every season but 2008, so the NFL text effectively never yields this yardage. Null on every row of a game in which no defender recorded it, 0 when another defender in the game did. |

```python
load_nfl_adv_defensive_players(seasons=2026)
```

## load_nfl_adv_drive_scripting

Release: [espn_nfl_adv_drive_scripting](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_drive_scripting) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_drive_scripting/adv_drive_scripting_{season}.parquet`

:::caution[Coverage]
One row per (game, offense, script): the drive_scripting section of sdv-py's football.usage_box.create_usage_box, splitting each offense's drives into its first two of each half ("scripted") and the rest, over standing scrimmage plays (penalty-nullified snaps dropped). Published 2002-2026; 2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005), while points and points_per_drive are 0 on every 2002-2004 row. A season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_drive_scripting-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the offense (possession team) the row describes (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id (e.g. "Kansas City Chiefs"), resolved by the producer from the game header's competitors. |
| `script` | String | "scripted" for the offense's first two drives of each half (ordered by first play), "non_scripted" for every later drive. |
| `drives` | Int64 | Drives of this script type in the game: distinct ESPN drive ids on which the offense ran at least one standing scrimmage play. |
| `plays` | Int64 | Standing scrimmage plays the offense ran on those drives. |
| `epa` | Float64 | Play EPA summed over those plays. |
| `successes` | Int64 | Plays on those drives with positive EPA (the EPA_success flag). |
| `yards` | Float64 | ESPN statYardage summed over those plays. |
| `points` | Float64 | Drive points summed over those drives, from ESPN's drive result (touchdown 7, field goal 3, anything else 0). 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `touchdowns` | Int64 | Drives that included an offensive touchdown play (defensive return scores excluded). |
| `scoring_opps` | Int64 | Drives with a play snapped 40 or fewer yards from the end zone (scoring_opp). |
| `epa_per_play` | Float64 | epa / plays; null with no plays. |
| `success_rate` | Float64 | successes / plays, a 0-to-1 share; null with no plays. |
| `yards_per_play` | Float64 | yards / plays; null with no plays. |
| `points_per_drive` | Float64 | points / drives; null with no drives. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `touchdown_rate` | Float64 | touchdowns / drives, the share of drives with an offensive touchdown; null with no drives. |
| `scoring_opp_rate` | Float64 | scoring_opps / drives, the share of drives that reached the opponent's 40; null with no drives. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_drive_scripting(seasons=2026)
```

## load_nfl_adv_drives

Release: [espn_nfl_adv_drives](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_drives) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_drives/adv_drives_{season}.parquet`

:::caution[Coverage]
One row per (game, offense): the drives section of sdv-py's NFLPlayProcess.create_box_score, one vote per ESPN drive; a drive counts under ESPN's drive team using that team's scrimmage snaps, and a drive start of 0 counts as missing. avg_start_ep is an NFL column the CFB twin lacks. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005)); a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_drives-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the offense (possession team) the row describes (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id (e.g. "Kansas City Chiefs"), resolved by the producer from the game header's competitors. |
| `drive_total_available_yards` | Float64 | Sum over the offense's drives of the distance to the opponent's end zone at the drive start (drive_start, from ESPN's drive start yard line). |
| `drive_total_gained_yards` | Int64 | Sum of ESPN's per-drive yards over the offense's drives. |
| `avg_field_position` | Float64 | Mean distance to the opponent's end zone at drive start over the drives with a known start; larger is worse field position (54-84 yards in 2026). |
| `plays_per_drive` | Float64 | Mean of ESPN's per-drive offensivePlays over the offense's drives. |
| `yards_per_drive` | Float64 | Mean of ESPN's per-drive yards over the offense's drives (drive_total_gained_yards / drives). |
| `drives` | Int64 | Distinct ESPN drive ids credited to the offense: drives ESPN labels with the team on which it ran at least one scrimmage snap. |
| `drive_total_gained_yards_rate` | Float64 | Available-yards conversion as a percentage (0 to 100): each drive's yards clipped to 0..its available yards, summed and divided by drive_total_available_yards. Null when no drive start is known. |
| `avg_start_ep` | Float64 | Mean expected points of the offense's drive starts on sdv-py's NFL field-position curve (load_nfl_fp_curve), each drive valued at its first scrimmage snap; a drive with no scrimmage snap is left out. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_drives(seasons=2026)
```

## load_nfl_adv_passing

Release: [espn_nfl_adv_passing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_passing) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_passing/adv_passing_{season}.parquet`

:::caution[Coverage]
Each row covers one passer for one offense in one game. Sacks count as plays. A passer with only sacks has zero attempts. Air yards cover incompletions too, from 2006, in games with the NFL's own charting; preseason games and older files have ESPN's completions only, from 2025. Check the columns of each season file before combining seasons. Files without CPOE_att have incomplete completion probabilities. Ignore their CPOE values. In files with CPOE_att, nfl-data matches attempts to nfl_model_pbp at build time and counts those with a usable probability. Estimates require at least one scored attempt and 70% coverage. These model fields are null before 2006, in preseason games and in Pro Bowls. Published for 2002-2026. The producer fills missing 2005-2008 descriptions from GSIS. The pen_epa field is zero in 2002-2004. A missing season raises NoDataError.
:::

### Returns {#load_nfl_adv_passing-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the offense (possession team) the row describes (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id (e.g. "Kansas City Chiefs"), resolved by the producer from the game header's competitors. |
| `passer_player_name` | String | Passer's name; each passer id gets one spelling per game (his most common across his passer, rusher and receiver roles). |
| `Comp` | Int64 | Completed passes on the passer's scrimmage pass plays. |
| `Att` | Int64 | Pass attempts (the pass_attempt flag): sacks and plays a penalty nullified are not attempts. |
| `Yds` | Float64 | Passing yards: yds_receiving summed over the passer's scrimmage pass plays, so incompletions and sacks add 0 (sack yardage is not subtracted). |
| `Pass_TD` | Int64 | Passing touchdowns thrown. |
| `Int` | Int64 | Interceptions thrown (ESPN play types Interception Return and Interception Return Touchdown). |
| `YPA` | Float64 | Mean yds_receiving over every scrimmage pass play of the passer, sacks included at 0, so it is not Yds / Att. |
| `EPA` | Float64 | Play EPA summed over the passer's scrimmage pass plays, sacks included. |
| `EPA_per_Play` | Float64 | Mean play EPA over the passer's scrimmage pass plays, sacks included. |
| `WPA` | Float64 | Win probability added (0-to-1 scale) summed over the passer's scrimmage pass plays, rounded to 2 decimals. |
| `SR` | Float64 | Success rate: share of the passer's scrimmage pass plays with positive EPA. |
| `Sck` | Int64 | Times the passer was sacked. |
| `xComp` | Float64 | Expected completions. In files with CPOE_att, nfl-data sums native probabilities over scored attempts. Null below 70% coverage. Older ESPN-only estimates lack reliable coverage of incompletions. |
| `CompPct` | Float64 | Completions divided by all attempts as a fraction. Zero for a passer with no attempts. |
| `xCompPct` | Float64 | In files with CPOE_att, xComp divided by that count. Older files used all attempts as the denominator. |
| `CPOE` | Float64 | In files with CPOE_att, the completion fraction on scored attempts minus xCompPct. A value of 0.05 means five percentage points above expected. Ignore values in files without CPOE_att. |
| `AirYds` | Int64 | Air yards summed over the passer's passes, incompletions and interceptions included, from the NFL's own charting (2006 on). Null in a game without that charting, such as a preseason game. Files built before this source hold ESPN's completions only, from 2025: there it equals CompAirYds. |
| `aDOT` | Float64 | Average depth of target: mean air yards per attempt over the charted throws, rounded to 2 decimals; null when AirYds is. In files built before the NFL's charting was the source it is a mean over completions, from 2025, and the two do not compare. |
| `CompAirYds` | Int64 | Air yards on completed passes only, from the NFL's own charting (2006 on), or from ESPN's yardsAfterCatch field (2025 on) in a game without it and in older files. With the NFL's charting it counts the NFL's completions; Comp counts ESPN's, and the two differ on 12 to 48 throws a season, so it can be above 0 with no Comp, and 0 with one. |
| `YAC` | Int64 | Yards after catch summed over the passer's completions, from the NFL's own charting (2006 on), or from ESPN's yardsAfterCatch field (2025 on) in a game without it and in older files. |
| `AirYdsPct` | Float64 | CompAirYds divided by the summed yds_receiving of the passer's pass plays, rounded to 2 decimals: a share, not a 0-100 percentage, that can be negative or far above 1 on small yardage; null when CompAirYds is, with no receiving yards, and when the NFL and ESPN disagree on one of the passer's completions, since the air yards count the NFL's and the yards ESPN's. |
| `qbr_epa` | Float64 | Weighted mean of capped EPA over the QB's scrimmage plays as passer or rusher: EPA floored at -5, a fumble set to -3.5, plays weighted 0.6 or 0.9 when the home win probability is lopsided. An input to exp_qbr. |
| `sack_epa` | Float64 | The qbr_epa weighted mean over the QB's non-fumble sacks; 0 when he took none. |
| `pass_epa` | Float64 | The qbr_epa weighted mean over the QB's pass plays; 0 when he had none. |
| `rush_epa` | Float64 | The qbr_epa weighted mean over the QB's rush plays; 0 when he had none. |
| `pen_epa` | Float64 | The qbr_epa weighted mean over the QB's plays carrying a penalty flag; 0 when he had none. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `spread` | Float64 | Pregame point spread from the passer's team's side, positive when it was favored (the game's line, from the nflverse schedule's closing line where the producer found one, else ESPN's). |
| `exp_qbr` | Float64 | Expected QBR: the score of sdv-py's bundled QBR XGBoost model (nfl/models/qbr_model.ubj) on qbr_epa, pass_epa, rush_epa, sack_epa, pen_epa and spread (about 5 to 95 in 2026). |
| `CPOE_att` | Int64 | Pass attempts with a usable native completion probability. Null before 2006, in preseason games and in Pro Bowls, which have no native probabilities. The count remains available when coverage falls below 70% and the estimates are withheld. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_passing(seasons=2026)
```

## load_nfl_adv_player_usage

Release: [espn_nfl_adv_player_usage](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_player_usage) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_player_usage/adv_player_usage_{season}.parquet`

:::caution[Coverage]
One row per (game, offense, player): the player_usage section of sdv-py's football.usage_box.create_usage_box over standing scrimmage rushes and targets; the load_nfl_usage_players season table sums these rows, and the team_* denominators are the offense's totals in the same game. player_id is cast to Int64; position_group is null before 2014. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005)); a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_player_usage-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the offense (possession team) the row describes (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id (e.g. "Kansas City Chiefs"), resolved by the producer from the game header's competitors. |
| `rushes` | Int64 | Rushing attempts on which the player was the rusher in the game, on standing scrimmage plays (plays a penalty nullified are excluded). |
| `targets` | Int64 | Pass targets on which the player was the receiver, complete or not, on standing scrimmage plays. |
| `receptions` | Int64 | Targets the player caught (completed passes). |
| `touches` | Int64 | Rushes plus receptions. |
| `opportunities` | Int64 | Rushes plus targets; the denominator of the per-opportunity rates. |
| `rush_yards` | Float64 | Yards gained on the player's rushes (yds_rushed, falling back to the play's statYardage). |
| `receiving_yards` | Float64 | Yards gained on the player's receptions (yds_receiving, falling back to statYardage); an incomplete target adds 0. |
| `first_downs` | Int64 | Rushes and targets of the player that created a first down (first_down_created); every touchdown run or catch is one. |
| `touchdowns` | Int64 | Rushes and targets of the player that scored an offensive touchdown (defensive return scores excluded). |
| `fd_or_td` | Int64 | Rushes and targets of the player that produced a first down or an offensive touchdown, a play counting once when both apply. |
| `explosive_plays` | Int64 | Rushes and targets of the player flagged EPA_explosive (a pass with EPA of 2.4 or more, a rush with 1.8 or more). |
| `successful_plays` | Int64 | Rushes and targets of the player with positive EPA (EPA_success). |
| `epa` | Float64 | Play EPA summed over the player's rushes and targets (a play with no EPA adds 0). |
| `rush_epa` | Float64 | Play EPA summed over the player's rushes, the rush part of epa. |
| `target_epa` | Float64 | Play EPA summed over the player's targets, the target part of epa. |
| `rz_rushes` | Int64 | Rushes by the player snapped in the red zone (20 or fewer yards to the end zone). |
| `rz_targets` | Int64 | Targets of the player snapped in the red zone. |
| `rz_touches` | Int64 | Touches (rushes plus receptions) by the player snapped in the red zone. |
| `rz_touchdowns` | Int64 | Red-zone rushes and targets of the player that scored an offensive touchdown. |
| `air_yards` | Float64 | Air yards summed over the player's targets, incompletions and interceptions included: the numerator of adot. Null in a game without the NFL's charting, before 2006, and in files built before that charting was the source. |
| `air_yards_targets` | Int64 | The player's targets that carry air yards, the denominator of adot. Null in a game without the NFL's charting, before 2006, and in files built before that charting was the source. |
| `so_rushes` | Int64 | Rushes by the player snapped in scoring-opportunity territory (40 or fewer yards to the end zone). |
| `so_targets` | Int64 | Targets of the player snapped in scoring-opportunity territory. |
| `so_touches` | Int64 | Touches by the player snapped in scoring-opportunity territory. |
| `so_touchdowns` | Int64 | Scoring-opportunity rushes and targets of the player that scored an offensive touchdown. |
| `third_down_opportunities` | Int64 | Rushes and targets of the player on third down. |
| `third_down_conversions` | Int64 | Third-down rushes and targets of the player that converted (a first down or an offensive touchdown). |
| `third_down_expected` | Float64 | Expected third-down conversions: sdv-py's bundled NFL third-down conversion curve (rate by yards to go, 1 to 25+) summed over the third-down opportunities; null with no third-down opportunity. One curve for seasons up to 2014, another from 2015. |
| `fd_td_rate` | Float64 | fd_or_td / opportunities, the share of opportunities producing a first down or offensive touchdown; null with no opportunities. |
| `explosive_rate` | Float64 | explosive_plays / opportunities; null with no opportunities. |
| `success_rate` | Float64 | successful_plays / opportunities; null with no opportunities. |
| `epa_per_opportunity` | Float64 | epa / opportunities; null with no opportunities. |
| `epa_per_rush` | Float64 | rush_epa / rushes; null with no rushes. |
| `epa_per_target` | Float64 | target_epa / targets; null with no targets. It counts only targets with a named receiver, so it can run above a rate over all of the team's targets. |
| `adot` | Float64 | Average depth of target: air_yards / air_yards_targets. Null with no charted target. Null in a game without the NFL's charting, before 2006, and in files built before that charting was the source. |
| `rz_touchdown_rate` | Float64 | rz_touchdowns / rz_touches; null with no red-zone touches. |
| `so_touchdown_rate` | Float64 | so_touchdowns / so_touches; null with no scoring-opportunity touches. |
| `third_down_rate` | Float64 | third_down_conversions / third_down_opportunities; null with no third-down opportunity. |
| `third_down_over_expected` | Float64 | third_down_conversions minus third_down_expected, conversions above the distance-adjusted expectation; null with no third-down opportunity. |
| `team_targets` | Int64 | The offense's targets in the game, every standing scrimmage target whether or not a receiver was named; the denominator of target_share. |
| `team_first_downs` | Int64 | The offense's first downs created on standing scrimmage plays in the game; the denominator of first_down_share. |
| `team_touches` | Int64 | The offense's rushes plus completions in the game; the denominator of touch_share. |
| `team_rz_touches` | Int64 | The offense's red-zone rushes plus completions in the game (standing scrimmage plays snapped 20 or fewer yards from the end zone), whether or not a player was named; the denominator of rz_touch_share. |
| `team_rz_targets` | Int64 | The offense's red-zone targets in the game (standing scrimmage plays snapped 20 or fewer yards from the end zone), whether or not a receiver was named; the denominator of rz_target_share. |
| `target_share` | Float64 | targets / team_targets, the player's share of the team's targets in the game. |
| `first_down_share` | Float64 | first_downs / team_first_downs, the player's share of the team's first downs in the game. |
| `touch_share` | Float64 | touches / team_touches, the player's share of the team's touches in the game. |
| `rz_touch_share` | Float64 | rz_touches / team_rz_touches, the player's share of the team's red-zone touches in the game; null when the team had none. |
| `rz_target_share` | Float64 | rz_targets / team_rz_targets, the player's share of the team's red-zone targets in the game; null when the team had none. |
| `player_id` | Int64 | ESPN athlete id of the rusher or receiver, cast to Int64 by the loader (published as a numeric String); null when the play-by-play named the player without an id (most often in 2005-2013, up to 9% of rows), the row then keyed on the name. |
| `player_name` | String | Player's name as the play-by-play carries it (the first non-null name seen for him in the game). |
| `position_group` | String | Position group (QB, RB, WR, TE, OL, DL, LB, DB, ST) from the play participants' ESPN position ids; null for every row before 2014, when the feed starts carrying participant positions, and when no participant row carried one. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_player_usage(seasons=2026)
```

## load_nfl_adv_position_group_tackles

Release: [espn_nfl_adv_position_group_tackles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_position_group_tackles) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_position_group_tackles/adv_position_group_tackles_{season}.parquet`

:::caution[Coverage]
One row per (game, defense, position group): the tackles section summed by position group (position_group_tackles in sdv-py's football.usage_box.create_usage_box), from ESPN play participants, which the NFL feed carries from 2014. Tacklers without a position group are left out, team totals included. Published 2014-2026; a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_position_group_tackles-returns}

| col_name | type | description |
|---|---|---|
| `def_pos_team_id` | Int64 | ESPN team id of the play's defense (Int64). The NFL build passes no game roster, so every tackle stays with the play's defense: a punt-coverage tackle, or an offensive player's tackle after a turnover, is listed under the opponent's id. |
| `def_pos_team` | String | Display name of the team in def_pos_team_id, resolved by the producer from the game header's competitors. |
| `position_group` | String | Position group (QB, RB, WR, TE, OL, DL, LB, DB, ST) of the tacklers, from the participants' ESPN position ids; tacklers with no position are left out. |
| `tackles` | Int64 | Solo tackles credited to the position group's players in the play participants, special-teams and penalty plays included. |
| `assists` | Int64 | Assisted tackles credited to the position group's players in the play participants. |
| `scrimmage_tackle_points` | Float64 | The group's tackle points (1 per solo tackle, 0.5 per assist) on standing scrimmage snaps only (kickoff, punt and field-goal coverage and plays a penalty wiped out are left out); with no roster, a tackle after a turnover still counts here under the play's defense. tackle_share's numerator. |
| `tackle_points` | Float64 | tackles plus 0.5 times assists, every credit. |
| `team_tackle_points` | Float64 | tackle_points summed over every position group credited to the same defense in the game (tacklers without a group are not in it), special-teams tackles included. |
| `team_scrimmage_tackle_points` | Float64 | scrimmage_tackle_points summed over every position group credited to the same defense in the game; tackle_share's denominator. |
| `tackle_share` | Float64 | scrimmage_tackle_points / team_scrimmage_tackle_points, the group's share of its defense's scrimmage tackle points in the game; null when that total is 0. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_position_group_tackles(seasons=2026)
```

## load_nfl_adv_position_group_usage

Release: [espn_nfl_adv_position_group_usage](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_position_group_usage) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_position_group_usage/adv_position_group_usage_{season}.parquet`

:::caution[Coverage]
One row per (game, offense, position group): the player_usage counts summed by position group, the position_group_usage section of sdv-py's football.usage_box.create_usage_box. Groups come from ESPN play participants' position ids, which the NFL feed carries from 2014, so the asset starts in 2014. Team denominators (team_*) count every standing scrimmage play of the offense. Published 2014-2026; a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_position_group_usage-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the offense (possession team) the row describes (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id (e.g. "Kansas City Chiefs"), resolved by the producer from the game header's competitors. |
| `position_group` | String | Position group (QB, RB, WR, TE, OL, DL, LB, DB, ST) resolved from the play participants' ESPN position ids; plays whose player has no position are left out of every row. |
| `rushes` | Int64 | Rushing attempts on which the position group was the rusher in the game, on standing scrimmage plays (plays a penalty nullified are excluded). |
| `targets` | Int64 | Pass targets on which the position group was the receiver, complete or not, on standing scrimmage plays. |
| `receptions` | Int64 | Targets the position group caught (completed passes). |
| `touches` | Int64 | Rushes plus receptions. |
| `opportunities` | Int64 | Rushes plus targets; the denominator of the per-opportunity rates. |
| `rush_yards` | Float64 | Yards gained on the position group's rushes (yds_rushed, falling back to the play's statYardage). |
| `receiving_yards` | Float64 | Yards gained on the position group's receptions (yds_receiving, falling back to statYardage); an incomplete target adds 0. |
| `first_downs` | Int64 | Rushes and targets of the position group that created a first down (first_down_created); every touchdown run or catch is one. |
| `touchdowns` | Int64 | Rushes and targets of the position group that scored an offensive touchdown (defensive return scores excluded). |
| `fd_or_td` | Int64 | Rushes and targets of the position group that produced a first down or an offensive touchdown, a play counting once when both apply. |
| `explosive_plays` | Int64 | Rushes and targets of the position group flagged EPA_explosive (a pass with EPA of 2.4 or more, a rush with 1.8 or more). |
| `successful_plays` | Int64 | Rushes and targets of the position group with positive EPA (EPA_success). |
| `epa` | Float64 | Play EPA summed over the position group's rushes and targets (a play with no EPA adds 0). |
| `rush_epa` | Float64 | Play EPA summed over the position group's rushes, the rush part of epa. |
| `target_epa` | Float64 | Play EPA summed over the position group's targets, the target part of epa. |
| `rz_rushes` | Int64 | Rushes by the position group snapped in the red zone (20 or fewer yards to the end zone). |
| `rz_targets` | Int64 | Targets of the position group snapped in the red zone. |
| `rz_touches` | Int64 | Touches (rushes plus receptions) by the position group snapped in the red zone. |
| `rz_touchdowns` | Int64 | Red-zone rushes and targets of the position group that scored an offensive touchdown. |
| `air_yards` | Float64 | Air yards summed over the position group's targets, incompletions and interceptions included: the numerator of adot. Null in a game without the NFL's charting, before 2006, and in files built before that charting was the source. |
| `air_yards_targets` | Int64 | The position group's targets that carry air yards, the denominator of adot. Null in a game without the NFL's charting, before 2006, and in files built before that charting was the source. |
| `so_rushes` | Int64 | Rushes by the position group snapped in scoring-opportunity territory (40 or fewer yards to the end zone). |
| `so_targets` | Int64 | Targets of the position group snapped in scoring-opportunity territory. |
| `so_touches` | Int64 | Touches by the position group snapped in scoring-opportunity territory. |
| `so_touchdowns` | Int64 | Scoring-opportunity rushes and targets of the position group that scored an offensive touchdown. |
| `third_down_opportunities` | Int64 | Rushes and targets of the position group on third down. |
| `third_down_conversions` | Int64 | Third-down rushes and targets of the position group that converted (a first down or an offensive touchdown). |
| `third_down_expected` | Float64 | Expected third-down conversions: sdv-py's bundled NFL third-down conversion curve (rate by yards to go, 1 to 25+) summed over the third-down opportunities; null with no third-down opportunity. One curve for seasons up to 2014, another from 2015. |
| `fd_td_rate` | Float64 | fd_or_td / opportunities, the share of opportunities producing a first down or offensive touchdown; null with no opportunities. |
| `explosive_rate` | Float64 | explosive_plays / opportunities; null with no opportunities. |
| `success_rate` | Float64 | successful_plays / opportunities; null with no opportunities. |
| `epa_per_opportunity` | Float64 | epa / opportunities; null with no opportunities. |
| `epa_per_rush` | Float64 | rush_epa / rushes; null with no rushes. |
| `epa_per_target` | Float64 | target_epa / targets; null with no targets. It counts only targets with a named receiver whose player has a position group, so it can run above a rate over all of the team's targets. |
| `adot` | Float64 | Average depth of target: air_yards / air_yards_targets. Null with no charted target. Null in a game without the NFL's charting, before 2006, and in files built before that charting was the source. |
| `rz_touchdown_rate` | Float64 | rz_touchdowns / rz_touches; null with no red-zone touches. |
| `so_touchdown_rate` | Float64 | so_touchdowns / so_touches; null with no scoring-opportunity touches. |
| `third_down_rate` | Float64 | third_down_conversions / third_down_opportunities; null with no third-down opportunity. |
| `third_down_over_expected` | Float64 | third_down_conversions minus third_down_expected, conversions above the distance-adjusted expectation; null with no third-down opportunity. |
| `team_targets` | Int64 | The offense's targets in the game, every standing scrimmage target whether or not a receiver was named; the denominator of target_share. |
| `team_first_downs` | Int64 | The offense's first downs created on standing scrimmage plays in the game; the denominator of first_down_share. |
| `team_touches` | Int64 | The offense's rushes plus completions in the game; the denominator of touch_share. |
| `team_rz_touches` | Int64 | The offense's red-zone rushes plus completions in the game (standing scrimmage plays snapped 20 or fewer yards from the end zone), whether or not a player was named; the denominator of rz_touch_share. |
| `team_rz_targets` | Int64 | The offense's red-zone targets in the game (standing scrimmage plays snapped 20 or fewer yards from the end zone), whether or not a receiver was named; the denominator of rz_target_share. |
| `target_share` | Float64 | targets / team_targets, the position group's share of the team's targets in the game. |
| `first_down_share` | Float64 | first_downs / team_first_downs, the position group's share of the team's first downs in the game. |
| `touch_share` | Float64 | touches / team_touches, the position group's share of the team's touches in the game. |
| `rz_touch_share` | Float64 | rz_touches / team_rz_touches, the position group's share of the team's red-zone touches in the game; null when the team had none. |
| `rz_target_share` | Float64 | rz_targets / team_rz_targets, the position group's share of the team's red-zone targets in the game; null when the team had none. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_position_group_usage(seasons=2026)
```

## load_nfl_adv_receiving

Release: [espn_nfl_adv_receiving](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_receiving) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_receiving/adv_receiving_{season}.parquet`

:::caution[Coverage]
One row per (game, offense, receiver name): the receiver section of sdv-py's NFLPlayProcess.create_box_score over scrimmage pass plays, plus, when the team had such plays, one row per team with a null receiver_player_name that collects its pass plays naming no receiver (sacks, throwaways, unattributed targets). Air yards cover incompletions too, from 2006, in games with the NFL's own charting; preseason games and older files have ESPN's completions only, from 2025. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005); Fum and Fum_Lost are 0 in 2002-2004); a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_receiving-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the offense (possession team) the row describes (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id (e.g. "Kansas City Chiefs"), resolved by the producer from the game header's competitors. |
| `receiver_player_name` | String | Name of the targeted receiver (an intercepted pass credits its intended receiver); null on the team's row of pass plays that name no receiver. |
| `Rec` | Int64 | Receptions: completions on plays where this player was the receiver. |
| `Tar` | Int64 | Targets: pass plays flagged as a target with this player as the receiver. |
| `Yds` | Float64 | Receiving yards (yds_receiving on his plays, less yardage he lateraled away, plus yards he gained after receiving a lateral). |
| `Rec_TD` | Int64 | Passing touchdowns on plays where this player was the receiver. Null on a row created only by lateral yardage (Rec and Tar 0). |
| `YPT` | Float64 | Mean receiving yardage over the scrimmage pass plays on which he was the receiver (incompletions count 0); close to, but not exactly, Yds / Tar. |
| `EPA` | Float64 | Play EPA summed over the pass plays on which he was the receiver. |
| `EPA_per_Play` | Float64 | Mean play EPA over the pass plays on which he was the receiver. |
| `WPA` | Float64 | Win probability added (0-to-1 scale) summed over his pass plays, rounded to 2 decimals. |
| `SR` | Float64 | Success rate: share of his pass plays with positive EPA. |
| `Fum` | Int64 | His pass plays whose standing text mentions a fumble, interceptions excluded; a play-level flag, not a fumble charged to him. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `Fum_Lost` | Int64 | His pass plays with a fumble and a change of possession, interceptions excluded. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `AirYds` | Int64 | Air yards summed over his targets, incompletions and interceptions included, from the NFL's own charting (2006 on). Null in a game without that charting, such as a preseason game. Files built before this source hold ESPN's completions only, from 2025: there it equals CompAirYds. |
| `aDOT` | Float64 | Average depth of target: mean air yards per target over the charted throws, rounded to 2 decimals; null when AirYds is. In files built before the NFL's charting was the source it is a mean over completions, from 2025, and the two do not compare. |
| `CompAirYds` | Int64 | Air yards on his receptions only, from the NFL's own charting (2006 on), or from ESPN's yardsAfterCatch field (2025 on) in a game without it and in older files. With the NFL's charting it counts the NFL's completions; Rec counts ESPN's, and the two differ on 12 to 48 throws a season, so it can be above 0 with no Rec, and 0 with one. |
| `YAC` | Int64 | Yards after catch summed over his receptions, from the NFL's own charting (2006 on), or from ESPN's yardsAfterCatch field (2025 on) in a game without it and in older files. |
| `AirYdsPct` | Float64 | CompAirYds divided by his summed yds_receiving, rounded to 2 decimals: a share, not a 0-100 percentage, that can be negative or far above 1 on small yardage; null when CompAirYds is, with no receiving yards, and when the NFL and ESPN disagree on one of the receiver's catches, since the air yards count the NFL's and the yards ESPN's. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_receiving(seasons=2026)
```

## load_nfl_adv_rushing

Release: [espn_nfl_adv_rushing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_rushing) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_rushing/adv_rushing_{season}.parquet`

:::caution[Coverage]
One row per (game, offense, ball carrier name): the rusher section of sdv-py's NFLPlayProcess.create_box_score. Car, Yds, Rush_TD and YPC follow ESPN's box and nflverse, so a kneel-down is the kneeler's carry; the EPA, WPA, SR and fumble columns use designed scrimmage rushes only, and a sack stays a pass play. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005); Fum and Fum_Lost are 0 in 2002-2004); a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_rushing-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the offense (possession team) the row describes (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id (e.g. "Kansas City Chiefs"), resolved by the producer from the game header's competitors. |
| `rusher_player_name` | String | Ball carrier's name; each rusher id gets one spelling per game (his most common across his passer, rusher and receiver roles). |
| `Car` | Int64 | Carries: scrimmage rushes plus kneel-downs credited to this ball carrier. |
| `Yds` | Float64 | Rushing yards (yds_rushed) on his Car carries, kneel-downs included. |
| `Rush_TD` | Int64 | Rushing touchdowns scored by this ball carrier. |
| `YPC` | Float64 | Yards per carry, Yds / Car. |
| `EPA` | Float64 | Play EPA summed over his designed scrimmage rushes (kneel-downs excluded). |
| `EPA_per_Play` | Float64 | Mean play EPA over his designed scrimmage rushes; null for a kneel-only line. |
| `WPA` | Float64 | Win probability added (0-to-1 scale) summed over his designed rushes, rounded to 2 decimals. |
| `SR` | Float64 | Success rate: share of his designed rushes with positive EPA; null for a kneel-only line. |
| `Fum` | Int64 | His designed rushes whose standing text mentions a fumble; a play-level flag, not a fumble charged to him. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `Fum_Lost` | Int64 | His designed rushes with a fumble and a change of possession. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_rushing(seasons=2026)
```

## load_nfl_adv_situational

Release: [espn_nfl_adv_situational](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_situational) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_situational/adv_situational_{season}.parquet`

:::caution[Coverage]
One row per (game, offense): the situational section of sdv-py's NFLPlayProcess.create_box_score, splitting the offense's scrimmage plays (no special teams, kneel-downs or plays typed Penalty) by down, red zone, pass / rush and the middle eight. Success means EPA above 0, the EPA_success* columns are play counts, and a split column is null when the offense ran no play in that split. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005)); a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_situational-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the offense (possession team) the row describes (Int64); joins to the ESPN NFL teams and schedule datasets on team_id. |
| `pos_team` | String | Display name of the team in pos_team_id (e.g. "Kansas City Chiefs"), resolved by the producer from the game header's competitors. |
| `EPA_success` | Int64 | Successful scrimmage plays (EPA above 0) the offense ran. Despite the EPA_ prefix this is a play count, not an EPA total. |
| `EPA_success_rate` | Float64 | Success rate: share of the offense's scrimmage plays with positive EPA. |
| `EPA_success_pass` | Int64 | Successful scrimmage pass plays (sacks included as pass plays); a play count. |
| `EPA_success_pass_rate` | Float64 | Success rate on scrimmage pass plays. |
| `EPA_success_rush` | Int64 | Successful scrimmage rush plays; a play count. |
| `EPA_success_rush_rate` | Float64 | Success rate on scrimmage rush plays. |
| `EPA_success_rz` | Int64 | Successful scrimmage plays snapped in the red zone (20 or fewer yards to the end zone); a play count. Null when the offense ran no red-zone play in the game. |
| `EPA_success_rate_rz` | Float64 | Success rate on red-zone scrimmage plays; null when the offense ran none. |
| `EPA_success_third` | Int64 | Successful third-down scrimmage plays; a play count. |
| `EPA_success_rate_third` | Float64 | Success rate on third-down scrimmage plays. |
| `EPA_success_early_down` | Int64 | Successful scrimmage plays on first and second down (early downs); a play count. |
| `EPA_success_early_down_rate` | Float64 | Success rate on early-down scrimmage plays. |
| `early_downs` | Int64 | Scrimmage plays the offense ran on first and second down. |
| `early_down_pass_rate` | Float64 | Share of early-down scrimmage plays that were pass plays. |
| `early_down_rush_rate` | Float64 | Share of early-down scrimmage plays that were rush plays. |
| `EPA_early_down` | Float64 | Play EPA summed over early-down scrimmage plays. |
| `EPA_early_down_per_play` | Float64 | Mean play EPA on early-down scrimmage plays. |
| `early_down_first_down` | Int64 | Early-down scrimmage plays that created a first down. |
| `early_down_first_down_rate` | Float64 | Share of early-down scrimmage plays that created a first down. |
| `early_down_pass` | Int64 | Early-down scrimmage pass plays. Null when the offense threw none on early downs. |
| `EPA_early_down_pass` | Float64 | Play EPA summed over early-down pass plays. |
| `EPA_early_down_pass_per_play` | Float64 | Mean play EPA on early-down pass plays. |
| `EPA_success_early_down_pass` | Int64 | Successful early-down pass plays; a play count. |
| `EPA_success_early_down_pass_rate` | Float64 | Success rate on early-down pass plays. |
| `early_down_rush` | Int64 | Early-down scrimmage rush plays. Null when the offense ran none on early downs. |
| `EPA_early_down_rush` | Float64 | Play EPA summed over early-down rush plays. |
| `EPA_early_down_rush_per_play` | Float64 | Mean play EPA on early-down rush plays. |
| `EPA_success_early_down_rush` | Int64 | Successful early-down rush plays; a play count. |
| `EPA_success_early_down_rush_rate` | Float64 | Success rate on early-down rush plays. |
| `middle_8` | Int64 | Scrimmage plays the offense ran in the middle eight: the last four minutes of the first half and the first four of the second (2040 to 1560 game seconds remaining). Null when it ran none. |
| `middle_8_pass_rate` | Float64 | Share of middle-eight scrimmage plays that were pass plays. |
| `middle_8_rush_rate` | Float64 | Share of middle-eight scrimmage plays that were rush plays. |
| `EPA_middle_8` | Float64 | Play EPA summed over middle-eight scrimmage plays. |
| `EPA_middle_8_per_play` | Float64 | Mean play EPA on middle-eight scrimmage plays. |
| `EPA_middle_8_success` | Int64 | Successful middle-eight scrimmage plays; a play count. |
| `EPA_middle_8_success_rate` | Float64 | Success rate on middle-eight scrimmage plays. |
| `middle_8_pass` | Int64 | Middle-eight scrimmage pass plays. Null when the offense threw none in the middle eight. |
| `EPA_middle_8_pass` | Float64 | Play EPA summed over middle-eight pass plays. |
| `EPA_middle_8_pass_per_play` | Float64 | Mean play EPA on middle-eight pass plays. |
| `EPA_middle_8_success_pass` | Int64 | Successful middle-eight pass plays; a play count. |
| `EPA_middle_8_success_pass_rate` | Float64 | Success rate on middle-eight pass plays. |
| `middle_8_rush` | Int64 | Middle-eight scrimmage rush plays. Null when the offense ran none in the middle eight. |
| `EPA_middle_8_rush` | Float64 | Play EPA summed over middle-eight rush plays. |
| `EPA_middle_8_rush_per_play` | Float64 | Mean play EPA on middle-eight rush plays. |
| `EPA_middle_8_success_rush` | Int64 | Successful middle-eight rush plays; a play count. |
| `EPA_middle_8_success_rush_rate` | Float64 | Success rate on middle-eight rush plays. |
| `EPA_success_late_down` | Int64 | Successful scrimmage plays on third and fourth down (late downs); a play count. |
| `EPA_success_late_down_pass` | Int64 | Successful late-down pass plays; a play count. |
| `EPA_success_late_down_rush` | Int64 | Successful late-down rush plays; a play count. |
| `late_downs` | Int64 | Scrimmage plays the offense ran on third and fourth down. |
| `late_down_pass` | Int64 | Late-down scrimmage pass plays. |
| `late_down_rush` | Int64 | Late-down scrimmage rush plays. |
| `EPA_late_down` | Float64 | Play EPA summed over late-down scrimmage plays. |
| `EPA_late_down_per_play` | Float64 | Mean play EPA on late-down scrimmage plays. |
| `EPA_success_late_down_rate` | Float64 | Success rate on late-down scrimmage plays. |
| `EPA_success_late_down_pass_rate` | Float64 | EPA_success_late_down_pass / late_down_pass, the success rate on late-down passes; null when the offense threw none. |
| `EPA_success_late_down_rush_rate` | Float64 | EPA_success_late_down_rush / late_down_rush, the success rate on late-down rushes; null when the offense ran none. |
| `late_down_pass_rate` | Float64 | Share of late-down scrimmage plays that were pass plays. |
| `late_down_rush_rate` | Float64 | Share of late-down scrimmage plays that were rush plays. |
| `EPA_success_standard_down` | Int64 | Successful scrimmage plays on standard downs (first down; second and under 8; third or fourth and under 5); a play count. |
| `EPA_success_standard_down_rate` | Float64 | Success rate on standard-down scrimmage plays. |
| `EPA_standard_down` | Float64 | Play EPA summed over standard-down scrimmage plays. |
| `EPA_standard_down_per_play` | Float64 | Mean play EPA on standard-down scrimmage plays. |
| `standard_downs` | Int64 | Standard-down scrimmage plays (first down; second and under 8; third or fourth and under 5). |
| `EPA_success_passing_down` | Int64 | Successful scrimmage plays on passing downs (second and 8 or more; third or fourth and 5 or more); a play count. |
| `EPA_success_passing_down_rate` | Float64 | Success rate on passing-down scrimmage plays. |
| `EPA_passing_down` | Float64 | Play EPA summed over passing-down scrimmage plays. |
| `EPA_passing_down_per_play` | Float64 | Mean play EPA on passing-down scrimmage plays. |
| `passing_downs` | Int64 | Passing-down scrimmage plays (second and 8 or more; third or fourth and 5 or more). |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_situational(seasons=2026)
```

## load_nfl_adv_specialists

Release: [espn_nfl_adv_specialists](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_specialists) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_specialists/adv_specialists_{season}.parquet`

:::caution[Coverage]
One row per (game, team, player name): per-player kicking, punting and return counts from sdv-py's football.box.build_specialists_box, field goals and punts credited to the kicking team and returns to the returning team. Players are keyed by name (no player id); the load_nfl_adv_st_* tables carry id-keyed special-teams detail. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005); punts_yards is 0 in 2002-2004); a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_adv_specialists-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id of the team credited (Int64): the kicking team for field goals and punts, the returning team for kickoff and punt returns. |
| `pos_team` | String | Display name of the team in pos_team_id, resolved by the producer from the game header's competitors. |
| `player_name` | String | Kicker's, punter's or returner's name as the play text carries it; the row key, since the table has no player id. |
| `field_goals` | Int64 | Plays naming the player as the field-goal kicker. Null on every row of a game in which no player had one; 0 for a player without one when someone else in that game did. |
| `field_goals_yards` | Int64 | Field-goal distances (yds_fg) summed over those plays. Null on every row of a game in which no player had one; 0 for a player without one when someone else in that game did. |
| `punts` | Int64 | Plays naming the player as the punter. |
| `punts_yards` | Int64 | Gross punt distance (yds_punted) summed over those punts. 0 on every 2002-2004 row (ESPN's terse early feed lacks it). |
| `kick_returns` | Int64 | Plays naming the player as the kickoff returner. |
| `kick_returns_yards` | Int64 | Kickoff return yards (yds_kickoff_return) summed over those plays. |
| `punt_returns` | Int64 | Plays naming the player as the punt returner. Null on every row of a game in which no player had one; 0 for a player without one when someone else in that game did. |
| `punt_returns_yards` | Int64 | Punt return yards (yds_punt_return) summed over those plays. Null on every row of a game in which no player had one; 0 for a player without one when someone else in that game did. |
| `game_id` | Int64 | ESPN event id of the game (Int64); with the team (and player or split) columns it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_adv_specialists(seasons=2026)
```
