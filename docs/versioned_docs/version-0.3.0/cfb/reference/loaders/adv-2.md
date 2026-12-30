---
title: "CFB dataset loaders — Advanced stats: position–team"
sidebar_label: "Advanced stats: position–team"
sidebar_position: 2
description: "CFB dataset loaders — Advanced stats: position–team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# CFB dataset loaders — Advanced stats: position–team

## load_cfb_adv_position_group_usage

Release: [espn_cfb_adv_position_group_usage](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_adv_position_group_usage) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_adv_position_group_usage/adv_position_group_usage_{season}.parquet`

:::caution[Coverage]
One row per (offense, position group) per game: the position_group_usage section, built per game by cfbfastR-cfb-data from each game's processed plays, play participants and game roster with sportsdataverse.football.usage_box.create_usage_box; load_cfb_usage_position_groups sums the same rows per season. The box's team id is split into pos_team_id (ESPN team id) and pos_team (the schedule's display name); groups come from ESPN position ids on the participants or game roster. Published 2014-2026 (season = START year); a season with no asset is skipped, and the 2026 asset holds weeks 1-15.
:::

### Returns {#load_cfb_adv_position_group_usage-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id (Int64) of the offense (possession team) on the plays counted. |
| `pos_team` | String | Display name of the offense (possession team), joined on pos_team_id from the season's schedule (home/away display_name), e.g. "Georgia Bulldogs". |
| `position_group` | String | Position group, one of QB, RB, WR, TE, OL, DL, LB, DB or ST (sportsdataverse.football.positions.position_group); its players' ESPN position ids come from the play participants or, failing that, the game roster. Rushers and receivers with no known group are left out of every group row. |
| `rushes` | Int64 | Rushes by the group's players in this game, on standing scrimmage plays (scrimmage_play true, not nullified by a penalty). |
| `targets` | Int64 | Pass targets on which the group's players were the named receiver in this game, complete or not, on standing scrimmage plays. |
| `receptions` | Int64 | Targets the group's players caught (completions) in this game. |
| `touches` | Int64 | Rushes plus receptions in this game. |
| `opportunities` | Int64 | Rushes plus targets in this game -- the denominator of the per-opportunity rates (at least 1 on every row). |
| `rush_yards` | Float64 | Yards on the group's rushes in this game (yds_rushed, falling back to the play's statYardage); can be negative. |
| `receiving_yards` | Float64 | Yards on the group's receptions in this game (yds_receiving, falling back to statYardage); an incomplete target adds 0. |
| `first_downs` | Int64 | The group's rushes and targets in this game that created a first down (first_down_created); a touchdown is one only past the line to gain. |
| `touchdowns` | Int64 | The group's rushes and targets in this game that scored an offensive touchdown (a defensive return score is excluded). |
| `fd_or_td` | Int64 | The group's rushes and targets in this game that produced a first down or an offensive touchdown, each play counted once. |
| `explosive_plays` | Int64 | The group's rushes and targets in this game flagged EPA_explosive on the play-by-play. |
| `successful_plays` | Int64 | The group's rushes and targets in this game flagged EPA_success on the play-by-play. |
| `epa` | Float64 | Play EPA summed over the group's rushes and targets in this game (a play with no EPA adds 0). |
| `rush_epa` | Float64 | Play EPA summed over the group's rushes in this game -- the rush part of epa. |
| `target_epa` | Float64 | Play EPA summed over the group's targets in this game, incompletions included -- the target part of epa. |
| `rz_rushes` | Int64 | The group's rushes in this game snapped in the red zone (rz_play: 20 or fewer yards to the end zone). |
| `rz_targets` | Int64 | The group's targets in this game snapped in the red zone. |
| `rz_touches` | Int64 | The group's touches (rushes plus receptions) in this game snapped in the red zone. |
| `rz_touchdowns` | Int64 | The group's red-zone rushes and targets in this game that scored an offensive touchdown. |
| `air_yards` | Float64 | Air yards summed over the position group's targets in this game that carry them (the play's air_yards: yards from the line of scrimmage to the catch or thrown-to spot the play text names); a target with no spot, such as most interceptions, adds nothing -- the numerator of adot. 0 when no target carries one: the play text names the spot in nearly every game of 2026 and in 411 of 956 in 2025, and in almost none before. |
| `air_yards_targets` | Int64 | The position group's targets in this game that carry air yards -- the denominator of adot. 0 in nearly every game before 2025, where the play text names no spot. |
| `so_rushes` | Int64 | The group's rushes in this game snapped in scoring-opportunity territory (scoring_opp: 40 or fewer yards to the end zone). |
| `so_targets` | Int64 | The group's targets in this game snapped in scoring-opportunity territory. |
| `so_touches` | Int64 | The group's touches (rushes plus receptions) in this game snapped in scoring-opportunity territory. |
| `so_touchdowns` | Int64 | The group's scoring-opportunity rushes and targets in this game that scored an offensive touchdown. |
| `third_down_opportunities` | Int64 | The group's rushes and targets in this game that came on third down. |
| `third_down_conversions` | Int64 | Of those third-down plays, the ones that converted (a first down or an offensive touchdown). |
| `third_down_expected` | Float64 | Expected conversions on those third-down plays: sdv-py's bundled CFB third-down curve (conversion rate by yards to go, clipped to 1-25) summed over them; null when there was no third-down play in this game. The curve is fitted on 2022-2025: on third and 1-3 it is 3.6 points too high in 2004-2013 and 1.4 in 2014-2021, and on third and 8 or more 1.2 too high in 2026 so far. |
| `fd_td_rate` | Float64 | fd_or_td / opportunities for this game: the share of opportunities that produced a first down or an offensive touchdown. |
| `explosive_rate` | Float64 | explosive_plays / opportunities for this game. |
| `success_rate` | Float64 | successful_plays / opportunities for this game. |
| `epa_per_opportunity` | Float64 | epa / opportunities for this game. |
| `epa_per_rush` | Float64 | rush_epa / rushes for this game; null when there was no rush. |
| `epa_per_target` | Float64 | target_epa / targets for this game; null when there was no target. |
| `adot` | Float64 | Average depth of target: air_yards / air_yards_targets for this game; null when no target carries air yards, which is nearly every row before 2025. |
| `rz_touchdown_rate` | Float64 | rz_touchdowns / rz_touches for this game; null when there was no red-zone touch. |
| `so_touchdown_rate` | Float64 | so_touchdowns / so_touches for this game; null when there was no scoring-opportunity touch. |
| `third_down_rate` | Float64 | third_down_conversions / third_down_opportunities for this game; null when there was no third-down play. |
| `third_down_over_expected` | Float64 | third_down_conversions minus third_down_expected for this game; null when there was no third-down play. |
| `team_targets` | Int64 | The offense's targets in this game on every standing scrimmage play, whether or not a receiver was named -- the denominator of target_share. |
| `team_first_downs` | Int64 | The offense's first downs created on standing scrimmage plays in this game -- the denominator of first_down_share. |
| `team_touches` | Int64 | The offense's rushes plus completions in this game -- the denominator of touch_share. |
| `team_rz_touches` | Int64 | The offense's rushes plus completions snapped in the red zone in this game (20 or fewer yards to the end zone), whether or not a player was named -- the denominator of rz_touch_share. |
| `team_rz_targets` | Int64 | The offense's targets snapped in the red zone in this game, whether or not a receiver was named -- the denominator of rz_target_share. |
| `target_share` | Float64 | targets / team_targets: the group's share of the offense's targets in this game (the team total counts every target, so group shares sum to at most 1). |
| `first_down_share` | Float64 | first_downs / team_first_downs: the group's share of the offense's first downs in this game. |
| `touch_share` | Float64 | touches / team_touches: the group's share of the offense's touches in this game. |
| `rz_touch_share` | Float64 | rz_touches / team_rz_touches: the position group's share of the offense's red-zone touches in this game; null when the offense had none. |
| `rz_target_share` | Float64 | rz_targets / team_rz_targets: the position group's share of the offense's red-zone targets in this game; null when the offense had none. |
| `game_id` | Int64 | ESPN game id of the game the row covers (Int64), stamped on every row by the producer. |
| `season` | Int64 | Season of the game, keyed by the season's starting calendar year (Int64), stamped from the game payload. |
| `week` | Int64 | ESPN week number of the game (Int64), stamped from the game payload; the table carries no season_type column. |

```python
load_cfb_adv_position_group_usage(seasons=2026)
```

## load_cfb_adv_st_blocks

Release: [espn_cfb_adv_st_blocks](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_adv_st_blocks) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_adv_st_blocks/adv_st_blocks_{season}.parquet`

:::caution[Coverage]
One row per (blocking team, player credited with a block) per game: the st_blocks section, built per game by cfbfastR-cfb-data from each game's processed plays, play participants and game roster with sportsdataverse.football.usage_box.create_usage_box; load_cfb_usage_st_blocks sums the same rows per season. The box's team id is split into def_pos_team_id (ESPN team id) and def_pos_team (the schedule's display name); a blocked kick with no named blocker has no row here but still counts in load_cfb_adv_st_team. Published 2008-2026 (season = START year); a season with no asset is skipped, and the 2026 asset holds weeks 1-15.
:::

### Returns {#load_cfb_adv_st_blocks-returns}

| col_name | type | description |
|---|---|---|
| `def_pos_team_id` | Int64 | ESPN team id (Int64) of the blocking team: the punt's return team for a punt block, the play's defense for a field-goal block. |
| `def_pos_team` | String | Display name of the blocking team, joined on def_pos_team_id from the season's schedule (home/away display_name), e.g. "Georgia Bulldogs". |
| `player_id` | Int64 | ESPN athlete id of the blocker (Int64); null when the play named him without an id (3 of 124 rows in 2026). |
| `player_name` | String | Blocker name from the plays (punt_block_player_name / fg_block_player_name), usually abbreviated ("M.Moore"). |
| `punt_blocks` | Int64 | Punts the player blocked in this game (credited as punt_block_player). |
| `fg_blocks` | Int64 | Field-goal attempts the player blocked in this game (credited as fg_block_player). |
| `blocks` | Int64 | punt_blocks plus fg_blocks (at least 1 on every row). |
| `game_id` | Int64 | ESPN game id of the game the row covers (Int64), stamped on every row by the producer. |
| `season` | Int64 | Season of the game, keyed by the season's starting calendar year (Int64), stamped from the game payload. |
| `week` | Int64 | ESPN week number of the game (Int64), stamped from the game payload; the table carries no season_type column. |

```python
load_cfb_adv_st_blocks(seasons=2026)
```

## load_cfb_adv_st_kickers

Release: [espn_cfb_adv_st_kickers](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_adv_st_kickers) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_adv_st_kickers/adv_st_kickers_{season}.parquet`

:::caution[Coverage]
One row per (kicking team, kicker) per game: the st_kickers section, built per game by cfbfastR-cfb-data from each game's processed plays, play participants and game roster with sportsdataverse.football.usage_box.create_usage_box; load_cfb_usage_st_kickers sums the same rows per season. The box's team id is split into pos_team_id (ESPN team id) and pos_team (the schedule's display name); kickoffs, field goals and extra points usually merge on one kicker row, but a kicker can also have a second row under the opponent's pos_team_id that holds only extra points (rarely a field goal): 494 of 3,335 rows in 2026 (247 kicker-games, 135 kickers, 233 of 923 games), so group by player_id, not (pos_team_id, player_id), to total a kicker's game; and the field-goal range columns are null in a game with no field-goal attempt. Published 2004-2026 (season = START year); a season with no asset is skipped, and the 2026 asset holds weeks 1-15.
:::

### Returns {#load_cfb_adv_st_kickers-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id (Int64) of the team the kicks are credited to: the kicker's own team, except on the extra-point rows the producer credits to the opponent (see the loader notes). |
| `pos_team` | String | Display name of the kicking team, joined on pos_team_id from the season's schedule (home/away display_name), e.g. "Georgia Bulldogs". |
| `player_id` | Int64 | ESPN athlete id of the kicker (Int64), resolved across his kickoff, field-goal and extra-point plays so one kicker is usually one row (see the loader notes for the opponent-credited extra-point rows); null when no play carried an id for him (23 of 3,335 rows in 2026). |
| `player_name` | String | Kicker name from the plays (kickoff_player_name / fg_kicker_player_name / xp_kicker_player_name); text-parsed names can be abbreviated ("G.White"), clipped or a team name. |
| `kickoffs` | Int64 | Kickoffs by the kicker in this game that stood (a kick nullified by a penalty is excluded). |
| `kickoff_yards` | Float64 | Kickoff distance (yds_kickoff) summed over those kickoffs. |
| `kickoff_touchbacks` | Int64 | Kickoffs flagged as a touchback. |
| `kickoff_onside` | Int64 | Kickoffs flagged as onside kicks. |
| `kickoff_out_of_bounds` | Int64 | Kickoffs flagged as out of bounds. |
| `kickoff_returns_allowed` | Int64 | Kickoffs that were returned: not a touchback, onside, out of bounds or fair catch, and with a named returner. |
| `kickoff_return_yards_allowed` | Float64 | Return yards (yds_kickoff_return) on the returned kickoffs; can be negative. |
| `kickoff_return_tds_allowed` | Int64 | Returned kickoffs flagged as a touchdown play. |
| `kickoff_epa` | Float64 | Play EPA summed over the kickoffs from the kicking side (the play EPA negated, because the receiving team is the possession team on a kickoff). |
| `fg_attempts` | Int64 | Field-goal attempts by the kicker in this game that stood. |
| `fg_made` | Int64 | Field goals made by the kicker in this game. |
| `fg_long` | Float64 | Longest made field goal in this game, in yards (yds_fg); null when he made none. |
| `fg_blocked` | Int64 | Field-goal attempts that were blocked (field_goal_result "blocked" or a named blocker). Null when neither team attempted a field goal in the game, as are the range columns and fg_epa below. |
| `fg_0_39_attempts` | Int64 | Field-goal attempts from under 40 yards (yds_fg); null when the game had no field-goal attempt. |
| `fg_0_39_made` | Int64 | Field goals made from under 40 yards; null when the game had no field-goal attempt. |
| `fg_40_49_attempts` | Int64 | Field-goal attempts from 40 to 49 yards; null when the game had no field-goal attempt. |
| `fg_40_49_made` | Int64 | Field goals made from 40 to 49 yards; null when the game had no field-goal attempt. |
| `fg_50_plus_attempts` | Int64 | Field-goal attempts from 50 yards or more; null when the game had no field-goal attempt. |
| `fg_50_plus_made` | Int64 | Field goals made from 50 yards or more; null when the game had no field-goal attempt. |
| `fg_epa` | Float64 | Play EPA summed over the field-goal attempts (the kicking team is the possession team); null when the game had no field-goal attempt. |
| `xp_attempts` | Int64 | Extra-point kick attempts by the kicker in this game that stood. |
| `xp_made` | Int64 | Extra-point kicks made by the kicker in this game. |
| `kickoff_avg` | Float64 | kickoff_yards / kickoffs for this game; null when he had no kickoff. |
| `kickoff_touchback_rate` | Float64 | kickoff_touchbacks / kickoffs for this game; null when he had no kickoff. |
| `kickoff_return_avg_allowed` | Float64 | kickoff_return_yards_allowed / kickoff_returns_allowed for this game; null with no return allowed. |
| `fg_pct` | Float64 | fg_made / fg_attempts for this game; null when he had no attempt. |
| `xp_pct` | Float64 | xp_made / xp_attempts for this game; null when he had no attempt. |
| `game_id` | Int64 | ESPN game id of the game the row covers (Int64), stamped on every row by the producer. |
| `season` | Int64 | Season of the game, keyed by the season's starting calendar year (Int64), stamped from the game payload. |
| `week` | Int64 | ESPN week number of the game (Int64), stamped from the game payload; the table carries no season_type column. |

```python
load_cfb_adv_st_kickers(seasons=2026)
```

## load_cfb_adv_st_punters

Release: [espn_cfb_adv_st_punters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_adv_st_punters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_adv_st_punters/adv_st_punters_{season}.parquet`

:::caution[Coverage]
One row per (punting team, punter) per game: the st_punters section, built per game by cfbfastR-cfb-data from each game's processed plays, play participants and game roster with sportsdataverse.football.usage_box.create_usage_box; load_cfb_usage_st_punters sums the same rows per season. The box's team id is split into pos_team_id (ESPN team id) and pos_team (the schedule's display name). Published 2004-2026 (season = START year); a season with no asset is skipped, and the 2026 asset holds weeks 1-15.
:::

### Returns {#load_cfb_adv_st_punters-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id (Int64) of the punting team (the punter's own team). |
| `pos_team` | String | Display name of the punting team, joined on pos_team_id from the season's schedule (home/away display_name), e.g. "Georgia Bulldogs". |
| `player_id` | Int64 | ESPN athlete id of the punter (Int64); null when no punt carried an id for him (11 of 1,914 rows in 2026). |
| `player_name` | String | Punter name from the plays (punter_player_name); text-parsed names can be abbreviated ("G.White"), clipped or a team name (2026 has "New Mexico State" and surname-only rows). |
| `punts` | Int64 | Punts by the punter in this game that stood (a punt nullified by a penalty is excluded). |
| `punt_yards` | Float64 | Punt distance (yds_punted) summed over those punts. |
| `punt_long` | Float64 | Longest punt in this game, in yards (yds_punted). |
| `punt_touchbacks` | Int64 | Punts flagged as a touchback. |
| `punt_inside_20` | Int64 | Punts that were not touchbacks and landed 0-20 yards from the end zone (yards to the end zone at the snap minus the punt distance). |
| `punt_fair_catches` | Int64 | Punts flagged as fair catches. |
| `punt_downed` | Int64 | Punts flagged punt_downed on the play-by-play; the flag almost never fires in CFB (2 of 7,662 punts in 2026), so read it as unreliable. |
| `punt_out_of_bounds` | Int64 | Punts flagged as out of bounds. |
| `punt_blocked` | Int64 | Punts flagged as blocked. |
| `punt_returns_allowed` | Int64 | Punts that were returned: not a touchback, fair catch, downed, out of bounds or blocked, and with a named returner. |
| `punt_return_yards_allowed` | Float64 | Return yards (yds_punt_return) on the returned punts. |
| `punt_return_tds_allowed` | Int64 | Returned punts flagged as a touchdown play. |
| `punt_epa` | Float64 | Play EPA summed over the punts (the punting team is the possession team on a punt). |
| `punt_avg` | Float64 | punt_yards / punts for this game (gross average). |
| `punt_net_yards` | Float64 | punt_yards minus punt_return_yards_allowed minus 20 per touchback, for this game. |
| `punt_net_avg` | Float64 | punt_net_yards / punts for this game. |
| `punt_inside_20_rate` | Float64 | punt_inside_20 / punts for this game. |
| `punt_return_avg_allowed` | Float64 | punt_return_yards_allowed / punt_returns_allowed for this game; null with no return allowed. |
| `game_id` | Int64 | ESPN game id of the game the row covers (Int64), stamped on every row by the producer. |
| `season` | Int64 | Season of the game, keyed by the season's starting calendar year (Int64), stamped from the game payload. |
| `week` | Int64 | ESPN week number of the game (Int64), stamped from the game payload; the table carries no season_type column. |

```python
load_cfb_adv_st_punters(seasons=2026)
```

## load_cfb_adv_st_returners

Release: [espn_cfb_adv_st_returners](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_adv_st_returners) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_adv_st_returners/adv_st_returners_{season}.parquet`

:::caution[Coverage]
One row per (returning team, returner) per game: the st_returners section, built per game by cfbfastR-cfb-data from each game's processed plays, play participants and game roster with sportsdataverse.football.usage_box.create_usage_box; load_cfb_usage_st_returners sums the same rows per season. The box's team id is split into pos_team_id (ESPN team id) and pos_team (the schedule's display name). Published 2004-2026 (season = START year); a season with no asset is skipped, and the 2026 asset holds weeks 1-15.
:::

### Returns {#load_cfb_adv_st_returners-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id (Int64) of the returning team (the returner's own team). |
| `pos_team` | String | Display name of the returning team, joined on pos_team_id from the season's schedule (home/away display_name), e.g. "Georgia Bulldogs". |
| `player_id` | Int64 | ESPN athlete id of the returner (Int64), resolved across his kickoff and punt returns; null when no return carried an id for him. |
| `player_name` | String | Returner name from the plays (kickoff_return_player_name / punt_return_player_name). |
| `kick_returns` | Int64 | Kickoffs the player returned in this game: not a touchback, onside, out of bounds or fair catch, with him named as returner. |
| `kick_return_yards` | Float64 | Return yards (yds_kickoff_return) summed over his kick returns. |
| `kick_return_long` | Float64 | Longest kick return in this game, in yards; null when he had no kick return. |
| `kick_return_tds` | Int64 | Kick returns flagged as a touchdown play; null when neither team returned a kickoff in the game (kick_return_epa too). |
| `kick_return_epa` | Float64 | Play EPA summed over his kick returns (the returning team is the possession team on a kickoff). |
| `punt_returns` | Int64 | Punts the player returned in this game: not a touchback, fair catch, downed, out of bounds or blocked, with him named as returner. |
| `punt_return_yards` | Float64 | Return yards (yds_punt_return) summed over his punt returns. |
| `punt_return_long` | Float64 | Longest punt return in this game, in yards; null when he had no punt return. |
| `punt_return_tds` | Int64 | Punt returns flagged as a touchdown play; null when neither team returned a punt in the game (punt_return_epa too). |
| `punt_return_epa` | Float64 | Play EPA summed over his punt returns, negated so it reads from the returning side (the punting team is the possession team on a punt). |
| `kick_return_avg` | Float64 | kick_return_yards / kick_returns for this game; null with no kick return. |
| `punt_return_avg` | Float64 | punt_return_yards / punt_returns for this game; null with no punt return. |
| `game_id` | Int64 | ESPN game id of the game the row covers (Int64), stamped on every row by the producer. |
| `season` | Int64 | Season of the game, keyed by the season's starting calendar year (Int64), stamped from the game payload. |
| `week` | Int64 | ESPN week number of the game (Int64), stamped from the game payload; the table carries no season_type column. |

```python
load_cfb_adv_st_returners(seasons=2026)
```

## load_cfb_adv_st_team

Release: [espn_cfb_adv_st_team](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_adv_st_team) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_adv_st_team/adv_st_team_{season}.parquet`

:::caution[Coverage]
One row per team per game: the st_team section, built per game by cfbfastR-cfb-data from each game's processed plays, play participants and game roster with sportsdataverse.football.usage_box.create_usage_box; load_cfb_usage_st_team sums the same rows per season. The box's team id is split into pos_team_id (ESPN team id) and pos_team (the schedule's display name); columns a game never produced (no block, no return, no field goal) are null for both of its teams. Published 2004-2026 (season = START year); a season with no asset is skipped, and the 2026 asset holds weeks 1-15.
:::

### Returns {#load_cfb_adv_st_team-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id (Int64) of the team: its own kickoffs, punts, field goals and returns, plus what it allowed on them. |
| `pos_team` | String | Display name of the team, joined on pos_team_id from the season's schedule (home/away display_name), e.g. "Georgia Bulldogs". |
| `kickoffs` | Int64 | The team's kickoffs in this game that stood. |
| `kickoff_touchbacks` | Int64 | The team's kickoffs flagged as a touchback. |
| `kickoff_returns_allowed` | Int64 | The team's kickoffs that were returned: not a touchback, onside, out of bounds or fair catch, and with a named returner. |
| `kickoff_return_yards_allowed` | Float64 | Return yards (yds_kickoff_return) on those returned kickoffs. |
| `kickoff_return_tds_allowed` | Int64 | Returned kickoffs of the team flagged as a touchdown play. |
| `kickoff_epa` | Float64 | Play EPA summed over the team's kickoffs from the kicking side (the play EPA negated, because the receiving team is the possession team on a kickoff). |
| `kick_returns` | Int64 | Opponent kickoffs the team returned in this game. |
| `kick_return_yards` | Float64 | Return yards summed over those kick returns. |
| `kick_return_tds` | Int64 | Kick returns flagged as a touchdown play; null for both teams when neither returned a kickoff in the game (kick_return_epa too). |
| `kick_return_epa` | Float64 | Play EPA summed over the team's kick returns (the returning team is the possession team on a kickoff). |
| `punts` | Int64 | The team's punts in this game that stood. |
| `punt_yards` | Float64 | Punt distance (yds_punted) summed over those punts. |
| `punt_touchbacks` | Int64 | The team's punts flagged as a touchback. |
| `punts_blocked` | Int64 | The team's punts flagged as blocked; null for both teams when the game had no punt (punt_return_tds_allowed and punt_epa too). |
| `punt_returns_allowed` | Int64 | The team's punts that were returned: not a touchback, fair catch, downed, out of bounds or blocked, and with a named returner. |
| `punt_return_yards_allowed` | Float64 | Return yards (yds_punt_return) on those returned punts. |
| `punt_return_tds_allowed` | Int64 | Returned punts of the team flagged as a touchdown play. |
| `punt_epa` | Float64 | Play EPA summed over the team's punts (the punting team is the possession team on a punt). |
| `punt_returns` | Int64 | Opponent punts the team returned in this game. |
| `punt_return_yards` | Float64 | Return yards summed over those punt returns. |
| `punt_return_tds` | Int64 | Punt returns flagged as a touchdown play; null for both teams when neither returned a punt in the game (punt_return_epa too). |
| `punt_return_epa` | Float64 | Play EPA summed over the team's punt returns, negated so it reads from the returning side. |
| `fg_attempts` | Int64 | The team's field-goal attempts in this game that stood. |
| `fg_made` | Int64 | The team's field goals made in this game. |
| `fgs_blocked` | Int64 | The team's field-goal attempts that were blocked (field_goal_result "blocked" or a named blocker); null for both teams when the game had no field-goal attempt (fg_epa too). |
| `fg_epa` | Float64 | Play EPA summed over the team's field-goal attempts. |
| `punt_net_yards` | Float64 | punt_yards minus punt_return_yards_allowed minus 20 per touchback, for this game. |
| `kickoff_touchback_rate` | Float64 | kickoff_touchbacks / kickoffs for this game. |
| `kickoff_return_avg_allowed` | Float64 | kickoff_return_yards_allowed / kickoff_returns_allowed for this game; null with no return allowed. |
| `punt_net_avg` | Float64 | punt_net_yards / punts for this game; null when the team did not punt. |
| `punt_return_avg_allowed` | Float64 | punt_return_yards_allowed / punt_returns_allowed for this game; null with no return allowed. |
| `kick_return_avg` | Float64 | kick_return_yards / kick_returns for this game; null with no kick return. |
| `punt_return_avg` | Float64 | punt_return_yards / punt_returns for this game; null with no punt return. |
| `fg_pct` | Float64 | fg_made / fg_attempts for this game; null with no attempt. |
| `game_id` | Int64 | ESPN game id of the game the row covers (Int64), stamped on every row by the producer. |
| `season` | Int64 | Season of the game, keyed by the season's starting calendar year (Int64), stamped from the game payload. |
| `week` | Int64 | ESPN week number of the game (Int64), stamped from the game payload; the table carries no season_type column. |
| `punt_blocks_by` | Int64 | Opponent punts the team blocked in this game; null for both teams when no punt or field goal was blocked in the game (fg_blocks_by too). |
| `fg_blocks_by` | Int64 | Opponent field-goal attempts the team blocked in this game (whether or not a blocker is named). |

```python
load_cfb_adv_st_team(seasons=2026)
```

## load_cfb_adv_tackles

Release: [espn_cfb_adv_tackles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_adv_tackles) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_adv_tackles/adv_tackles_{season}.parquet`

:::caution[Coverage]
One row per (tackler's team, tackler) per game: the tackles section, built per game by cfbfastR-cfb-data from each game's processed plays, play participants and game roster with sportsdataverse.football.usage_box.create_usage_box; load_cfb_usage_tackles sums the same rows per season. The box's team id is split into def_pos_team_id (ESPN team id) and def_pos_team (the schedule's display name); tackle credits come from the play participants' tackler / assist lists. Published 2014-2026 (season = START year); a season with no asset is skipped, and the 2026 asset holds weeks 1-15.
:::

### Returns {#load_cfb_adv_tackles-returns}

| col_name | type | description |
|---|---|---|
| `def_pos_team_id` | Int64 | ESPN team id (Int64) of the tackler's own team: the team the game roster lists him under (so a punt-coverage tackle or a tackle after a turnover stays with his side), else the play's defense. |
| `def_pos_team` | String | Display name of that team, joined on def_pos_team_id from the season's schedule (home/away display_name), e.g. "Georgia Bulldogs". |
| `player_id` | Int64 | ESPN athlete id of the tackler (Int64), from the play participants' tackler / assist id lists; never null (a credit with no id is dropped). |
| `tackles` | Int64 | Tackles credited to the player as the tackler (tackler_player_ids on the play participants) in this game, on every play: special teams, penalty-nullified and post-turnover plays included. |
| `assists` | Int64 | Tackles the player assisted on (assisted_by_player_ids) in this game, on every play. |
| `scrimmage_tackle_points` | Float64 | The player's tackle points (1 per tackle, 0.5 per assist) on the defense's own standing scrimmage snaps in this game: no kickoff, punt or field-goal play, no play a penalty wiped out, and no credit earned while on the play's offense (e.g. after a turnover). |
| `tackle_points` | Float64 | tackles + 0.5 * assists over every credit in this game. |
| `team_tackle_points` | Float64 | tackle_points summed over every tackler of def_pos_team in this game, special-teams and post-turnover credits included. |
| `team_scrimmage_tackle_points` | Float64 | scrimmage_tackle_points summed over every tackler of def_pos_team in this game -- the denominator of tackle_share. |
| `tackle_share` | Float64 | scrimmage_tackle_points / team_scrimmage_tackle_points: the player's share of the team's scrimmage tackle points in this game (shares sum to 1 per team and game); null when the team has none. |
| `player_name` | String | Tackler name from the play participants' name lists (tackler_player_names / assisted_by_player_names), the first non-null spelling in the game. |
| `position_group` | String | Position group, one of QB, RB, WR, TE, OL, DL, LB, DB or ST (sportsdataverse.football.positions.position_group), from the play participants' position ids or, failing that, the game roster; null when neither lists the player (304 of 38,158 rows in 2026). Offensive groups appear too (tackles in kick coverage or after a turnover). |
| `game_id` | Int64 | ESPN game id of the game the row covers (Int64), stamped on every row by the producer. |
| `season` | Int64 | Season of the game, keyed by the season's starting calendar year (Int64), stamped from the game payload. |
| `week` | Int64 | ESPN week number of the game (Int64), stamped from the game payload; the table carries no season_type column. |

```python
load_cfb_adv_tackles(seasons=2026)
```

## load_cfb_adv_team_usage

Release: [espn_cfb_adv_team_usage](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_adv_team_usage) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_adv_team_usage/adv_team_usage_{season}.parquet`

:::caution[Coverage]
One row per offense per game: the team_usage section, built per game by cfbfastR-cfb-data from each game's processed plays, play participants and game roster with sportsdataverse.football.usage_box.create_usage_box; load_cfb_usage_teams sums the same rows per season. The box's team id is split into pos_team_id (ESPN team id) and pos_team (the schedule's display name). Published 2004-2026 (season = START year); a season with no asset is skipped, and the 2026 asset holds weeks 1-15.
:::

### Returns {#load_cfb_adv_team_usage-returns}

| col_name | type | description |
|---|---|---|
| `pos_team_id` | Int64 | ESPN team id (Int64) of the offense (possession team) on the plays counted. |
| `pos_team` | String | Display name of the offense (possession team), joined on pos_team_id from the season's schedule (home/away display_name), e.g. "Georgia Bulldogs". |
| `plays` | Int64 | The offense's standing scrimmage plays (scrimmage_play true, not nullified by a penalty) in this game. |
| `rushes` | Int64 | Of those plays, the rushes (rush flag). |
| `targets` | Int64 | Of those plays, the pass targets (target flag), whether or not a receiver was named. |
| `completions` | Int64 | Of those plays, the completed passes (completion flag). |
| `touches` | Int64 | The offense's rushes plus completions in this game on standing scrimmage plays, a play flagged as both counting once -- team_touches on the game's player rows. |
| `first_downs` | Int64 | Of those plays, the ones that created a first down (first_down_created); a touchdown is one only past the line to gain. |
| `touchdowns` | Int64 | Offensive touchdowns scored on those plays (a defensive return score is excluded). |
| `explosive_plays` | Int64 | Of those plays, the ones flagged EPA_explosive on the play-by-play. |
| `successful_plays` | Int64 | Of those plays, the ones flagged EPA_success on the play-by-play. |
| `epa` | Float64 | Play EPA summed over those plays. |
| `third_down_opportunities` | Int64 | Third-down standing scrimmage plays with a known yards to go in this game. |
| `third_down_conversions` | Int64 | Of those third downs, the ones converted (a first down or an offensive touchdown). |
| `third_down_expected` | Float64 | Expected conversions on those third downs: sdv-py's bundled CFB third-down curve (conversion rate by yards to go, clipped to 1-25) summed over them; null when the team had no third down or no curve was loaded. The curve is fitted on 2022-2025: on third and 1-3 it is 3.6 points too high in 2004-2013 and 1.4 in 2014-2021, and on third and 8 or more 1.2 too high in 2026 so far. |
| `rz_plays` | Int64 | Standing scrimmage plays the offense snapped in the red zone (rz_play: 20 or fewer yards to the end zone) in this game; every rz_* column except rz_touches is null when it ran none (75 of 1,896 team-games in 2026). |
| `rz_successes` | Int64 | Red-zone plays flagged EPA_success. |
| `rz_epa` | Float64 | Play EPA summed over the red-zone plays. |
| `rz_touchdowns` | Int64 | Red-zone plays that scored an offensive touchdown. |
| `rz_targets` | Int64 | Red-zone plays that were pass targets. |
| `rz_rushes` | Int64 | Red-zone plays that were rushes. |
| `rz_touches` | Int64 | The offense's rushes plus completions snapped in the red zone in this game -- team_rz_touches on the game's player rows; 0 when it ran no red-zone play. |
| `rz_trips` | Int64 | Drives with at least one standing scrimmage play in the red zone. |
| `rz_points` | Float64 | Drive points summed over the red-zone trips: 7 for a drive whose drive.result is TD, 3 for FG, else 0. |
| `rz_touchdown_rate` | Float64 | rz_touchdowns / rz_trips: red-zone touchdowns per trip. |
| `rz_points_per_trip` | Float64 | rz_points / rz_trips. |
| `rz_success_rate` | Float64 | rz_successes / rz_plays. |
| `rz_epa_per_play` | Float64 | Red-zone EPA per play in this game, rz_epa / rz_plays; null when the offense ran no red-zone play. |
| `so_plays` | Int64 | Standing scrimmage plays the offense snapped in scoring-opportunity territory (scoring_opp: 40 or fewer yards to the end zone) in this game; every so_* column except so_touches is null when it ran none (11 of 1,896 team-games in 2026). |
| `so_successes` | Int64 | Scoring-opportunity plays flagged EPA_success. |
| `so_epa` | Float64 | Play EPA summed over the scoring-opportunity plays. |
| `so_touchdowns` | Int64 | Scoring-opportunity plays that scored an offensive touchdown. |
| `so_targets` | Int64 | Scoring-opportunity plays that were pass targets. |
| `so_rushes` | Int64 | Scoring-opportunity plays that were rushes. |
| `so_touches` | Int64 | The offense's rushes plus completions snapped in scoring-opportunity territory in this game (scoring_opp: 40 or fewer yards to the end zone); 0 when it ran no play there. |
| `so_trips` | Int64 | Drives with at least one standing scrimmage play in scoring-opportunity territory. |
| `so_points` | Float64 | Drive points summed over the scoring-opportunity trips: 7 for a drive whose drive.result is TD, 3 for FG, else 0. |
| `so_touchdown_rate` | Float64 | so_touchdowns / so_trips: scoring-opportunity touchdowns per trip. |
| `so_points_per_trip` | Float64 | so_points / so_trips. |
| `so_success_rate` | Float64 | so_successes / so_plays. |
| `so_epa_per_play` | Float64 | Scoring-opportunity EPA per play in this game, so_epa / so_plays; null when the offense ran no play at or inside the opponent's 40. |
| `success_rate` | Float64 | successful_plays / plays for this game. |
| `explosive_rate` | Float64 | explosive_plays / plays for this game. |
| `epa_per_play` | Float64 | epa / plays for this game. |
| `third_down_rate` | Float64 | third_down_conversions / third_down_opportunities for this game; null with no third down. |
| `third_down_over_expected` | Float64 | third_down_conversions minus third_down_expected for this game: conversions above the distance-adjusted expectation. |
| `game_id` | Int64 | ESPN game id of the game the row covers (Int64), stamped on every row by the producer. |
| `season` | Int64 | Season of the game, keyed by the season's starting calendar year (Int64), stamped from the game payload. |
| `week` | Int64 | ESPN week number of the game (Int64), stamped from the game payload; the table carries no season_type column. |

```python
load_cfb_adv_team_usage(seasons=2026)
```
