---
title: PWHL dataset loaders
sidebar_label: Loaders
description: "PWHL dataset loaders in sdv-py: the load_* functions that read the SportsDataverse release assets."
sidebar_position: 1
toc_max_heading_level: 2
---
# PWHL dataset loaders

Pipeline: scrape / raw → enrich → release asset → `load_*()`

## Automation status

| Dataset | Release tag | Pipeline |
|---|---|---|
| `load_phf_pbp` | [phf_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/phf_pbp) | — |
| `load_phf_player_boxscores` | [phf_player_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/phf_player_boxscores) | — |
| `load_phf_schedules` | [phf_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/phf_schedules) | — |
| `load_phf_team_boxscores` | [phf_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/phf_team_boxscores) | — |
| `load_pwhl_game_info` | [pwhl_game_info](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_game_info) | — |
| `load_pwhl_game_rosters` | [pwhl_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_game_rosters) | — |
| `load_pwhl_shifts` | [pwhl_shifts](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_shifts) | — |
| `load_pwhl_goalie_boxscores` | [pwhl_goalie_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_goalie_boxscores) | — |
| `load_pwhl_officials` | [pwhl_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_officials) | — |
| `load_pwhl_pbp` | [pwhl_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_pbp) | — |
| `load_pwhl_xg_pbp` | [pwhl_xg_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_xg_pbp) | — |
| `load_pwhl_penalty_summary` | [pwhl_penalty_summary](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_penalty_summary) | — |
| `load_pwhl_player_boxscores` | [pwhl_player_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_player_boxscores) | — |
| `load_pwhl_rosters` | [pwhl_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_rosters) | — |
| `load_pwhl_schedules` | [pwhl_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_schedules) | — |
| `load_pwhl_scoring_summary` | [pwhl_scoring_summary](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_scoring_summary) | — |
| `load_pwhl_shootout` | [pwhl_shootout](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_shootout) | — |
| `load_pwhl_shots_by_period` | [pwhl_shots_by_period](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_shots_by_period) | — |
| `load_pwhl_skater_boxscores` | [pwhl_skater_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_skater_boxscores) | — |
| `load_pwhl_team_boxscores` | [pwhl_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_team_boxscores) | — |
| `load_pwhl_three_stars` | [pwhl_three_stars](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_three_stars) | — |
| `load_pwhl_team_ratings` | [pwhl_team_ratings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_team_ratings) | — |
| `load_pwhl_game_predictions` | [pwhl_game_predictions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_game_predictions) | — |
| `load_pwhl_upcoming_predictions` | [pwhl_upcoming_predictions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_upcoming_predictions) | — |
| `load_pwhl_transactions` | [pwhl_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_transactions) | — |
| `load_pwhl_injured_reserve` | [pwhl_injured_reserve](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_injured_reserve) | — |

## load_phf_pbp

Release: [phf_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/phf_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/phf_pbp/play_by_play_{season}.parquet`
### Returns {#load_phf_pbp-returns}

| col_name | type | description |
|---|---|---|
| `play_type` | String | Category of the play-by-play event (e.g., "Goalie", "Faceoff", "Shot", "Goal"). |
| `team` | String | Team name. |
| `time` | String | Game clock at infraction (MM:SS). |
| `play_description` | String | Free-text description of the play as published by the league. |
| `period_id` | Int32 | Period identifier. |
| `game_id` | Int32 | Unique game identifier. |
| `game_date` | String | Game date. |
| `home_team` | String | Home team name. |
| `home_location` | String | Home team city. |
| `home_nickname` | String | Nickname of the home team. |
| `home_abbreviation` | String | Home team abbreviation. |
| `home_score_total` | Int32 | Home team's final score, repeated on every play of the game; `home_goals` holds the running score. |
| `away_team` | String | Away team name. |
| `away_location` | String | Away team city. |
| `away_nickname` | String | Nickname of the away team. |
| `away_abbreviation` | String | Away team abbreviation. |
| `away_score_total` | Int32 | Away team's final score, repeated on every play of the game; `away_goals` holds the running score. |
| `away_goalie` | String | Name of the away goalie on the ice. |
| `away_goalie_jersey` | String | Jersey number of the away goaltender on the ice. |
| `goalie_change` | String | Goaltender change on the play: "Starting", "Pulled" or "Returned"; null on other plays. |
| `penalty` | Int32 | Indicator equal to 1 when the play is a penalty and 0 otherwise. |
| `on_ice_situation` | String | Strength situation on the ice for the play (e.g. even strength, power play). |
| `score` | String | Score after the play with the leading team's abbreviation, for example "2 - 1 MET". |
| `minute_start` | Int32 | Minute mark of the period when the event started. |
| `second_start` | Int32 | Second mark of the period when the event started. |
| `clock` | String | Game clock time remaining (MM:SS). |
| `leader` | String | Abbreviation of the team in the lead after the play; "T" when the score is tied. |
| `away_goals` | String | Goals the away team has at this point in the game, as text. |
| `home_goals` | String | Goals the home team has at this point in the game, as text. |
| `sec_from_start` | Int32 | Seconds elapsed since the start of the game. |
| `power_play_seconds` | Int32 | Length in seconds of the penalty called on the play (for example 120 for a minor); 0 on other plays. |
| `time_elapsed` | String | Game-clock time elapsed in the period at the play, as an "MM:SS" string (e.g., "00:27"). |
| `time_remaining` | String | Game-clock time remaining in the period at the play, as an "MM:SS" string (e.g., "19:33"). |
| `player_name_1` | String | Name of the player in slot 1 of the play's participant list. |
| `player_jersey_1` | String | Jersey number of the player in slot 1 of the play's participant list. |
| `home_skaters` | Int32 | Number of home skaters on the ice. |
| `away_skaters` | Int32 | Number of away skaters on the ice. |
| `home_goalie` | String | Name of the home goalie on the ice. |
| `home_goalie_jersey` | String | Jersey number of the home goaltender on the ice. |
| `player_name_2` | String | Name of the player in slot 2 of the play's participant list. |
| `player_jersey_2` | String | Jersey number of the player in slot 2 of the play's participant list. |
| `shot_result` | String | Shot outcome: "made" on goal plays, otherwise "saved", "blocked" or "failed attempt" when the play description contains that phrase; null when it contains none of them, which covers most non-shot plays. |
| `goalie_involved` | String | Name of the goaltender involved in the play. |
| `penalty_type` | String | Infraction called on a penalty play (e.g., "Hooking", "Tripping"); null on plays that are not penalties. |
| `penalty_level` | String | Severity classification of the penalty (e.g. minor, major). |
| `penalty_length` | String | Length of the penalty as text, for example "2 mins". |
| `start_power_play` | Int32 | Seconds from the start of the game to the latest penalty called; null before the first one. |
| `end_power_play` | Int32 | Seconds from the start of the game to the end of the latest penalty (`start_power_play` plus the penalty's length); null before the first one. |
| `player_name_3` | String | Name of the player in slot 3 of the play's participant list. |
| `player_jersey_3` | String | Jersey number of the player in slot 3 of the play's participant list. |
| `scoring_team_abbrev` | String | Abbreviation of the team credited with the goal. |
| `scoring_team_on_ice` | String | Skaters the scoring team had on the ice for the goal. |
| `offensive_player_name_1` | String | Name of the attacking team's skater in on-ice slot 1 for the play. |
| `offensive_player_name_2` | String | Name of the attacking team's skater in on-ice slot 2 for the play. |
| `offensive_player_name_3` | String | Name of the attacking team's skater in on-ice slot 3 for the play. |
| `offensive_player_name_4` | String | Name of the attacking team's skater in on-ice slot 4 for the play. |
| `offensive_player_name_5` | String | Name of the attacking team's skater in on-ice slot 5 for the play. |
| `defending_team_abbrev` | String | Abbreviation of the team defending on the play. |
| `offensive_player_jersey_1` | String | Jersey number of the attacking team's skater in on-ice slot 1 for the play. |
| `offensive_player_jersey_2` | String | Jersey number of the attacking team's skater in on-ice slot 2 for the play. |
| `offensive_player_jersey_3` | String | Jersey number of the attacking team's skater in on-ice slot 3 for the play. |
| `offensive_player_jersey_4` | String | Jersey number of the attacking team's skater in on-ice slot 4 for the play. |
| `offensive_player_jersey_5` | String | Jersey number of the attacking team's skater in on-ice slot 5 for the play. |
| `defending_team_on_ice` | String | Skaters the defending team had on the ice for the play. |
| `defensive_player_name_1` | String | Name of the defending team's skater in on-ice slot 1 for the play. |
| `defensive_player_name_2` | String | Name of the defending team's skater in on-ice slot 2 for the play. |
| `defensive_player_name_3` | String | Name of the defending team's skater in on-ice slot 3 for the play. |
| `defensive_player_name_4` | String | Name of the defending team's skater in on-ice slot 4 for the play. |
| `defensive_player_name_5` | String | Name of the defending team's skater in on-ice slot 5 for the play. |
| `defensive_player_jersey_1` | String | Jersey number of the defending team's skater in on-ice slot 1 for the play. |
| `defensive_player_jersey_2` | String | Jersey number of the defending team's skater in on-ice slot 2 for the play. |
| `defensive_player_jersey_3` | String | Jersey number of the defending team's skater in on-ice slot 3 for the play. |
| `defensive_player_jersey_4` | String | Jersey number of the defending team's skater in on-ice slot 4 for the play. |
| `defensive_player_jersey_5` | String | Jersey number of the defending team's skater in on-ice slot 5 for the play. |
| `defensive_player_name_6` | String | Name of the defending team's skater in on-ice slot 6 for the play. |
| `defensive_player_jersey_6` | String | Jersey number of the defending team's skater in on-ice slot 6 for the play. |
| `offensive_player_name_6` | String | Name of the attacking team's skater in on-ice slot 6 for the play. |
| `offensive_player_jersey_6` | String | Jersey number of the attacking team's skater in on-ice slot 6 for the play. |
| `season` | Int32 | Season year (echoed from arg). |

```python
load_phf_pbp(seasons=2023)
```

## load_phf_player_boxscores

Release: [phf_player_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/phf_player_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/phf_player_boxscores/player_box_{season}.parquet`
### Returns {#load_phf_player_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `player_jersey` | Int32 | Player's jersey number. |
| `player_name` | String | Player name. |
| `position` | String | Player position. |
| `goals` | Int32 | Goals scored. |
| `assists` | Int32 | Assists. |
| `points` | Int32 | Total points (goals + assists). |
| `penalty_minutes` | Int32 | Penalty minutes. |
| `plus_minus` | Int32 | Plus/minus rating. |
| `shots_on_goal` | Int32 | Shots that were saved or scored. |
| `blocks` | Int32 | Blocks credited to the skater in the game (the box score's skater-table "Blk" column, separate from shots_blocked); null on goalie rows, which come from the goalie table. |
| `giveaways` | Int32 | Giveaways. |
| `takeaways` | Int32 | Takeaways. |
| `faceoffs_won_lost` | String | Faceoffs won and lost, as the league's combined won-lost string. |
| `faceoffs_win_pct` | Float64 | Share of the player's faceoffs won. |
| `powerplay_goals` | Int32 | Goals the player scored on the power play. |
| `shorthanded_goals` | Int32 | Goals the player scored while the team was shorthanded. |
| `shots` | Int32 | Shots on goal. |
| `shots_blocked` | Int32 | Shots the player blocked. |
| `faceoffs_won` | Int32 | Faceoffs the player won in the game. |
| `faceoffs_lost` | Int32 | Faceoffs the player lost in the game. |
| `team` | String | Team name. |
| `skaters_href` | String | Relative link to the league's skater table for this game. |
| `player_id` | String | Unique player identifier. |
| `game_id` | Int32 | Unique game identifier. |
| `minutes_played` | String | Time the goalie played as minutes and seconds, for example "58:40"; null for skaters. |
| `shots_against` | Int32 | Shots faced. |
| `goals_against` | Int32 | Goals against. |
| `saves` | Int32 | Saves made. |
| `save_percent` | Float64 | Share of shots faced that the goaltender saved. |
| `goalies_href` | String | Relative link to the league's goaltender table for this game. |
| `season` | Int32 | Season year (echoed from arg). |

```python
load_phf_player_boxscores(seasons=2023)
```

## load_phf_schedules

Release: [phf_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/phf_schedules) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/phf_schedules/phf_schedule_{season}.parquet`
### Returns {#load_phf_schedules-returns}

| col_name | type | description |
|---|---|---|
| `type` | String | Kind of record the league lists; "game" for every row. |
| `id` | String | Unique player identifier. |
| `league_id` | Int32 | The league's own id in its schedule feed. |
| `season_id` | Int32 | The league's own id for the season; use `season` for the year. |
| `tournament_id` | Boolean | The league's id for a tournament; null when the game belongs to none. |
| `game_id` | Int32 | Unique game identifier. |
| `number` | Int32 | The league's number for the game within the season. |
| `datetime` | Datetime(time_unit='us', time_zone='UTC') | Scheduled start of the game as a timestamp. |
| `datetime_tz` | Datetime(time_unit='us', time_zone='UTC') | Scheduled start of the game including its time-zone offset. |
| `time_zone` | String | Time zone in which the game is played. |
| `time_zone_abbr` | String | Abbreviated form of the game's time zone. |
| `updated_at` | Datetime(time_unit='us', time_zone='UTC') | Timestamp at which the league last updated the game record. |
| `created_at` | Datetime(time_unit='us', time_zone='UTC') | Timestamp at which the league created the game record. |
| `home_team_id` | Int32 | Home team identifier. |
| `home_team` | String | Home team name. |
| `home_team_short` | String | Short display name of the home team. |
| `home_team_logo_url_full` | String | URL of the home team's logo at the full rendition. |
| `home_team_logo_url_small` | String | URL of the home team's logo at the small rendition. |
| `home_team_logo_url_medium` | String | URL of the home team's logo at the medium rendition. |
| `home_team_logo_url_large` | String | URL of the home team's logo at the large rendition. |
| `home_team_logo_url_50` | String | URL of the home team's logo at the 50px rendition. |
| `home_team_logo_url_100` | String | URL of the home team's logo at the 100px rendition. |
| `home_team_logo_url_200` | String | URL of the home team's logo at the 200px rendition. |
| `away_team_id` | Int32 | Away team identifier. |
| `away_team` | String | Away team name. |
| `away_team_short` | String | Short display name of the away team. |
| `away_team_logo_url_full` | String | URL of the away team's logo at the full rendition. |
| `away_team_logo_url_small` | String | URL of the away team's logo at the small rendition. |
| `away_team_logo_url_medium` | String | URL of the away team's logo at the medium rendition. |
| `away_team_logo_url_large` | String | URL of the away team's logo at the large rendition. |
| `away_team_logo_url_50` | String | URL of the away team's logo at the 50px rendition. |
| `away_team_logo_url_100` | String | URL of the away team's logo at the 100px rendition. |
| `away_team_logo_url_200` | String | URL of the away team's logo at the 200px rendition. |
| `home_division_id` | Int32 | League identifier for the home team's division. |
| `home_division` | String | Division of the home team as the league labels it. |
| `away_division_id` | Int32 | League identifier for the away team's division. |
| `away_division` | String | Name of the away team's division as the league's schedule feed labels it; in the 2023 release every game reads "PHF", the league name. |
| `home_score` | Int32 | Home team final score. |
| `away_score` | Int32 | Away team final score. |
| `home_shots` | Int32 | Shots by the home team in the game. |
| `away_shots` | Int32 | Shots by the away team in the game. |
| `home_penalty_minutes` | Int32 | Penalty minutes assessed to the home team. |
| `away_penalty_minutes` | Int32 | Penalty minutes assessed to the away team. |
| `home_roster_count` | Int32 | Number of players dressed for the home team. |
| `away_roster_count` | Int32 | Number of players dressed for the away team. |
| `facility_id` | Int32 | League identifier for the hosting facility. |
| `facility` | String | Name of the facility hosting the game. |
| `facility_address` | String | Street address of the hosting facility. |
| `rink_id` | Boolean | League identifier for the rink. |
| `rink` | Boolean | Name of the rink within the facility. |
| `game_type` | String | Season phase: Exhibition, Regular Season or Playoffs. |
| `notes` | String | The league's note on the game, for example "Championship Game"; empty when there is none. |
| `status` | String | Status of the game, "Final" once it is over. |
| `overtime` | Boolean | True when the game went to overtime. |
| `shootout` | Boolean | True when the game went to a shootout. |
| `allow_players` | Boolean | League flag for whether player-level detail is published for the game. |
| `tickets_url` | String | Link to purchase tickets for the game. |
| `watch_live_url` | String | Link to the live broadcast of the game. |
| `external_url` | Boolean | League-published external link for the game. |
| `has_play_by_play` | Boolean | True when a play-by-play feed exists for the game. |
| `highlight_color` | Boolean | Display color the league uses for the game in its schedule UI. |
| `attendance` | Int32 | Game attendance. |
| `date_group` | Date | League grouping key for the game's date, used to bucket a slate. |
| `winner` | String | Whether this competitor won the game. |
| `season` | Int32 | Season year (echoed from arg). |
| `PBP` | Boolean | Whether play-by-play data is available. |
| `team_box` | Boolean | Whether team box score data is available. |
| `player_box` | Boolean | Whether player box score data is available. |

```python
load_phf_schedules(seasons=2023)
```

## load_phf_team_boxscores

Release: [phf_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/phf_team_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/phf_team_boxscores/team_box_{season}.parquet`
### Returns {#load_phf_team_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `team` | String | Team name. |
| `game_id` | Int32 | Unique game identifier. |
| `winner` | Boolean | Whether this competitor won the game. |
| `total_scoring` | Int32 | Goals the team scored in the game. |
| `successful_power_play` | Float64 | Number of power plays on which the team scored. |
| `power_play_opportunities` | Float64 | Power plays the team had in the game. |
| `power_play_percent` | Float64 | Share of the team's power plays that produced a goal. |
| `penalty_minutes` | Float64 | Penalty minutes. |
| `faceoff_percent` | Float64 | Faceoff win percentage. |
| `blocked_opponent_shots` | Float64 | Opponent shots the team blocked. |
| `takeaways` | Float64 | Takeaways. |
| `giveaways` | Float64 | Giveaways. |
| `period_1_shots` | Int32 | Shots the team took in period 1. |
| `period_2_shots` | Int32 | Shots the team took in period 2. |
| `period_3_shots` | Int32 | Shots the team took in period 3. |
| `overtime_shots` | Int32 | Shots the team took in overtime. |
| `shootout_made_shots` | Int32 | Shootout shots the team took that scored. |
| `shootout_missed_shots` | Int32 | Shootout shots the team took that did not score. |
| `total_shots` | Int32 | Shots the team took in the game. |
| `period_1_scoring` | Int32 | Goals the team scored in period 1. |
| `period_2_scoring` | Int32 | Goals the team scored in period 2. |
| `period_3_scoring` | Int32 | Goals the team scored in period 3. |
| `overtime_scoring` | Int32 | Goals the team scored in overtime. |
| `shootout_made_scoring` | Float64 | Shootout attempts the team converted. |
| `shootout_missed_scoring` | Float64 | Shootout attempts the team failed to convert. |
| `season` | Int32 | Season year (echoed from arg). |

```python
load_phf_team_boxscores(seasons=2023)
```

## load_pwhl_game_info

Release: [pwhl_game_info](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_game_info) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_game_info/game_info_{season}.parquet`
### Returns {#load_pwhl_game_info-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `game_number` | String | Game number within the schedule. |
| `game_date` | String | Game date. |
| `game_date_iso` | String | ISO-8601 game start datetime. |
| `start_time` | String | Shift start time (MM:SS countdown clock). |
| `end_time` | String | Shift end time (MM:SS countdown clock). |
| `game_duration` | String | Game length (H:MM). |
| `game_venue` | String | Venue where the game was played. |
| `attendance` | Int64 | Game attendance. |
| `game_status` | String | Game status text. |
| `game_season_id` | Int64 | HockeyTech season identifier. |
| `started` | Int64 | Flag for whether the game has started. |
| `final` | Int64 | Flag for whether the game is final. |
| `home_team_id` | Int64 | Home team identifier. |
| `home_team` | String | Home team name. |
| `home_team_abbr` | String | Home team abbreviation. |
| `home_score` | Int64 | Home team final score. |
| `away_team_id` | Int64 | Away team identifier. |
| `away_team` | String | Away team name. |
| `away_team_abbr` | String | Away team abbreviation. |
| `away_score` | Int64 | Away team final score. |
| `has_shootout` | Int64 | Flag for whether the game went to shootout. |
| `game_report_url` | String | URL to the game report. |
| `boxscore_url` | String | URL to the boxscore. |

```python
load_pwhl_game_info(seasons=2024)
```

## load_pwhl_game_rosters

Release: [pwhl_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_game_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_game_rosters/game_rosters_{season}.parquet`
### Returns {#load_pwhl_game_rosters-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `team` | String | Team name. |
| `team_abbr` | String | Team abbreviation. |
| `team_side` | String | Home or away indicator. |
| `player_type` | String | Player type (skater or goalie). |
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `jersey_number` | Int64 | Jersey number. |
| `position` | String | Player position. |
| `birth_date` | String | Player birth date. |
| `starting` | Int64 | Whether the player started the game. |
| `status` | String | Status string (e.g. captain markers). |

```python
load_pwhl_game_rosters(seasons=2024)
```

## load_pwhl_shifts

Release: [pwhl_shifts](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_shifts) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_shifts/shifts_{season}.parquet`
### Returns {#load_pwhl_shifts-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `jersey_number` | String | Jersey number. |
| `home` | Int64 | Whether the player's team was home. |
| `period` | Int64 | Period number. |
| `start_time` | String | Shift start time (MM:SS countdown clock). |
| `end_time` | String | Shift end time (MM:SS countdown clock). |
| `length` | String | Length of the streak in games. |
| `start_s` | Int64 | Shift start in countdown seconds. |
| `end_s` | Int64 | Shift end in countdown seconds. |
| `goal_on_shift` | Int64 | 1 if a goal occurred during this shift, else 0. |
| `penalty_on_shift` | Int64 | 1 if a penalty occurred during this shift, else 0. |

```python
load_pwhl_shifts(seasons=2025)
```

## load_pwhl_goalie_boxscores

Release: [pwhl_goalie_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_goalie_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_goalie_boxscores/goalie_box_{season}.parquet`
### Returns {#load_pwhl_goalie_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `position` | String | Player position. |
| `team_id` | Int64 | Unique team identifier. |
| `game_id` | Int64 | Unique game identifier. |
| `league` | String | League code. |
| `toi` | String | Time on ice. |
| `time_on_ice` | Float64 | Time on ice in minutes, as a decimal. |
| `saves` | Int64 | Saves made. |
| `goals_against` | Int64 | Goals against. |
| `shots_against` | Int64 | Shots faced. |
| `goals` | Int64 | Goals scored. |
| `assists` | Int64 | Assists. |
| `points` | Int64 | Total points (goals + assists). |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `faceoff_attempts` | Int64 | Faceoffs taken. |
| `faceoff_wins` | Int64 | Faceoffs credited to the goalie as won in the game, normally 0. |
| `faceoff_losses` | Int64 | Faceoffs credited to the goalie as lost in the game, normally 0. |
| `faceoff_pct` | Null | Share of faceoffs won (0-1); null without a faceoff. |
| `starting` | Int64 | Whether the player started the game. |

```python
load_pwhl_goalie_boxscores(seasons=2024)
```

## load_pwhl_officials

Release: [pwhl_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_officials) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_officials/officials_{season}.parquet`
### Returns {#load_pwhl_officials-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `role` | String | Grouped official role (Referee/Linesperson). |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `jersey_number` | Int64 | Jersey number. |
| `official_role` | String | Official's specific role. |

```python
load_pwhl_officials(seasons=2024)
```

## load_pwhl_pbp

Release: [pwhl_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_pbp/play_by_play_{season}.parquet`
### Returns {#load_pwhl_pbp-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `event` | String | Event description label. |
| `team_id` | String | Unique team identifier. |
| `period_of_game` | String | Period in which the event occurred. |
| `time_of_period` | String | Elapsed time within the period (MM:SS). |
| `x_coord` | Float64 | Horizontal rink coordinate in feet, -100 to 100, center ice at 0. |
| `y_coord` | Float64 | Vertical rink coordinate in feet, -42.5 to 42.5, center ice at 0. |
| `player_id` | Int64 | Unique player identifier. |
| `player_name_first` | String | Primary player first name. |
| `player_name_last` | String | Primary player last name. |
| `player_position` | String | Primary player position. |
| `goal` | Boolean | Flag for whether the event was a goal. |
| `goalie_id` | Int64 | Goalie identifier on the play. |
| `goalie_first` | String | Goalie first name. |
| `goalie_last` | String | Goalie last name. |
| `home_win` | String | "1" when the home player won the faceoff, "0" when not; null on other events. |
| `player_team_id` | String | Unique team identifier of the primary player. |
| `event_type` | String | Standardized event type code. |
| `shot_quality` | String | Shot quality descriptor. |
| `empty_net` | String | Whether the net was empty. |
| `game_winner` | String | Whether the goal was the game-winning goal. |
| `penalty_shot` | String | Whether the goal came on a penalty shot. |
| `insurance` | String | Whether the goal was an insurance goal. |
| `short_handed` | String | Whether the event occurred while short-handed. |
| `power_play` | String | Whether the event occurred on a power play. |
| `player_two_id` | Int64 | Second player's unique identifier. |
| `player_two_name_first` | String | Second player first name. |
| `player_two_name_last` | String | Second player last name. |
| `player_two_position` | String | Second player position. |
| `player_three_id` | Int64 | Third player's unique identifier. |
| `player_three_name_first` | String | Third player first name. |
| `player_three_name_last` | String | Third player last name. |
| `player_three_position` | String | Third player position. |
| `plus_player_one_id` | Int64 | On-ice plus player one unique identifier. |
| `plus_player_one_first` | String | On-ice plus player one first name. |
| `plus_player_one_last` | String | On-ice plus player one last name. |
| `plus_player_one_position` | String | On-ice plus player one position. |
| `plus_player_two_id` | Int64 | On-ice plus player two unique identifier. |
| `plus_player_two_first` | String | On-ice plus player two first name. |
| `plus_player_two_last` | String | On-ice plus player two last name. |
| `plus_player_two_position` | String | On-ice plus player two position. |
| `plus_player_three_id` | Int64 | On-ice plus player three unique identifier. |
| `plus_player_three_first` | String | On-ice plus player three first name. |
| `plus_player_three_last` | String | On-ice plus player three last name. |
| `plus_player_three_position` | String | On-ice plus player three position. |
| `plus_player_four_id` | Int64 | On-ice plus player four unique identifier. |
| `plus_player_four_first` | String | On-ice plus player four first name. |
| `plus_player_four_last` | String | On-ice plus player four last name. |
| `plus_player_four_position` | String | On-ice plus player four position. |
| `plus_player_five_id` | Int64 | On-ice plus player five unique identifier. |
| `plus_player_five_first` | String | On-ice plus player five first name. |
| `plus_player_five_last` | String | On-ice plus player five last name. |
| `plus_player_five_position` | String | On-ice plus player five position. |
| `minus_player_one_id` | Int64 | On-ice minus player one unique identifier. |
| `minus_player_one_first` | String | On-ice minus player one first name. |
| `minus_player_one_last` | String | On-ice minus player one last name. |
| `minus_player_one_position` | String | On-ice minus player one position. |
| `minus_player_two_id` | Int64 | On-ice minus player two unique identifier. |
| `minus_player_two_first` | String | On-ice minus player two first name. |
| `minus_player_two_last` | String | On-ice minus player two last name. |
| `minus_player_two_position` | String | On-ice minus player two position. |
| `minus_player_three_id` | Int64 | On-ice minus player three unique identifier. |
| `minus_player_three_first` | String | On-ice minus player three first name. |
| `minus_player_three_last` | String | On-ice minus player three last name. |
| `minus_player_three_position` | String | On-ice minus player three position. |
| `minus_player_four_id` | Int64 | On-ice minus player four unique identifier. |
| `minus_player_four_first` | String | On-ice minus player four first name. |
| `minus_player_four_last` | String | On-ice minus player four last name. |
| `minus_player_four_position` | String | On-ice minus player four position. |
| `minus_player_five_id` | Int64 | On-ice minus player five unique identifier. |
| `minus_player_five_first` | String | On-ice minus player five first name. |
| `minus_player_five_last` | String | On-ice minus player five last name. |
| `minus_player_five_position` | String | On-ice minus player five position. |
| `penalty_length` | String | Penalty length in minutes. |
| `game_date` | String | Game date. |
| `game_season` | Int64 | Calendar year of game_date, not the season's end year (a game on 2024-12-01 gives 2024); game_season_id identifies the season itself. |
| `game_season_id` | String | HockeyTech season identifier. |
| `home_team` | String | Home team name. |
| `home_team_id` | String | Home team identifier. |
| `away_team` | String | Away team name. |
| `away_team_id` | String | Away team identifier. |
| `x_coord_original` | Int64 | Horizontal coordinate in the feed's own units, 0 to 600. |
| `y_coord_original` | Int64 | Vertical coordinate in the feed's own units, 0 to 300, measured from the top. |
| `x_coord_neutral` | Int64 | Horizontal coordinate in the feed's own units, moved so center ice is 0. |
| `y_coord_neutral` | Int64 | Vertical coordinate in the feed's own units, moved so center ice is 0. |
| `x_coord_fixed` | Float64 | Fixed-orientation x-coordinate. |
| `y_coord_fixed` | Float64 | Fixed-orientation y-coordinate. |
| `x_coord_right` | Float64 | Right-orientation x-coordinate. |
| `y_coord_right` | Float64 | Right-orientation y-coordinate. |
| `x_coord_vertical` | Float64 | Vertical-orientation x-coordinate. |
| `y_coord_vertical` | Float64 | Vertical-orientation y-coordinate. |
| `minute_start` | Int64 | Minute mark of the period when the event started. |
| `second_start` | Int64 | Second mark of the period when the event started. |
| `clock` | String | Game clock time remaining (MM:SS). |
| `sec_from_start` | Int64 | Seconds elapsed since the start of the game. |
| `shot_distance` | Float64 | Distance of the shot from the net. |
| `shot_angle` | Float64 | Angle of the shot relative to the net. |
| `scoring_chance` | Boolean | TRUE when event is a shot-type within 25 ft of the net. |
| `on_ice_home` | String | Comma-joined sorted player_ids on ice for the home team. |
| `on_ice_away` | String | Comma-joined sorted player_ids on ice for the away team. |
| `skaters_home` | Int64 | Number of home skaters on the ice for the event, derived from HockeyTech shift data. |
| `skaters_away` | Int64 | Number of away skaters on the ice for the event, derived from HockeyTech shift data. |
| `strength_state` | String | Skater-strength state formatted home-first as skaters_home v skaters_away (5v4 = home has the extra skater), derived from shift data. |
| `strength_state_valid` | Boolean | True when both shift-derived skater counts are between 3 and 6 inclusive; false when a count falls outside that range; null when a count is unavailable. |
| `goalie_out_id` | Int64 | Identifier of the goalie leaving the ice on a goalie change; the goalie coming in is `goalie_id`. |
| `goalie_out_first` | String | First name of the goalie leaving the ice on a goalie change. |
| `goalie_out_last` | String | Last name of the goalie leaving the ice on a goalie change. |
| `home_win_prob` | Float64 | Home team's win probability (0 to 1) after the play, from the bundled in-game model. Every game starts at the same home-ice number, whoever plays. A shootout row counts as tied overtime, so a shootout game doesn't end at 0 or 1. |
| `away_win_prob` | Float64 | Away team's win probability (0 to 1) after the play; 1 minus home_win_prob. |

```python
load_pwhl_pbp(seasons=2024)
```

## load_pwhl_xg_pbp

Release: [pwhl_xg_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_xg_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_xg_pbp/pwhl_xg_pbp_{season}.parquet`
### Returns {#load_pwhl_xg_pbp-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int32 | Unique game identifier. |
| `game_season` | Int32 | Season (concluding year, YYYY). |
| `game_date` | String | Game date. |
| `team_id` | Int32 | Unique team identifier. |
| `player_id` | Int32 | Unique player identifier. |
| `goalie_id` | Int32 | Goalie identifier on the play. |
| `period_of_game` | String | Period in which the event occurred. |
| `sec_from_start` | Int32 | Seconds elapsed since the start of the game. |
| `clock` | String | Game clock time remaining (MM:SS). |
| `x_coord` | Float64 | Horizontal rink coordinate in feet, -100 to 100, center ice at 0. |
| `y_coord` | Float64 | Vertical rink coordinate in feet, -42.5 to 42.5, center ice at 0. |
| `shot_distance` | Float64 | Distance of the shot from the net. |
| `shot_angle` | Float64 | Angle of the shot relative to the net. |
| `event_type` | String | Standardized event type code. |
| `shot_quality` | String | Shot quality descriptor. |
| `power_play` | Int32 | Whether the event occurred on a power play. |
| `short_handed` | String | Whether the event occurred while short-handed. |
| `empty_net` | String | Whether the net was empty. |
| `penalty_shot` | String | Whether the goal came on a penalty shot. |
| `goal` | Boolean | Flag for whether the event was a goal. |
| `xg` | Float64 | Expected goals value for the shot event. |

```python
load_pwhl_xg_pbp(seasons=2025)
```

## load_pwhl_penalty_summary

Release: [pwhl_penalty_summary](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_penalty_summary) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_penalty_summary/penalty_summary_{season}.parquet`
### Returns {#load_pwhl_penalty_summary-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `period_id` | Int64 | Period identifier. |
| `period` | String | Period number. |
| `time` | String | Game clock at infraction (MM:SS). |
| `team_id` | Int64 | Unique team identifier. |
| `team` | String | Team name. |
| `team_abbr` | String | Team abbreviation. |
| `game_penalty_id` | Int64 | Penalty identifier within the game. |
| `minutes` | Int64 | Penalty length in minutes. |
| `description` | String | Full text description of the event. |
| `rule_number` | String | Rulebook rule number. |
| `is_power_play` | Int64 | Power-play flag. |
| `is_bench` | Int64 | Bench-minor flag. |
| `taken_by_id` | Int64 | Identifier of the player who took the penalty. |
| `taken_by_first` | String | Offender first name. |
| `taken_by_last` | String | Offender last name. |
| `taken_by_position` | String | Offender position. |
| `served_by_id` | Int64 | Identifier of the player serving the penalty. |
| `served_by_first` | String | First name of the player serving. |
| `served_by_last` | String | Last name of the player serving. |

```python
load_pwhl_penalty_summary(seasons=2024)
```

## load_pwhl_player_boxscores

Release: [pwhl_player_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_player_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_player_boxscores/player_box_{season}.parquet`
### Returns {#load_pwhl_player_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `position` | String | Player position. |
| `team_id` | Int64 | Unique team identifier. |
| `game_id` | Int64 | Unique game identifier. |
| `league` | String | League code. |
| `toi` | String | Time on ice. |
| `time_on_ice` | Float64 | Time on ice in minutes, as a decimal. |
| `goals` | Int64 | Goals scored. |
| `assists` | Int64 | Assists. |
| `points` | Int64 | Total points (goals + assists). |
| `shots` | Int64 | Shots on goal. |
| `hits` | Int64 | Hits. |
| `blocked_shots` | Int64 | Opponents' shot attempts blocked by the player. |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `plus_minus` | Int64 | Plus/minus rating. |
| `faceoff_attempts` | Int64 | Faceoffs taken. |
| `faceoff_wins` | Int64 | Faceoffs the player won in the game. |
| `faceoff_losses` | Int64 | Faceoffs the player lost in the game. |
| `faceoff_pct` | Float64 | Share of faceoffs won (0-1); null without a faceoff. |
| `starting` | Int64 | Whether the player started the game. |
| `player_type` | String | Player type (skater or goalie). |
| `saves` | Int64 | Saves made. |
| `goals_against` | Int64 | Goals against. |
| `shots_against` | Int64 | Shots faced. |

```python
load_pwhl_player_boxscores(seasons=2024)
```

## load_pwhl_rosters

Release: [pwhl_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_rosters/rosters_{season}.parquet`
### Returns {#load_pwhl_rosters-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `team` | String | Team name. |
| `team_abbr` | String | Team abbreviation. |
| `team_side` | String | Home or away indicator. |
| `player_type` | String | Player type (skater or goalie). |
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `jersey_number` | Int64 | Number the player wears. |
| `position` | String | Player position. |
| `birth_date` | String | Player birth date. |
| `season` | Int32 | Season year (echoed from arg). |

```python
load_pwhl_rosters(seasons=2024)
```

## load_pwhl_schedules

Release: [pwhl_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_schedules) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_schedules/pwhl_schedule_{season}.parquet`
### Returns {#load_pwhl_schedules-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int32 | Season year (echoed from arg). |
| `game_date` | String | Game date. |
| `game_status` | String | Game status text. |
| `home_team` | String | Home team name. |
| `home_team_id` | Int64 | Home team identifier. |
| `away_team` | String | Away team name. |
| `away_team_id` | Int64 | Away team identifier. |
| `home_score` | String | Home team final score. |
| `away_score` | String | Away team final score. |
| `winner` | String | Whether this competitor won the game. |
| `venue` | String | Venue where the game was played. |
| `venue_url` | String | Web address of the arena. |
| `game_type` | String | Game type the row belongs to. |
| `game_json` | Boolean | Whether processed game JSON is available. |
| `game_json_url` | String | URL to the processed game JSON. |
| `PBP` | Boolean | Whether play-by-play data is available. |
| `player_box` | Boolean | Whether player box score data is available. |
| `skater_box` | Boolean | Whether skater box data is available. |
| `goalie_box` | Boolean | Whether goalie box data is available. |
| `team_box` | Boolean | Whether team box score data is available. |
| `game_info` | Boolean | CONSTANT true: marks that the source game record carried a game-info block. |
| `game_rosters` | Boolean | Whether game rosters data is available. |
| `scoring_summary` | Boolean | Whether scoring summary data is available. |
| `penalty_summary` | Boolean | Whether penalty summary data is available. |
| `three_stars` | Boolean | CONSTANT true: marks that the source game record carried a three-stars block. |
| `officials` | Boolean | Whether officials data is available. |
| `shots_by_period` | Boolean | Whether shots-by-period data is available. |
| `shootout` | Boolean | True when shootout data is available for the game. |

```python
load_pwhl_schedules(seasons=2024)
```

## load_pwhl_scoring_summary

Release: [pwhl_scoring_summary](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_scoring_summary) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_scoring_summary/scoring_summary_{season}.parquet`
### Returns {#load_pwhl_scoring_summary-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `period_id` | Int64 | Period identifier. |
| `period` | String | Period number. |
| `time` | String | Game clock at infraction (MM:SS). |
| `team_id` | Int64 | Unique team identifier. |
| `team` | String | Team name. |
| `team_abbr` | String | Team abbreviation. |
| `game_goal_id` | Int64 | Goal identifier within the game. |
| `scorer_goal_number` | Int64 | Scorer's season goal number. |
| `scorer_id` | Int64 | Identifier of the goal scorer. |
| `scorer_first` | String | Scorer first name. |
| `scorer_last` | String | Scorer last name. |
| `scorer_position` | String | Playing position of the goal scorer. |
| `assist_1_id` | Int64 | Primary assist player identifier. |
| `assist_1_first` | String | Primary assist first name. |
| `assist_1_last` | String | Primary assist last name. |
| `assist_2_id` | Int64 | Secondary assist player identifier. |
| `assist_2_first` | String | Secondary assist first name. |
| `assist_2_last` | String | Secondary assist last name. |
| `is_power_play` | Int64 | Power-play flag. |
| `is_short_handed` | Int64 | Short-handed flag. |
| `is_empty_net` | Int64 | Empty-net flag. |
| `is_penalty_shot` | Int64 | Penalty-shot flag. |
| `is_insurance` | Int64 | Insurance-goal flag. |
| `is_game_winning` | Int64 | Game-winning-goal flag. |
| `x_location` | Null | Goal x-coordinate on the ice. |
| `y_location` | Null | Goal y-coordinate on the ice. |

```python
load_pwhl_scoring_summary(seasons=2024)
```

## load_pwhl_shootout

Release: [pwhl_shootout](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_shootout) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_shootout/shootout_summary_{season}.parquet`
### Returns {#load_pwhl_shootout-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `round` | Int64 | Shootout round number. |
| `team_side` | String | Home or away indicator. |
| `shooter_id` | Int64 | Shooter player identifier. |
| `shooter_first` | String | Shooter first name. |
| `shooter_last` | String | Shooter last name. |
| `goalie_id` | Int64 | Goalie identifier on the play. |
| `goalie_first` | String | Goalie first name. |
| `goalie_last` | String | Goalie last name. |
| `is_goal` | Int64 | Whether the attempt scored (1/0). |

```python
load_pwhl_shootout(seasons=2026)
```

## load_pwhl_shots_by_period

Release: [pwhl_shots_by_period](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_shots_by_period) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_shots_by_period/shots_by_period_{season}.parquet`
### Returns {#load_pwhl_shots_by_period-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `period_id` | Int64 | Period identifier. |
| `period` | String | Period number. |
| `home_goals` | Int64 | Home goals in the period. |
| `home_shots` | Int64 | Home team shots in the period. |
| `away_goals` | Int64 | Away goals in the period. |
| `away_shots` | Int64 | Away team shots in the period. |

```python
load_pwhl_shots_by_period(seasons=2024)
```

## load_pwhl_skater_boxscores

Release: [pwhl_skater_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_skater_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_skater_boxscores/skater_box_{season}.parquet`
### Returns {#load_pwhl_skater_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `position` | String | Player position. |
| `team_id` | Int64 | Unique team identifier. |
| `game_id` | Int64 | Unique game identifier. |
| `league` | String | League code. |
| `toi` | String | Time on ice. |
| `time_on_ice` | Float64 | Time on ice in minutes, as a decimal. |
| `goals` | Int64 | Goals scored. |
| `assists` | Int64 | Assists. |
| `points` | Int64 | Total points (goals + assists). |
| `shots` | Int64 | Shots on goal. |
| `hits` | Int64 | Hits. |
| `blocked_shots` | Int64 | Opponents' shot attempts blocked by the player. |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `plus_minus` | Int64 | Plus/minus rating. |
| `faceoff_attempts` | Int64 | Faceoffs taken. |
| `faceoff_wins` | Int64 | Faceoffs the player won in the game. |
| `faceoff_losses` | Int64 | Faceoffs the player lost in the game. |
| `faceoff_pct` | Float64 | Share of faceoffs won (0-1); null without a faceoff. |
| `starting` | Int64 | Whether the player started the game. |

```python
load_pwhl_skater_boxscores(seasons=2024)
```

## load_pwhl_team_boxscores

Release: [pwhl_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_team_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_team_boxscores/team_box_{season}.parquet`
### Returns {#load_pwhl_team_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `team` | String | Team name. |
| `team_abbr` | String | Team abbreviation. |
| `team_side` | String | Home or away indicator. |
| `shots` | Int64 | Shots on goal. |
| `goals` | Int64 | Goals scored. |
| `hits` | Int64 | Hits. |
| `pp_goals` | Int64 | Power-play goals. |
| `pp_opportunities` | Int64 | Power-play opportunities. |
| `goal_count` | Int64 | Goals scored by the team. |
| `assist_count` | Int64 | Assists credited to the team. |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `infraction_count` | Int64 | Penalties called on the team. |
| `faceoff_attempts` | Int64 | Faceoffs taken. |
| `faceoff_wins` | Int64 | Faceoffs the team won in the game. |
| `faceoff_win_pct` | Float64 | Percentage of faceoffs won, on a 0-100 scale. |
| `season_wins` | Int64 | Season wins entering/after the game. |
| `season_losses` | Int64 | Season losses entering/after the game. |
| `season_ot_wins` | Int64 | Season overtime wins. |
| `season_ot_losses` | Int64 | Season overtime losses. |
| `season_so_losses` | Int64 | Season shootout losses. |
| `season_record` | String | Season record after this game. |

```python
load_pwhl_team_boxscores(seasons=2024)
```

## load_pwhl_three_stars

Release: [pwhl_three_stars](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_three_stars) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_three_stars/three_stars_{season}.parquet`
### Returns {#load_pwhl_three_stars-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `star` | Int64 | Star ranking (1, 2, or 3). |
| `team_id` | Int64 | Unique team identifier. |
| `team` | String | Team name. |
| `team_abbr` | String | Team abbreviation. |
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `jersey_number` | Int64 | Jersey number. |
| `position` | String | Player position. |
| `is_goalie` | Int64 | Goalie flag. |
| `is_home` | Int64 | Home-team flag. |
| `goals` | Int64 | Goals scored. |
| `assists` | Int64 | Assists. |
| `points` | Int64 | Total points (goals + assists). |
| `shots` | Int64 | Shots on goal. |
| `saves` | Int64 | Saves made. |
| `shots_against` | Int64 | Shots faced. |
| `goals_against` | Int64 | Goals against. |
| `time_on_ice` | String | Time on ice in seconds. |

```python
load_pwhl_three_stars(seasons=2024)
```

## load_pwhl_team_ratings

Release: [pwhl_team_ratings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_team_ratings) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_team_ratings/pwhl_team_ratings_{season}.parquet`

:::caution[Coverage]
One row per team and game date: opponent-adjusted expected goals and goals for and against, from the games played before that day, with ranks. Filter to one as_of_date for a table of the league. A season's first game date has no rows. Built by fastRhockey-pwhl-data from the league's play-by-play. season is the END year, 2024 on.
:::

### Returns {#load_pwhl_team_ratings-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2027 for 2026-27). |
| `as_of_date` | Date | Date the rating is for (Date): it uses only games played before that day. |
| `team` | String | Team's city, as the published PWHL files name it (e.g. 'Boston'). |
| `adj_xgf` | Float64 | Opponent-adjusted, shrunk even-strength expected-goals-for rate of the team. It is the primary offensive rating, where higher is better. |
| `adj_xga` | Float64 | Opponent-adjusted, shrunk even-strength expected-goals-against rate of the team. It is the primary defensive rating, where lower is better. |
| `adj_xg_net` | Float64 | Net opponent-adjusted, shrunk even-strength expected-goals rating of the team, combining the for and against xG rates. Higher is better. |
| `adj_gf` | Float64 | Opponent-adjusted, shrunk even-strength rate of actual goals scored. It is computed alongside the xG rating as a realized-goal sanity check. |
| `adj_ga` | Float64 | Opponent-adjusted, shrunk even-strength rate of actual goals allowed. It is computed alongside the xG rating as a realized-goal sanity check, where lower is better. |
| `games` | Int64 | Regular-season games of the team behind the rating. |
| `off_rank` | Int64 | Ordinal rank of the team's adj_xgf among the rated teams, where 1 is the highest adjusted xG-for rate. Ties get distinct ranks. |
| `def_rank` | Int64 | Ordinal rank of the team's adj_xga among the rated teams, where 1 is the lowest adjusted xG-against rate. Ties get distinct ranks. |
| `net_rank` | Int64 | Ordinal rank of the team's adj_xg_net among the rated teams, where 1 is the best net xG rating. Ties get distinct ranks. |
| `net_z` | Float64 | Z-score of the team's adj_xg_net relative to the mean and standard deviation across the rated teams. It is 0.0 when that spread is zero or undefined. |

```python
load_pwhl_team_ratings(seasons=2026)
```

## load_pwhl_game_predictions

Release: [pwhl_game_predictions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_game_predictions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_game_predictions/pwhl_game_predictions_{season}.parquet`

:::caution[Coverage]
One row per game already played: its pregame expected goals, win and regulation-tie probabilities from the two teams' ratings on that day. The first game date of a season has no rows, and a team's first game is null. load_pwhl_upcoming_predictions has the games still to come. Built by fastRhockey-pwhl-data from the league's play-by-play. season is the END year, 2024 on.
:::

### Returns {#load_pwhl_game_predictions-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2027 for 2026-27). |
| `game_id` | Int64 | PWHL game id (Int64), the one pwhl_schedule and the published PWHL files use. |
| `game_date` | Date | Date of the game (Date). |
| `as_of_date` | Date | Date the prediction is made for (Date): it uses only games played before that day. |
| `home_team` | String | Home team's city, as the ratings name it (e.g. 'Boston'). |
| `away_team` | String | Away team's city, as the ratings name it (e.g. 'Montreal'). |
| `neutral_site` | Boolean | Whether the game is forecast without a home edge. The league does not mark neutral-site games, so it is False on every row. |
| `exp_margin` | Float64 | Expected home margin in goals from the two teams' ratings. Null, like every forecast column, when a team had no game yet that season. |
| `home_win_prob` | Float64 | Probability the home team wins, overtime and shootout included. |
| `exp_total` | Float64 | Expected total goals in the final score. |
| `market_edge` | Float64 | exp_margin less the closing puck line. Always null: no PWHL line is attached. |
| `home_reg_win_prob` | Float64 | Probability the home team leads after 60 minutes. |
| `reg_tie_prob` | Float64 | Probability the game is tied after 60 minutes. |
| `away_reg_win_prob` | Float64 | Probability the away team leads after 60 minutes. |
| `exp_home_reg_goals` | Float64 | Expected home goals in the first 60 minutes. |
| `exp_away_reg_goals` | Float64 | Expected away goals in the first 60 minutes. |

```python
load_pwhl_game_predictions(seasons=2026)
```

## load_pwhl_upcoming_predictions

Release: [pwhl_upcoming_predictions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_upcoming_predictions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_upcoming_predictions/pwhl_upcoming_predictions_{season}.parquet`

:::caution[Coverage]
One row per game of the season still to be played: expected goals, win and regulation-tie probabilities from the two teams' ratings on as_of_date, the day the file was built. Rebuilt after each daily PWHL build; a game leaves the table once it is played and is then in load_pwhl_game_predictions, except the games of the season's first game date, which that table leaves out. Not a full schedule: a postponed game is missing until it has a new date. When the season is over the file has no rows. The forecasts are not kept, so yesterday's are gone. season is the END year, 2027 on. Built by fastRhockey-pwhl-data with pwhl_upcoming_predictions.
:::

### Returns {#load_pwhl_upcoming_predictions-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2027 for 2026-27). |
| `game_id` | Int64 | PWHL game id (Int64), the one pwhl_schedule and the published PWHL files use. |
| `game_date` | Date | Date of the game (Date). |
| `as_of_date` | Date | Day the forecast is made (Date): it uses only games played before that day. |
| `home_team` | String | Home team's city, as the ratings name it (e.g. 'Boston'). |
| `away_team` | String | Away team's city, as the ratings name it (e.g. 'Montreal'). |
| `neutral_site` | Boolean | Whether the game is forecast without a home edge. The league does not mark neutral-site games, so it is False on every row. |
| `exp_margin` | Float64 | Expected home margin in goals from the two teams' ratings. Null, like every forecast column, when a team has no game yet this season. |
| `home_win_prob` | Float64 | Probability the home team wins, overtime and shootout included. |
| `exp_total` | Float64 | Expected total goals in the final score. |
| `market_edge` | Float64 | exp_margin less the closing puck line. Always null: no PWHL line is attached. |
| `home_reg_win_prob` | Float64 | Probability the home team leads after 60 minutes. |
| `reg_tie_prob` | Float64 | Probability the game is tied after 60 minutes. |
| `away_reg_win_prob` | Float64 | Probability the away team leads after 60 minutes. |
| `exp_home_reg_goals` | Float64 | Expected home goals in the first 60 minutes. |
| `exp_away_reg_goals` | Float64 | Expected away goals in the first 60 minutes. |

```python
load_pwhl_upcoming_predictions(seasons=2027)
```

## load_pwhl_transactions

Release: [pwhl_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_transactions/transactions_{season}.parquet`

:::caution[Coverage]
Signings, trades and expansion picks as thepwhl.com lists them, one row per player or asset. The league removed the 2024-25 signings, so 2025 has one trade table only. Built by fastRhockey-pwhl-data.
:::

### Returns {#load_pwhl_transactions-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season (Int32), keyed by its END year (2027 for 2026-27). |
| `date` | Date | Day of the move (Date); null where the league gives none. |
| `type` | String | Kind of move: signing, trade, expansion_signing or expansion_draft. |
| `team_id` | Int64 | PWHL team id of the team that signed, picked or received (Int64). |
| `team` | String | That team's full name. |
| `team_abbr` | String | That team's code. |
| `player_id` | Int64 | PWHL player id (Int64), matched by name; null where no player matched. |
| `player` | String | Player's name; null where the cell is a draft pick, joins a player and a pick, or names a player the builder could not match (see asset). |
| `position` | String | Position as the league lists it; null on most trades and on signings listed without one. |
| `asset` | String | What a trade moved, as printed: a player, signing rights or a pick. Null outside trades. |
| `previous_team` | String | Team the player came from, where the league says. |
| `contract_type` | String | Contract as the league words it ("One-Year Standard Player Agreement", "10-Day Contract"). |
| `trade_number` | Int32 | Number of the trade within the season; the rows of one trade share it. Null outside trades. |
| `url` | String | Path on thepwhl.com of the announcement; null where there is none. |

```python
load_pwhl_transactions(seasons=2026)
```

## load_pwhl_injured_reserve

Release: [pwhl_injured_reserve](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_injured_reserve) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/pwhl_injured_reserve/injured_reserve_{season}.parquet`

:::caution[Coverage]
One row per stint on long-term injured reserve, read from the clubs' announcements. A null activated_date means that no announcement mentions her return, not that she is still out. The PWHL publishes no game-day injury report. Built by fastRhockey-pwhl-data.
:::

### Returns {#load_pwhl_injured_reserve-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season (Int32), keyed by its END year (2027 for 2026-27). |
| `player_id` | Int64 | PWHL player id (Int64), matched by name; null where no player matched. |
| `player` | String | Player's name as the club announced it. |
| `team_id` | Int64 | PWHL team id of her team (Int64). |
| `team` | String | Her team's full name. |
| `team_abbr` | String | Her team's code. |
| `placed_date` | Date | Day the club announced the move to injured reserve (Date). |
| `retroactive_to` | Date | Day the move counts from, where the announcement gives one (Date). |
| `activated_date` | Date | Day the club announced her return (Date); null where no announcement does. |
| `injury` | String | The injury as announced ("upper-body injury"); null where the club does not say. |
| `placed_url` | String | Address of the announcement of the move. |
| `activated_url` | String | Address of the announcement of her return. |

```python
load_pwhl_injured_reserve(seasons=2026)
```
