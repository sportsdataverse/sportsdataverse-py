---
title: "NBA dataset loaders — Stats: game–leverage"
sidebar_label: "Stats: game–leverage"
sidebar_position: 6
description: "NBA dataset loaders — Stats: game–leverage — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Stats: game–leverage

## load_nba_stats_game_report_moments

Release: [nba_stats_game_report_moments](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_report_moments) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_report_moments/game_report_moments_{season + 1}.parquet`

:::caution[Coverage]
One row per defining moment (five per game, four on a few) in nba.com's Inside the Game postgame report (www.nba.com/inside-the-game/blueprint/{game_id}), parsed by sdv-py's parse_nba_game_report and published by hoopR-nba-stats-data stage 29. Reports exist from 2026-27 only, so the one asset is season 2027 (seasons=2026); every finished game is covered, preseason and the NBA Cup final included. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_game_report_moments-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | stats.nba.com game id as the zero-padded 10-character String ("0022600001"); the reports cover preseason (001...), regular-season (002...) and NBA Cup final (006...) games. |
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `rank` | Int64 | Order of the moment in the report, 1-5 (four moments on 12 of 411 2026-27 games). |
| `guid` | String | nba.com's video id (UUID) of the moment's clip; unique per row. |
| `title` | String | Headline of the moment ("Saddiq Bey Finds the Mark from Three"). |
| `summary` | String | nba.com's generated one-sentence write-up of the play. |
| `category` | String | nba.com's label for the moment: Scoring (1,878 of 2,043 in 2026-27), Highlight, Momentum, Clutch, Defense, Creation or Milestone. |
| `event_num` | Int64 | stats.nba.com play-by-play event number of the moment's play within the game. |
| `player_id` | Int64 | stats.nba.com person id of the moment's player (Int64). |
| `play_list_url` | String | HLS (.m3u8) master playlist URL of the clip on videos.nba.com. |
| `large_url` | String | MP4 URL of the clip's large rendition (1280x720). |
| `large_hls` | String | HLS (.m3u8) URL of the clip's large rendition (3500 kbps, 1280x720). |
| `large_thumbnail` | String | Thumbnail image (JPG) URL of the clip's large rendition. |
| `large_duration` | Int64 | Clip length in milliseconds (4,266-31,166 in 2026-27); the same value in all three renditions. |
| `medium_url` | String | MP4 URL of the clip's medium rendition (960x540). |
| `medium_hls` | String | HLS URL of the clip's medium rendition; an empty string on every 2026-27 row. |
| `medium_thumbnail` | String | Thumbnail image (JPG) URL of the clip's medium rendition. |
| `medium_duration` | Int64 | Clip length in milliseconds (4,266-31,166 in 2026-27); the same value in all three renditions. |
| `small_url` | String | MP4 URL of the clip's small rendition (320x180). |
| `small_hls` | String | HLS URL of the clip's small rendition; an empty string on every 2026-27 row. |
| `small_thumbnail` | String | Thumbnail image (JPG) URL of the clip's small rendition. |
| `small_duration` | Int64 | Clip length in milliseconds (4,266-31,166 in 2026-27); the same value in all three renditions. |

```python
load_nba_stats_game_report_moments(seasons=2026)
```

## load_nba_stats_game_report_shots

Release: [nba_stats_game_report_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_report_shots) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_report_shots/game_report_shots_{season + 1}.parquet`

:::caution[Coverage]
One row per shot in nba.com's Inside the Game postgame report (its shot_difficulty module: every field-goal attempt, no qualifier), with the closest defender, tracking attributes and nba.com's expected FG%, parsed by sdv-py's parse_nba_game_report and published by hoopR-nba-stats-data stage 27. Reports exist from 2026-27 only (one asset, season 2027, seasons=2026), preseason and the NBA Cup final included; preseason games against non-NBA clubs carry non-NBA team and person ids (team 50015 = London Lions). Ten shots appear twice as identical rows in 2026-27. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_game_report_shots-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | stats.nba.com game id as the zero-padded 10-character String ("0022600001"); the reports cover preseason (001...), regular-season (002...) and NBA Cup final (006...) games. |
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `period` | Int64 | Period of the shot (1-4; 5 and up are overtimes). |
| `game_clock` | String | Game clock (time left in the period) at the shot, "M:SS". |
| `shot_clock` | Float64 | Shot clock at the shot, in seconds (0-24). |
| `shot_type` | String | Point value of the attempt: 2pt or 3pt. |
| `home_score` | Int64 | Home team's score after the shot (a made shot is counted). |
| `away_score` | Int64 | Away team's score after the shot (a made shot is counted). |
| `shot_made` | Boolean | True when the shot went in; equals shot_result == MADE on every row. |
| `featured` | Boolean | nba.com's featured flag on the shot; true on every 2026-27 row. |
| `shooter_player_id` | Int64 | stats.nba.com person id of the shooter (Int64); non-NBA ids appear for non-NBA clubs' players in preseason. |
| `shooter_first_name` | String | Shooter's first name. |
| `shooter_last_name` | String | Shooter's last name. |
| `shooter_name_i` | String | Shooter's first initial and last name ("S. Gilgeous-Alexander"). |
| `shooter_team_id` | Int64 | stats.nba.com team id of the shooter's team (Int64; 50015 = London Lions in a 2026 preseason game). |
| `shooter_team_city` | String | City or region of the shooter's team ("Oklahoma City", "LA"). |
| `shooter_team_name` | String | Nickname of the shooter's team ("Thunder"). |
| `shooter_team_abbreviation` | String | Three-letter abbreviation of the shooter's team ("OKC"). |
| `defender_player_id` | Int64 | stats.nba.com person id of the closest defender at the release (Int64); always on the other team. |
| `defender_first_name` | String | Closest defender's first name. |
| `defender_last_name` | String | Closest defender's last name. |
| `defender_name_i` | String | Closest defender's first initial and last name. |
| `defender_team_id` | Int64 | stats.nba.com team id of the closest defender's team (Int64). |
| `defender_team_city` | String | City or region of the closest defender's team. |
| `defender_team_name` | String | Nickname of the closest defender's team. |
| `defender_team_abbreviation` | String | Three-letter abbreviation of the closest defender's team. |
| `contest_distance` | Float64 | nba.com's attributes.contestDistance, passed through: distance from the closest defender to the shooter at the release; unit not published (median 34.9, max 749.5 in 2026-27). |
| `contest_height` | Float64 | nba.com's attributes.contestHeight, passed through: height of the closest defender's contest at the release; unit not published (median 92.1, -1.1 to 131.5 in 2026-27). |
| `shot_vertical` | Float64 | nba.com's attributes.shotVertical, passed through: the shooter's vertical rise on the shot; unit not published (0-40.9 in 2026-27, 0 on 1,249 shots). |
| `shooter_speed` | Float64 | nba.com's attributes.shooterSpeed, passed through: the shooter's speed going into the shot; unit not published (median 2.8, max 23.8 in 2026-27). |
| `shot_distance` | Float64 | nba.com's attributes.shotDistance, passed through: tracked distance of the shot from the basket (0-89.5 in 2026-27, consistent with feet). It does not always agree with shot_type (88 threes under 22 and 182 twos over 24 in 2026-27). |
| `release_time` | Float64 | nba.com's attributes.releaseTime, passed through (0-1.0 in 2026-27, consistent with seconds); 0 on 42% of 2026-27 shots. |
| `shot_result` | String | Outcome of the shot as nba.com ships it: MADE or MISS. |
| `exp_fg_pct` | Float64 | nba.com's expected field-goal percentage for the shot (0-1), from its shot quality model; compare with shot_made. |
| `ngss_event_id` | Int64 | nba.com tracking (NGSS) event id of the shot within the game; 11 (game_id, ngss_event_id) pairs repeat in 2026-27, 10 of them identical duplicate rows. |
| `x` | Float64 | Court x of the shot as the report ships it, in the report's own units (-250 to 250 in 2026-27). |
| `y` | Float64 | Court y of the shot as the report ships it, in the report's own units (-52 to 759 in 2026-27). |

```python
load_nba_stats_game_report_shots(seasons=2026)
```

## load_nba_stats_game_report_spotlights

Release: [nba_stats_game_report_spotlights](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_report_spotlights) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_report_spotlights/game_report_spotlights_{season + 1}.parquet`

:::caution[Coverage]
One row per game x spotlight module (gravity, leverage, defensive) x side in nba.com's Inside the Game postgame report: one spotlighted player per team per module, with only that module's columns filled. Parsed by sdv-py's parse_nba_game_report and published by hoopR-nba-stats-data stage 28; reports exist from 2026-27 only (one asset, season 2027, seasons=2026), preseason and the NBA Cup final included. 38 of 416 2026-27 games (preseason and regular season, plus the NBA Cup final) have no gravity rows. leverage_overall is on two scales: most rows are a tenth of the figure the write-up quotes, but 39 rows from 20 early-preseason games already carry the quoted figure (up to 6.78), and 40 other early-preseason leverage rows have no write-up to compare. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_game_report_spotlights-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | stats.nba.com game id as the zero-padded 10-character String ("0022600001"); the reports cover preseason (001...), regular-season (002...) and NBA Cup final (006...) games. |
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `module` | String | Spotlight module of the row: gravity, leverage or defensive. Only that module's columns are filled; the others are null. |
| `side` | String | Side of the game of the spotlighted player's team: home or away. |
| `team_id` | Int64 | stats.nba.com team id of the spotlighted player's team (Int64; the defender's team on defensive rows; 50015 = London Lions in a 2026 preseason game). |
| `player_id` | Int64 | stats.nba.com person id of the spotlighted player (Int64); the defender on defensive rows. |
| `player_first_name` | String | Spotlighted player's first name. |
| `player_last_name` | String | Spotlighted player's last name. |
| `player_jersey` | String | Spotlighted player's jersey number as text; null on every defensive row and on 40 leverage rows. |
| `player_position` | String | Spotlighted player's listed position ("PG", "F-C"); null on every defensive row and on some gravity and leverage rows. |
| `summary` | String | nba.com's generated write-up of the spotlight; null on 40 leverage rows in 2026-27. |
| `gravity_overall` | Float64 | Gravity rows: the player's average Gravity in the game, the defensive attention drawn beyond what nba.com's model expects (it matches the write-up's figure to one decimal on 752 of 756 2026-27 rows). |
| `gravity_on_ball_perimeter` | Float64 | Gravity rows: Gravity drawn with the ball on the perimeter (more than 20 feet out, per sdv-py's game-report docs); can be negative. |
| `gravity_off_ball_perimeter` | Float64 | Gravity rows: Gravity drawn without the ball on the perimeter (more than 20 feet out). |
| `gravity_on_ball_interior` | Float64 | Gravity rows: Gravity drawn with the ball in the interior (inside 20 feet); can be negative. |
| `gravity_off_ball_interior` | Float64 | Gravity rows: Gravity drawn without the ball in the interior (inside 20 feet); can be negative. |
| `gravity_frames_total` | Int64 | Gravity rows: tracking frames behind the player's gravity heat maps. |
| `gravity_frames_on_ball` | Int64 | Gravity rows: of gravity_frames_total, the frames with the player holding the ball. |
| `gravity_heat_maps` | String | Gravity rows: the report's heat maps as a JSON string (grid, shape, extent, vmax and encoding per map) as the page ships them. |
| `leverage_overall` | Float64 | Leverage rows: the player's Total Leverage in the game (nba.com's model, unpublished formula). Most rows are a tenth of the figure the write-up quotes; 39 early-preseason rows are already on the quoted scale (up to 6.78). |
| `leverage_shooting` | Float64 | Leverage rows: leverage credited to shooting. The five components need not sum to leverage_overall. |
| `leverage_creation` | Float64 | Leverage rows: leverage credited to creation (self-created shots, assists and potential assists). |
| `leverage_on_ball_defense` | Float64 | Leverage rows: leverage credited to on-ball defense; can be negative. |
| `leverage_rebounding` | Float64 | Leverage rows: leverage credited to rebounding (0 or positive in 2026-27). |
| `leverage_turnovers` | Float64 | Leverage rows: leverage credited to turnovers; 0 or negative (turnovers cost value). |
| `matchup_player_id` | Int64 | Defensive rows: stats.nba.com person id of the opponent the spotlighted defender guarded (Int64). |
| `matchup_player_first_name` | String | Defensive rows: guarded opponent's first name. |
| `matchup_player_last_name` | String | Defensive rows: guarded opponent's last name. |
| `matchup_team_id` | Int64 | Defensive rows: stats.nba.com team id of the guarded opponent's team (Int64); always the other team. |
| `matchup_time` | String | Defensive rows: tracked time the defender spent on that opponent, "M:SS". |
| `total_defense_time` | String | Defensive rows: the defender's total tracked defensive time in the game, "M:SS". |
| `matchup_player_points` | Int64 | Defensive rows: points the guarded opponent scored on field goals in the matchup. |
| `matchup_team_points` | Int64 | Defensive rows: points the opponent's team scored on field goals while the defender guarded that player. |
| `matchup_fgm` | Int64 | Defensive rows: guarded opponent's field goals made in the matchup. |
| `matchup_fga` | Int64 | Defensive rows: guarded opponent's field-goal attempts in the matchup (3 or more on every 2026-27 row). |
| `matchup_fg_pct` | Float64 | Defensive rows: matchup_fgm / matchup_fga as a decimal (0-1). |
| `matchup_fg3m` | Int64 | Defensive rows: guarded opponent's three-pointers made in the matchup. |
| `matchup_fg3a` | Int64 | Defensive rows: guarded opponent's three-point attempts in the matchup. |
| `matchup_fg3_pct` | Float64 | Defensive rows: matchup_fg3m / matchup_fg3a as a decimal (0-1). |
| `matchup_assists` | Int64 | Defensive rows: guarded opponent's assists in the matchup. |

```python
load_nba_stats_game_report_spotlights(seasons=2026)
```

## load_nba_stats_handle_scores

Release: [nba_stats_handle_scores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_handle_scores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_handle_scores/handle_scores_{season + 1}.parquet`

:::caution[Coverage]
One row per handle (a ball handler's possession segment) that stats.nba.com's handlescore endpoint serves, behind nba.com's Inside the Game handle score page; only handles scoring 60 or more are served. Built by hoopR-nba-stats-data stage 25, with the clip's VIDEO_DATA flattened into video_* columns. Assets exist for END years 2026-2027, so seasons 2025-2026 (2025-26 and 2026-27); nba.com serves no earlier season, and a season with no asset is skipped. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_handle_scores-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs (playin / ist if ever captured); the 2026-27 asset holds regular-season rows only so far. |
| `game_id` | String | stats.nba.com game id as the zero-padded 10-character String ("0022600001"); its third character is the season type (2 = regular season). |
| `game_date` | Date | Game date (calendar date, US Eastern), parsed from nba.com's M/D/YYYY string to a Date. |
| `home_team_id` | Int64 | stats.nba.com team id of the home team (Int64). |
| `home_team_city` | String | City or region of the home team. |
| `home_team_name` | String | Nickname of the home team. |
| `home_team_abbreviation` | String | Three-letter abbreviation of the home team ("SAC"). |
| `away_team_id` | Int64 | stats.nba.com team id of the away team (Int64). |
| `away_team_city` | String | City or region of the away team. |
| `away_team_name` | String | Nickname of the away team. |
| `away_team_abbreviation` | String | Three-letter abbreviation of the away team ("DET"). |
| `period` | Int64 | Period of the handle (1-4; 5 and up are overtimes). |
| `possession` | Int64 | nba.com's possession identifier within the game (an id, not a count: 5-1,055 in 2026-27). |
| `start_game_clock` | String | Game clock when the handle starts: "M:SS", or "SS.s" inside the last minute. |
| `end_game_clock` | String | Game clock when the handle ends: "M:SS", or "SS.s" inside the last minute. |
| `player_id` | Int64 | stats.nba.com person id of the ball handler (Int64); joins player_id / person_id in the other nba_stats_* loaders. |
| `player_name` | String | Ball handler's display name. |
| `team_id` | Int64 | stats.nba.com team id of the ball handler's team (Int64); always the home or the away team. |
| `team_city` | String | City or region of the ball handler's team. |
| `team_name` | String | Nickname of the ball handler's team. |
| `team_abbreviation` | String | Three-letter abbreviation of the ball handler's team ("OKC"). |
| `handle_score` | Float64 | nba.com's handle score for the handle (unpublished formula); 60 or more on every row (60.0-80.7 in 2026-27). |
| `dribbles` | Int64 | Dribbles in the handle. |
| `through_legs_count` | Int64 | Between-the-legs dribbles in the handle. |
| `behind_back_count` | Int64 | Behind-the-back dribbles in the handle. |
| `hand_switch_count` | Int64 | Times the ball switched hands during the handle. |
| `total_maneuvers` | Int64 | Dribble moves nba.com counts as maneuvers in the handle; its own count, equal to through-legs + behind-back + spins on 563 of 693 2026-27 rows. |
| `spin_count` | Int64 | Spin moves in the handle. |
| `total_distance` | Float64 | nba.com's TOTAL_DISTANCE, passed through: distance the ball handler traveled during the handle (23.7-187.4 in 2026-27, consistent with feet). |
| `max_speed` | Float64 | nba.com's MAX_SPEED, passed through: the ball handler's top speed in the handle; unit not published (8.2-31.3 in 2026-27, plus one 571.39 tracking outlier). |
| `start_distance_to_basket` | Float64 | Ball handler's distance from the basket when the handle starts (1.2-91.5 in 2026-27, consistent with feet on a 94-ft court). |
| `end_distance_to_basket` | Float64 | Ball handler's distance from the basket when the handle ends (0.25-59.8 in 2026-27, consistent with feet). |
| `net_distance_change` | Float64 | end_distance_to_basket minus start_distance_to_basket (exact on every 2026-27 row); negative = the handler moved toward the basket. |
| `avg_primary_defender_distance` | Float64 | Mean distance of the primary defender during the handle (3.0-20.0 in 2026-27, consistent with feet). |
| `defender_on_ground` | Boolean | True when nba.com flags that a defender ended up on the floor during the handle (16 of 693 in 2026-27). |
| `video_guid` | String | nba.com clip id (UUID) of the handle; unique per row. |
| `video_small_url` | String | MP4 URL of the clip's small rendition (320x180) on videos.nba.com. |
| `video_med_url` | String | MP4 URL of the clip's medium rendition. |
| `video_large_url` | String | MP4 URL of the clip's large rendition. |
| `video_duration` | Int64 | Clip length in milliseconds (7,741-29,763 in 2026-27). |
| `video_small_thumb` | String | Thumbnail image (JPG) URL of the clip's small rendition. |
| `video_med_thumb` | String | Thumbnail image (JPG) URL of the clip's medium rendition. |
| `video_large_thumb` | String | Thumbnail image (JPG) URL of the clip's large rendition. |
| `video_vtt` | String | WebVTT caption file URL of the clip. |
| `video_scc` | String | SCC caption file URL of the clip; an empty string on every 2026-27 row. |
| `video_srt` | String | SRT caption file URL of the clip. |
| `video_small_hls_url` | String | HLS (.m3u8) URL of the clip's small rendition. |
| `video_med_hls_url` | String | HLS (.m3u8) URL of the clip's medium rendition. |
| `video_large_hls_url` | String | HLS (.m3u8) URL of the clip's large rendition. |
| `video_playlist` | String | HLS (.m3u8) master playlist URL of the clip. |

```python
load_nba_stats_handle_scores(seasons=2026)
```

## load_nba_stats_shot_quality

Release: [nba_stats_shot_quality](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_shot_quality) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_shot_quality/shot_quality_{season + 1}.parquet`

:::caution[Coverage]
One row per qualified shooter per season type from stats.nba.com's shotqualityleaders endpoint (nba.com's Inside the Game shot difficulty page), built by hoopR-nba-stats-data stage 21. The endpoint filters to qualified players server-side (134 players in the 2026-27 asset), so a missing player was below the bar, not untracked. Assets exist for END years 2026-2027, so seasons 2025-2026 (2025-26 and 2026-27); nba.com serves no earlier season, and a season with no asset is skipped. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_shot_quality-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs (playin / ist if ever captured); the 2026-27 asset holds regular-season rows only so far. |
| `player_id` | Int64 | stats.nba.com person id of the shooter (Int64); joins player_id / person_id in the other nba_stats_* loaders. |
| `first_name` | String | Player's first name, as the nba.com feed spells it. |
| `last_name` | String | Player's last name, as the nba.com feed spells it. |
| `player_name` | String | Player's display name; first_name + " " + last_name on every row. |
| `jersey_num` | String | Player's jersey number as text. |
| `position` | String | Player's listed position ("G", "F-C"). |
| `team_id` | Int64 | stats.nba.com team id of the player's team (Int64, e.g. 1610612737 = Atlanta Hawks). |
| `team_city` | String | City or region of the player's team. |
| `team_name` | String | Nickname of the player's team. |
| `team_abbreviation` | String | Three-letter abbreviation of the player's team ("ATL"). |
| `avg_shot_quality` | Float64 | Mean shot quality (nba.com's modeled make probability of each shot, 0-1) over the player's field-goal attempts: the expected FG%. |
| `avg_made_shot_quality` | Float64 | Mean shot quality (nba.com's modeled make probability, 0-1) of the player's made field goals. |
| `avg_missed_shot_quality` | Float64 | Mean shot quality (nba.com's modeled make probability, 0-1) of the player's missed field goals. |
| `min_shot_quality_on_make` | Float64 | Lowest shot quality (modeled make probability, 0-1) among the player's made field goals: the hardest make. |
| `avg_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's two-point attempts. |
| `avg_made_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's made two-point field goals. |
| `avg_missed_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's missed two-point field goals. |
| `avg_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's three-point attempts. 0 for a player with no three-point attempts. |
| `avg_made_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's made three-point field goals. |
| `avg_missed_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's missed three-point field goals. |
| `fg2m` | Int64 | Two-point field goals made in the season type. |
| `fg2m_rank` | Int64 | Rank of fg2m among the season type's rows (1 = the most). Correct on the 2026-27 rows, but the producer docs report nba.com filled the 2025-26 playoff rows with the fg2a rank (equal to fg2a_rank); rank fg2m yourself there. |
| `fg2a` | Int64 | Two-point field goals attempted in the season type. |
| `fg2a_rank` | Int64 | Rank of fg2a among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3m` | Int64 | Three-point field goals made in the season type. |
| `fg3m_rank` | Int64 | Rank of fg3m among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3a` | Int64 | Three-point field goals attempted in the season type (0 for a few players). |
| `fg3a_rank` | Int64 | Rank of fg3a among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fgm` | Int64 | Field goals made in the season type (fg2m + fg3m). |
| `fgm_rank` | Int64 | Rank of fgm among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fga` | Int64 | Field goals attempted in the season type (fg2a + fg3a); the endpoint lists only players above a server-side volume bar. |
| `fga_rank` | Int64 | Rank of fga among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct` | Float64 | Field-goal percentage, fgm / fga, as a decimal (0-1). |
| `fg_pct_above_expected` | Float64 | fg_pct minus avg_shot_quality (to within 0.001): positive = the player made more than the shots' difficulty predicts. |
| `fg3_pct` | Float64 | Three-point percentage, fg3m / fg3a, as a decimal (0-1); 0 when fg3a is 0. |
| `fg3_pct_above_expected` | Float64 | fg3_pct minus avg_shot_quality_3pt (to within 0.001): three-point shooting above the threes' expected rate. |
| `avg_defensive_hand_height` | Float64 | nba.com's AVGDEFENSIVEHANDHEIGHT, passed through: mean height of the closest defender's hand at the player's shots; unit not published (75.6-93.1 in 2026-27, consistent with inches). |
| `avg_defender_ball_distance` | Float64 | nba.com's AVGDEFENDERBALLDISTANCE, passed through: mean distance from the closest defender to the ball at the player's shots; unit not published (32.5-67.5 in 2026-27). |
| `avg_shooter_speed` | Float64 | nba.com's AVGSHOOTERSPEED, passed through: the shooter's mean speed at the shot; unit not published (2.8-8.6 in 2026-27). |
| `avg_rotation_degrees` | Float64 | Mean shooter body rotation at the shot, in degrees. 0.0 on every 2025-26 and 2026-27 row: nba.com does not fill it, so avg_rotation_degrees_rank is 1 for everyone. |
| `avg_defender_pressure_score` | Float64 | Mean defender pressure score on the player's attempts, nba.com's own composite (unpublished formula; 0.78-0.87 in 2026-27). |
| `avg_shot_quality_rank` | Int64 | Rank of avg_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_rank` | Int64 | Rank of avg_made_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_rank` | Int64 | Rank of avg_missed_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `min_shot_quality_on_make_rank` | Int64 | Rank of min_shot_quality_on_make among the season type's rows (1 = the lowest value; tied values share a rank), as nba.com ranks it. |
| `avg_shot_quality_2pt_rank` | Int64 | Rank of avg_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_2pt_rank` | Int64 | Rank of avg_made_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_2pt_rank` | Int64 | Rank of avg_missed_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_shot_quality_3pt_rank` | Int64 | Rank of avg_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_3pt_rank` | Int64 | Rank of avg_made_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_3pt_rank` | Int64 | Rank of avg_missed_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_rank` | Int64 | Rank of fg_pct among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_above_expected_rank` | Int64 | Rank of fg_pct_above_expected among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_rank` | Int64 | Rank of fg3_pct among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_above_expected_rank` | Int64 | Rank of fg3_pct_above_expected among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_defensive_hand_height_rank` | Int64 | Rank of avg_defensive_hand_height among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_defender_ball_distance_rank` | Int64 | Rank of avg_defender_ball_distance among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_shooter_speed_rank` | Int64 | Rank of avg_shooter_speed among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_rotation_degrees_rank` | Int64 | Rank of avg_rotation_degrees among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. 1 on every row while avg_rotation_degrees is all 0.0. |
| `avg_defender_pressure_score_rank` | Int64 | Rank of avg_defender_pressure_score among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |

```python
load_nba_stats_shot_quality(seasons=2026)
```

## load_nba_stats_team_strength

Release: [nba_stats_team_strength](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_team_strength) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_team_strength/team_strength_{season + 1}.parquet`

:::caution[Coverage]
One row per (season, team), regular season only: possession-adjusted offensive, defensive and net ratings (a ridge regression with a home-court term), strength of schedule and of victory, pace and the four factors for and against, built by sportsdataverse.nba.nba_team_strength from the NBA Stats possessions and schedules. Every metric carries _rank (1 = best), _pct (percentile) and _n (its sample). season is the END year, so load_nba_stats_team_strength(2025) returns season 2026. The current season is as of the last nightly refresh.
:::

### Returns {#load_nba_stats_team_strength-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its ENDING year (2026 = 2025-26). |
| `team_id` | Int64 | stats.nba.com team id (e.g. 1610612737 = Atlanta Hawks). |
| `games` | Int64 | Games with at least one possession in the season. |
| `wins` | Int64 | Games won. From the schedule's final scores, regular season only. |
| `losses` | Int64 | Games lost. From the schedule's final scores, regular season only; a game never played counts for neither side. |
| `poss` | Int64 | Possessions. The team's offensive possessions counted from the possession rows. |
| `opp_poss` | Int64 | Defensive possessions in the season (the opponents' offensive possessions). |
| `pts` | Int64 | Points scored by the team. Over its offensive possessions. |
| `opp_pts` | Int64 | Points scored by the opponent. Over the team's defensive possessions. |
| `adj_off_rtg` | Float64 | Adjusted offensive rating: points per 100 possessions against an average defense on a neutral court. The ridge intercept plus the team's offense coefficient (points per 100 on each possession on offense, defense and home terms). |
| `adj_def_rtg` | Float64 | Adjusted defensive rating: points allowed per 100 possessions against an average offense on a neutral court. The ridge intercept plus the team's defense coefficient; lower is better. |
| `adj_net_rtg` | Float64 | Adjusted net rating: adj_off_rtg minus adj_def_rtg. |
| `sos` | Float64 | Strength of schedule: the mean adj_net_rtg of the opponents of the team's completed games, one weight per game (an opponent met four times counts four times). |
| `sov` | Float64 | Strength of victory: the mean adj_net_rtg of the opponents the team beat, one weight per win; null with no win. |
| `off_rtg` | Float64 | Offensive rating: points scored per 100 offensive possessions. |
| `def_rtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions. |
| `net_rtg` | Float64 | Net rating: off_rtg minus def_rtg. |
| `pace` | Float64 | Possessions per 48 minutes, computed from the possessions and their game clock. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. |
| `tov_pct` | Float64 | Turnovers per offensive possession, as a fraction. |
| `orb_pct` | Float64 | Offensive rebound rate: offensive rebounds over offensive-rebound chances (own OREB plus the defense's DREB), as a fraction. |
| `ft_rate` | Float64 | Free-throw rate, FTA / FGA. |
| `opp_efg_pct` | Float64 | Opponents' effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. |
| `opp_tov_pct` | Float64 | Opponents' turnovers per possession (turnovers forced), as a fraction. |
| `opp_orb_pct` | Float64 | Opponents' offensive rebound rate, as a fraction (one minus the team's defensive rebound rate). |
| `opp_ft_rate` | Float64 | Opponents' free-throw rate, FTA / FGA. |
| `adj_off_rtg_rank` | Float64 | Rank of adj_off_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `adj_def_rtg_rank` | Float64 | Rank of adj_def_rtg within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `adj_net_rtg_rank` | Float64 | Rank of adj_net_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `sos_rank` | Float64 | Rank of sos within the season (the highest value ranks 1; the hardest schedule ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `sov_rank` | Float64 | Rank of sov within the season (the highest value ranks 1; the strongest wins rank 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `off_rtg_rank` | Float64 | Rank of off_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose off_rtg_n is at least 1,300 offensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `def_rtg_rank` | Float64 | Rank of def_rtg within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose def_rtg_n is at least 2,000 defensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `net_rtg_rank` | Float64 | Rank of net_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose net_rtg_n is at least 2,000 possessions (offense plus defense) (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `pace_rank` | Float64 | Rank of pace within the season, 1 = fastest. Among teams with at least half the most games played and pace_n of at least 5. |
| `efg_pct_rank` | Float64 | Rank of efg_pct within the season, 1 = best. Among teams with at least half the most games played and efg_pct_n of at least 1,200. |
| `tov_pct_rank` | Float64 | Rank of tov_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose tov_pct_n is at least 1,400 offensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `orb_pct_rank` | Float64 | Rank of orb_pct within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose orb_pct_n is at least 410 offensive-rebound chances (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `ft_rate_rank` | Float64 | Rank of ft_rate within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose ft_rate_n is at least 1,300 field-goal attempts (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_efg_pct_rank` | Float64 | Rank of opp_efg_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_efg_pct_n is at least 1,900 opponent field-goal attempts (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_tov_pct_rank` | Float64 | Rank of opp_tov_pct within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_tov_pct_n is at least 960 defensive possessions (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_orb_pct_rank` | Float64 | Rank of opp_orb_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_orb_pct_n is at least 1,200 opponent offensive-rebound chances (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_ft_rate_rank` | Float64 | Rank of opp_ft_rate within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_ft_rate_n is at least 1,500 opponent field-goal attempts (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `adj_off_rtg_pct` | Float64 | Percentile of adj_off_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_def_rtg_pct` | Float64 | Percentile of adj_def_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_net_rtg_pct` | Float64 | Percentile of adj_net_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `sos_pct` | Float64 | Percentile of sos within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `sov_pct` | Float64 | Percentile of sov within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `off_rtg_pct` | Float64 | Percentile of off_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `def_rtg_pct` | Float64 | Percentile of def_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `net_rtg_pct` | Float64 | Percentile of net_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `pace_pct` | Float64 | Percentile of pace within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `efg_pct_pct` | Float64 | Percentile of efg_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `tov_pct_pct` | Float64 | Percentile of tov_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `orb_pct_pct` | Float64 | Percentile of orb_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `ft_rate_pct` | Float64 | Percentile of ft_rate within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_efg_pct_pct` | Float64 | Percentile of opp_efg_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_tov_pct_pct` | Float64 | Percentile of opp_tov_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_orb_pct_pct` | Float64 | Percentile of opp_orb_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_ft_rate_pct` | Float64 | Percentile of opp_ft_rate within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_off_rtg_n` | Int64 | Sample size of adj_off_rtg: the team's offensive possessions in the season. |
| `adj_def_rtg_n` | Int64 | Sample size of adj_def_rtg: the team's defensive possessions in the season. |
| `adj_net_rtg_n` | Int64 | Sample size of adj_net_rtg: the team's offensive plus defensive possessions in the season. |
| `sos_n` | Int64 | Sample size of sos: the completed games against a rated opponent. |
| `sov_n` | Int64 | Sample size of sov: the wins against a rated opponent. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: the team's offensive possessions in the season. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: the team's defensive possessions in the season. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: the team's offensive plus defensive possessions in the season. |
| `pace_n` | Int64 | Sample size of pace: the game clock the season's possessions used, in regulation games (48 minutes, 40 in the WNBA and college), rounded: about the games played, overtime adding a little. |
| `efg_pct_n` | Int64 | Sample size of efg_pct: the team's field-goal attempts in the season. |
| `tov_pct_n` | Int64 | Sample size of tov_pct: the team's offensive possessions in the season. |
| `orb_pct_n` | Int64 | Sample size of orb_pct: the team's offensive-rebound chances in the season. |
| `ft_rate_n` | Int64 | Sample size of ft_rate: the team's field-goal attempts in the season. |
| `opp_efg_pct_n` | Int64 | Sample size of opp_efg_pct: the opponents' field-goal attempts in the season. |
| `opp_tov_pct_n` | Int64 | Sample size of opp_tov_pct: the team's defensive possessions in the season. |
| `opp_orb_pct_n` | Int64 | Sample size of opp_orb_pct: the opponents' offensive-rebound chances in the season. |
| `opp_ft_rate_n` | Int64 | Sample size of opp_ft_rate: the opponents' field-goal attempts in the season. |

```python
load_nba_stats_team_strength(seasons=2025)
```

## load_nba_stats_zone_defense

Release: [nba_stats_zone_defense](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_zone_defense) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_zone_defense/zone_defense_{season + 1}.parquet`

:::caution[Coverage]
One row per team per season type per type (defense = the team playing zone, offense = the team facing one) from stats.nba.com's zonedefenseteamleaders endpoint (nba.com's Inside the Game team zone defense page), built by hoopR-nba-stats-data stage 24; every participating team is listed (30 per type in the regular season). Ranks are within season type and type, 1 = the highest value even for turnover rates and points per possession. Assets exist for END years 2026-2027, so seasons 2025-2026; nba.com serves no earlier season, and a season with no asset is skipped. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_zone_defense-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs (playin / ist if ever captured); the 2026-27 asset holds regular-season rows only so far. |
| `type` | String | Which side the row measures: defense = the team playing zone on its defensive possessions; offense = the team on offense against opponents' zones. Each team has one row per type per season type. |
| `team_id` | Int64 | stats.nba.com team id (Int64, e.g. 1610612737 = Atlanta Hawks). |
| `team_city` | String | Team city or region ("Atlanta", "LA"). |
| `team_name` | String | Team nickname ("Hawks"). |
| `team_abbreviation` | String | Three-letter team abbreviation ("ATL"). |
| `gp` | Int64 | Games the team played in the season type. |
| `poss` | Int64 | Total possessions in the sample: the team's defensive possessions when type is defense, its offensive possessions when offense. |
| `poss_zone` | Int64 | Possessions with a zone defense on the floor: the team's own zone when type is defense, opponents' zones when offense. |
| `pct_poss_zone` | Float64 | poss_zone / poss as a decimal (0.003-0.082 in 2026-27). |
| `poss_zone_pts` | Int64 | Points scored on the zone possessions. |
| `pts_per_poss_zone` | Float64 | Points per zone possession, poss_zone_pts / poss_zone. |
| `pct_fga_2pt_zone` | Float64 | Two-point field-goal attempts as a share of zone possessions, as a decimal; with the three-point share and the turnover share it sums to less than 1. |
| `pct_fga_3pt_zone` | Float64 | Three-point field-goal attempts as a share of zone possessions, as a decimal. |
| `pct_tov_zone` | Float64 | Turnovers per zone possession, as a decimal. |
| `dreb_pct_zone` | Float64 | Defensive rebound percentage on zone possessions, as a decimal (1 - oreb_pct_zone on every 2026-27 row). |
| `oreb_pct_zone` | Float64 | Offensive rebound percentage on zone possessions, as a decimal. |
| `fg_pct_zone` | Float64 | Field-goal percentage on zone possessions, as a decimal. |
| `fg3_pct_zone` | Float64 | Three-point percentage on zone possessions, as a decimal. |
| `pct_poss_no_zone` | Float64 | Share of possessions with no zone on the floor, as a decimal (1 - pct_poss_zone). |
| `pts_per_poss_no_zone` | Float64 | Points per no-zone (man-to-man or other) possession. |
| `pct_fga_2pt_no_zone` | Float64 | Two-point field-goal attempts as a share of no-zone (man-to-man or other) possessions, as a decimal; with the three-point share and the turnover share it sums to less than 1. |
| `pct_fga_3pt_no_zone` | Float64 | Three-point field-goal attempts as a share of no-zone (man-to-man or other) possessions, as a decimal. |
| `pct_tov_no_zone` | Float64 | Turnovers per no-zone (man-to-man or other) possession, as a decimal. |
| `dreb_pct_no_zone` | Float64 | Defensive rebound percentage on no-zone (man-to-man or other) possessions, as a decimal (1 - oreb_pct_no_zone on every 2026-27 row). |
| `oreb_pct_no_zone` | Float64 | Offensive rebound percentage on no-zone (man-to-man or other) possessions, as a decimal. |
| `fg_pct_no_zone` | Float64 | Field-goal percentage on no-zone (man-to-man or other) possessions, as a decimal. |
| `fg3_pct_no_zone` | Float64 | Three-point percentage on no-zone (man-to-man or other) possessions, as a decimal. |
| `gp_rank` | Int64 | Rank of gp among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_poss_zone_rank` | Int64 | Rank of pct_poss_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pts_per_poss_zone_rank` | Int64 | Rank of pts_per_poss_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_fga_2pt_zone_rank` | Int64 | Rank of pct_fga_2pt_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_fga_3pt_zone_rank` | Int64 | Rank of pct_fga_3pt_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_tov_zone_rank` | Int64 | Rank of pct_tov_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `dreb_pct_zone_rank` | Int64 | Rank of dreb_pct_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `oreb_pct_zone_rank` | Int64 | Rank of oreb_pct_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_zone_rank` | Int64 | Rank of fg_pct_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_zone_rank` | Int64 | Rank of fg3_pct_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_poss_no_zone_rank` | Int64 | Rank of pct_poss_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pts_per_poss_no_zone_rank` | Int64 | Rank of pts_per_poss_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_fga_2pt_no_zone_rank` | Int64 | Rank of pct_fga_2pt_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_fga_3pt_no_zone_rank` | Int64 | Rank of pct_fga_3pt_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_tov_no_zone_rank` | Int64 | Rank of pct_tov_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `dreb_pct_no_zone_rank` | Int64 | Rank of dreb_pct_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `oreb_pct_no_zone_rank` | Int64 | Rank of oreb_pct_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_no_zone_rank` | Int64 | Rank of fg_pct_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_no_zone_rank` | Int64 | Rank of fg3_pct_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |

```python
load_nba_stats_zone_defense(seasons=2026)
```

## load_nba_stats_gravity

Release: [nba_stats_gravity](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_gravity) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_gravity/gravity_{season + 1}.parquet`

:::caution[Coverage]
One row per qualified player per season type from stats.nba.com's gravityleaders endpoint: how much defensive attention the player draws on and off the ball, on the perimeter and inside. Built by hoopR-nba-stats-data. The endpoint filters to qualified players server-side (55 games and 8.4 minutes a game for the full 2025-26 season, 234 players), so a missing player was below the bar. Files carry the season's END year, so seasons=2025 returns season 2026 (2025-26); nba.com serves no earlier season, and a season with no asset is skipped. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_gravity-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs. |
| `player_id` | Int64 | stats.nba.com person id of the player (Int64); joins player_id / person_id in the other nba_stats_* loaders. |
| `first_name` | String | Player's first name, as the nba.com feed spells it. |
| `last_name` | String | Player's last name, as the nba.com feed spells it. |
| `jersey_num` | String | Player's jersey number. |
| `team_id` | Int64 | stats.nba.com team id of the player's team (Int64, e.g. 1610612737 = Atlanta Hawks). |
| `team_abbreviation` | String | Three-letter abbreviation of the player's team ("ATL"). |
| `team_name` | String | Nickname of the player's team. |
| `team_city` | String | City or region of the player's team. |
| `frames` | Int64 | Tracking frames counted for the player; the four `*frames` columns below sum to it. |
| `gravity_score` | Float64 | Gravity score: nba.com's model of how much defensive attention the player draws (higher = pulls defenders toward them; can be negative). Unpublished formula. |
| `avg_gravity_score` | Float64 | nba.com's averaged gravity score, a second aggregation of the same measure; its weighting is not published. |
| `on_ball_perimeter_frames` | Int64 | Tracking frames with the player with the ball on the perimeter. |
| `on_ball_perimeter_gravity_score` | Float64 | Gravity score on the frames with the player with the ball on the perimeter. |
| `avg_on_ball_perimeter_gravity_score` | Float64 | Averaged gravity score on the frames with the player with the ball on the perimeter (as `avg_gravity_score`). |
| `off_ball_perimeter_frames` | Int64 | Tracking frames with the player off the ball on the perimeter. |
| `off_ball_perimeter_gravity_score` | Float64 | Gravity score on the frames with the player off the ball on the perimeter. |
| `avg_off_ball_perimeter_gravity_score` | Float64 | Averaged gravity score on the frames with the player off the ball on the perimeter (as `avg_gravity_score`). |
| `on_ball_interior_frames` | Int64 | Tracking frames with the player with the ball in the interior. |
| `on_ball_interior_gravity_score` | Float64 | Gravity score on the frames with the player with the ball in the interior. |
| `avg_on_ball_interior_gravity_score` | Float64 | Averaged gravity score on the frames with the player with the ball in the interior (as `avg_gravity_score`). |
| `off_ball_interior_frames` | Int64 | Tracking frames with the player off the ball in the interior. |
| `off_ball_interior_gravity_score` | Float64 | Gravity score on the frames with the player off the ball in the interior. |
| `avg_off_ball_interior_gravity_score` | Float64 | Averaged gravity score on the frames with the player off the ball in the interior (as `avg_gravity_score`). |
| `games_played` | Int64 | Games played in the season type (Int64). |
| `minutes` | Float64 | Minutes per game, as decimal minutes (e.g. `33.3`), not MM:SS. |
| `pts` | Float64 | Points per game. |
| `reb` | Float64 | Rebounds per game. |
| `ast` | Float64 | Assists per game. |

```python
load_nba_stats_gravity(seasons=2026)
```

## load_nba_stats_leverage

Release: [nba_stats_leverage](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_leverage) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_leverage/leverage_{season + 1}.parquet`

:::caution[Coverage]
One row per qualified player per season type from stats.nba.com's leverageleaders endpoint: modeled offensive and defensive impact with its shooting, turnover, rebounding, creation and on-ball defense parts. Built by hoopR-nba-stats-data. The endpoint filters to qualified players server-side (57 games and 8.5 minutes a game for the full 2025-26 season), so a missing player was below the bar. Files carry the season's END year, so seasons=2025 returns season 2026 (2025-26); nba.com serves no earlier season, and a season with no asset is skipped. The WNBA has no such table. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_leverage-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs. |
| `player_id` | Int64 | stats.nba.com person id of the player (Int64); joins player_id / person_id in the other nba_stats_* loaders. |
| `first_name` | String | Player's first name, as the nba.com feed spells it. |
| `last_name` | String | Player's last name, as the nba.com feed spells it. |
| `team_id` | Int64 | stats.nba.com team id of the player's team (Int64, e.g. 1610612737 = Atlanta Hawks). |
| `team_abbreviation` | String | Three-letter abbreviation of the player's team ("ATL"). |
| `team_name` | String | Nickname of the player's team. |
| `team_city` | String | City or region of the player's team. |
| `offense` | Float64 | Offensive leverage: nba.com's modeled offensive impact (unpublished formula). Not the sum of the four offensive components. |
| `defense` | Float64 | Defensive leverage: nba.com's modeled defensive impact (unpublished formula). |
| `full` | Float64 | Full leverage: offense + defense (to rounding, within 0.0004). |
| `shooting` | Float64 | Shooting component of offensive leverage. |
| `turnovers` | Float64 | Turnover component of offensive leverage; zero or negative, because turnovers cost value. |
| `rebounds` | Float64 | Rebounding component of leverage; positive. |
| `creation` | Float64 | Shot-creation component of offensive leverage. |
| `on_ball_def` | Float64 | On-ball defense component of defensive leverage. |
| `games_played` | Int64 | Games played in the season type (Int64). |
| `minutes` | Float64 | Minutes per game, as decimal minutes (e.g. `33.3`), not MM:SS. |
| `pts` | Float64 | Points per game. |
| `reb` | Float64 | Rebounds per game. |
| `ast` | Float64 | Assists per game. |

```python
load_nba_stats_leverage(seasons=2026)
```
