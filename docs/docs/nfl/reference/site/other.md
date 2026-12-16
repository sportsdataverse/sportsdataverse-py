---
title: "NFL — ESPN site API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 2
description: "NFL — ESPN site API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL — ESPN site API (v2) — Other

## espn_nfl_scoreboard

Scoreboard.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard?dates=20240115&limit=500](https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard?dates=20240115&limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `dates` | `dates` |  |  | `Y` | One day (YYYYMMDD) or one calendar year (YYYY). A range (YYYYMMDD-YYYYMMDD) is rejected with HTTP 400; request each day, or use the Core v2 ``events`` wrapper. |
| `week` | `week` |  |  | `Y` | Week number within the season. |
| `seasontype` | `season_type` |  |  | `Y` | Season phase: 1=preseason, 2=regular season, 3=postseason. |
| `groups` | `groups` |  |  | `Y` | Conference or group id filter (e.g. an ESPN conference id). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_nfl_scoreboard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN event id. |
| `uid` | String | ESPN universal event identifier in the form s:sport~l:league~e:event (e.g., "s:20~l:23~e:401636892"). |
| `date` | String | Match start timestamp (ISO 8601, UTC). |
| `name` | String | Full event name (e.g. 'Team A at Team B'). |
| `short_name` | String | Abbreviated event name (e.g. 'TA @ TB'). |
| `season_year` | Int64 | Integer season year ESPN assigns the event (e.g. 2025 for the 2025-26 season). |
| `season_type` | Int64 | ESPN season-type id of the event's season: 1 preseason, 2 regular season, 3 postseason, 4 offseason for the US leagues; soccer competitions carry their own competition-specific ids (e.g. 13481). |
| `season_slug` | String | ESPN slug of the event's season type (e.g. 'regular-season', 'post-season'; soccer competitions use their own, such as 'final' or 'torneo-apertura'). |
| `status_type_id` | Int64 | ESPN status-type id for the game's state, stored as an integer (e.g., 3 for final). |
| `status_type_name` | String | ESPN status-type constant name (e.g., "STATUS_FINAL"). |
| `status_type_state` | String | Coarse game state: "pre" before the game starts, "in" while it is live, "post" once it is finished. |
| `status_type_completed` | Boolean | Whether the game has finished (TRUE once the status is final). |
| `status_type_description` | String | Short human-readable status label (e.g., "Final"). |
| `status_type_detail` | String | Full status text shown for the game (e.g., "Final"); while live it carries the clock and period. |
| `status_type_short_detail` | String | Abbreviated status text shown on the scoreboard (e.g., "Final"). |
| `status_clock` | Float64 | Game clock in seconds as ESPN reports it: time remaining in the period for clock sports, elapsed seconds for soccer (e.g. 5400.0 at full time); 0.0 once a game has ended. |
| `status_display_clock` | String | Game clock as ESPN displays it: minutes and seconds in most sports (e.g., "0:00"), seconds with a decimal late in a basketball period (e.g., "0.0"), or elapsed minutes with stoppage time in soccer (e.g., "90'+12'"). |
| `status_period` | Int64 | Current or final period number (quarter, half, inning or period, depending on the sport). |
| `neutral_site` | Boolean | Whether the match is played at a neutral venue. |
| `conference_competition` | Boolean | Whether the game is played between teams of the same conference. |
| `attendance` | Int64 | Reported attendance at the game, as an integer count of people (e.g., 45310). |
| `venue_id` | Int64 | ESPN identifier of the venue where the game is played. |
| `venue_full_name` | String | Full name of the stadium or venue (e.g., "Mountain America Stadium"). |
| `venue_city` | String | City where the venue is located (e.g., "Tempe"). |
| `venue_state` | String | State abbreviation of the venue's address (e.g., "AZ"). |
| `venue_indoor` | Boolean | Whether the venue is indoors (TRUE) or outdoors (FALSE). |
| `broadcast` | String | Every network name of the competition in feed order, deduped and ", "-joined (an entry with no names gives its market); "" when the game lists no broadcast. |
| `note` | String | Event note text from the competition (e.g. a series or game label such as 'World Series - Game 1', or a shootout result); an empty string when there is none. |
| `home_id` | Int64 | ESPN team id of the home team (e.g., 9). |
| `home_name` | String | Nickname of the home team without its location (e.g., "Sun Devils"). |
| `home_abbreviation` | String | Abbreviation of the home team (e.g., "ASU"). |
| `home_display_name` | String | Full display name of the home team, location plus nickname (e.g., "Arizona State Sun Devils"). |
| `home_location` | String | Location or school name of the home team (e.g., "Arizona State"). |
| `home_color` | String | Primary team color of the home team as a hex RGB string without the leading hash (e.g., "ffc627"). |
| `home_alternate_color` | String | Alternate team color of the home team as a hex RGB string without the leading hash (e.g., "8c1d40"). |
| `home_logo` | String | URL of the home team's logo image (e.g., "https://a.espncdn.com/i/teamlogos/ncaa/500/9.png"). |
| `home_score` | String | Home team's score. For cricket, the innings string (e.g. '161/5 (18/20 ov, target 156)'). |
| `home_winner` | Boolean | Whether the home team won the game; TRUE for the winner. |
| `home_rank` | String | Home team's current curated ranking (e.g., AP/CFP poll position); ESPN uses 99 for unranked teams. |
| `away_id` | Int64 | ESPN team id of the away team. |
| `away_name` | String | Nickname of the away team without its location (e.g., "Utes"). |
| `away_abbreviation` | String | Abbreviation of the away team (e.g., "UTAH"). |
| `away_display_name` | String | Full display name of the away team, location plus nickname (e.g., "Utah Utes"). |
| `away_location` | String | Location or school name of the away team (e.g., "Utah"). |
| `away_color` | String | Primary team color of the away team as a hex RGB string without the leading hash. |
| `away_alternate_color` | String | Alternate team color of the away team as a hex RGB string without the leading hash. |
| `away_logo` | String | URL of the away team's logo image. |
| `away_score` | String | Away team's score. For cricket, the innings string. |
| `away_winner` | Boolean | Whether the away team won the game; TRUE for the winner. |
| `away_rank` | String | Away team's current curated ranking (e.g., AP/CFP poll position); ESPN uses 99 for unranked teams. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_scoreboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_scoreboard-example}

```python
espn_nfl_scoreboard(dates='20240115')
```

## espn_nfl_summary

Summary.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary](https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event` | `event_id` |  |  | `Y` | event query parameter. |

### Returns {#espn_nfl_summary-returns}

**`return_parsed=True`** (default) — a dict of `polars.DataFrame`s keyed by summary section (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**boxscore_player**

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Team id. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_display_name` | String | Team display name. |
| `team_location` | String | Team location. |
| `athlete_id` | Int64 | Athlete id. |
| `athlete_display_name` | String | Athlete display name. |
| `athlete_short_name` | String | Athlete short name. |
| `athlete_jersey` | String | Athlete jersey. |
| `athlete_position` | String | Athlete position. |
| `starter` | String | Starter. |
| `active` | String | Active. |
| `did_not_play` | String | Did not play. |
| `ejected` | String | Ejected. |
| `reason` | String | Reason. |
| `completions/passing_attempts` | String | Pass completion ratio for the player in the box score, expressed as completions divided by pass attempts. |
| `passing_yards` | String | Total passing yards gained by the player in the game. |
| `yards_per_pass_attempt` | String | Average passing yards gained per pass attempt by the player in the box score. |
| `passing_touchdowns` | String | Number of touchdown passes thrown by the player in the box score. |
| `interceptions` | String | The number of interceptions thrown. |
| `sacks_sack_yards_lost` | String | Combined sack statistics for the player, including sack count and total yards lost by the opposing offense. |
| `adj_qbr` | String | ESPN's Adjusted Quarterback Rating for the player, measuring overall passing efficiency on a 0-100 scale. |
| `qb_rating` | String | Traditional passer rating for the quarterback in the box score, calculated from completions, yards, touchdowns, and interceptions. |
| `rushing_attempts` | String | Number of rushing attempts (carries) by the player in the game. |
| `rushing_yards` | String | Numeric yards by the rusher_player_name, excluding yards gained in rush plays with laterals. This should equal official rushing statistics but could miss yards gained in rush plays with laterals. Please see the description of `lateral_rusher_player_name` for further information. |
| `yards_per_rush_attempt` | String | Average rushing yards per carry for the player in the game. |
| `rushing_touchdowns` | String | Number of rushing touchdowns scored by the player in the box score. |
| `long_rushing` | String | Longest single rushing gain recorded by the player in the game. |
| `receptions` | String | Number of passes the player caught in the game. |
| `receiving_yards` | String | Total receiving yards gained by the player on catches in the game. |
| `yards_per_reception` | String | Average receiving yards gained per reception by the player in the box score. |
| `receiving_touchdowns` | String | Number of receiving touchdowns scored by the player in the box score. |
| `long_reception` | String | Longest single reception recorded by the player in the game. |
| `receiving_targets` | String | Number of passing targets directed at the receiver during the game. |
| `fumbles` | String | Number of fumbles committed by the player in the box score. |
| `fumbles_lost` | String | Number of fumbles by the player that the opponent recovered. |
| `fumbles_recovered` | String | Number of fumbles the player recovered in the game. |
| `total_tackles` | String | Total tackles recorded by the player, including both solo and assisted tackles. |
| `solo_tackles` | String | Number of unassisted tackles recorded by the player in the box score. |
| `sacks` | String | The Number of times sacked. |
| `tackles_for_loss` | String | Number of tackles the player made behind the line of scrimmage for a loss of yards. |
| `passes_defended` | String | Number of pass plays disrupted or broken up by the defensive player in the game. |
| `qb_hits` | String | Number of times the player made contact with the opposing quarterback after or during a pass attempt. |
| `defensive_touchdowns` | String | Number of touchdowns scored by the player via defensive plays such as interception or fumble returns. |
| `interception_yards` | String | Total yards the player gained returning interceptions in the game. |
| `interception_touchdowns` | String | Number of touchdowns scored by the player on interception return plays. |
| `kick_returns` | String | Number of kickoffs the player returned in the game. |
| `kick_return_yards` | String | Total yards the player gained on kickoff returns in the game. |
| `yards_per_kick_return` | String | Average yards gained per kick return by the player in the box score. |
| `long_kick_return` | String | Longest single kick return yardage recorded by the player in the game. |
| `kick_return_touchdowns` | String | Number of touchdowns scored on kick returns by the player in the box score. |
| `punt_returns` | String | Number of punts the player returned in the game. |
| `punt_return_yards` | String | Total yards the player gained on punt returns in the game. |
| `yards_per_punt_return` | String | Average yards gained per punt return by the player in the box score. |
| `long_punt_return` | String | Longest single punt return yardage recorded by the player in the game. |
| `punt_return_touchdowns` | String | Number of touchdowns scored on punt returns by the player in the box score. |
| `punts` | String | Total number of punts executed by the player in the box score. |
| `punt_yards` | String | Total yardage of all punts executed by the player in the game. |
| `gross_avg_punt_yards` | String | Average gross punt distance before accounting for returns, recorded for the player in the game. |
| `touchbacks` | String | Number of punts or kick-offs by the player that resulted in the opposing team starting from their own end zone. |
| `punts_inside20` | String | Number of punts by the player that were downed or stopped inside the opposing team's 20-yard line. |
| `long_punt` | String | Distance of the longest individual punt executed by the player in the game. |
| `field_goals_made/field_goal_attempts` | String | Field goal conversion ratio for the player, expressed as field goals made divided by attempts. |
| `field_goal_pct` | String | Percentage of field goal attempts the kicker made in the game, as a display string. |
| `long_field_goal_made` | String | Distance of the longest successful field goal kicked by the player in the game. |
| `extra_points_made/extra_point_attempts` | String | Extra point conversion ratio for the player, expressed as extra points made divided by attempts. |
| `total_kicking_points` | String | Total points contributed by the player through field goals and extra points in the game. |

**boxscore_team**

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Team id. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_display_name` | String | Team display name. |
| `home_away` | String | Home away. |
| `display_order` | Int64 | Display order. |
| `stat_name` | String | Stat name. |
| `stat_label` | String | Stat label. |
| `stat_display_value` | String | Stat display value. |
| `stat_value` | String | Stat value. |

**winprobability**

| col_name | type | description |
|---|---|---|
| `home_win_percentage` | Float64 | Home win percentage. |
| `tie_percentage` | Float64 | Tie percentage. |
| `play_id` | Int64 | Play id. |

**leaders**

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Team id. |
| `team_abbreviation` | String | Team abbreviation. |
| `category_name` | String | Category name. |
| `category_display_name` | String | Category display name. |
| `athlete_id` | Int64 | Athlete id. |
| `athlete_display_name` | String | Athlete display name. |
| `athlete_position` | String | Athlete position. |
| `value` | Float64 | Value. |
| `display_value` | String | Display value. |
| `main_stat` | String | Main stat. |
| `summary` | String | Summary. |

**game_info**

| col_name | type | description |
|---|---|---|
| `attendance` | Int64 | Attendance. |
| `venue_id` | Int64 | Venue id. |
| `venue_guid` | String | Venue guid. |
| `venue_full_name` | String | Venue full name. |
| `venue_address_city` | String | Venue address city. |
| `venue_address_state` | String | Venue address state. |
| `venue_address_zip_code` | String | Postal zip code of the venue where the game was played. |
| `venue_address_country` | String | Country of the venue where the game was played. |
| `venue_grass` | Boolean | Venue grass. |

**officials**

| col_name | type | description |
|---|---|---|
| `full_name` | String | Full name. |
| `display_name` | String | Display name. |
| `order` | Int64 | Order. |
| `position_name` | String | Position name. |
| `position_display_name` | String | Position display name. |
| `position_id` | Int64 | Position id. |

**header**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `uid` | String | Uid. |
| `time_valid` | Boolean | Time valid. |
| `competitions` | String | Competitions. |
| `links` | String | Links. |
| `week` | Int64 | Season week. |
| `game_note` | String | Optional editorial note or context annotation attached to the game in the header. |
| `season_year` | Int64 | Season year. |
| `season_current` | Boolean | Season current. |
| `season_type` | Int64 | Season type. |
| `league_id` | Int64 | League id. |
| `league_uid` | String | League uid. |
| `league_name` | String | League name. |
| `league_abbreviation` | String | League abbreviation. |
| `league_slug` | String | League slug. |
| `league_is_tournament` | Boolean | League is tournament. |
| `league_links` | String | League links. |
| `league_logos` | String | League logos. |

**standings**

| col_name | type | description |
|---|---|---|
| `group_header` | String | Group header. |
| `conference_header` | String | Conference header. |
| `division_header` | String | Division header. |
| `team_id` | Int64 | Team id. |
| `team_uid` | String | Team uid. |
| `team_location` | String | Team location. |
| `losses` | String | Losses. |
| `points_against` | String | Total points the team has allowed over the standings period. |
| `points_for` | String | Total points the team has scored over the standings period. |
| `ties` | String | Number of tied games in the team's record. |
| `win_percent` | String | Win percent. |
| `wins` | String | Wins. |
| `overall` | String | Team's overall record as a display string: wins-losses, or wins-draws-losses in soccer (e.g., "26-7-5"). |

**format**

| col_name | type | description |
|---|---|---|
| `regulation_periods` | Int64 | Regulation periods. |
| `regulation_display_name` | String | Regulation display name. |
| `regulation_slug` | String | Regulation slug. |
| `regulation_clock` | Float64 | Regulation clock. |
| `overtime_display_name` | String | Overtime display name. |
| `overtime_slug` | String | Overtime slug. |
| `overtime_clock` | Float64 | Overtime clock. |
| `sudden_death_periods` | Int64 | Number of sudden-death overtime periods defined in the game format rules. |
| `sudden_death_clock` | Float64 | Clock duration or time limit for sudden-death overtime periods as defined in the game format. |

**article**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `now_id` | String | Now id. |
| `content_key` | String | Content key. |
| `data_source_identifier` | String | Data source identifier. |
| `publishedkey` | String | Publishedkey. |
| `type` | String | Type. |
| `game_id` | Int64 | Game id. |
| `headline` | String | Headline. |
| `description` | String | Description. |
| `link_text` | String | Link text. |
| `categorized` | String | Categorized. |
| `originally_posted` | String | Originally posted. |
| `last_modified` | String | Last modified. |
| `published` | String | Published. |
| `section` | String | Section. |
| `source` | String | Source. |
| `images` | String | Images. |
| `video` | String | Video. |
| `categories` | String | Categories. |
| `keywords` | String | Keywords. |
| `story` | String | Story. |
| `premium` | Boolean | Premium. |
| `is_live_blog` | Boolean | Is live blog. |
| `allow_comments` | Boolean | Allow comments. |
| `allow_search` | Boolean | Allow search. |
| `allow_content_reactions` | Boolean | Allow content reactions. |
| `links_web_href` | String | Links web href. |
| `links_mobile_href` | String | Links mobile href. |
| `links_api_self_href` | String | Links api self href. |
| `links_app_sportscenter_href` | String | Links app sportscenter href. |

**injuries**

| col_name | type | description |
|---|---|---|
| `injuries` | String | Injuries. |
| `team_id` | Int64 | Team id. |
| `team_uid` | String | Team uid. |
| `team_display_name` | String | Team display name. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_links` | String | Team links. |
| `team_logo` | String | Team logo. |
| `team_logos` | String | Team logos. |

**news**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `now_id` | String | Now id. |
| `content_key` | String | Content key. |
| `data_source_identifier` | String | Data source identifier. |
| `type` | String | Type. |
| `headline` | String | Headline. |
| `description` | String | Description. |
| `last_modified` | String | Last modified. |
| `published` | String | Published. |
| `images` | String | Images. |
| `categories` | String | Categories. |
| `premium` | Boolean | Premium. |
| `byline` | String | Byline. |
| `links_web_href` | String | Links web href. |
| `links_mobile_href` | String | Links mobile href. |
| `links_api_self_href` | String | Links api self href. |
| `links_app_sportscenter_href` | String | Links app sportscenter href. |

**drives**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `description` | String | Description. |
| `yards` | Int64 | The number of receiving yards |
| `is_score` | Boolean | Whether the drive ended in a score. |
| `offensive_plays` | Int64 | Number of offensive plays run during the drive (e.g., 18). |
| `result` | String | The number of points the home team scored minus the number of points the visiting team scored. Equals h_score - v_score. Is NA for games which haven't yet been played. Convenient for evaluating against the spread bets. |
| `short_display_result` | String | Abbreviated result of the drive (e.g., "TD"). |
| `display_result` | String | Full-text result of the drive (e.g., "Touchdown"). |
| `plays` | String | JSON-encoded list of the plays that made up the drive. |
| `team_id` | Int64 | Team id. |
| `team_name` | String | Full display name of the team. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_display_name` | String | Team display name. |
| `team_short_display_name` | String | Short display name of the team on offense for the drive (e.g., "Notre Dame"). |
| `team_logos` | String | Team logos. |
| `start_period_type` | String | Type of period in which the drive started (e.g., "quarter"). |
| `start_period_number` | Int64 | Period or quarter number in which the drive or sequence began. |
| `start_clock_display_value` | String | Game clock time displayed at the start of the drive or scoring sequence. |
| `start_yard_line` | Int64 | Yard line at which the drive started, measured 0-100 from the home team's goal line, so the home team's own 30 reads 30 and the visitors' own 12 reads 88. |
| `start_text` | String | Field-position text for where the drive started (e.g., "ND 25"). |
| `end_period_type` | String | Type of period in which the drive ended (e.g., "quarter"). |
| `end_period_number` | Int64 | Period or quarter number in which the drive or sequence ended. |
| `end_clock_display_value` | String | Game clock time displayed at the end of the drive or scoring sequence. |
| `end_yard_line` | Int64 | String indicating the yardline at the end of the given play consisting of team half and yard line number. |
| `end_text` | String | Field-position text for where the drive ended (e.g., "OSU 0"). |
| `time_elapsed_display_value` | String | Human-readable duration of time elapsed during the drive or scoring sequence. |

**drive_plays**

| col_name | type | description |
|---|---|---|
| `drive_id` | Int64 | Identifier of the drive that contains the play. |
| `drive_sequence` | Int64 | Sequential position of the drive within the game's broadcast or play-by-play listing. |
| `id` | Int64 | Id. |
| `sequence_number` | String | Sequence number. |
| `text` | String | Text. |
| `away_score` | Int64 | Away score. |
| `home_score` | Int64 | Home score. |
| `scoring_play` | Boolean | Scoring play. |
| `priority` | Boolean | ESPN flag marking whether the play is flagged as a priority (key) play. |
| `modified` | String | UTC timestamp of the play record's last modification (e.g., "2025-01-21T04:28Z"). |
| `wallclock` | String | Wallclock. |
| `team_participants` | String | Teams or participants associated with a specific drive or sequence in the broadcast record. |
| `is_penalty` | Boolean | Whether the play was a penalty. |
| `stat_yardage` | Int64 | Yards gained on the play for statistical purposes; negative for a loss. |
| `is_turnover` | Boolean | Whether the play resulted in a turnover. |
| `type_id` | Int64 | Type id. |
| `type_text` | String | Type text. |
| `type_abbreviation` | String | Abbreviation of the play type (e.g., "K" for kickoff). |
| `period_number` | Int64 | Period number. |
| `clock_display_value` | String | Clock display value. |
| `start_down` | Int64 | Down at the start of the play: 1 to 4, with 0 on kickoffs and conversion tries and -1 where a possession ends. |
| `start_distance` | Int64 | Yards needed for a first down at the start of the play. |
| `start_yard_line` | Int64 | Yard line where the play started. |
| `start_yards_to_endzone` | Int64 | Yards from the line of scrimmage to the end zone at the start of the play. |
| `start_team_id` | Int64 | ESPN team id of the team in possession at the start of the play. |
| `end_down` | Int64 | Down at the end of the play: 1 to 4, with 0 on kickoffs and conversion tries and -1 where a possession ends. |
| `end_distance` | Int64 | Yards needed for a first down at the end of the play. |
| `end_yard_line` | Int64 | String indicating the yardline at the end of the given play consisting of team half and yard line number. |
| `end_yards_to_endzone` | Int64 | Yards from the ball to the end zone at the end of the play. |
| `end_down_distance_text` | String | Down, distance and spot at the end of the play (e.g., "1st & 10 at ND 25"). |
| `end_short_down_distance_text` | String | Short down and distance at the end of the play (e.g., "1st & 10"). |
| `end_possession_text` | String | Field-position text for the ball at the end of the play (e.g., "ND 25"). |
| `end_team_id` | Int64 | ESPN team id of the team in possession at the end of the play. |
| `start_down_distance_text` | String | Down, distance and spot at the start of the play (e.g., "1st & 10 at ND 25"). |
| `start_short_down_distance_text` | String | Short down and distance at the start of the play (e.g., "1st & 10"). |
| `start_possession_text` | String | Field-position text for the ball at the start of the play (e.g., "ND 25"). |
| `scoring_type_name` | String | Machine-readable name of the scoring type for a scoring play (e.g., "touchdown"). |
| `scoring_type_display_name` | String | Display name of the scoring type for a scoring play (e.g., "Touchdown"). |
| `scoring_type_abbreviation` | String | Abbreviation of the scoring type for a scoring play (e.g., "TD"). |
| `point_after_attempt_id` | Int64 |  |
| `point_after_attempt_text` | String |  |
| `point_after_attempt_abbreviation` | String |  |
| `point_after_attempt_value` | Float64 |  |

**scoring_plays**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `text` | String | Text. |
| `away_score` | Int64 | Away score. |
| `home_score` | Int64 | Home score. |
| `type_id` | Int64 | Type id. |
| `type_text` | String | Type text. |
| `type_abbreviation` | String | Abbreviation of the scoring play type (e.g., "TD"). |
| `period_number` | Int64 | Period number. |
| `clock_value` | Float64 | Game clock when the scoring play happened, in seconds remaining in the period (e.g., 315.0). |
| `clock_display_value` | String | Clock display value. |
| `team_id` | Int64 | Team id. |
| `team_uid` | String | Team uid. |
| `team_display_name` | String | Team display name. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_links` | String | Team links. |
| `team_logo` | String | Team logo. |
| `team_logos` | String | Team logos. |
| `scoring_type_name` | String | Machine-readable name of the scoring type (e.g., "touchdown"). |
| `scoring_type_display_name` | String | Display name of the scoring type (e.g., "Touchdown"). |
| `scoring_type_abbreviation` | String | Abbreviation of the scoring type (e.g., "TD"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_summary-example}

```python
espn_nfl_summary()
```

## espn_nfl_calendar_site

Calendar.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/calendar`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/calendar](https://site.api.espn.com/apis/site/v2/sports/football/nfl/calendar)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_nfl_calendar_site-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_calendar_site-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_calendar_site-example}

```python
espn_nfl_calendar_site()
```

## espn_nfl_news

News.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/news?limit=50](https://site.api.espn.com/apis/site/v2/sports/football/nfl/news?limit=50)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `team` | `team` |  |  | `Y` | ESPN team id; only that team's articles. Omitted, the whole league's feed. |

### Returns {#espn_nfl_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the article. |
| `now_id` | String | ESPN 'now' feed id. |
| `content_key` | String | Internal content key. |
| `data_source_identifier` | String | Source-system identifier. |
| `type` | String | Article type (Story, Media, HeadlineNews, etc.). |
| `headline` | String | Article headline. |
| `description` | String | Article summary/description. |
| `last_modified` | String | Last-modified timestamp (ISO 8601). |
| `published` | String | Publish timestamp (ISO 8601). |
| `images` | String | Article images (list, stringified). |
| `categories` | String | Article categories (list, stringified). |
| `premium` | Boolean | Whether the article is premium/paywalled. |
| `byline` | String | Author byline string as published by ESPN. |
| `links_web_href` | String | Web article URL. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_news-example}

```python
espn_nfl_news()
```

## espn_nfl_injuries

Injuries.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/injuries`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/injuries](https://site.api.espn.com/apis/site/v2/sports/football/nfl/injuries)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_nfl_injuries-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the team. |
| `display_name` | String | Team's full display name as shown on ESPN (e.g., "Atlanta Hawks"); each row is one team. |
| `injuries` | String | Injury entries for the team's athletes (list of dicts, stringified): each names the athlete and carries status, type, details, dates and ESPN's comments. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_injuries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_injuries-example}

```python
espn_nfl_injuries()
```

### See Also {#espn_nfl_injuries-see-also}

- [`espn_nfl_player_injuries`](../core/player.md#espn_nfl_player_injuries) — one player's current injury report (Core v2).

## espn_nfl_transactions

Transactions.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/transactions`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/transactions?limit=500](https://site.api.espn.com/apis/site/v2/sports/football/nfl/transactions?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_nfl_transactions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `date` | String | Timestamp of the transaction in UTC ISO 8601 form (e.g., "2026-10-06T07:00Z"). |
| `description` | String | Text summary of the roster move, including the action, player position and player name (e.g., "Waived G Terrell Brown Jr."). |
| `team_abbreviation` | String | Short abbreviation of the team involved in the transaction (e.g., "UTAH"). |
| `team_alternate_color` | String | Secondary brand color of the team as a hex RGB string without the leading hash (e.g., "79a3dc"). |
| `team_color` | String | Primary brand color of the team as a hex RGB string without the leading hash (e.g., "4e008e"). |
| `team_display_name` | String | Full display name of the team involved in the transaction, including location and nickname (e.g., "Utah Jazz"). |
| `team_id` | Int64 | ESPN numeric identifier of the team involved in the transaction (e.g., 26). |
| `team_links` | String | JSON-encoded list of ESPN web link nodes for the team, such as its clubhouse page, each with href, text, language and rel. |
| `team_location` | String | Location portion of the team's name, usually the city or state (e.g., "Utah"). |
| `team_logos` | String | JSON-encoded list of logo image nodes for the team, each with href, width, height, rel and last-updated timestamp. |
| `team_name` | String | Nickname of the team without the location (e.g., "Jazz"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_transactions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_transactions-example}

```python
espn_nfl_transactions()
```

## espn_nfl_conferences

Conferences.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/groups`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/groups](https://site.api.espn.com/apis/site/v2/sports/football/nfl/groups)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_nfl_conferences-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group_id` | Int64 |  |
| `name` | String | Name of the conference or division group. |
| `abbreviation` | String | Short abbreviation of the conference or division group. |
| `short_name` | String | Player short name (i.e. "F.Last") |
| `is_conference` | Boolean |  |
| `parent_group_id` | Int64 |  |
| `depth` | Int64 |  |
| `children_count` | Int64 |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_conferences-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_conferences-example}

```python
espn_nfl_conferences()
```

## espn_nfl_statistics_league

Statistics league.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/statistics`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/statistics](https://site.api.espn.com/apis/site/v2/sports/football/nfl/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_nfl_statistics_league-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the leaderboard (payload season.year; the NBA 2026-27 season is 2027). |
| `season_type` | Int64 | Season type of the leaderboard (payload season.type; 2 regular season, 3 postseason, 4 off season; soccer gives its competition-season id instead, e.g., 14308 for the 2026-27 Premier League). |
| `split_name` | String | Name of the stats split the leaderboard covers (e.g., "TOTAL", "Season"); null for soccer, which sends no split. |
| `category_name` | String | ESPN stat key of the leaderboard (e.g., "passingYards", "goals"). |
| `category_display_name` | String | Full name of the leaderboard (e.g., "Passing Yards"). |
| `category_short_display_name` | String | Short name of the leaderboard (e.g., "PYDS"). |
| `category_abbreviation` | String | Abbreviation of the leaderboard's stat (e.g., "YDS"). |
| `sort_order` | Int64 | Place of the leader in the category's list, from 1 (up to 50 a category); a position, not a rank, so tied values still count up. |
| `athlete_id` | Int64 | ESPN athlete id of the leader. |
| `athlete_display_name` | String | Full name of the leader (e.g., "Lamar Jackson"). |
| `athlete_short_name` | String | Short name of the leader (e.g., "L. Jackson"). |
| `athlete_jersey` | String | Jersey number of the leader as text; null where ESPN gives none. |
| `team_id` | Int64 | ESPN team id of the leader's team; null where ESPN lists no team on the leader or the athlete (WNBA free agents in the off season). |
| `team_abbreviation` | String | Abbreviation of the leader's team (e.g., "BAL"). |
| `team_display_name` | String | Full name of the leader's team (e.g., "Baltimore Ravens"). |
| `value` | Float64 | The leader's value of the category's stat. |
| `display_value` | String | The value as ESPN displays it (e.g., "509"; MLB batting lines read like "2-2, HR, 3 RBI, R"). |
| `short_display_value` | String | Short form of the soccer summary (e.g., "M: 15, G: 13: A: 0"); soccer only, null elsewhere. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_statistics_league-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_statistics_league-example}

```python
espn_nfl_statistics_league()
```

## espn_nfl_draft

Draft.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/draft`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/draft?season=2024](https://site.api.espn.com/apis/site/v2/sports/football/nfl/draft?season=2024)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#espn_nfl_draft-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `year` | Int64 | Year of the draft (e.g., 2024). |
| `round` | Int64 | Round of the pick. |
| `pick` | Int64 | Pick number within the round. |
| `overall` | Int64 | Overall pick number across every round. |
| `team_id` | Int64 | ESPN team id of the team holding the pick. |
| `team_abbreviation` | String | Abbreviation of the team holding the pick (e.g., "ATL"), looked up from the payload's teams list. |
| `team_display_name` | String | Full name of the team holding the pick (e.g., "Atlanta Hawks"). |
| `traded` | Boolean | Whether the pick changed hands before it was made. |
| `trade_note` | String | ESPN's note on a traded pick (e.g., "From CAR"); null when the pick was not traded. |
| `pick_status` | String | State of the pick (e.g., "SELECTION_MADE", "ON_THE_CLOCK"). |
| `athlete_id` | Int64 | ESPN athlete id of the drafted player (the athlete's alternativeId, else read from its uid), the id every other ESPN route takes; null before the pick is made, and on every NHL pick (ESPN lists NHL picks without the athlete). |
| `prospect_id` | Int64 | ESPN's id for the draft-prospect record, which differs from athlete_id. |
| `athlete_display_name` | String | Full name of the drafted player. |
| `position_id` | Int64 | ESPN position id of the drafted player. |
| `position_abbreviation` | String | Abbreviation of the drafted player's position (e.g., "PG", "QB"), looked up from the payload's positions list. |
| `athlete_height` | String | Height of the drafted player as ESPN displays it (e.g., 6'9"). |
| `athlete_weight` | String | Weight of the drafted player as ESPN displays it (e.g., "195 lbs"); null where ESPN gives none. |
| `prior_team_abbreviation` | String | Abbreviation of the player's team before the draft (a college, club or country, e.g., "USC"). |
| `prior_team_location` | String | Location name of the player's pre-draft team (e.g., "Iowa"). |
| `prior_team_name` | String | Name of the player's pre-draft team (e.g., "Hawkeyes"). |
| `league_affiliation` | String | League or country the player came from when not a US college (e.g., "France", "G League Ignite"). |
| `position_rank` | Int64 | ESPN's pre-draft rank of the player among prospects at the position. |
| `overall_rank` | Int64 | ESPN's pre-draft overall rank of the player among prospects. |
| `grade` | Int64 | ESPN's pre-draft scouting grade of the player (NFL; rare elsewhere). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_draft-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_draft-example}

```python
espn_nfl_draft(season=2024)
```

## espn_nfl_player_info

Athlete info.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/athletes/{athlete_id}`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/athletes/4239](https://site.api.espn.com/apis/site/v2/sports/football/nfl/athletes/4239)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_nfl_player_info-returns}

**`return_parsed=True`** (default) — the output of `parse_single_entity`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_player_info-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_player_info-example}

```python
espn_nfl_player_info(athlete_id='4239')
```

## espn_nfl_player_bio

Athlete bio.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/athletes/{athlete_id}/bio`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/athletes/4239/bio](https://site.api.espn.com/apis/site/v2/sports/football/nfl/athletes/4239/bio)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_nfl_player_bio-returns}

**`return_parsed=True`** (default) — the output of `parse_single_entity`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_player_bio-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_player_bio-example}

```python
espn_nfl_player_bio(athlete_id='4239')
```

## espn_nfl_player_news

Deprecated, removed in 0.4.0; use `espn_nfl_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame has no news either: call the overview with `return_parsed=False` and read the payload's `news` list.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/athletes/{athlete_id}/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/football/nfl/athletes/4239/news](https://site.api.espn.com/apis/site/v2/sports/football/nfl/athletes/4239/news)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_nfl_player_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the article. |
| `now_id` | String | ESPN 'now' feed id. |
| `content_key` | String | Internal content key. |
| `data_source_identifier` | String | Source-system identifier. |
| `type` | String | Article type (Story, Media, HeadlineNews, etc.). |
| `headline` | String | Article headline. |
| `description` | String | Article summary/description. |
| `last_modified` | String | Last-modified timestamp (ISO 8601). |
| `published` | String | Publish timestamp (ISO 8601). |
| `images` | String | Article images (list, stringified). |
| `categories` | String | Article categories (list, stringified). |
| `premium` | Boolean | Whether the article is premium/paywalled. |
| `byline` | String | Author byline string as published by ESPN. |
| `links_web_href` | String | Web article URL. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_player_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_player_news-example}

```python
espn_nfl_player_news(athlete_id='4239')
```

### See Also {#espn_nfl_player_news-see-also}

- [`espn_nfl_player_overview`](../web.md#espn_nfl_player_overview) — its replacement; this wrapper is deprecated.

## espn_nfl_standings

Standings.

**Endpoint URL:** `GET https://site.api.espn.com/apis/v2/sports/football/nfl/standings`

**Valid URL:** [https://site.api.espn.com/apis/v2/sports/football/nfl/standings](https://site.api.espn.com/apis/v2/sports/football/nfl/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `group` | `group` |  |  | `Y` | Conference or group id filter (e.g. an ESPN conference id). |
| `type` | `standings_type` |  |  | `Y` | Standings variant (e.g. 'by-division' or 'by-conference'). |

### Returns {#espn_nfl_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group_name` | String | Group name. |
| `group_abbreviation` | String | Group abbreviation. |
| `team_id` | Int64 | Team id. |
| `team_name` | String | Team name. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_display_name` | String | Team display name. |
| `team_location` | String | Team location. |
| `team_logo` | String | Team logo. |
| `clincher` | Float64 | Clincher. |
| `differential` | Float64 | Differential. |
| `games_behind` | Float64 | Games behind. |
| `losses` | Float64 | Losses. |
| `playoff_seed` | Float64 | Playoff seed. |
| `point_differential` | Float64 | Point differential. |
| `points_against` | Float64 | Points against. |
| `points_for` | Float64 | Points for. |
| `streak` | Float64 | Streak. |
| `ties` | Float64 | Number of matches the team has drawn. |
| `win_percent` | Float64 | Win percent. |
| `wins` | Float64 | Wins. |
| `division_losses` | Float64 | Number of games the team has lost against opponents within their own division. |
| `division_record` | Float64 | The team's composite win-loss-tie record against division opponents, serialized as a numeric value. |
| `division_ties` | Float64 | Number of games the team has tied against opponents within their own division. |
| `division_wins` | Float64 | Number of games the team has won against opponents within their own division. |
| `overall` | String | Overall. |
| `home` | String | Home. |
| `road` | String | Road. |
| `vs. div.` | String | Vs. div.. |
| `vs. conf.` | String | Vs. conf.. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_standings-example}

```python
espn_nfl_standings()
```

### See Also {#espn_nfl_standings-see-also}

- [`espn_nfl_standings_core`](../core/other.md#espn_nfl_standings_core) — the Core v2 `$ref` pointer to the current standings.
