---
title: College football — ESPN CDN API (cdn.espn.com)
sidebar_label: ESPN CDN API (cdn.espn.com)
description: "College football — ESPN CDN API (cdn.espn.com) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 24
toc_max_heading_level: 2
---
# College football — ESPN CDN API (cdn.espn.com)

`sportsdataverse.cfb` — 5 endpoints.

## espn_cfb_cdn_playbyplay

One game's espn.com play-by-play page data. The gamepackageJSON block is a Site v2 summary (header, boxscore, plays or drives, win probability, ...), so the parsed result is the same dict of frames that parse_summary returns.

**Endpoint URL:** `GET https://cdn.espn.com/core/college-football/playbyplay`

**Valid URL:** [https://cdn.espn.com/core/college-football/playbyplay?xhr=1&gameId=401628551](https://cdn.espn.com/core/college-football/playbyplay?xhr=1&gameId=401628551)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  | `Y` |  | ESPN game (event) id. |

### Returns {#espn_cfb_cdn_playbyplay-returns}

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
| `interceptions` | String | Passing interceptions. |
| `adj_qbr` | String | ESPN's Adjusted Quarterback Rating for the player, measuring overall passing efficiency on a 0-100 scale. |
| `rushing_attempts` | String | Number of rushing attempts (carries) by the player in the game. |
| `rushing_yards` | String | Team rushing yards. |
| `yards_per_rush_attempt` | String | Average rushing yards per carry for the player in the game. |
| `rushing_touchdowns` | String | Number of rushing touchdowns scored by the player in the box score. |
| `long_rushing` | String | Longest single rushing gain recorded by the player in the game. |
| `receptions` | String | Number of passes the player caught in the game. |
| `receiving_yards` | String | Total receiving yards gained by the player on catches in the game. |
| `yards_per_reception` | String | Average receiving yards gained per reception by the player in the box score. |
| `receiving_touchdowns` | String | Number of receiving touchdowns scored by the player in the box score. |
| `long_reception` | String | Longest single reception recorded by the player in the game. |
| `fumbles` | String | Number of fumbles committed by the player in the box score. |
| `fumbles_lost` | String | Number of fumbles by the player that the opponent recovered. |
| `fumbles_recovered` | String | Number of fumbles the player recovered in the game. |
| `total_tackles` | String | Total tackles recorded by the player, including both solo and assisted tackles. |
| `solo_tackles` | String | Number of unassisted tackles recorded by the player in the box score. |
| `sacks` | String | Team sacks. |
| `tackles_for_loss` | String | Number of tackles the player made behind the line of scrimmage for a loss of yards. |
| `passes_defended` | String | Number of pass plays disrupted or broken up by the defensive player in the game. |
| `hurries` | String | Number of times the player pressured the opposing passer into an early or errant throw. |
| `defensive_touchdowns` | String | Number of touchdowns scored by the player via defensive plays such as interception or fumble returns. |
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
| `field_goals_made/field_goal_attempts` | String | Field goal conversion ratio for the player, expressed as field goals made divided by attempts. |
| `field_goal_pct` | String | Percentage of field goal attempts the kicker made in the game, as a display string. |
| `long_field_goal_made` | String | Distance of the longest successful field goal kicked by the player in the game. |
| `extra_points_made/extra_point_attempts` | String | Extra point conversion ratio for the player, expressed as extra points made divided by attempts. |
| `total_kicking_points` | String | Total points contributed by the player through field goals and extra points in the game. |
| `punts` | String | Total number of punts executed by the player in the box score. |
| `punt_yards` | String | Total yardage of all punts executed by the player in the game. |
| `gross_avg_punt_yards` | String | Average gross punt distance before accounting for returns, recorded for the player in the game. |
| `touchbacks` | String | Number of punts or kick-offs by the player that resulted in the opposing team starting from their own end zone. |
| `punts_inside20` | String | Number of punts by the player that were downed or stopped inside the opposing team's 20-yard line. |
| `long_punt` | String | Distance of the longest individual punt executed by the player in the game. |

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

**header**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `uid` | String | Uid. |
| `time_valid` | Boolean | Time valid. |
| `competitions` | String | Competitions. |
| `links` | String | Links. |
| `week` | Int64 | Game week of the season. |
| `game_note` | String | Optional editorial note or context annotation attached to the game in the header. |
| `season_year` | Int64 | Season year. |
| `season_current` | Boolean | Season current. |
| `season_type` | Int64 | Season type. |
| `league_id` | Int64 | League id. |
| `league_uid` | String | League uid. |
| `league_name` | String | League name. |
| `league_abbreviation` | String | League abbreviation. |
| `league_midsize_name` | String | Medium-length display name for the league or competition as shown in the game header. |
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
| `overall` | String | Team's overall record as a display string: wins-losses, or wins-draws-losses in soccer (e.g., "26-7-5"). |
| `vs. conf.` | String | Team's record against conference opponents, shown as part of the standings snapshot in the box score. |

**broadcasts**

| col_name | type | description |
|---|---|---|
| `station` | String | Broadcast station or feed as the payload names it: a network or streaming name for most feeds (e.g., "ESPN+"), a numeric feed id for some radio feeds. |
| `station_key` | String | Machine-readable key identifying the broadcasting station airing the game. |
| `lang` | String | Language code of the broadcast (e.g., "en"). |
| `region` | String | Broadcast region code. |
| `is_national` | Boolean | Boolean flag indicating whether the broadcast is a nationally distributed feed. |
| `type_id` | Int64 | Type id. |
| `type_short_name` | String | Short label for the broadcast medium (e.g., "TV", "Radio"). |
| `type_long_name` | String | Full label for the broadcast medium (e.g., "Radio"). |
| `type_slug` | String | URL-style slug for the broadcast medium (e.g., "radio"). |
| `market_id` | Int64 | ESPN futures-market identifier. |
| `market_type` | String | Geographic market type (e.g. `National`). |
| `media_call_letters` | String | Call letters of the broadcast outlet (e.g., "ERADM"). |
| `media_name` | String | Name of the broadcast outlet or network (e.g., "ESPN Radio"). |
| `media_short_name` | String | Short name of the broadcast outlet or network (e.g., "ESPN"). |

**format**

| col_name | type | description |
|---|---|---|
| `regulation_periods` | Int64 | Regulation periods. |
| `regulation_display_name` | String | Regulation display name. |
| `regulation_slug` | String | Regulation slug. |
| `regulation_clock` | Float64 | Regulation clock. |
| `overtime_display_name` | String | Overtime display name. |
| `overtime_slug` | String | Overtime slug. |
| `sudden_death_periods` | Int64 | Number of sudden-death overtime periods defined in the game format rules. |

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
| `links_web_href` | String | Links web href. |
| `links_web_self_href` | String | URL for the canonical web page of the associated article or editorial content. |
| `links_web_self_dsi_href` | String | Data-source-identified URL for the web page of the associated article content. |
| `links_api_self_href` | String | Links api self href. |
| `links_api_artwork_href` | String | API endpoint URL for artwork or imagery associated with the article. |
| `links_sportscenter_href` | String | URL for the article's page on ESPN's SportsCenter platform. |
| `byline` | String | Byline. |
| `links_mobile_href` | String | Links mobile href. |
| `links_app_sportscenter_href` | String | Links app sportscenter href. |

**drives**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `description` | String | Description. |
| `yards` | Int64 | Total yards gained on the drive. |
| `is_score` | Boolean | Whether the drive ended in a score. |
| `offensive_plays` | Int64 | Number of offensive plays run during the drive (e.g., 18). |
| `result` | String | Drive result code (e.g. `PUNT`, `TD`). |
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
| `end_yard_line` | Int64 | Yard line at the end of the play. |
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
| `end_yard_line` | Int64 | Yard line at the end of the play. |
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
| `point_after_attempt_id` | Int64 | Point-after-attempt id on a scoring play. |
| `point_after_attempt_text` | String | Point-after-attempt text (e.g. `Extra Point Good`). |
| `point_after_attempt_abbreviation` | String | Point-after-attempt abbreviation. |
| `point_after_attempt_value` | Float64 | Points added by the point-after attempt. |
| `media_id` | Int64 | ESPN media id for the outlet. |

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

### Raises {#espn_cfb_cdn_playbyplay-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cfb_cdn_playbyplay-example}

```python
espn_cfb_cdn_playbyplay(game_id='401628551')
```

## espn_cfb_cdn_boxscore

One game's espn.com box-score page data, parsed like a Site v2 summary. For football the drives and scoring plays are only on the playbyplay page.

**Endpoint URL:** `GET https://cdn.espn.com/core/college-football/boxscore`

**Valid URL:** [https://cdn.espn.com/core/college-football/boxscore?xhr=1&gameId=401628551](https://cdn.espn.com/core/college-football/boxscore?xhr=1&gameId=401628551)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  | `Y` |  | ESPN game (event) id. |

### Returns {#espn_cfb_cdn_boxscore-returns}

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
| `interceptions` | String | Passing interceptions. |
| `adj_qbr` | String | ESPN's Adjusted Quarterback Rating for the player, measuring overall passing efficiency on a 0-100 scale. |
| `rushing_attempts` | String | Number of rushing attempts (carries) by the player in the game. |
| `rushing_yards` | String | Team rushing yards. |
| `yards_per_rush_attempt` | String | Average rushing yards per carry for the player in the game. |
| `rushing_touchdowns` | String | Number of rushing touchdowns scored by the player in the box score. |
| `long_rushing` | String | Longest single rushing gain recorded by the player in the game. |
| `receptions` | String | Number of passes the player caught in the game. |
| `receiving_yards` | String | Total receiving yards gained by the player on catches in the game. |
| `yards_per_reception` | String | Average receiving yards gained per reception by the player in the box score. |
| `receiving_touchdowns` | String | Number of receiving touchdowns scored by the player in the box score. |
| `long_reception` | String | Longest single reception recorded by the player in the game. |
| `fumbles` | String | Number of fumbles committed by the player in the box score. |
| `fumbles_lost` | String | Number of fumbles by the player that the opponent recovered. |
| `fumbles_recovered` | String | Number of fumbles the player recovered in the game. |
| `total_tackles` | String | Total tackles recorded by the player, including both solo and assisted tackles. |
| `solo_tackles` | String | Number of unassisted tackles recorded by the player in the box score. |
| `sacks` | String | Team sacks. |
| `tackles_for_loss` | String | Number of tackles the player made behind the line of scrimmage for a loss of yards. |
| `passes_defended` | String | Number of pass plays disrupted or broken up by the defensive player in the game. |
| `hurries` | String | Number of times the player pressured the opposing passer into an early or errant throw. |
| `defensive_touchdowns` | String | Number of touchdowns scored by the player via defensive plays such as interception or fumble returns. |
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
| `field_goals_made/field_goal_attempts` | String | Field goal conversion ratio for the player, expressed as field goals made divided by attempts. |
| `field_goal_pct` | String | Percentage of field goal attempts the kicker made in the game, as a display string. |
| `long_field_goal_made` | String | Distance of the longest successful field goal kicked by the player in the game. |
| `extra_points_made/extra_point_attempts` | String | Extra point conversion ratio for the player, expressed as extra points made divided by attempts. |
| `total_kicking_points` | String | Total points contributed by the player through field goals and extra points in the game. |
| `punts` | String | Total number of punts executed by the player in the box score. |
| `punt_yards` | String | Total yardage of all punts executed by the player in the game. |
| `gross_avg_punt_yards` | String | Average gross punt distance before accounting for returns, recorded for the player in the game. |
| `touchbacks` | String | Number of punts or kick-offs by the player that resulted in the opposing team starting from their own end zone. |
| `punts_inside20` | String | Number of punts by the player that were downed or stopped inside the opposing team's 20-yard line. |
| `long_punt` | String | Distance of the longest individual punt executed by the player in the game. |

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

**header**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `uid` | String | Uid. |
| `time_valid` | Boolean | Time valid. |
| `competitions` | String | Competitions. |
| `links` | String | Links. |
| `week` | Int64 | Game week of the season. |
| `game_note` | String | Optional editorial note or context annotation attached to the game in the header. |
| `season_year` | Int64 | Season year. |
| `season_current` | Boolean | Season current. |
| `season_type` | Int64 | Season type. |
| `league_id` | Int64 | League id. |
| `league_uid` | String | League uid. |
| `league_name` | String | League name. |
| `league_abbreviation` | String | League abbreviation. |
| `league_midsize_name` | String | Medium-length display name for the league or competition as shown in the game header. |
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
| `overall` | String | Team's overall record as a display string: wins-losses, or wins-draws-losses in soccer (e.g., "26-7-5"). |
| `vs. conf.` | String | Team's record against conference opponents, shown as part of the standings snapshot in the box score. |

**broadcasts**

| col_name | type | description |
|---|---|---|
| `station` | String | Broadcast station or feed as the payload names it: a network or streaming name for most feeds (e.g., "ESPN+"), a numeric feed id for some radio feeds. |
| `station_key` | String | Machine-readable key identifying the broadcasting station airing the game. |
| `lang` | String | Language code of the broadcast (e.g., "en"). |
| `region` | String | Broadcast region code. |
| `is_national` | Boolean | Boolean flag indicating whether the broadcast is a nationally distributed feed. |
| `type_id` | Int64 | Type id. |
| `type_short_name` | String | Short label for the broadcast medium (e.g., "TV", "Radio"). |
| `type_long_name` | String | Full label for the broadcast medium (e.g., "Radio"). |
| `type_slug` | String | URL-style slug for the broadcast medium (e.g., "radio"). |
| `market_id` | Int64 | ESPN futures-market identifier. |
| `market_type` | String | Geographic market type (e.g. `National`). |
| `media_call_letters` | String | Call letters of the broadcast outlet (e.g., "ERADM"). |
| `media_name` | String | Name of the broadcast outlet or network (e.g., "ESPN Radio"). |
| `media_short_name` | String | Short name of the broadcast outlet or network (e.g., "ESPN"). |

**format**

| col_name | type | description |
|---|---|---|
| `regulation_periods` | Int64 | Regulation periods. |
| `regulation_display_name` | String | Regulation display name. |
| `regulation_slug` | String | Regulation slug. |
| `regulation_clock` | Float64 | Regulation clock. |
| `overtime_display_name` | String | Overtime display name. |
| `overtime_slug` | String | Overtime slug. |
| `sudden_death_periods` | Int64 | Number of sudden-death overtime periods defined in the game format rules. |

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
| `links_web_href` | String | Links web href. |
| `links_web_self_href` | String | URL for the canonical web page of the associated article or editorial content. |
| `links_web_self_dsi_href` | String | Data-source-identified URL for the web page of the associated article content. |
| `links_api_self_href` | String | Links api self href. |
| `links_api_artwork_href` | String | API endpoint URL for artwork or imagery associated with the article. |
| `links_sportscenter_href` | String | URL for the article's page on ESPN's SportsCenter platform. |
| `byline` | String | Byline. |
| `links_mobile_href` | String | Links mobile href. |
| `links_app_sportscenter_href` | String | Links app sportscenter href. |

**drives**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `description` | String | Description. |
| `yards` | Int64 | Total yards gained on the drive. |
| `is_score` | Boolean | Whether the drive ended in a score. |
| `offensive_plays` | Int64 | Number of offensive plays run during the drive (e.g., 18). |
| `result` | String | Drive result code (e.g. `PUNT`, `TD`). |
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
| `end_yard_line` | Int64 | Yard line at the end of the play. |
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
| `end_yard_line` | Int64 | Yard line at the end of the play. |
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
| `point_after_attempt_id` | Int64 | Point-after-attempt id on a scoring play. |
| `point_after_attempt_text` | String | Point-after-attempt text (e.g. `Extra Point Good`). |
| `point_after_attempt_abbreviation` | String | Point-after-attempt abbreviation. |
| `point_after_attempt_value` | Float64 | Points added by the point-after attempt. |
| `media_id` | Int64 | ESPN media id for the outlet. |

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

### Raises {#espn_cfb_cdn_boxscore-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cfb_cdn_boxscore-example}

```python
espn_cfb_cdn_boxscore(game_id='401628551')
```

## espn_cfb_cdn_schedule

espn.com schedule page data, one row per game: up to 7 days starting at `date` (mbb and wbb: that day only; cfb and nfl: one week).

**Endpoint URL:** `GET https://cdn.espn.com/core/college-football/schedule`

**Valid URL:** [https://cdn.espn.com/core/college-football/schedule?xhr=1&week=12&year=2024&seasontype=2](https://cdn.espn.com/core/college-football/schedule?xhr=1&week=12&year=2024&seasontype=2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `date` | `date` |  |  | `Y` | Single date (YYYYMMDD). Ignored by cfb and nfl, which are week-oriented. Defaults to today. |
| `week` | `week` |  |  | `Y` | Week number (cfb and nfl). |
| `year` | `season` |  |  | `Y` | Season year that `week` belongs to (cfb and nfl); pass `week` too, or ESPN picks one. |
| `seasontype` | `season_type` |  |  | `Y` | Season phase for `week`: 1=preseason, 2=regular season, 3=postseason (cfb and nfl). For cfb and nfl, the wrapper sends 2 when `week` is given without it. |

### Returns {#espn_cfb_cdn_schedule-returns}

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

### Raises {#espn_cfb_cdn_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cfb_cdn_schedule-example}

```python
espn_cfb_cdn_schedule(season=2024, week=12, season_type=2)
```

## espn_cfb_cdn_scoreboard

espn.com scoreboard page data for one day (one week for football), one row per game. The page's sbData block is a Site v2 scoreboard payload.

**Endpoint URL:** `GET https://cdn.espn.com/core/college-football/scoreboard`

**Valid URL:** [https://cdn.espn.com/core/college-football/scoreboard?xhr=1&week=12&year=2024&seasontype=2](https://cdn.espn.com/core/college-football/scoreboard?xhr=1&week=12&year=2024&seasontype=2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `date` | `date` |  |  | `Y` | Single date (YYYYMMDD). Ignored by cfb and nfl, which are week-oriented. Defaults to today. |
| `week` | `week` |  |  | `Y` | Week number (cfb and nfl). |
| `year` | `season` |  |  | `Y` | Season year that `week` belongs to (cfb and nfl); pass `week` too, or ESPN picks one. |
| `seasontype` | `season_type` |  |  | `Y` | Season phase for `week`: 1=preseason, 2=regular season, 3=postseason (cfb and nfl). For cfb and nfl, the wrapper sends 2 when `week` is given without it. |

### Returns {#espn_cfb_cdn_scoreboard-returns}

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

### Raises {#espn_cfb_cdn_scoreboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cfb_cdn_scoreboard-example}

```python
espn_cfb_cdn_scoreboard(season=2024, week=12, season_type=2)
```

## espn_cfb_cdn_rankings

espn.com poll rankings page data: every poll (AP, Coaches, FCS, Division II and III) for one week, one row per ranked or vote-receiving team.

**Endpoint URL:** `GET https://cdn.espn.com/core/college-football/rankings`

**Valid URL:** [https://cdn.espn.com/core/college-football/rankings?xhr=1&week=5&year=2024&seasontype=2](https://cdn.espn.com/core/college-football/rankings?xhr=1&week=5&year=2024&seasontype=2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `week` | `week` |  |  | `Y` | Poll week. Without it ESPN picks one: the current poll for the current season, not necessarily the last one for a past `season`. The final poll is week 1 of season_type 3. |
| `year` | `season` |  |  | `Y` | Season year. Defaults to the current season. |
| `seasontype` | `season_type` |  |  | `Y` | Season phase: 1=preseason, 2=regular season, 3=postseason (needs `week`). The wrapper sends 2 when `week` or `season` is given without it. |

### Returns {#espn_cfb_cdn_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `poll_id` | Int64 | ESPN poll id, e.g. 1 = AP Top 25, 2 = AFCA Coaches Poll, 20 = FCS Coaches Poll, 11 / 12 = AFCA Division II / III Coaches Poll. |
| `poll_name` | String | Full poll name, e.g. 'AP Top 25', 'AFCA Coaches Poll', 'FCS Coaches Poll'. |
| `poll_short_name` | String | Short poll label, e.g. 'AP Poll'. |
| `ranked` | Boolean | TRUE for the poll's ranked teams; FALSE for teams that only received votes, whose rows carry just the team name and points. |
| `team_id` | Int64 | ESPN team id (Int64, like scoreboard home_id / away_id), read from team_url. Null on vote-receiving rows and on teams ESPN does not link (most Division II and III entries), so join on it only where present. |
| `team_display_name` | String | Team name as the poll page shows it. |
| `trend` | String | Movement since the previous poll as ESPN prints it, e.g. '+3', '-2', or '-' for no change. |
| `formatted_record` | String | Team's win-loss record at the poll date, e.g. '4-0'. |
| `first_place_votes` | Int64 | First-place votes received. Null on vote-receiving rows. |
| `rank` | Int64 | Position in the poll (1 = top). Null on vote-receiving rows. |
| `previous_rank` | Int64 | Position in the previous week's poll. Null on vote-receiving rows. |
| `team_abbreviation` | String | Short team code ESPN displays, e.g. 'TEX'. |
| `team_url` | String | espn.com team page URL. Absent for teams ESPN does not link. |
| `team_logo` | String | URL of the team logo on ESPN's CDN. |
| `points` | Int64 | Poll points received. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cfb_cdn_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cfb_cdn_rankings-example}

```python
espn_cfb_cdn_rankings(season=2024, week=5, season_type=2)
```
