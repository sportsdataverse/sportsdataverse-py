---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: boxscore–player"
sidebar_label: "Playbook: boxscore–player"
sidebar_position: 3
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: boxscore–player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: boxscore–player

**See also** (this API family):

- [cfbfastR](https://cfbfastR.sportsdataverse.org) — R sister package for college football
- [Yahoo Sports](https://sports.yahoo.com) — data origin (unofficial, undocumented endpoints)

## yahoo_playbook_boxscore

Yahoo shangrila persisted query `playbookBoxscore` -> tables: football_positions, football_stat_types, games

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscore`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscore](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscore)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |
| `standingsSeasonPhases` | `standings_season_phases` |  |  | `Y` | standingsSeasonPhases query parameter. |
| `imageHeight` | `image_height` |  |  | `Y` | imageHeight query parameter. |
| `imageWidth` | `image_width` |  |  | `Y` | imageWidth query parameter. |
| `isBaseball` | `is_baseball` |  |  | `Y` | isBaseball query parameter. |
| `isFootball` | `is_football` |  |  | `Y` | isFootball query parameter. |
| `isProBasketball` | `is_pro_basketball` |  |  | `Y` | isProBasketball query parameter. |
| `isCollegeBasketball` | `is_college_basketball` |  |  | `Y` | isCollegeBasketball query parameter. |
| `isHockey` | `is_hockey` |  |  | `Y` | isHockey query parameter. |
| `isSoccer` | `is_soccer` |  |  | `Y` | isSoccer query parameter. |
| `eventState` | `event_state` |  |  | `Y` | eventState query parameter. |

### Returns {#yahoo_playbook_boxscore-returns}

**`return_parsed=True`** (default) — A dict of polars/pandas DataFrames keyed by the payload's `data` collections (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**football_positions**

| col_name | type | description |
|---|---|---|
| `position_id` | String | Yahoo position key for a football position (e.g., "WIDE_RECEIVER"). |
| `name` | String | Full name of the football position (e.g., "Wide Receiver"). |
| `abbreviation` | String | Short abbreviation for the row's entity. It is the position abbreviation (e.g., "WR") in the positions frame, the stat's in-category abbreviation (e.g., "Yds") in the stat-types frame, and the team abbreviation in the games frame. |

**football_stat_types**

| col_name | type | description |
|---|---|---|
| `stat_id` | String | Yahoo stat-type key the leader board is built on (e.g., "PASSING_YARDS", "GAMES_RUSHING"). |
| `abbreviation` | String | Short abbreviation for the row's entity. It is the position abbreviation (e.g., "WR") in the positions frame, the stat's in-category abbreviation (e.g., "Yds") in the stat-types frame, and the team abbreviation in the games frame. |
| `display_name` | String | Display label for the row. It is the stat type's full name (e.g., "Passing Yards") in the stat-types frame and the matchup title in away @ home form (e.g., "Idaho @ Montana") in the games frame. |
| `short_name` | String | Short label for the stat type as shown within its category (e.g., "Yards"). |
| `context_agnostic_abbreviation` | String | Abbreviation for the statistic that still reads correctly outside its category (e.g., "PassYds" where the in-category abbreviation is only "Yds"). |
| `sort_order` | String |  |

**games**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Yahoo composite game id (e.g., "ncaaf.g.202509270116"). |
| `display_name` | String | Display label for the row. It is the stat type's full name (e.g., "Passing Yards") in the stat-types frame and the matchup title in away @ home form (e.g., "Idaho @ Montana") in the games frame. |
| `display_result` | String | Game score formatted as away score, then home score (e.g., "30-41"). |
| `sport_name` | String | Name of the sport the game is played in (e.g., "Football"). |
| `league_name` | String | Name of the league the game belongs to (e.g., "College Football"). |
| `league_full_name` | String | Full league name (e.g., "NCAA Football"). |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_short_name` | String | Short uppercase league label (e.g., "NCAAF"). |
| `league_sport` | String | Sport the league belongs to (e.g., "football"). |
| `league_alias` | String | JSON-encoded Yahoo alias object for the league, carrying its site URL and path. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `special_event_type` | String | Marker identifying a special framing for the game, such as a bowl game or neutral-site showcase. |
| `away_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.114"). |
| `basic_away_team_abbreviation` | String | Short abbreviation for the away team used in compact displays, as carried on the boxscore's lightweight team node. |
| `basic_away_team_display_name` | String | Display name of the away team as shown on the scoreboard, as carried on the boxscore's lightweight team node. |
| `basic_away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"), as carried on the boxscore's lightweight team node. |
| `basic_away_team_team_logo_white` | String | JSON-encoded image node for the away team's white knockout logo, used on dark backgrounds, as carried on the boxscore's lightweight team node. |
| `basic_away_team_team_logo` | String | JSON-encoded image node for the away team's standard logo, as carried on the boxscore's lightweight team node. |
| `basic_away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season, as carried on the boxscore's lightweight team node. |
| `basic_away_team_nickname` | String | Nickname or mascot of the away team, as carried on the boxscore's lightweight team node. |
| `basic_away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `basic_away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `away_team_full_name` | String | Full name of the away team, combining location and nickname (e.g., "Idaho Vandals"). |
| `away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"). |
| `away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_display_name` | String | Display name of the away team as shown on the scoreboard (e.g., "Idaho"). |
| `away_team_abbreviation` | String | Short abbreviation for the away team used in compact displays (e.g., "IDHO"). |
| `away_team_location` | String | School or city name portion of the away team's name (e.g., "Idaho"). |
| `away_team_alias` | String | JSON-encoded Yahoo alias object for the away team, carrying its site URL and path. |
| `away_team_nickname` | String | Nickname or mascot of the away team (e.g., "Vandals"). |
| `away_team_last_games` | String | JSON-encoded list of the away team's most recently completed games. |
| `away_team_team_logo_white` | String | JSON-encoded image node for the away team's white knockout logo, used on dark backgrounds. |
| `away_team_team_logo` | String | JSON-encoded image node for the away team's standard logo. |
| `away_team_team_logo_white_large` | String | JSON-encoded image node for the large-format white knockout away-team logo. |
| `away_team_team_logo_large` | String | JSON-encoded image node for the large-format away-team logo. |
| `away_team_team_standings` | String | JSON-encoded standings node for the away team, carrying its record, position and streak. |
| `away_team_gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the away team's games. |
| `away_team_injured_players` | String | JSON-encoded list of away-team players currently carrying an injury designation. |
| `away_team_rank_polls` | String | JSON-encoded list of the poll rankings the away team currently holds. |
| `away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season. |
| `away_team_record` | String |  |
| `home_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.116"). |
| `basic_home_team_abbreviation` | String | Short abbreviation for the home team used in compact displays, as carried on the boxscore's lightweight team node. |
| `basic_home_team_display_name` | String | Display name of the home team as shown on the scoreboard, as carried on the boxscore's lightweight team node. |
| `basic_home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"), as carried on the boxscore's lightweight team node. |
| `basic_home_team_team_logo_white` | String | JSON-encoded image node for the home team's white knockout logo, used on dark backgrounds, as carried on the boxscore's lightweight team node. |
| `basic_home_team_team_logo` | String | JSON-encoded image node for the home team's standard logo, as carried on the boxscore's lightweight team node. |
| `basic_home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season, as carried on the boxscore's lightweight team node. |
| `basic_home_team_nickname` | String | Nickname or mascot of the home team, as carried on the boxscore's lightweight team node. |
| `basic_home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `basic_home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `home_team_full_name` | String | Full name of the home team, combining location and nickname (e.g., "Montana Grizzlies"). |
| `home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"). |
| `home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_display_name` | String | Display name of the home team as shown on the scoreboard (e.g., "Montana"). |
| `home_team_abbreviation` | String | Short abbreviation for the home team used in compact displays (e.g., "MONT"). |
| `home_team_location` | String | School or city name portion of the home team's name (e.g., "Montana"). |
| `home_team_alias` | String | JSON-encoded Yahoo alias object for the home team, carrying its site URL and path. |
| `home_team_nickname` | String | Nickname or mascot of the home team (e.g., "Grizzlies"). |
| `home_team_last_games` | String | JSON-encoded list of the home team's most recently completed games. |
| `home_team_team_logo_white` | String | JSON-encoded image node for the home team's white knockout logo, used on dark backgrounds. |
| `home_team_team_logo` | String | JSON-encoded image node for the home team's standard logo. |
| `home_team_team_logo_white_large` | String | JSON-encoded image node for the large-format white knockout home-team logo. |
| `home_team_team_logo_large` | String | JSON-encoded image node for the large-format home-team logo. |
| `home_team_team_standings` | String | JSON-encoded standings node for the home team, carrying its record, position and streak. |
| `home_team_gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the home team's games. |
| `home_team_injured_players` | String | JSON-encoded list of home-team players currently carrying an injury designation. |
| `home_team_rank_polls` | String | JSON-encoded list of the poll rankings the home team currently holds. |
| `home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season. |
| `home_team_record` | String |  |
| `away_score` | Int64 | Points scored by the away team, either the final total or the total so far. |
| `home_score` | Int64 | Points scored by the home team, either the final total or the total so far. |
| `start_time` | String | Scheduled kickoff as an ISO 8601 timestamp with UTC offset (e.g., "2025-09-27T21:15:00-05:00"). |
| `start_date` | String | Scheduled game date with its UTC offset appended (e.g., "2025-09-27-05:00"). |
| `if_necessary` | String |  |
| `status` | String | Machine-readable game status code (e.g., "FINAL"). |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `full_status_display_name` | String | Long-form game status label including overtime and date context (e.g., "Final/OT"). |
| `season` | Int64 | Season year the game belongs to (e.g., 2025). |
| `season_phase` | String | Phase of the season the game falls in (e.g., "season.phase.season"). |
| `time_left` | String | Game clock remaining in the current period (e.g., ":00.0"). |
| `is_halftime` | Boolean | Flag indicating that the game is currently stopped at halftime. |
| `tournament_id` | String |  |
| `week` | Int64 | Week number of the season in which the game is played. |
| `playoff_series` | String | JSON-encoded playoff-series node the game belongs to. |
| `winning_team_id` | String | Composite Yahoo team id of the side that won the game (e.g., "ncaaf.t.29"). |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `news_break_subtext` | String | Secondary line of the news-break banner attached to the game. |
| `news_break_title` | String | Headline of the news-break banner attached to the game. |
| `news_break_url` | String | URL of the article behind the game's news-break banner. |
| `news_break_uuid` | String | Yahoo content UUID of the article behind the game's news-break banner. |
| `brief` | String | Short editorial blurb summarizing the game's state or result. |
| `event_extended_display_name` | String | Long-form event title used for marquee games, such as a bowl or rivalry name. |
| `game_odds_summary_pregame_odds_display` | String | Pregame line formatted for display (e.g., "MICH -6.5"). |
| `game_odds_summary_favorite_id` | String | Yahoo composite team id of the pregame betting favorite. |
| `game_odds_summary_underdog_team_predicted_score` | String | Projected final score for the betting underdog implied by the pregame line. |
| `game_odds_summary_favorite_team_predicted_score` | String | Projected final score for the betting favorite implied by the pregame line. |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `partial_game_bets` | String | JSON-encoded list of in-game betting markets covering only part of the game, such as halves or quarters. |
| `venue_display_name` | String | Name of the venue hosting the event. |
| `venue_city` | String | City where the venue is located (e.g., "Missoula"). |
| `venue_cover_type` | String | Whether the venue is open-air, domed or fitted with a retractable roof. |
| `venue_state` | String | State or province abbreviation of the venue's location (e.g., "MT"). |
| `venue_venue_id` | String | Yahoo identifier of the venue hosting the event. |
| `venue_country` | String | Country the venue is located in. |
| `tv_coverage` | String | Network carrying the game, as a short broadcast abbreviation (e.g., "CBS", "ESPN"). |
| `weather` | String |  |
| `regular_season_series_series_score` | String | Formatted head-to-head record for the regular-season series between the two teams (e.g., "1-1"). |
| `regular_season_series_games` | String | JSON-encoded list of the games making up the regular-season series between the two teams. |
| `regular_season_series_first_home_team_id` | String | Yahoo team id of the side that hosted the first meeting of the regular-season series. |
| `regular_season_series_first_home_team_wins` | String | Wins recorded across the regular-season series by the side that hosted the first meeting. |
| `regular_season_series_first_away_team_id` | String | Yahoo team id of the side that visited in the first meeting of the regular-season series. |
| `regular_season_series_first_away_team_wins` | String | Wins recorded across the regular-season series by the side that visited in the first meeting. |
| `regular_season_series_winning_team_id` | String | Yahoo team id of the side leading, or having won, the regular-season series. |
| `game_win_probability_time_line_win_probability_timeline` | String | JSON-encoded series of win-probability observations across the course of the game. |
| `current_period_short_display_name` | String | Abbreviated label for the period in progress (e.g., "4th"). |
| `current_period_period` | String | Ordinal number of the period currently in progress within the game. |
| `current_period_display_name` | String | Full label for the period in progress (e.g., "4th Quarter"). |
| `current_period_overtime` | String | Flag indicating that the period in progress is an overtime period. |
| `regulation_periods` | String |  |
| `away_team_lineup` | String | JSON-encoded starting lineup fielded by the away team. |
| `home_team_lineup` | String | JSON-encoded starting lineup fielded by the home team. |
| `game_ticket_price` | String | Lowest available ticket price for the game from the Gametime affiliate feed, in US dollars. |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `game_coverage` | String | JSON-encoded node describing which live feeds Yahoo carries for the game. |
| `down` | String | Current down for the team with the ball; null when no live down is available, such as a final game. |
| `distance` | String | Yards needed for a first down; null when no live down-and-distance is available, such as a final game. |
| `field_position` | String | Ball spot expressed on Yahoo's 0-100 field scale, measured toward the offense's target goal line. |
| `field_position_display_name` | String | Ball spot rendered the way a scoreboard shows it (e.g., "MICH 35"). |
| `home_timeouts_remaining` | Int64 | Number of timeouts the home team has left. |
| `away_timeouts_remaining` | Int64 | Number of timeouts the away team has left. |
| `timeouts_granted` | Int64 | Number of timeouts granted so far in the current period. |
| `team_possessing_ball` | String | Yahoo team id of the side currently possessing the ball. |
| `away_line_score` | String | JSON-encoded per-period scoring line for the away team. |
| `home_line_score` | String | JSON-encoded per-period scoring line for the home team. |
| `first_play` | String | JSON-encoded first play of the game or of the current period. |
| `last_play` | String |  |
| `recap_videos` | String | JSON-encoded list of recap videos published for the game. |
| `play_by_play` | String | JSON-encoded data-island pointer to the game's play-by-play collection in the same editorial payload. |
| `drives` | String | JSON-encoded data-island pointer to the game's drive collection; football only. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_boxscore-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_boxscore-example}

```python
yahoo_playbook_boxscore()
```

## yahoo_playbook_boxscore_poll

Yahoo shangrila persisted query `playbookBoxscorePoll` -> tables: games, football_positions, football_stat_types

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscorePoll`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscorePoll](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscorePoll)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |
| `standingsSeasonPhases` | `standings_season_phases` |  |  | `Y` | standingsSeasonPhases query parameter. |
| `isBaseball` | `is_baseball` |  |  | `Y` | isBaseball query parameter. |
| `isFootball` | `is_football` |  |  | `Y` | isFootball query parameter. |
| `isProBasketball` | `is_pro_basketball` |  |  | `Y` | isProBasketball query parameter. |
| `isCollegeBasketball` | `is_college_basketball` |  |  | `Y` | isCollegeBasketball query parameter. |
| `isHockey` | `is_hockey` |  |  | `Y` | isHockey query parameter. |
| `isSoccer` | `is_soccer` |  |  | `Y` | isSoccer query parameter. |
| `eventState` | `event_state` |  |  | `Y` | eventState query parameter. |

### Returns {#yahoo_playbook_boxscore_poll-returns}

**`return_parsed=True`** (default) — A dict of polars/pandas DataFrames keyed by the payload's `data` collections (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**games**

| col_name | type | description |
|---|---|---|
| `game_id` | String |  |
| `display_name` | String |  |
| `season` | Int64 |  |
| `season_phase` | String | Phase of the season the game falls in (e.g., "season.phase.season"). |
| `away_score` | Int64 |  |
| `away_team_record` | String |  |
| `away_team_id` | String |  |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `partial_game_bets` | String | JSON-encoded list of in-game betting markets covering only part of the game, such as halves or quarters. |
| `brief` | String | Short editorial blurb summarizing the game's state or result. |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `home_score` | Int64 |  |
| `home_team_record` | String |  |
| `home_team_id` | String |  |
| `start_date` | String |  |
| `start_time` | String |  |
| `status` | String |  |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `full_status_display_name` | String | Long-form game status label including overtime and date context (e.g., "Final/OT"). |
| `time_left` | String |  |
| `is_halftime` | Boolean | Flag indicating that the game is currently stopped at halftime. |
| `regulation_periods` | String |  |
| `away_team_lineup` | String | JSON-encoded starting lineup fielded by the away team. |
| `home_team_lineup` | String | JSON-encoded starting lineup fielded by the home team. |
| `winning_team_id` | String | Composite Yahoo team id of the side that won the game (e.g., "ncaaf.t.29"). |
| `at_bat_pitches` | String |  |
| `away_line_score` | String | JSON-encoded per-period scoring line for the away team. |
| `due_up_players` | String |  |
| `home_line_score` | String | JSON-encoded per-period scoring line for the home team. |
| `play_by_play` | String | JSON-encoded data-island pointer to the game's play-by-play collection in the same editorial payload. |
| `runner_on_first_base_id` | String |  |
| `runner_on_second_base_id` | String |  |
| `runner_on_third_base_id` | String |  |
| `balls` | String |  |
| `strikes` | String |  |
| `outs` | String |  |
| `league_name` | String |  |
| `league_full_name` | String | Full league name (e.g., "NCAA Football"). |
| `sport_name` | String |  |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `basic_away_team_abbreviation` | String | Short abbreviation for the away team used in compact displays, as carried on the boxscore's lightweight team node. |
| `basic_away_team_display_name` | String | Display name of the away team as shown on the scoreboard, as carried on the boxscore's lightweight team node. |
| `basic_away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"), as carried on the boxscore's lightweight team node. |
| `basic_away_team_team_logo_white_url` | String |  |
| `basic_away_team_team_logo_url` | String |  |
| `basic_away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season, as carried on the boxscore's lightweight team node. |
| `basic_away_team_nickname` | String | Nickname or mascot of the away team, as carried on the boxscore's lightweight team node. |
| `basic_away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `basic_away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `away_team_full_name` | String |  |
| `away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"). |
| `away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_display_name` | String |  |
| `away_team_abbreviation` | String |  |
| `away_team_location` | String |  |
| `away_team_alias_url` | String |  |
| `away_team_nickname` | String |  |
| `away_team_team_logo_white_url` | String |  |
| `away_team_team_logo_url` | String |  |
| `away_team_team_logo_white_large_url` | String |  |
| `away_team_team_logo_large_url` | String |  |
| `away_team_team_standings_team_record_wins` | Int64 |  |
| `away_team_team_standings_team_record_games_played` | Int64 |  |
| `away_team_team_standings_team_record_ties` | String |  |
| `away_team_team_standings_team_record_display_name` | String |  |
| `away_team_team_standings_team_record_league_id` | String |  |
| `away_team_team_standings_team_record_team_id` | String |  |
| `away_team_team_standings_team_record_season` | Int64 |  |
| `away_team_team_standings_team_record_losses` | Int64 |  |
| `away_team_team_standings_team_record_played` | Int64 |  |
| `away_team_team_standings_team_record_win_pct` | String |  |
| `away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season. |
| `game_odds_summary_pregame_odds_display` | String | Pregame line formatted for display (e.g., "MICH -6.5"). |
| `game_odds_summary_favorite_id` | String | Yahoo composite team id of the pregame betting favorite. |
| `game_odds_summary_underdog_team_predicted_score` | String | Projected final score for the betting underdog implied by the pregame line. |
| `game_odds_summary_favorite_team_predicted_score` | String | Projected final score for the betting favorite implied by the pregame line. |
| `home_team_full_name` | String |  |
| `home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"). |
| `home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_display_name` | String |  |
| `home_team_abbreviation` | String |  |
| `home_team_location` | String |  |
| `home_team_alias_url` | String |  |
| `home_team_nickname` | String |  |
| `home_team_team_logo_white_url` | String |  |
| `home_team_team_logo_url` | String |  |
| `home_team_team_logo_white_large_url` | String |  |
| `home_team_team_logo_large_url` | String |  |
| `home_team_team_standings_team_record_wins` | Int64 |  |
| `home_team_team_standings_team_record_games_played` | Int64 |  |
| `home_team_team_standings_team_record_ties` | String |  |
| `home_team_team_standings_team_record_display_name` | String |  |
| `home_team_team_standings_team_record_league_id` | String |  |
| `home_team_team_standings_team_record_team_id` | String |  |
| `home_team_team_standings_team_record_season` | Int64 |  |
| `home_team_team_standings_team_record_losses` | Int64 |  |
| `home_team_team_standings_team_record_played` | Int64 |  |
| `home_team_team_standings_team_record_win_pct` | String |  |
| `home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season. |
| `basic_home_team_abbreviation` | String | Short abbreviation for the home team used in compact displays, as carried on the boxscore's lightweight team node. |
| `basic_home_team_display_name` | String | Display name of the home team as shown on the scoreboard, as carried on the boxscore's lightweight team node. |
| `basic_home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"), as carried on the boxscore's lightweight team node. |
| `basic_home_team_team_logo_white_url` | String |  |
| `basic_home_team_team_logo_url` | String |  |
| `basic_home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season, as carried on the boxscore's lightweight team node. |
| `basic_home_team_nickname` | String | Nickname or mascot of the home team, as carried on the boxscore's lightweight team node. |
| `basic_home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `basic_home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `venue_display_name` | String | Name of the venue hosting the event. |
| `venue_city` | String |  |
| `venue_cover_type` | String | Whether the venue is open-air, domed or fitted with a retractable roof. |
| `venue_state` | String |  |
| `venue_venue_id` | String | Yahoo identifier of the venue hosting the event. |
| `venue_country` | String | Country the venue is located in. |
| `weather_event_id` | String |  |
| `weather_last_updated` | String |  |
| `weather_high_temperature` | Int64 |  |
| `weather_temperature` | Int64 |  |
| `weather_condition_code` | Int64 |  |
| `game_win_probability_time_line_win_probability_timeline` | String | JSON-encoded series of win-probability observations across the course of the game. |
| `xm_station_home_station_url` | String |  |
| `xm_station_away_station_url` | String |  |
| `xm_station_should_show` | Boolean |  |
| `xm_station_show_at` | String |  |
| `playoff_series_games` | String |  |
| `playoff_series_high_seed_team_id` | String |  |
| `playoff_series_low_seed_team_id` | String |  |
| `playoff_series_high_seed_wins` | Int64 |  |
| `playoff_series_low_seed_wins` | Int64 |  |
| `playoff_series_high_seed` | Int64 |  |
| `playoff_series_low_seed` | Int64 |  |
| `regular_season_series_games` | String | JSON-encoded list of the games making up the regular-season series between the two teams. |
| `current_period_short_display_name` | String | Abbreviated label for the period in progress (e.g., "4th"). |
| `current_period_period` | Int64 | Ordinal number of the period currently in progress within the game. |
| `current_period_display_name` | String | Full label for the period in progress (e.g., "4th Quarter"). |
| `current_period_overtime` | Boolean | Flag indicating that the period in progress is an overtime period. |
| `current_period_inning_stage` | String |  |
| `baseball_game_notes_umpires` | String |  |
| `baseball_game_notes_wind` | String |  |
| `baseball_game_notes_duration` | String |  |
| `baseball_game_notes_weather` | String |  |
| `baseball_game_notes_home_running` | String |  |
| `baseball_game_notes_home_batting` | String |  |
| `baseball_game_notes_home_fielding` | String |  |
| `baseball_game_notes_home_pitching` | String |  |
| `baseball_game_notes_away_running` | String |  |
| `baseball_game_notes_away_batting` | String |  |
| `baseball_game_notes_away_fielding` | String |  |
| `baseball_game_notes_away_pitching` | String |  |
| `away_team_game_stats_team_id` | String |  |
| `away_team_game_stats_stats` | String |  |
| `home_team_game_stats_team_id` | String |  |
| `home_team_game_stats_stats` | String |  |
| `challenges_home_abs_remaining` | String |  |
| `challenges_away_abs_remaining` | String |  |
| `challenges_away_abs_used_successful` | String |  |
| `challenges_home_abs_used_successful` | String |  |
| `challenges_away_abs_used_failed` | String |  |
| `challenges_home_abs_used_failed` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_boxscore_poll-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_boxscore_poll-example}

```python
yahoo_playbook_boxscore_poll()
```

## yahoo_playbook_boxscore_social_share

Yahoo shangrila persisted query `playbookBoxscoreSocialShare` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscoreSocialShare`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscoreSocialShare](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscoreSocialShare)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |

### Returns {#yahoo_playbook_boxscore_social_share-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String |  |
| `start_time` | String |  |
| `start_date` | String |  |
| `away_team_active` | Boolean |  |
| `away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_team_logo_white_url` | String |  |
| `away_team_team_logo_url` | String |  |
| `home_team_active` | Boolean |  |
| `home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_team_logo_white_url` | String |  |
| `home_team_team_logo_url` | String |  |
| `league_league_logo_url` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_boxscore_social_share-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_boxscore_social_share-example}

```python
yahoo_playbook_boxscore_social_share()
```

## yahoo_playbook_combat_match

Yahoo shangrila persisted query `playbookCombatMatch` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookCombatMatch`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookCombatMatch](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookCombatMatch)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |
| `imageHeight` | `image_height` |  |  | `Y` | imageHeight query parameter. |
| `imageWidth` | `image_width` |  |  | `Y` | imageWidth query parameter. |
| `headshotHeight` | `headshot_height` |  |  | `Y` | headshotHeight query parameter. |
| `headshotWidth` | `headshot_width` |  |  | `Y` | headshotWidth query parameter. |

### Returns {#yahoo_playbook_combat_match-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `display_name` | String |  |
| `event_group_id` | String | Yahoo identifier that groups the rounds or legs making up a single tournament. |
| `fight_id` | String |  |
| `season` | Int64 |  |
| `status` | String |  |
| `start_date` | String |  |
| `start_time` | String |  |
| `card_details_fight_type_display_name` | String |  |
| `card_details_fight_type` | String |  |
| `current_round_display_name` | String |  |
| `current_round_short_display_name` | String |  |
| `current_round_period` | Int64 |  |
| `fighter_one_fighter_ranks` | String |  |
| `fighter_one_record` | String |  |
| `fighter_one_display_name` | String |  |
| `fighter_one_first_name` | String |  |
| `fighter_one_last_name` | String |  |
| `fighter_one_player_cutout_width` | Int64 |  |
| `fighter_one_player_cutout_last_updated` | String |  |
| `fighter_one_player_cutout_image_type` | String |  |
| `fighter_one_player_cutout_url` | String |  |
| `fighter_one_player_cutout_height` | Int64 |  |
| `fighter_one_player_cutout_player_id` | String |  |
| `fighter_one_player_id` | String |  |
| `fighter_one_fighting_out_of_country_name` | String |  |
| `fighter_one_fighting_out_of_country_flag_images` | String |  |
| `fighter_one_fighting_out_of_country_flag_image` | String |  |
| `fighter_one_birth_country_details_name` | String |  |
| `fighter_one_birth_country_details_flag_images` | String |  |
| `fighter_one_birth_country_details_flag_image` | String |  |
| `fighter_two_fighter_ranks` | String |  |
| `fighter_two_record` | String |  |
| `fighter_two_display_name` | String |  |
| `fighter_two_first_name` | String |  |
| `fighter_two_last_name` | String |  |
| `fighter_two_player_cutout_width` | Int64 |  |
| `fighter_two_player_cutout_last_updated` | String |  |
| `fighter_two_player_cutout_image_type` | String |  |
| `fighter_two_player_cutout_url` | String |  |
| `fighter_two_player_cutout_height` | Int64 |  |
| `fighter_two_player_cutout_player_id` | String |  |
| `fighter_two_player_id` | String |  |
| `fighter_two_fighting_out_of_country_name` | String |  |
| `fighter_two_fighting_out_of_country_flag_images` | String |  |
| `fighter_two_fighting_out_of_country_flag_image` | String |  |
| `fighter_two_birth_country_details_name` | String |  |
| `fighter_two_birth_country_details_flag_images` | String |  |
| `fighter_two_birth_country_details_flag_image` | String |  |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_league_id` | String |  |
| `league_current_season` | Int64 | Yahoo league-season identifier for the league's season currently in progress. |
| `league_short_name` | String |  |
| `event_display_name` | String |  |
| `weight_class_details_weight_class` | String |  |
| `weight_class_details_weight_class_display_name` | String |  |
| `winner_info_winner_id` | String |  |
| `winner_info_win_time` | String |  |
| `winner_info_win_method_details_win_method` | String |  |
| `winner_info_win_method_details_win_method_display_name` | String |  |
| `winner_info_win_method_details_win_method_short_display_name` | String |  |
| `winner_info_win_round_short_display_name` | String |  |
| `winner_info_win_round_period` | Int64 |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_combat_match-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_combat_match-example}

```python
yahoo_playbook_combat_match()
```

## yahoo_playbook_game

Yahoo shangrila persisted query `playbookGame` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookGame`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookGame](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookGame)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |
| `imageHeight` | `image_height` |  |  | `Y` | imageHeight query parameter. |
| `imageWidth` | `image_width` |  |  | `Y` | imageWidth query parameter. |

### Returns {#yahoo_playbook_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String |  |
| `display_name` | String |  |
| `away_team_id` | String |  |
| `home_team_id` | String |  |
| `away_score` | Int64 |  |
| `home_score` | Int64 |  |
| `start_time` | String |  |
| `start_date` | String |  |
| `if_necessary` | Boolean |  |
| `status` | String |  |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `season` | Int64 |  |
| `season_phase` | String | Phase of the season the game falls in (e.g., "season.phase.season"). |
| `time_left` | String |  |
| `tournament_id` | String |  |
| `playoff_series` | String | JSON-encoded playoff-series node the game belongs to. |
| `winning_team_id` | String | Composite Yahoo team id of the side that won the game (e.g., "ncaaf.t.29"). |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `news_break` | String |  |
| `brief` | String | Short editorial blurb summarizing the game's state or result. |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `tv_coverage` | String | Network carrying the game, as a short broadcast abbreviation (e.g., "CBS", "ESPN"). |
| `home_team_lineup` | String | JSON-encoded starting lineup fielded by the home team. |
| `away_team_lineup` | String | JSON-encoded starting lineup fielded by the away team. |
| `away_line_score` | String | JSON-encoded per-period scoring line for the away team. |
| `outs` | String |  |
| `strikes` | String |  |
| `balls` | String |  |
| `batter` | String | MLBAM player id of the batter. |
| `pitcher` | String |  |
| `first_base_runner` | String |  |
| `second_base_runner` | String |  |
| `third_base_runner` | String |  |
| `last_play` | String |  |
| `home_line_score` | String | JSON-encoded per-period scoring line for the home team. |
| `saving_pitcher` | String |  |
| `recap_videos` | String | JSON-encoded list of recap videos published for the game. |
| `play_by_play` | String | JSON-encoded data-island pointer to the game's play-by-play collection in the same editorial payload. |
| `league_name` | String |  |
| `league_full_name` | String | Full league name (e.g., "NCAA Football"). |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_short_name` | String |  |
| `league_sport_name` | String |  |
| `league_alias_url` | String |  |
| `league_alias_navigation_links` | String |  |
| `league_alias_subpages` | String |  |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `away_team_full_name` | String |  |
| `away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"). |
| `away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_display_name` | String |  |
| `away_team_abbreviation` | String |  |
| `away_team_location` | String |  |
| `away_team_alias_url` | String |  |
| `away_team_alias_subpages` | String |  |
| `away_team_alias_scoreboard_links` | String |  |
| `away_team_nickname` | String |  |
| `away_team_last_games` | String | JSON-encoded list of the away team's most recently completed games. |
| `away_team_team_logo_white_url` | String |  |
| `away_team_team_logo_url` | String |  |
| `away_team_team_standings_team_record_wins` | Int64 |  |
| `away_team_team_standings_team_record_games_played` | Int64 |  |
| `away_team_team_standings_team_record_ties` | String |  |
| `away_team_team_standings_team_record_display_name` | String |  |
| `away_team_team_standings_team_record_league_id` | String |  |
| `away_team_team_standings_team_record_team_id` | String |  |
| `away_team_team_standings_team_record_season` | Int64 |  |
| `away_team_team_standings_team_record_losses` | Int64 |  |
| `away_team_team_standings_team_record_played` | Int64 |  |
| `away_team_team_standings_team_record_win_pct` | String |  |
| `away_team_players` | String | JSON-encoded roster of away-team players attached to the game. |
| `away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season. |
| `home_team_full_name` | String |  |
| `home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"). |
| `home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_display_name` | String |  |
| `home_team_abbreviation` | String |  |
| `home_team_location` | String |  |
| `home_team_alias_url` | String |  |
| `home_team_alias_subpages` | String |  |
| `home_team_alias_scoreboard_links` | String |  |
| `home_team_nickname` | String |  |
| `home_team_last_games` | String | JSON-encoded list of the home team's most recently completed games. |
| `home_team_team_logo_white_url` | String |  |
| `home_team_team_logo_url` | String |  |
| `home_team_team_standings_team_record_wins` | Int64 |  |
| `home_team_team_standings_team_record_games_played` | Int64 |  |
| `home_team_team_standings_team_record_ties` | String |  |
| `home_team_team_standings_team_record_display_name` | String |  |
| `home_team_team_standings_team_record_league_id` | String |  |
| `home_team_team_standings_team_record_team_id` | String |  |
| `home_team_team_standings_team_record_season` | Int64 |  |
| `home_team_team_standings_team_record_losses` | Int64 |  |
| `home_team_team_standings_team_record_played` | Int64 |  |
| `home_team_team_standings_team_record_win_pct` | String |  |
| `home_team_players` | String | JSON-encoded roster of home-team players attached to the game. |
| `home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season. |
| `venue_display_name` | String | Name of the venue hosting the event. |
| `venue_city` | String |  |
| `venue_cover_type` | String | Whether the venue is open-air, domed or fitted with a retractable roof. |
| `venue_state` | String |  |
| `venue_venue_id` | String | Yahoo identifier of the venue hosting the event. |
| `venue_country` | String | Country the venue is located in. |
| `weather_event_id` | String |  |
| `weather_last_updated` | String |  |
| `weather_high_temperature` | Int64 |  |
| `weather_temperature` | Int64 |  |
| `weather_condition_code` | Int64 |  |
| `baseball_game_notes_umpires` | String |  |
| `baseball_game_notes_wind` | String |  |
| `baseball_game_notes_duration` | String |  |
| `baseball_game_notes_weather` | String |  |
| `current_period_period` | Int64 | Ordinal number of the period currently in progress within the game. |
| `current_period_inning_stage` | String |  |
| `home_starting_pitcher_batting_side` | String |  |
| `home_starting_pitcher_throwing_hand` | String |  |
| `home_starting_pitcher_display_name` | String |  |
| `home_starting_pitcher_team_id` | String |  |
| `home_starting_pitcher_suggested_headshot_url` | String |  |
| `home_starting_pitcher_team_abbreviation` | String |  |
| `home_starting_pitcher_team_display_name` | String |  |
| `home_starting_pitcher_team_team_id` | String |  |
| `home_starting_pitcher_team_team_logo_white_url` | String |  |
| `home_starting_pitcher_team_team_logo_url` | String |  |
| `home_starting_pitcher_team_playoff_seeds` | String |  |
| `home_starting_pitcher_short_display_name` | String |  |
| `home_starting_pitcher_player_season_stats` | String |  |
| `home_starting_pitcher_player_game_stats` | String |  |
| `home_starting_pitcher_alias_url` | String |  |
| `away_starting_pitcher_batting_side` | String |  |
| `away_starting_pitcher_throwing_hand` | String |  |
| `away_starting_pitcher_display_name` | String |  |
| `away_starting_pitcher_team_id` | String |  |
| `away_starting_pitcher_suggested_headshot_url` | String |  |
| `away_starting_pitcher_team_abbreviation` | String |  |
| `away_starting_pitcher_team_display_name` | String |  |
| `away_starting_pitcher_team_team_id` | String |  |
| `away_starting_pitcher_team_team_logo_white_url` | String |  |
| `away_starting_pitcher_team_team_logo_url` | String |  |
| `away_starting_pitcher_team_playoff_seeds` | String |  |
| `away_starting_pitcher_short_display_name` | String |  |
| `away_starting_pitcher_player_season_stats` | String |  |
| `away_starting_pitcher_player_game_stats` | String |  |
| `away_starting_pitcher_alias_url` | String |  |
| `winning_pitcher_batting_side` | String |  |
| `winning_pitcher_throwing_hand` | String |  |
| `winning_pitcher_display_name` | String |  |
| `winning_pitcher_team_id` | String |  |
| `winning_pitcher_suggested_headshot_url` | String |  |
| `winning_pitcher_team_abbreviation` | String |  |
| `winning_pitcher_team_display_name` | String |  |
| `winning_pitcher_team_team_id` | String |  |
| `winning_pitcher_team_team_logo_white_url` | String |  |
| `winning_pitcher_team_team_logo_url` | String |  |
| `winning_pitcher_team_playoff_seeds` | String |  |
| `winning_pitcher_short_display_name` | String |  |
| `winning_pitcher_player_season_stats` | String |  |
| `winning_pitcher_player_game_stats` | String |  |
| `winning_pitcher_alias_url` | String |  |
| `losing_pitcher_batting_side` | String |  |
| `losing_pitcher_throwing_hand` | String |  |
| `losing_pitcher_display_name` | String |  |
| `losing_pitcher_team_id` | String |  |
| `losing_pitcher_suggested_headshot_url` | String |  |
| `losing_pitcher_team_abbreviation` | String |  |
| `losing_pitcher_team_display_name` | String |  |
| `losing_pitcher_team_team_id` | String |  |
| `losing_pitcher_team_team_logo_white_url` | String |  |
| `losing_pitcher_team_team_logo_url` | String |  |
| `losing_pitcher_team_playoff_seeds` | String |  |
| `losing_pitcher_short_display_name` | String |  |
| `losing_pitcher_player_season_stats` | String |  |
| `losing_pitcher_player_game_stats` | String |  |
| `losing_pitcher_alias_url` | String |  |
| `home_team_game_stats_team_id` | String |  |
| `home_team_game_stats_stats` | String |  |
| `away_team_game_stats_team_id` | String |  |
| `away_team_game_stats_stats` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_game-example}

```python
yahoo_playbook_game()
```

## yahoo_playbook_game_odds_poll

Yahoo shangrila persisted query `playbookGameOddsPoll` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookGameOddsPoll`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookGameOddsPoll](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookGameOddsPoll)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |
| `eventState` | `event_state` |  |  | `Y` | eventState query parameter. |

### Returns {#yahoo_playbook_game_odds_poll-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String |  |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `partial_game_bets` | String | JSON-encoded list of in-game betting markets covering only part of the game, such as halves or quarters. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_game_odds_poll-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_game_odds_poll-example}

```python
yahoo_playbook_game_odds_poll()
```

## yahoo_playbook_golf_tournament

Yahoo shangrila persisted query `playbookGolfTournament` -> tables: stat_types, events

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookGolfTournament`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookGolfTournament](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookGolfTournament)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `count` | `count` |  |  | `Y` | count query parameter. |
| `statIds` | `stat_ids` |  |  | `Y` | statIds query parameter. |
| `showHoleResults` | `show_hole_results` |  |  | `Y` | showHoleResults query parameter. |

### Returns {#yahoo_playbook_golf_tournament-returns}

**`return_parsed=True`** (default) — A dict of polars/pandas DataFrames keyed by the payload's `data` collections (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**stat_types**

| col_name | type | description |
|---|---|---|
| `stat_id` | String | Yahoo stat-type key the leader board is built on (e.g., "PASSING_YARDS", "GAMES_RUSHING"). |
| `display_name` | String |  |
| `abbreviation` | String |  |
| `context_agnostic_abbreviation` | String | Abbreviation for the statistic that still reads correctly outside its category (e.g., "PassYds" where the in-category abbreviation is only "Yds"). |
| `short_name` | String |  |
| `sort_order` | String |  |

**events**

| col_name | type | description |
|---|---|---|
| `event_group_id` | String | Yahoo identifier that groups the rounds or legs making up a single tournament. |
| `current_round` | Int64 |  |
| `start_time` | String |  |
| `start_date` | String |  |
| `end_date` | String |  |
| `clubs` | String | JSON-encoded list of the golf clubs hosting the tournament. |
| `courses` | String | JSON-encoded list of the courses in play at the tournament, with their par and yardage. |
| `par` | Int64 | Par of the golf course in play for the tournament. |
| `yardage` | Int64 | Total yardage of the golf course in play for the tournament. |
| `rounds` | Int64 |  |
| `name` | String |  |
| `status` | String |  |
| `season` | Int64 |  |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `association` | String | Governing tour that sanctions the event (e.g., "pga"). |
| `scoring_system` | String |  |
| `purse` | String | Total prize money on offer at the tournament, in US dollars. |
| `players` | String |  |
| `player_tournament_stats` | String | JSON-encoded per-player statistics recorded at the golf tournament. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `league_short_name` | String |  |
| `league_full_name` | String | Full league name (e.g., "NCAA Football"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_golf_tournament-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_golf_tournament-example}

```python
yahoo_playbook_golf_tournament()
```

## yahoo_playbook_league_odds

Yahoo shangrila persisted query `playbookLeagueOdds` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookLeagueOdds`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookLeagueOdds](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookLeagueOdds)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `count` | `count` |  |  | `Y` | count query parameter. |
| `startTimeFilter` | `start_time_filter` |  |  | `Y` | startTimeFilter query parameter. |
| `rangeStartDate` | `range_start_date` |  |  | `Y` | rangeStartDate query parameter. |
| `rangeEndDate` | `range_end_date` |  |  | `Y` | rangeEndDate query parameter. |

### Returns {#yahoo_playbook_league_odds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `ncaaf_games` | String | JSON-encoded list of NCAAF game nodes carrying the pick or odds distribution for the slate. |
| `conferences` | String | JSON-encoded list of the league's conference nodes, each carrying an id, a name and its member teams. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_league_odds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_league_odds-example}

```python
yahoo_playbook_league_odds()
```

## yahoo_playbook_player

Yahoo shangrila persisted query `playbookPlayer` -> one row per `players` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookPlayer`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookPlayer](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookPlayer)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerId` | `player_id` |  |  | `Y` | playerId query parameter. |
| `seasonPhases` | `season_phases` |  |  | `Y` | seasonPhases query parameter. |

### Returns {#yahoo_playbook_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String |  |
| `first_name` | String |  |
| `last_name` | String |  |
| `display_name` | String |  |
| `college` | String |  |
| `birth_state` | String |  |
| `birth_city` | String |  |
| `birth_country` | String |  |
| `birth_date` | String |  |
| `height` | Int64 |  |
| `display_height` | String |  |
| `weight` | Int64 |  |
| `player_award` | String |  |
| `throwing_hand` | String |  |
| `batting_side` | String |  |
| `active` | Boolean |  |
| `uniform_number` | String | Jersey number the player wears for the team. |
| `positions` | String |  |
| `team_id` | String |  |
| `player_seasons` | String | JSON-encoded list of the seasons for which Yahoo carries data on this player. |
| `header_stats_batting` | String |  |
| `season_stats_batting` | String |  |
| `header_stats_pitching` | String |  |
| `season_stats_pitching` | String |  |
| `earnings` | String | Prize money the player has earned over the covered period, in US dollars. |
| `first_year` | Int64 | First season in which the player appeared in this league. |
| `last_year` | Int64 | Most recent season in which the player appeared in this league. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_subpages` | String | JSON-encoded list of subpage aliases (roster, schedule, stats) available beneath the entity's Yahoo page. |
| `sport_name` | String |  |
| `status_player_status_id` | String |  |
| `status_display_abbreviation` | String |  |
| `suggested_headshot_url` | String |  |
| `team_team_id` | String |  |
| `team_display_name` | String |  |
| `team_full_name` | String |  |
| `team_alias_url` | String |  |
| `team_team_logo_url` | String |  |
| `team_team_logo_white_url` | String |  |
| `team_primary_color` | String | Primary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_secondary_color` | String | Secondary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `draft_position_draft_pick` | String |  |
| `draft_position_draft_round` | Int64 |  |
| `draft_position_year_drafted` | Int64 |  |
| `draft_position_draft_team_full_name` | String |  |
| `draft_position_draft_team_alias_url` | String |  |
| `injury_last_updated` | String |  |
| `injury_report_date` | String |  |
| `injury_end_date` | String |  |
| `injury_type_name` | String |  |
| `injury_description` | String |  |
| `injury_type_id` | String |  |
| `injury_type_abbr` | String |  |
| `injury_start_date` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_player-example}

```python
yahoo_playbook_player()
```

## yahoo_playbook_player_social_share

Yahoo shangrila persisted query `playbookPlayerSocialShare` -> one row per `players` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookPlayerSocialShare`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookPlayerSocialShare](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookPlayerSocialShare)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerId` | `player_id` |  |  | `Y` | playerId query parameter. |

### Returns {#yahoo_playbook_player_social_share-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_display_name` | String |  |
| `sport_name` | String |  |
| `suggested_headshot_url` | String |  |
| `team_primary_color` | String | Primary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_secondary_color` | String | Secondary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_league_short_name` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_player_social_share-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_player_social_share-example}

```python
yahoo_playbook_player_social_share()
```
