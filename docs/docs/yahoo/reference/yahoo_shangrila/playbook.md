---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: boxscore–combat"
sidebar_label: "Playbook: boxscore–combat"
sidebar_position: 3
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: boxscore–combat — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: boxscore–combat

**See also** (this API family):

- [cfbfastR](https://cfbfastR.sportsdataverse.org) — R sister package for college football
- [Yahoo Sports](https://sports.yahoo.com) — data origin (unofficial, undocumented endpoints)

## yahoo_playbook_boxscore

Yahoo shangrila persisted query `playbookBoxscore` -> tables: football_positions, football_stat_types, games

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscore`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscore?gameId=nfl.g.20261224021&isFootball=true](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookBoxscore?gameId=nfl.g.20261224021&isFootball=true)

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
| `sort_order` | String | Order that ranks the stat best first, such as `DESCENDING`. |

**games**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Yahoo composite game id (e.g., "ncaaf.g.202509270116"). |
| `display_name` | String | Display label for the row. It is the stat type's full name (e.g., "Passing Yards") in the stat-types frame and the matchup title in away @ home form (e.g., "Idaho @ Montana") in the games frame. |
| `display_result` | String | Game score formatted as away score, then home score (e.g., "30-41"). |
| `special_event_type` | String | Marker identifying a special framing for the game, such as a bowl game or neutral-site showcase. |
| `away_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.114"). |
| `home_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.116"). |
| `away_score` | Int64 | Points scored by the away team, either the final total or the total so far. |
| `home_score` | Int64 | Points scored by the home team, either the final total or the total so far. |
| `start_time` | String | Scheduled kickoff as an ISO 8601 timestamp with UTC offset (e.g., "2025-09-27T21:15:00-05:00"). |
| `start_date` | String | Scheduled game date with its UTC offset appended (e.g., "2025-09-27-05:00"). |
| `if_necessary` | String | True for a playoff game that is played only if the series needs it. |
| `status` | String | Machine-readable game status code (e.g., "FINAL"). |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `full_status_display_name` | String | Long-form game status label including overtime and date context (e.g., "Final/OT"). |
| `season` | Int64 | Season year the game belongs to (e.g., 2025). |
| `season_phase` | String | Phase of the season the game is in, such as `REGULAR_SEASON` or `POSTSEASON`. |
| `time_left` | String | Game clock remaining in the current period (e.g., ":00.0"). |
| `is_halftime` | Boolean | Flag indicating that the game is currently stopped at halftime. |
| `tournament_id` | String | Yahoo's number for the tournament the game belongs to; null outside a tournament. |
| `week` | Int64 | Week number of the season in which the game is played. |
| `playoff_series` | String | JSON-encoded playoff-series node the game belongs to. |
| `playoff_game_order` | String | Number of the game in its playoff series; null outside the playoffs. |
| `winning_team_id` | String | Composite Yahoo team id of the side that won the game (e.g., "ncaaf.t.29"). |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `brief` | String | Short editorial blurb summarizing the game's state or result. |
| `event_extended_display_name` | String | Long-form event title used for marquee games, such as a bowl or rivalry name. |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `partial_game_bets` | String | JSON-encoded list of in-game betting markets covering only part of the game, such as halves or quarters. |
| `tv_coverage` | String | Network carrying the game, as a short broadcast abbreviation (e.g., "CBS", "ESPN"). |
| `regulation_periods` | String | JSON-encoded list of the game's regulation periods, each with its number and names. |
| `away_team_lineup` | String | JSON-encoded starting lineup fielded by the away team. |
| `home_team_lineup` | String | JSON-encoded starting lineup fielded by the home team. |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `down` | String | Current down for the team with the ball; null when no live down is available, such as a final game. |
| `distance` | String | Yards needed for a first down; null when no live down-and-distance is available, such as a final game. |
| `field_position` | String | Ball spot expressed on Yahoo's 0-100 field scale, measured toward the offense's target goal line. |
| `field_position_display_name` | String | Ball spot rendered the way a scoreboard shows it (e.g., "MICH 35"). |
| `home_timeouts_remaining` | Int64 | Number of timeouts the home team has left. |
| `away_timeouts_remaining` | Int64 | Number of timeouts the away team has left. |
| `timeouts_granted` | Int64 | Timeouts a team is given: 3 in the NFL (per half), 7 in the NBA (per game). |
| `team_possessing_ball` | String | Yahoo team id of the side currently possessing the ball. |
| `first_play` | String | JSON-encoded first play of the game or of the current period. |
| `last_play` | String | JSON-encoded last play of the game. |
| `recap_videos` | String | JSON-encoded list of recap videos published for the game. |
| `play_by_play` | String | JSON-encoded list of the game's plays. |
| `drives` | String | JSON-encoded list of the game's drives, each with its plays, yards and result; football only. |
| `away_line_score` | String | JSON-encoded per-period scoring line for the away team. |
| `home_line_score` | String | JSON-encoded per-period scoring line for the home team. |
| `sport_name` | String | Name of the sport the game is played in (e.g., "Football"). |
| `league_name` | String | Name of the league the game belongs to (e.g., "College Football"). |
| `league_full_name` | String | Yahoo's key for the league, such as `mlb`, `golf.l.euro` or `motorsports.l.f1`. |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_short_name` | String | Short uppercase league label (e.g., "NCAAF"). |
| `league_sport_name` | String | Sport the league plays, such as `Baseball`. |
| `league_alias_url` | String | Yahoo page URL of the league. |
| `league_alias_subpages` | String | JSON-encoded list of the pages under the league's Yahoo page, each with a `url` and a `type`. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `basic_away_team_abbreviation` | String | Short abbreviation for the away team used in compact displays, as carried on the boxscore's lightweight team node. |
| `basic_away_team_display_name` | String | Display name of the away team as shown on the scoreboard, as carried on the boxscore's lightweight team node. |
| `basic_away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"), as carried on the boxscore's lightweight team node. |
| `basic_away_team_team_logo_white_url` | String | Image URL of the away team's white logo, from the basic team block. |
| `basic_away_team_team_logo_url` | String | Image URL of the away team's standard logo, from the basic team block. |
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
| `away_team_alias_url` | String | Yahoo page URL of the away team. |
| `away_team_alias_subpages` | String | JSON-encoded list of the pages under the away team's Yahoo page, each with a `url` and a `type`. |
| `away_team_nickname` | String | Nickname or mascot of the away team (e.g., "Vandals"). |
| `away_team_last_games` | String | JSON-encoded list of the away team's most recently completed games. |
| `away_team_team_logo_white_url` | String | Image URL of the away team's white logo, for dark backgrounds. |
| `away_team_team_logo_url` | String | Image URL of the away team's standard logo. |
| `away_team_team_logo_white_large_url` | String | Image URL of the away team's white logo in the large size, for dark backgrounds. |
| `away_team_team_logo_large_url` | String | Image URL of the away team's standard logo in the large size. |
| `away_team_team_standings_team_record_wins` | Int64 | Wins in the away team's standings record. |
| `away_team_team_standings_team_record_games_played` | Int64 | Games the away team has played in the standings' season. |
| `away_team_team_standings_team_record_ties` | Int64 | Ties in the away team's standings record; null in a sport without ties. |
| `away_team_team_standings_team_record_display_name` | String | The away team's record in the standings, such as `93-69`. |
| `away_team_team_standings_team_record_league_id` | String | Yahoo's number for the league of the away team's standings record, such as 5. |
| `away_team_team_standings_team_record_team_id` | String | Yahoo team id the away team's standings record belongs to. |
| `away_team_team_standings_team_record_season` | Int64 | Season the away team's standings record covers. |
| `away_team_team_standings_team_record_losses` | Int64 | Losses in the away team's standings record. |
| `away_team_team_standings_team_record_played` | Int64 | Games the away team has played in the standings' season; Yahoo sends the count under this name too. |
| `away_team_team_standings_team_record_win_pct` | String | Winning percentage of the away team's standings record, such as .574. |
| `away_team_gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the away team's games. |
| `away_team_injured_players` | String | JSON-encoded list of away-team players currently carrying an injury designation. |
| `away_team_rank_polls` | String | JSON-encoded list of the poll rankings the away team currently holds. |
| `away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season. |
| `away_team_record_display_name` | String | Win-loss record Yahoo shows for the away team with this game, such as `36-47`. |
| `away_team_record_wins` | Int64 | Wins in the record Yahoo shows for the away team with this game. |
| `away_team_record_losses` | Int64 | Losses in the record Yahoo shows for the away team with this game. |
| `away_team_record_ties` | Int64 | Ties in the record Yahoo shows for the away team with this game. |
| `basic_home_team_abbreviation` | String | Short abbreviation for the home team used in compact displays, as carried on the boxscore's lightweight team node. |
| `basic_home_team_display_name` | String | Display name of the home team as shown on the scoreboard, as carried on the boxscore's lightweight team node. |
| `basic_home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"), as carried on the boxscore's lightweight team node. |
| `basic_home_team_team_logo_white_url` | String | Image URL of the home team's white logo, from the basic team block. |
| `basic_home_team_team_logo_url` | String | Image URL of the home team's standard logo, from the basic team block. |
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
| `home_team_alias_url` | String | Yahoo page URL of the home team. |
| `home_team_alias_subpages` | String | JSON-encoded list of the pages under the home team's Yahoo page, each with a `url` and a `type`. |
| `home_team_nickname` | String | Nickname or mascot of the home team (e.g., "Grizzlies"). |
| `home_team_last_games` | String | JSON-encoded list of the home team's most recently completed games. |
| `home_team_team_logo_white_url` | String | Image URL of the home team's white logo, for dark backgrounds. |
| `home_team_team_logo_url` | String | Image URL of the home team's standard logo. |
| `home_team_team_logo_white_large_url` | String | Image URL of the home team's white logo in the large size, for dark backgrounds. |
| `home_team_team_logo_large_url` | String | Image URL of the home team's standard logo in the large size. |
| `home_team_team_standings_team_record_wins` | Int64 | Wins in the home team's standings record. |
| `home_team_team_standings_team_record_games_played` | Int64 | Games the home team has played in the standings' season. |
| `home_team_team_standings_team_record_ties` | Int64 | Ties in the home team's standings record; null in a sport without ties. |
| `home_team_team_standings_team_record_display_name` | String | The home team's record in the standings, such as `93-69`. |
| `home_team_team_standings_team_record_league_id` | String | Yahoo's number for the league of the home team's standings record, such as 5. |
| `home_team_team_standings_team_record_team_id` | String | Yahoo team id the home team's standings record belongs to. |
| `home_team_team_standings_team_record_season` | Int64 | Season the home team's standings record covers. |
| `home_team_team_standings_team_record_losses` | Int64 | Losses in the home team's standings record. |
| `home_team_team_standings_team_record_played` | Int64 | Games the home team has played in the standings' season; Yahoo sends the count under this name too. |
| `home_team_team_standings_team_record_win_pct` | String | Winning percentage of the home team's standings record, such as .574. |
| `home_team_gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the home team's games. |
| `home_team_injured_players` | String | JSON-encoded list of home-team players currently carrying an injury designation. |
| `home_team_rank_polls` | String | JSON-encoded list of the poll rankings the home team currently holds. |
| `home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season. |
| `home_team_record_display_name` | String | Win-loss record Yahoo shows for the home team with this game, such as `36-47`. |
| `home_team_record_wins` | Int64 | Wins in the record Yahoo shows for the home team with this game. |
| `home_team_record_losses` | Int64 | Losses in the record Yahoo shows for the home team with this game. |
| `home_team_record_ties` | Int64 | Ties in the record Yahoo shows for the home team with this game. |
| `news_break_subtext` | String | Secondary line of the news-break banner attached to the game. |
| `news_break_title` | String | Headline of the news-break banner attached to the game. |
| `news_break_url` | String | URL of the article behind the game's news-break banner. |
| `news_break_uuid` | String | Yahoo content UUID of the article behind the game's news-break banner. |
| `game_odds_summary_pregame_odds_display` | String | Pregame line of the favorite and the total as displayed, such as `-6.5, O/U 35.5`. |
| `game_odds_summary_favorite_id` | String | Yahoo composite team id of the pregame betting favorite. |
| `game_odds_summary_underdog_team_predicted_score` | Float64 | Projected final score for the betting underdog implied by the pregame line. |
| `game_odds_summary_favorite_team_predicted_score` | Float64 | Projected final score for the betting favorite implied by the pregame line. |
| `venue_display_name` | String | Name of the venue hosting the event. |
| `venue_city` | String | City where the venue is located (e.g., "Missoula"). |
| `venue_cover_type` | String | Whether the venue is open-air, domed or fitted with a retractable roof. |
| `venue_state` | String | State or province abbreviation of the venue's location (e.g., "MT"). |
| `venue_venue_id` | String | Yahoo identifier of the venue hosting the event. |
| `venue_country` | String | Country the venue is located in. |
| `weather_event_id` | String | Number of the game the forecast is for, the last part of its Yahoo game id. |
| `weather_last_updated` | String | When the forecast was last updated. |
| `weather_high_temperature` | Int64 | Forecast high temperature for the game. |
| `weather_temperature` | Int64 | Temperature at the game. |
| `weather_condition_code` | Int64 | Yahoo's number for the weather condition, such as 27. |
| `regular_season_series_series_score` | String | State of the season series between the two teams, such as `Houston wins series 1-0`. |
| `regular_season_series_games` | String | JSON-encoded list of the games making up the regular-season series between the two teams. |
| `regular_season_series_first_home_team_id` | String | Yahoo team id of the side that hosted the first meeting of the regular-season series. |
| `regular_season_series_first_home_team_wins` | Int64 | Wins recorded across the regular-season series by the side that hosted the first meeting. |
| `regular_season_series_first_away_team_id` | String | Yahoo team id of the side that visited in the first meeting of the regular-season series. |
| `regular_season_series_first_away_team_wins` | Int64 | Wins recorded across the regular-season series by the side that visited in the first meeting. |
| `regular_season_series_winning_team_id` | String | Yahoo team id of the side leading, or having won, the regular-season series. |
| `game_win_probability_time_line_win_probability_timeline` | String | JSON-encoded series of win-probability observations across the course of the game. |
| `xm_station_home_station_url` | String | URL of the satellite radio station carrying the home team's broadcast. |
| `xm_station_away_station_url` | String | URL of the satellite radio station carrying the away team's broadcast. |
| `xm_station_should_show` | Boolean | True when Yahoo shows the satellite radio stations for the game. |
| `xm_station_show_at` | String | Time from which Yahoo shows the satellite radio stations for the game. |
| `current_period_short_display_name` | String | Abbreviated label for the period in progress (e.g., "4th"). |
| `current_period_period` | Int64 | Ordinal number of the period currently in progress within the game. |
| `current_period_display_name` | String | Full label for the period in progress (e.g., "4th Quarter"). |
| `current_period_overtime` | Boolean | Flag indicating that the period in progress is an overtime period. |
| `game_ticket_price_currency_symbol` | String | Currency symbol of the ticket price, such as `$`. |
| `game_ticket_price_price` | String | Ticket price Yahoo shows for the game, such as 17.00. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_boxscore-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_boxscore-example}

```python
yahoo_playbook_boxscore(game_id='nfl.g.20261224021', is_football='true')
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
| `game_id` | String | Yahoo game id, such as `nfl.g.20261224021`. |
| `display_name` | String | Name of the game, such as `LA Dodgers @ Toronto - World Series`. |
| `season` | Int64 | Season as Yahoo numbers it, such as 2025. |
| `season_phase` | String | Phase of the season the game is in, such as `REGULAR_SEASON` or `POSTSEASON`. |
| `away_score` | Int64 | Away team's score. |
| `away_team_record` | String | Record of the away team; null when Yahoo sends none with the game. |
| `away_team_id` | String | Yahoo team id of the away team, such as `mlb.t.1`. |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `partial_game_bets` | String | JSON-encoded list of in-game betting markets covering only part of the game, such as halves or quarters. |
| `brief` | String | Short editorial blurb summarizing the game's state or result. |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `home_score` | Int64 | Home team's score. |
| `home_team_record` | String | Record of the home team; null when Yahoo sends none with the game. |
| `home_team_id` | String | Yahoo team id of the home team, such as `mlb.t.1`. |
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `status` | String | Status, such as `PREGAME` or `FINAL`. |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `full_status_display_name` | String | Long-form game status label including overtime and date context (e.g., "Final/OT"). |
| `time_left` | String | Time left in the period in progress; null once the game is final. |
| `is_halftime` | Boolean | Flag indicating that the game is currently stopped at halftime. |
| `regulation_periods` | String | JSON-encoded list of the game's regulation periods, each with its number and names. |
| `away_team_lineup` | String | JSON-encoded starting lineup fielded by the away team. |
| `home_team_lineup` | String | JSON-encoded starting lineup fielded by the home team. |
| `winning_team_id` | String | Composite Yahoo team id of the side that won the game (e.g., "ncaaf.t.29"). |
| `at_bat_pitches` | String | JSON-encoded list of the pitches of the current at-bat; empty when no at-bat is under way. |
| `away_line_score` | String | JSON-encoded per-period scoring line for the away team. |
| `due_up_players` | String | Batters due up next; null once the game is final. |
| `home_line_score` | String | JSON-encoded per-period scoring line for the home team. |
| `play_by_play` | String | JSON-encoded list of the game's plays. |
| `runner_on_first_base_id` | String | Yahoo player id of the runner on first base; null when the base is empty. |
| `runner_on_second_base_id` | String | Yahoo player id of the runner on second base; null when the base is empty. |
| `runner_on_third_base_id` | String | Yahoo player id of the runner on third base; null when the base is empty. |
| `balls` | String | Balls in the count of the at-bat in progress; null once the game is final. |
| `strikes` | String | Strikes in the count of the at-bat in progress; null once the game is final. |
| `outs` | String | Outs in the half-inning in progress; null once the game is final. |
| `league_name` | String | Full name of the league, such as `National Football League`. |
| `league_full_name` | String | Yahoo's key for the league, such as `mlb`, `golf.l.euro` or `motorsports.l.f1`. |
| `sport_name` | String | Sport, such as `Football`. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `basic_away_team_abbreviation` | String | Short abbreviation for the away team used in compact displays, as carried on the boxscore's lightweight team node. |
| `basic_away_team_display_name` | String | Display name of the away team as shown on the scoreboard, as carried on the boxscore's lightweight team node. |
| `basic_away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"), as carried on the boxscore's lightweight team node. |
| `basic_away_team_team_logo_white_url` | String | Image URL of the away team's white logo, from the basic team block. |
| `basic_away_team_team_logo_url` | String | Image URL of the away team's standard logo, from the basic team block. |
| `basic_away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season, as carried on the boxscore's lightweight team node. |
| `basic_away_team_nickname` | String | Nickname or mascot of the away team, as carried on the boxscore's lightweight team node. |
| `basic_away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `basic_away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `away_team_full_name` | String | Away team's full name, such as `Baltimore Orioles`. |
| `away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"). |
| `away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_display_name` | String | Short name of the away team, such as `Chi Cubs`. |
| `away_team_abbreviation` | String | Away team's abbreviation, such as `BAL`. |
| `away_team_location` | String | City or place the away team is named for, such as `Baltimore`. |
| `away_team_alias_url` | String | Yahoo page URL of the away team. |
| `away_team_nickname` | String | Nickname of the away team, such as `Dodgers`. |
| `away_team_team_logo_white_url` | String | Image URL of the away team's white logo, for dark backgrounds. |
| `away_team_team_logo_url` | String | Image URL of the away team's standard logo. |
| `away_team_team_logo_white_large_url` | String | Image URL of the away team's white logo in the large size, for dark backgrounds. |
| `away_team_team_logo_large_url` | String | Image URL of the away team's standard logo in the large size. |
| `away_team_team_standings_team_record_wins` | Int64 | Wins in the away team's standings record. |
| `away_team_team_standings_team_record_games_played` | Int64 | Games the away team has played in the standings' season. |
| `away_team_team_standings_team_record_ties` | String | Ties in the away team's standings record; null in a sport without ties. |
| `away_team_team_standings_team_record_display_name` | String | The away team's record in the standings, such as `93-69`. |
| `away_team_team_standings_team_record_league_id` | String | Yahoo's number for the league of the away team's standings record, such as 5. |
| `away_team_team_standings_team_record_team_id` | String | Yahoo team id the away team's standings record belongs to. |
| `away_team_team_standings_team_record_season` | Int64 | Season the away team's standings record covers. |
| `away_team_team_standings_team_record_losses` | Int64 | Losses in the away team's standings record. |
| `away_team_team_standings_team_record_played` | Int64 | Games the away team has played in the standings' season; Yahoo sends the count under this name too. |
| `away_team_team_standings_team_record_win_pct` | String | Winning percentage of the away team's standings record, such as .574. |
| `away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season. |
| `game_odds_summary_pregame_odds_display` | String | Pregame line of the favorite and the total as displayed, such as `-6.5, O/U 35.5`. |
| `game_odds_summary_favorite_id` | String | Yahoo composite team id of the pregame betting favorite. |
| `game_odds_summary_underdog_team_predicted_score` | String | Projected final score for the betting underdog implied by the pregame line. |
| `game_odds_summary_favorite_team_predicted_score` | String | Projected final score for the betting favorite implied by the pregame line. |
| `home_team_full_name` | String | Home team's full name, such as `Baltimore Orioles`. |
| `home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"). |
| `home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_display_name` | String | Short name of the home team, such as `Chi Cubs`. |
| `home_team_abbreviation` | String | Home team's abbreviation, such as `BAL`. |
| `home_team_location` | String | City or place the home team is named for, such as `Baltimore`. |
| `home_team_alias_url` | String | Yahoo page URL of the home team. |
| `home_team_nickname` | String | Home team's nickname, such as `Rangers`. |
| `home_team_team_logo_white_url` | String | Image URL of the home team's white logo, for dark backgrounds. |
| `home_team_team_logo_url` | String | Image URL of the home team's standard logo. |
| `home_team_team_logo_white_large_url` | String | Image URL of the home team's white logo in the large size, for dark backgrounds. |
| `home_team_team_logo_large_url` | String | Image URL of the home team's standard logo in the large size. |
| `home_team_team_standings_team_record_wins` | Int64 | Wins in the home team's standings record. |
| `home_team_team_standings_team_record_games_played` | Int64 | Games the home team has played in the standings' season. |
| `home_team_team_standings_team_record_ties` | String | Ties in the home team's standings record; null in a sport without ties. |
| `home_team_team_standings_team_record_display_name` | String | The home team's record in the standings, such as `93-69`. |
| `home_team_team_standings_team_record_league_id` | String | Yahoo's number for the league of the home team's standings record, such as 5. |
| `home_team_team_standings_team_record_team_id` | String | Yahoo team id the home team's standings record belongs to. |
| `home_team_team_standings_team_record_season` | Int64 | Season the home team's standings record covers. |
| `home_team_team_standings_team_record_losses` | Int64 | Losses in the home team's standings record. |
| `home_team_team_standings_team_record_played` | Int64 | Games the home team has played in the standings' season; Yahoo sends the count under this name too. |
| `home_team_team_standings_team_record_win_pct` | String | Winning percentage of the home team's standings record, such as .574. |
| `home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season. |
| `basic_home_team_abbreviation` | String | Short abbreviation for the home team used in compact displays, as carried on the boxscore's lightweight team node. |
| `basic_home_team_display_name` | String | Display name of the home team as shown on the scoreboard, as carried on the boxscore's lightweight team node. |
| `basic_home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"), as carried on the boxscore's lightweight team node. |
| `basic_home_team_team_logo_white_url` | String | Image URL of the home team's white logo, from the basic team block. |
| `basic_home_team_team_logo_url` | String | Image URL of the home team's standard logo, from the basic team block. |
| `basic_home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season, as carried on the boxscore's lightweight team node. |
| `basic_home_team_nickname` | String | Nickname or mascot of the home team, as carried on the boxscore's lightweight team node. |
| `basic_home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `basic_home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash, as carried on the boxscore's lightweight team node. |
| `venue_display_name` | String | Name of the venue hosting the event. |
| `venue_city` | String | City of the venue. |
| `venue_cover_type` | String | Whether the venue is open-air, domed or fitted with a retractable roof. |
| `venue_state` | String | State of the venue; null when Yahoo has none. |
| `venue_venue_id` | String | Yahoo identifier of the venue hosting the event. |
| `venue_country` | String | Country the venue is located in. |
| `weather_event_id` | String | Number of the game the forecast is for, the last part of its Yahoo game id. |
| `weather_last_updated` | String | When the forecast was last updated. |
| `weather_high_temperature` | Int64 | Forecast high temperature for the game. |
| `weather_temperature` | Int64 | Temperature at the game. |
| `weather_condition_code` | Int64 | Yahoo's number for the weather condition, such as 27. |
| `game_win_probability_time_line_win_probability_timeline` | String | JSON-encoded series of win-probability observations across the course of the game. |
| `xm_station_home_station_url` | String | URL of the satellite radio station carrying the home team's broadcast. |
| `xm_station_away_station_url` | String | URL of the satellite radio station carrying the away team's broadcast. |
| `xm_station_should_show` | Boolean | True when Yahoo shows the satellite radio stations for the game. |
| `xm_station_show_at` | String | Time from which Yahoo shows the satellite radio stations for the game. |
| `playoff_series_games` | String | JSON-encoded list of the series' games, each with its status. |
| `playoff_series_high_seed_team_id` | String | Yahoo team id of the better-seeded team in the series. |
| `playoff_series_low_seed_team_id` | String | Yahoo team id of the lower-seeded team in the series. |
| `playoff_series_high_seed_wins` | Int64 | Games the better-seeded team has won in the series. |
| `playoff_series_low_seed_wins` | Int64 | Games the lower-seeded team has won in the series. |
| `playoff_series_high_seed` | Int64 | Seed number of the better-seeded team in the series. |
| `playoff_series_low_seed` | Int64 | Seed number of the lower-seeded team in the series. |
| `regular_season_series_games` | String | JSON-encoded list of the games making up the regular-season series between the two teams. |
| `current_period_short_display_name` | String | Abbreviated label for the period in progress (e.g., "4th"). |
| `current_period_period` | Int64 | Ordinal number of the period currently in progress within the game. |
| `current_period_display_name` | String | Full label for the period in progress (e.g., "4th Quarter"). |
| `current_period_overtime` | Boolean | Flag indicating that the period in progress is an overtime period. |
| `current_period_inning_stage` | String | Stage of the inning: `TOP`, `BOTTOM` or `END`. |
| `baseball_game_notes_umpires` | String | The game's umpires and their positions, as text. |
| `baseball_game_notes_wind` | String | Wind at the ballpark, as text, such as `5 MPH, N.`. |
| `baseball_game_notes_duration` | String | Length of the game in hours and minutes, such as `4:07`. |
| `baseball_game_notes_weather` | String | Weather at the ballpark, as text, such as `43 degrees. Clear .`. |
| `baseball_game_notes_home_running` | String | Baserunning notes of the home team's box score, as text. |
| `baseball_game_notes_home_batting` | String | Batting notes of the home team's box score, as text: doubles, home runs, runs batted in and the like. |
| `baseball_game_notes_home_fielding` | String | Fielding notes of the home team's box score, as text: errors, double plays and the like; null when there are none. |
| `baseball_game_notes_home_pitching` | String | Pitching notes of the home team's box score, as text. |
| `baseball_game_notes_away_running` | String | Baserunning notes of the away team's box score, as text. |
| `baseball_game_notes_away_batting` | String | Batting notes of the away team's box score, as text: doubles, home runs, runs batted in and the like. |
| `baseball_game_notes_away_fielding` | String | Fielding notes of the away team's box score, as text: errors, double plays and the like; null when there are none. |
| `baseball_game_notes_away_pitching` | String | Pitching notes of the away team's box score, as text. |
| `away_team_game_stats_team_id` | String | Yahoo team id the away team's game stats belong to, such as `mlb.t.19`. |
| `away_team_game_stats_stats` | String | JSON-encoded list of the away team's stats in this game, each with a `statId` and a `value`. |
| `home_team_game_stats_team_id` | String | Yahoo team id the home team's game stats belong to, such as `mlb.t.19`. |
| `home_team_game_stats_stats` | String | JSON-encoded list of the home team's stats in this game, each with a `statId` and a `value`. |
| `challenges_home_abs_remaining` | String | Automated ball-strike challenges the home team has left; null in a game without them. |
| `challenges_away_abs_remaining` | String | Automated ball-strike challenges the away team has left; null in a game without them. |
| `challenges_away_abs_used_successful` | String | Automated ball-strike challenges the away team has won; null in a game without them. |
| `challenges_home_abs_used_successful` | String | Automated ball-strike challenges the home team has won; null in a game without them. |
| `challenges_away_abs_used_failed` | String | Automated ball-strike challenges the away team has lost; null in a game without them. |
| `challenges_home_abs_used_failed` | String | Automated ball-strike challenges the home team has lost; null in a game without them. |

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
| `game_id` | String | Yahoo game id, such as `nfl.g.20261224021`. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `away_team_active` | Boolean | True when Yahoo lists the away team as an active franchise. |
| `away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_team_logo_white_url` | String | Image URL of the away team's white logo, for dark backgrounds. |
| `away_team_team_logo_url` | String | Image URL of the away team's standard logo. |
| `home_team_active` | Boolean | True when Yahoo lists the home team as an active franchise. |
| `home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_team_logo_white_url` | String | Image URL of the home team's white logo, for dark backgrounds. |
| `home_team_team_logo_url` | String | Image URL of the home team's standard logo. |
| `league_league_logo_url` | String | Image URL of the league's logo. |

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
| `display_name` | String | Name of the fight; null when Yahoo sends none. |
| `event_group_id` | String | Yahoo event id shared by the editions of one event, such as `golf.e.792`, `ten.e.2041` or `combat.e.2144`. |
| `fight_id` | String | Yahoo id of the fight, such as `combat.g.13587134`. |
| `season` | Int64 | Season as Yahoo numbers it, such as 2025. |
| `status` | String | Status, such as `PREGAME` or `FINAL`. |
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `card_details_fight_type_display_name` | String | Part of the card the fight is on, as displayed, such as `Main`. |
| `card_details_fight_type` | String | Part of the card the fight is on, as a code such as `MAIN_CARD`. |
| `current_round_display_name` | String | Name of the fight's current or last round, such as `Round 3`. |
| `current_round_short_display_name` | String | Short name of the fight's current or last round, such as `R3`. |
| `current_round_period` | Int64 | Number of the fight's current or last round. |
| `fighter_one_fighter_ranks` | String | JSON-encoded list of the rankings of the first fighter listed, each with a `rank` and a `rankDate`. |
| `fighter_one_record` | String | JSON-encoded list of the career records of the first fighter listed, each with a `displayName` such as `21-4-0` (wins, losses, draws). |
| `fighter_one_display_name` | String | Full name of the first fighter listed. |
| `fighter_one_first_name` | String | First name of the first fighter listed. |
| `fighter_one_last_name` | String | Last name of the first fighter listed. |
| `fighter_one_player_cutout_width` | Int64 | Width in pixels of the cutout photo of the first fighter listed. |
| `fighter_one_player_cutout_last_updated` | String | When the cutout photo of the first fighter listed was last updated. |
| `fighter_one_player_cutout_image_type` | String | Yahoo's image type of the cutout photo of the first fighter listed, such as `LARGE_CUTOUT_HD`. |
| `fighter_one_player_cutout_url` | String | URL of the cutout photo of the first fighter listed. |
| `fighter_one_player_cutout_height` | Int64 | Height in pixels of the cutout photo of the first fighter listed. |
| `fighter_one_player_cutout_player_id` | String | Yahoo player id the cutout photo of the first fighter listed belongs to. |
| `fighter_one_player_id` | String | Yahoo player id of the first fighter listed. |
| `fighter_one_fighting_out_of_country_name` | String | Country the first fighter listed fights out of. |
| `fighter_one_fighting_out_of_country_flag_images` | String | JSON-encoded list of flag images of the country the first fighter listed fights out of, each with a `url`. |
| `fighter_one_fighting_out_of_country_flag_image` | String | JSON-encoded flag image of the country the first fighter listed fights out of. |
| `fighter_one_birth_country_details_name` | String | Country the first fighter listed was born in, such as `Great Britain`. |
| `fighter_one_birth_country_details_flag_images` | String | JSON-encoded list of flag images of the country the first fighter listed was born in, each with a `url`. |
| `fighter_one_birth_country_details_flag_image` | String | JSON-encoded flag image of the country the first fighter listed was born in. |
| `fighter_two_fighter_ranks` | String | JSON-encoded list of the rankings of the second fighter listed, each with a `rank` and a `rankDate`. |
| `fighter_two_record` | String | JSON-encoded list of the career records of the second fighter listed, each with a `displayName` such as `21-4-0` (wins, losses, draws). |
| `fighter_two_display_name` | String | Full name of the second fighter listed. |
| `fighter_two_first_name` | String | First name of the second fighter listed. |
| `fighter_two_last_name` | String | Last name of the second fighter listed. |
| `fighter_two_player_cutout_width` | Int64 | Width in pixels of the cutout photo of the second fighter listed. |
| `fighter_two_player_cutout_last_updated` | String | When the cutout photo of the second fighter listed was last updated. |
| `fighter_two_player_cutout_image_type` | String | Yahoo's image type of the cutout photo of the second fighter listed, such as `LARGE_CUTOUT_HD`. |
| `fighter_two_player_cutout_url` | String | URL of the cutout photo of the second fighter listed. |
| `fighter_two_player_cutout_height` | Int64 | Height in pixels of the cutout photo of the second fighter listed. |
| `fighter_two_player_cutout_player_id` | String | Yahoo player id the cutout photo of the second fighter listed belongs to. |
| `fighter_two_player_id` | String | Yahoo player id of the second fighter listed. |
| `fighter_two_fighting_out_of_country_name` | String | Country the second fighter listed fights out of. |
| `fighter_two_fighting_out_of_country_flag_images` | String | JSON-encoded list of flag images of the country the second fighter listed fights out of, each with a `url`. |
| `fighter_two_fighting_out_of_country_flag_image` | String | JSON-encoded flag image of the country the second fighter listed fights out of. |
| `fighter_two_birth_country_details_name` | String | Country the second fighter listed was born in, such as `Great Britain`. |
| `fighter_two_birth_country_details_flag_images` | String | JSON-encoded list of flag images of the country the second fighter listed was born in, each with a `url`. |
| `fighter_two_birth_country_details_flag_image` | String | JSON-encoded flag image of the country the second fighter listed was born in. |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_league_id` | String | Yahoo's number for the league, such as 37. |
| `league_current_season` | Int64 | Season in progress in the league, such as 2026. |
| `league_short_name` | String | Short name of the promotion, such as `UFC`. |
| `event_display_name` | String | Name of the event, such as `UFC 324: Gaethje vs. Pimblett`. |
| `weight_class_details_weight_class` | String | Weight class of the fight, as a code. |
| `weight_class_details_weight_class_display_name` | String | Weight class of the fight, as displayed. |
| `winner_info_winner_id` | String | Yahoo player id of the fighter who won. |
| `winner_info_win_time` | String | Time in the last round when the fight ended, such as `5:00`. |
| `winner_info_win_method_details_win_method` | String | How the fight was won, as a code. |
| `winner_info_win_method_details_win_method_display_name` | String | How the fight was won, as displayed. |
| `winner_info_win_method_details_win_method_short_display_name` | String | How the fight was won, as an abbreviation such as `DEC`. |
| `winner_info_win_round_short_display_name` | String | Short name of the round the fight ended in, such as `R3`. |
| `winner_info_win_round_period` | Int64 | Number of the round the fight ended in. |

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
