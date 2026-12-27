---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: game–team"
sidebar_label: "Playbook: game–team"
sidebar_position: 4
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: game–team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: game–team

**See also** (this API family):

- [cfbfastR](https://cfbfastR.sportsdataverse.org) — R sister package for college football
- [Yahoo Sports](https://sports.yahoo.com) — data origin (unofficial, undocumented endpoints)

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
| `game_id` | String | Yahoo game id, such as `nfl.g.20261224021`. |
| `display_name` | String | Name of the game, such as `Baltimore @ Texas`. |
| `away_team_id` | String | Yahoo team id of the away team, such as `mlb.t.1`. |
| `home_team_id` | String | Yahoo team id of the home team, such as `mlb.t.1`. |
| `away_score` | Int64 | Away team's score. |
| `home_score` | Int64 | Home team's score. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `if_necessary` | Boolean | True for a playoff game that is played only if the series needs it. |
| `status` | String | Status, such as `PREGAME` or `FINAL`. |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `season` | Int64 | Season as Yahoo numbers it, such as 2025. |
| `season_phase` | String | Phase of the season the game is in, such as `REGULAR_SEASON` or `POSTSEASON`. |
| `time_left` | String | Time left in the period in progress; null once the game is final. |
| `tournament_id` | String | Yahoo's number for the tournament the game belongs to; null outside a tournament. |
| `playoff_series` | String | JSON-encoded playoff-series node the game belongs to. |
| `winning_team_id` | String | Composite Yahoo team id of the side that won the game (e.g., "ncaaf.t.29"). |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `news_break` | String | Breaking-news item attached to the game; null when there is none. |
| `brief` | String | Short editorial blurb summarizing the game's state or result. |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `tv_coverage` | String | Network carrying the game, as a short broadcast abbreviation (e.g., "CBS", "ESPN"). |
| `home_team_lineup` | String | JSON-encoded starting lineup fielded by the home team. |
| `away_team_lineup` | String | JSON-encoded starting lineup fielded by the away team. |
| `away_line_score` | String | JSON-encoded per-period scoring line for the away team. |
| `outs` | String | Outs in the half-inning in progress; null once the game is final. |
| `strikes` | String | Strikes in the count of the at-bat in progress; null once the game is final. |
| `balls` | String | Balls in the count of the at-bat in progress; null once the game is final. |
| `batter` | String | Yahoo's batter at the plate; null once the game is final. |
| `pitcher` | String | Yahoo's pitcher on the mound; null once the game is final. |
| `first_base_runner` | String | Runner on first base; null when the base is empty and once the game is final. |
| `second_base_runner` | String | Runner on second base; null when the base is empty and once the game is final. |
| `third_base_runner` | String | Runner on third base; null when the base is empty and once the game is final. |
| `last_play` | String | JSON-encoded last play of the game. |
| `home_line_score` | String | JSON-encoded per-period scoring line for the home team. |
| `saving_pitcher` | String | Pitcher credited with the save; null when there was no save. |
| `recap_videos` | String | JSON-encoded list of recap videos published for the game. |
| `play_by_play` | String | JSON-encoded list of the game's plays. |
| `league_name` | String | Full name of the league, such as `National Football League`. |
| `league_full_name` | String | Yahoo's key for the league, such as `mlb`, `golf.l.euro` or `motorsports.l.f1`. |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_short_name` | String | Short name of the league, such as `NFL`. |
| `league_sport_name` | String | Sport the league plays, such as `Baseball`. |
| `league_alias_url` | String | Yahoo page URL of the league. |
| `league_alias_navigation_links` | String | JSON-encoded navigation links (scores, standings, teams) of the league's Yahoo pages. |
| `league_alias_subpages` | String | JSON-encoded list of the pages under the league's Yahoo page, each with a `url` and a `type`. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `away_team_full_name` | String | Away team's full name, such as `Baltimore Orioles`. |
| `away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"). |
| `away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_display_name` | String | Short name of the away team, such as `Chi Cubs`. |
| `away_team_abbreviation` | String | Away team's abbreviation, such as `BAL`. |
| `away_team_location` | String | City or place the away team is named for, such as `Baltimore`. |
| `away_team_alias_url` | String | Yahoo page URL of the away team. |
| `away_team_alias_subpages` | String | JSON-encoded list of the pages under the away team's Yahoo page, each with a `url` and a `type`. |
| `away_team_alias_scoreboard_links` | String | JSON-encoded list of scoreboard links for the away team, each with a `url` and a `type`. |
| `away_team_nickname` | String | Nickname of the away team, such as `Dodgers`. |
| `away_team_last_games` | String | JSON-encoded list of the away team's most recently completed games. |
| `away_team_team_logo_white_url` | String | Image URL of the away team's white logo, for dark backgrounds. |
| `away_team_team_logo_url` | String | Image URL of the away team's standard logo. |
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
| `away_team_players` | String | JSON-encoded roster of away-team players attached to the game. |
| `away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season. |
| `home_team_full_name` | String | Home team's full name, such as `Baltimore Orioles`. |
| `home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"). |
| `home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_display_name` | String | Short name of the home team, such as `Chi Cubs`. |
| `home_team_abbreviation` | String | Home team's abbreviation, such as `BAL`. |
| `home_team_location` | String | City or place the home team is named for, such as `Baltimore`. |
| `home_team_alias_url` | String | Yahoo page URL of the home team. |
| `home_team_alias_subpages` | String | JSON-encoded list of the pages under the home team's Yahoo page, each with a `url` and a `type`. |
| `home_team_alias_scoreboard_links` | String | JSON-encoded list of scoreboard links for the home team, each with a `url` and a `type`. |
| `home_team_nickname` | String | Home team's nickname, such as `Rangers`. |
| `home_team_last_games` | String | JSON-encoded list of the home team's most recently completed games. |
| `home_team_team_logo_white_url` | String | Image URL of the home team's white logo, for dark backgrounds. |
| `home_team_team_logo_url` | String | Image URL of the home team's standard logo. |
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
| `home_team_players` | String | JSON-encoded roster of home-team players attached to the game. |
| `home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season. |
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
| `baseball_game_notes_umpires` | String | The game's umpires and their positions, as text. |
| `baseball_game_notes_wind` | String | Wind at the ballpark, as text, such as `5 MPH, N.`. |
| `baseball_game_notes_duration` | String | Length of the game in hours and minutes, such as `4:07`. |
| `baseball_game_notes_weather` | String | Weather at the ballpark, as text, such as `43 degrees. Clear .`. |
| `current_period_period` | Int64 | Ordinal number of the period currently in progress within the game. |
| `current_period_inning_stage` | String | Stage of the inning: `TOP`, `BOTTOM` or `END`. |
| `home_starting_pitcher_batting_side` | String | Side the home team's starting pitcher bats from, such as `LEFT`. |
| `home_starting_pitcher_throwing_hand` | String | Hand the home team's starting pitcher throws with, such as `LEFT`. |
| `home_starting_pitcher_display_name` | String | Full name of the home team's starting pitcher. |
| `home_starting_pitcher_team_id` | String | Yahoo team id of the home team's starting pitcher's team, such as `mlb.t.16`. |
| `home_starting_pitcher_suggested_headshot_url` | String | URL of Yahoo's headshot image of the home team's starting pitcher. |
| `home_starting_pitcher_team_abbreviation` | String | Abbreviation of the home team's starting pitcher's team, such as `CHC`. |
| `home_starting_pitcher_team_display_name` | String | Short name of the home team's starting pitcher's team, such as `Chi Cubs`. |
| `home_starting_pitcher_team_team_id` | String | Yahoo team id of the home team's starting pitcher's team, read from the nested team object; the same value as `home_starting_pitcher_team_id`. |
| `home_starting_pitcher_team_team_logo_white_url` | String | Image URL of the white logo of the home team's starting pitcher's team, for dark backgrounds. |
| `home_starting_pitcher_team_team_logo_url` | String | Image URL of the standard logo of the home team's starting pitcher's team. |
| `home_starting_pitcher_team_playoff_seeds` | String | JSON-encoded list of the playoff seeds held by the home team's starting pitcher's team, each with a `seedNumber`. |
| `home_starting_pitcher_short_display_name` | String | Initial and last name of the home team's starting pitcher, such as `T. Rogers`. |
| `home_starting_pitcher_player_season_stats` | String | JSON-encoded list of season stat blocks for the home team's starting pitcher. |
| `home_starting_pitcher_player_game_stats` | String | JSON-encoded list of stat blocks for the home team's starting pitcher in this game. |
| `home_starting_pitcher_alias_url` | String | Yahoo page URL of the home team's starting pitcher. |
| `away_starting_pitcher_batting_side` | String | Side the away team's starting pitcher bats from, such as `LEFT`. |
| `away_starting_pitcher_throwing_hand` | String | Hand the away team's starting pitcher throws with, such as `LEFT`. |
| `away_starting_pitcher_display_name` | String | Full name of the away team's starting pitcher. |
| `away_starting_pitcher_team_id` | String | Yahoo team id of the away team's starting pitcher's team, such as `mlb.t.16`. |
| `away_starting_pitcher_suggested_headshot_url` | String | URL of Yahoo's headshot image of the away team's starting pitcher. |
| `away_starting_pitcher_team_abbreviation` | String | Abbreviation of the away team's starting pitcher's team, such as `CHC`. |
| `away_starting_pitcher_team_display_name` | String | Short name of the away team's starting pitcher's team, such as `Chi Cubs`. |
| `away_starting_pitcher_team_team_id` | String | Yahoo team id of the away team's starting pitcher's team, read from the nested team object; the same value as `away_starting_pitcher_team_id`. |
| `away_starting_pitcher_team_team_logo_white_url` | String | Image URL of the white logo of the away team's starting pitcher's team, for dark backgrounds. |
| `away_starting_pitcher_team_team_logo_url` | String | Image URL of the standard logo of the away team's starting pitcher's team. |
| `away_starting_pitcher_team_playoff_seeds` | String | JSON-encoded list of the playoff seeds held by the away team's starting pitcher's team, each with a `seedNumber`. |
| `away_starting_pitcher_short_display_name` | String | Initial and last name of the away team's starting pitcher, such as `T. Rogers`. |
| `away_starting_pitcher_player_season_stats` | String | JSON-encoded list of season stat blocks for the away team's starting pitcher. |
| `away_starting_pitcher_player_game_stats` | String | JSON-encoded list of stat blocks for the away team's starting pitcher in this game. |
| `away_starting_pitcher_alias_url` | String | Yahoo page URL of the away team's starting pitcher. |
| `winning_pitcher_batting_side` | String | Side the winning pitcher bats from, such as `LEFT`. |
| `winning_pitcher_throwing_hand` | String | Hand the winning pitcher throws with, such as `LEFT`. |
| `winning_pitcher_display_name` | String | Full name of the winning pitcher. |
| `winning_pitcher_team_id` | String | Yahoo team id of the winning pitcher's team, such as `mlb.t.16`. |
| `winning_pitcher_suggested_headshot_url` | String | URL of Yahoo's headshot image of the winning pitcher. |
| `winning_pitcher_team_abbreviation` | String | Abbreviation of the winning pitcher's team, such as `CHC`. |
| `winning_pitcher_team_display_name` | String | Short name of the winning pitcher's team, such as `Chi Cubs`. |
| `winning_pitcher_team_team_id` | String | Yahoo team id of the winning pitcher's team, read from the nested team object; the same value as `winning_pitcher_team_id`. |
| `winning_pitcher_team_team_logo_white_url` | String | Image URL of the white logo of the winning pitcher's team, for dark backgrounds. |
| `winning_pitcher_team_team_logo_url` | String | Image URL of the standard logo of the winning pitcher's team. |
| `winning_pitcher_team_playoff_seeds` | String | JSON-encoded list of the playoff seeds held by the winning pitcher's team, each with a `seedNumber`. |
| `winning_pitcher_short_display_name` | String | Initial and last name of the winning pitcher, such as `T. Rogers`. |
| `winning_pitcher_player_season_stats` | String | JSON-encoded list of season stat blocks for the winning pitcher. |
| `winning_pitcher_player_game_stats` | String | JSON-encoded list of stat blocks for the winning pitcher in this game. |
| `winning_pitcher_alias_url` | String | Yahoo page URL of the winning pitcher. |
| `losing_pitcher_batting_side` | String | Side the losing pitcher bats from, such as `LEFT`. |
| `losing_pitcher_throwing_hand` | String | Hand the losing pitcher throws with, such as `LEFT`. |
| `losing_pitcher_display_name` | String | Full name of the losing pitcher. |
| `losing_pitcher_team_id` | String | Yahoo team id of the losing pitcher's team, such as `mlb.t.16`. |
| `losing_pitcher_suggested_headshot_url` | String | URL of Yahoo's headshot image of the losing pitcher. |
| `losing_pitcher_team_abbreviation` | String | Abbreviation of the losing pitcher's team, such as `CHC`. |
| `losing_pitcher_team_display_name` | String | Short name of the losing pitcher's team, such as `Chi Cubs`. |
| `losing_pitcher_team_team_id` | String | Yahoo team id of the losing pitcher's team, read from the nested team object; the same value as `losing_pitcher_team_id`. |
| `losing_pitcher_team_team_logo_white_url` | String | Image URL of the white logo of the losing pitcher's team, for dark backgrounds. |
| `losing_pitcher_team_team_logo_url` | String | Image URL of the standard logo of the losing pitcher's team. |
| `losing_pitcher_team_playoff_seeds` | String | JSON-encoded list of the playoff seeds held by the losing pitcher's team, each with a `seedNumber`. |
| `losing_pitcher_short_display_name` | String | Initial and last name of the losing pitcher, such as `T. Rogers`. |
| `losing_pitcher_player_season_stats` | String | JSON-encoded list of season stat blocks for the losing pitcher. |
| `losing_pitcher_player_game_stats` | String | JSON-encoded list of stat blocks for the losing pitcher in this game. |
| `losing_pitcher_alias_url` | String | Yahoo page URL of the losing pitcher. |
| `home_team_game_stats_team_id` | String | Yahoo team id the home team's game stats belong to, such as `mlb.t.19`. |
| `home_team_game_stats_stats` | String | JSON-encoded list of the home team's stats in this game, each with a `statId` and a `value`. |
| `away_team_game_stats_team_id` | String | Yahoo team id the away team's game stats belong to, such as `mlb.t.19`. |
| `away_team_game_stats_stats` | String | JSON-encoded list of the away team's stats in this game, each with a `statId` and a `value`. |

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
| `game_id` | String | Yahoo game id, such as `nfl.g.20261224021`. |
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
| `display_name` | String | Name of the stat, such as `Games`. |
| `abbreviation` | String | Abbreviation of the stat, such as `Earnings`. |
| `context_agnostic_abbreviation` | String | Abbreviation for the statistic that still reads correctly outside its category (e.g., "PassYds" where the in-category abbreviation is only "Yds"). |
| `short_name` | String | Short name of the stat, such as `Earnings`. |
| `sort_order` | String | Order that ranks the stat best first, such as `DESCENDING`. |

**events**

| col_name | type | description |
|---|---|---|
| `event_group_id` | String | Yahoo event id shared by the editions of one event, such as `golf.e.792`, `ten.e.2041` or `combat.e.2144`. |
| `current_round` | Int64 | Round of the golf event in progress, or its last round once final. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `end_date` | String | Date it ends, with its UTC offset, such as `2026-11-29-08:00`. |
| `clubs` | String | JSON-encoded list of the golf clubs hosting the tournament. |
| `courses` | String | JSON-encoded list of the courses in play at the tournament, with their par and yardage. |
| `par` | Int64 | Total par of the event's rounds, such as 288 for four rounds of par 72; 0 before Yahoo sets it. |
| `yardage` | Int64 | Total yardage of the event's rounds, such as 27640 for four rounds of 6910; 0 before Yahoo sets it. |
| `rounds` | Int64 | Number of rounds in the golf event. |
| `name` | String | Name of the golf event. |
| `status` | String | Status, such as `PREGAME` or `FINAL`. |
| `season` | Int64 | Season the event counts for; an event played in November 2026 can belong to season 2027. |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `association` | String | Governing tour that sanctions the event (e.g., "pga"). |
| `scoring_system` | String | Scoring system of the golf event, such as `STROKE`. |
| `purse` | String | Total prize money on offer at the tournament, in US dollars. |
| `players` | String | JSON-encoded leaderboard, one entry per player. |
| `player_tournament_stats` | String | JSON-encoded per-player statistics recorded at the golf tournament. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `league_short_name` | String | Short name of the tour, such as `EURO`. |
| `league_full_name` | String | Yahoo's key for the league, such as `mlb`, `golf.l.euro` or `motorsports.l.f1`. |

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

Yahoo shangrila persisted query `playbookLeagueOdds` -> one row per game, its bets as JSON

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookLeagueOdds`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookLeagueOdds?league=nfl](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookLeagueOdds?league=nfl)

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
| `game_id` | String | Yahoo game id, such as `nfl.g.20261224021`. |
| `status` | String | Status, such as `PREGAME` or `FINAL`. |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `display_name` | String | Matchup as Yahoo displays it, away team first, such as `Houston @ Philadelphia`. |
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `away_team_id` | String | Yahoo team id of the away team, such as `mlb.t.1`. |
| `home_team_id` | String | Yahoo team id of the home team, such as `mlb.t.1`. |
| `away_score` | Int64 | Away team's score. |
| `home_score` | Int64 | Home team's score. |
| `game_notes` | String | JSON-encoded list of betting notes on the two teams, each a sentence such as a record over the last 10 games. |
| `season` | Int64 | Season as Yahoo numbers it, such as 2025. |
| `season_phase` | String | Phase of the season the game is in, such as `REGULAR_SEASON` or `POSTSEASON`. |
| `tournament_id` | String | Yahoo's number for the tournament the game belongs to; null outside a tournament. |
| `winning_team_id` | String | Composite Yahoo team id of the side that won the game (e.g., "ncaaf.t.29"). |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `league_name` | String | Full name of the league, such as `National Football League`. |
| `league_full_name` | String | Yahoo's key for the league, such as `mlb`, `golf.l.euro` or `motorsports.l.f1`. |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_short_name` | String | Short name of the league, such as `NFL`. |
| `league_sport_name` | String | Sport the league plays, such as `Baseball`. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `away_team_full_name` | String | Away team's full name, such as `Baltimore Orioles`. |
| `away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"). |
| `away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_display_name` | String | Short name of the away team, such as `Chi Cubs`. |
| `away_team_abbreviation` | String | Away team's abbreviation, such as `BAL`. |
| `away_team_location` | String | City or place the away team is named for, such as `Baltimore`. |
| `away_team_team_logo_white_url` | String | Image URL of the away team's white logo, for dark backgrounds. |
| `away_team_team_logo_url` | String | Image URL of the away team's standard logo. |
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
| `away_team_rank_polls` | String | JSON-encoded list of the poll rankings the away team currently holds. |
| `away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season. |
| `home_team_full_name` | String | Home team's full name, such as `Baltimore Orioles`. |
| `home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"). |
| `home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_display_name` | String | Short name of the home team, such as `Chi Cubs`. |
| `home_team_abbreviation` | String | Home team's abbreviation, such as `BAL`. |
| `home_team_location` | String | City or place the home team is named for, such as `Baltimore`. |
| `home_team_team_logo_white_url` | String | Image URL of the home team's white logo, for dark backgrounds. |
| `home_team_team_logo_url` | String | Image URL of the home team's standard logo. |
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
| `home_team_rank_polls` | String | JSON-encoded list of the poll rankings the home team currently holds. |
| `home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season. |
| `game_odds_summary_pregame_odds_display` | String | Pregame line of the favorite and the total as displayed, such as `-6.5, O/U 35.5`. |
| `game_odds_summary_favorite_id` | String | Yahoo composite team id of the pregame betting favorite. |
| `game_odds_summary_underdog_team_predicted_score` | Float64 | Projected final score for the betting underdog implied by the pregame line. |
| `game_odds_summary_favorite_team_predicted_score` | Float64 | Projected final score for the betting favorite implied by the pregame line. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_league_odds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_league_odds-example}

```python
yahoo_playbook_league_odds(league='nfl')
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
| `player_id` | String | Yahoo player id, such as `mlb.p.10215`. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `college` | String | College the player attended; null when Yahoo has none. |
| `birth_state` | String | State or province the player was born in. |
| `birth_city` | String | City the player was born in. |
| `birth_country` | String | Country the player was born in. |
| `birth_date` | String | Player's date of birth, YYYY-MM-DD. |
| `height` | Int64 | Player's height in inches. |
| `display_height` | String | Player's height as displayed, such as `5'9"`. |
| `weight` | Int64 | Player's weight in pounds. |
| `player_award` | String | JSON-encoded list of the player's awards, each with its season, award id and award name. |
| `throwing_hand` | String | Hand the player throws with, such as `LEFT`. |
| `batting_side` | String | Side the player bats from, such as `LEFT`. |
| `active` | Boolean | True when Yahoo lists the player as active. |
| `uniform_number` | String | Jersey number the player wears for the team. |
| `positions` | String | JSON-encoded list of the player's positions, each with a `positionId` and an abbreviation. |
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `player_seasons` | String | JSON-encoded list of the seasons for which Yahoo carries data on this player. |
| `header_stats_batting` | String | JSON-encoded headline batting statistics shown at the top of the player's page. |
| `season_stats_batting` | String | JSON-encoded full-season batting statistics for the player. |
| `header_stats_pitching` | String | JSON-encoded headline pitching statistics shown at the top of the player's page. |
| `season_stats_pitching` | String | JSON-encoded full-season pitching statistics for the player. |
| `earnings` | String | JSON-encoded list of the player's prize money by season, each with an `amount`, a `season` and a `currencySymbol`. |
| `first_year` | Int64 | First season in which the player appeared in this league. |
| `last_year` | Int64 | Most recent season in which the player appeared in this league. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_subpages` | String | JSON-encoded list of subpage aliases (roster, schedule, stats) available beneath the entity's Yahoo page. |
| `sport_name` | String | Sport, such as `Football`. |
| `status_player_status_id` | String | Yahoo's id for the player's roster status, such as `ACTIVE`. |
| `status_display_abbreviation` | String | Abbreviation of the player's roster status, such as `ACT`. |
| `suggested_headshot_url` | String | URL of the headshot Yahoo suggests for the player. |
| `team_team_id` | String | Yahoo team id, read from the nested team object. |
| `team_display_name` | String | Team's short name, such as `Dallas`. |
| `team_full_name` | String | Full name of the player's team, such as `Baltimore Orioles`. |
| `team_alias_url` | String | Yahoo page URL of the team. |
| `team_team_logo_url` | String | Image URL of the team's standard logo. |
| `team_team_logo_white_url` | String | Image URL of the team's white logo. |
| `team_primary_color` | String | Primary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_secondary_color` | String | Secondary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `draft_position_draft_pick` | String | Pick the player was drafted with; null when Yahoo does not send it. |
| `draft_position_draft_round` | Int64 | Round the player was drafted in. |
| `draft_position_year_drafted` | Int64 | Year the player was drafted. |
| `draft_position_draft_team_full_name` | String | Full name of the team that drafted the player. |
| `draft_position_draft_team_alias_url` | String | Yahoo page URL of the team that drafted the player. |
| `injury_last_updated` | String | When Yahoo last updated the injury report. |
| `injury_report_date` | String | Date the injury was reported, with its UTC offset, such as `2026-10-30-05:00`. |
| `injury_end_date` | String | Date the injury ended; null while Yahoo sends no end date. |
| `injury_type_name` | String | Injury status as displayed, such as `60-day IL`. |
| `injury_description` | String | Injured body part or illness, such as `Shoulder`. |
| `injury_type_id` | String | Yahoo's id for the injury status, such as `IL60`. |
| `injury_type_abbr` | String | Abbreviation of the injury status, such as `IL60`. |
| `injury_start_date` | String | Date the injury began, with its UTC offset. |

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
| `short_display_name` | String | Player's initial and last name, such as `T. O'Neill`. |
| `sport_name` | String | Sport, such as `Football`. |
| `suggested_headshot_url` | String | URL of the headshot Yahoo suggests for the player. |
| `team_primary_color` | String | Primary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_secondary_color` | String | Secondary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_league_short_name` | String | Short name of the league the team plays in, such as `NFL`. |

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

## yahoo_playbook_race

Yahoo shangrila persisted query `playbookRace` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookRace`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookRace](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookRace)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |
| `playerImageHeight` | `player_image_height` |  |  | `Y` | playerImageHeight query parameter. |
| `playerImageWidth` | `player_image_width` |  |  | `Y` | playerImageWidth query parameter. |

### Returns {#yahoo_playbook_race-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `type` | String | Kind of session, `RACE` for the race itself. |
| `season` | Int64 | Season as Yahoo numbers it, such as 2025. |
| `has_points` | Boolean | True when the race pays championship points. |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `race_id` | String | Yahoo id of the race, such as `motorsports.g.2957`. |
| `display_name` | String | Name of the race, such as `United States Grand Prix`. |
| `laps_completed` | Int64 | Laps the race has completed. |
| `distance_km` | String | Race distance in kilometers, such as 496.85. |
| `laps` | Int64 | Laps the race is scheduled for. |
| `distance_mi` | String | Race distance in miles, such as 308.73. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `results` | String | JSON-encoded list of the race's results, one entry per driver. |
| `practice_sessions` | String | JSON-encoded list of the race weekend's practice sessions. |
| `qualifying_sessions` | String | JSON-encoded list of the race weekend's qualifying sessions. |
| `short_name` | String | Short name of the race; null when Yahoo sends none. |
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `status` | String | Status, such as `PREGAME` or `FINAL`. |
| `venue_alias_path` | String | Path of the venue's Yahoo page. |
| `venue_display_name` | String | Name of the venue hosting the event. |
| `venue_country` | String | Country the venue is located in. |
| `venue_city` | String | City of the venue. |
| `venue_state` | String | State of the venue; null when Yahoo has none. |
| `venue_country_details_flag_image` | String | JSON-encoded flag image of the venue's country. |
| `venue_venue_image_cropped` | String | JSON-encoded cropped photo of the venue. |
| `pole_winner_player_id` | String | Yahoo player id of the driver who won the pole, such as `motorsports.p.7`. |
| `pole_winner_display_name` | String | Full name of the driver who won the pole. |
| `pole_winner_alias_path` | String | Path of the Yahoo page of the driver who won the pole, such as `/racing/drivers/Max-Verstappen-12/`. |
| `pole_winner_short_display_name` | String | Initial and last name of the driver who won the pole. |
| `pole_winner_car_owner` | String | Team that owns the car of the driver who won the pole, such as `Red Bull Racing`. |
| `pole_winner_car_number` | Int64 | Car number of the driver who won the pole. |
| `pole_winner_car_engine` | String | Engine in the car of the driver who won the pole. |
| `pole_winner_car_model` | String | Model of the car of the driver who won the pole. |
| `pole_winner_driver_race_results` | String | JSON-encoded race result of the driver who won the pole: qualifying time and speed, race time, fastest lap and status. |
| `pole_winner_team_team_logo_url` | String | Image URL of the standard logo of the team of the driver who won the pole. |
| `pole_winner_team_team_logo_white_url` | String | Image URL of the white logo of the team of the driver who won the pole, for dark backgrounds. |
| `pole_winner_suggested_headshot` | String | Headshot of the driver who won the pole; null in the responses seen so far. |
| `league_sport_name` | String | Sport the league plays, such as `Baseball`. |
| `league_name` | String | Name of the racing series, such as `Formula 1`. |
| `league_full_name` | String | Yahoo's key for the league, such as `mlb`, `golf.l.euro` or `motorsports.l.f1`. |
| `league_short_name` | String | Short name of the racing series, such as `F1`. |
| `race_winner_player_id` | String | Yahoo player id of the driver who won the race, such as `motorsports.p.7`. |
| `race_winner_display_name` | String | Full name of the driver who won the race. |
| `race_winner_alias_path` | String | Path of the Yahoo page of the driver who won the race, such as `/racing/drivers/Max-Verstappen-12/`. |
| `race_winner_short_display_name` | String | Initial and last name of the driver who won the race. |
| `race_winner_car_owner` | String | Team that owns the car of the driver who won the race, such as `Red Bull Racing`. |
| `race_winner_car_number` | Int64 | Car number of the driver who won the race. |
| `race_winner_car_engine` | String | Engine in the car of the driver who won the race. |
| `race_winner_car_model` | String | Model of the car of the driver who won the race. |
| `race_winner_driver_race_results` | String | JSON-encoded race result of the driver who won the race: qualifying time and speed, race time, fastest lap and status. |
| `race_winner_team_team_logo_url` | String | Image URL of the standard logo of the team of the driver who won the race. |
| `race_winner_team_team_logo_white_url` | String | Image URL of the white logo of the team of the driver who won the race, for dark backgrounds. |
| `race_winner_suggested_headshot` | String | Headshot of the driver who won the race; null in the responses seen so far. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `sprint_qualifying_sessions` | String | JSON-encoded list of the race weekend's sprint qualifying sessions. |
| `sprint_type` | String | Kind of session, `SPRINT` for a sprint race. |
| `sprint_start_date` | String | Date of the sprint race, with its UTC offset. |
| `sprint_start_time` | String | Start time of the sprint race, with its UTC offset. |
| `sprint_status` | String | Status of the sprint race, such as `FINAL`. |
| `sprint_results` | String | JSON-encoded list of the sprint race's results, one entry per driver. |
| `previous_winner_player_id` | String | Yahoo player id of the driver who won the previous running of the race, such as `motorsports.p.7`. |
| `previous_winner_display_name` | String | Full name of the driver who won the previous running of the race. |
| `previous_winner_alias_path` | String | Path of the Yahoo page of the driver who won the previous running of the race, such as `/racing/drivers/Max-Verstappen-12/`. |
| `previous_winner_short_display_name` | String | Initial and last name of the driver who won the previous running of the race. |
| `previous_winner_car_owner` | String | Team that owns the car of the driver who won the previous running of the race, such as `Red Bull Racing`. |
| `previous_winner_car_number` | Int64 | Car number of the driver who won the previous running of the race. |
| `previous_winner_car_engine` | String | Engine in the car of the driver who won the previous running of the race. |
| `previous_winner_car_model` | String | Model of the car of the driver who won the previous running of the race. |
| `previous_winner_driver_race_results` | String | JSON-encoded race result of the driver who won the previous running of the race: qualifying time and speed, race time, fastest lap and status. |
| `previous_winner_team_team_logo_url` | String | Image URL of the standard logo of the team of the driver who won the previous running of the race. |
| `previous_winner_team_team_logo_white_url` | String | Image URL of the white logo of the team of the driver who won the previous running of the race, for dark backgrounds. |
| `previous_winner_suggested_headshot` | String | Headshot of the driver who won the previous running of the race; null in the responses seen so far. |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_name` | String | Sport, such as `Football`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_race-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_race-example}

```python
yahoo_playbook_race()
```

## yahoo_playbook_team

Yahoo shangrila persisted query `playbookTeam` -> tables: teams, leagues

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeam`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeam](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeam)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |
| `imageHeight` | `image_height` |  |  | `Y` | imageHeight query parameter. |
| `imageWidth` | `image_width` |  |  | `Y` | imageWidth query parameter. |
| `leagueShortName` | `league_short_name` |  |  | `Y` | leagueShortName query parameter. |
| `disableConference` | `disable_conference` |  |  | `Y` | disableConference query parameter. |
| `disableDivision` | `disable_division` |  |  | `Y` | disableDivision query parameter. |

### Returns {#yahoo_playbook_team-returns}

**`return_parsed=True`** (default) — A dict of polars/pandas DataFrames keyed by the payload's `data` collections (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**teams**

| col_name | type | description |
|---|---|---|
| `injured_players` | String | JSON-encoded list of the team's players currently carrying an injury designation. |
| `transactions` | String | JSON-encoded list of the team's roster transactions over the requested window. |
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `conference_id` | String | Yahoo's number for the team's conference, such as 2. |
| `full_name` | String | Team's full name, such as `Philadelphia Eagles`. |
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `location` | String | City or place the team is named for, such as `Philadelphia`. |
| `nickname` | String | Team's nickname, such as `Eagles`. |
| `primary_color` | String | Team's main color, as a hex code without the `#`. |
| `secondary_color` | String | Team's second color, as a hex code without the `#`. |
| `last_games` | String | JSON-encoded list of the team's most recently completed games, used for form and streak displays. |
| `next_games` | String | JSON-encoded list of the team's next scheduled games. |
| `next_game_ticket_data` | String | JSON-encoded ticket offer for the team's next game. |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `sport_name` | String | Sport, such as `Football`. |
| `league_name` | String | Full name of the league, such as `National Football League`. |
| `league_short_name` | String | Short name of the league, such as `NFL`. |
| `league_current_season_phase` | String | Phase the league's season is in, such as `REGULAR_SEASON`. |
| `league_current_season` | Int64 | Season in progress in the league, such as 2026. |
| `league_stat_season` | String | JSON-encoded list of the seasons the league has stats for, each with a `season`. |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `alias_subpages` | String | JSON-encoded list of subpage aliases (roster, schedule, stats) available beneath the entity's Yahoo page. |
| `team_standings_conference_id` | String | Yahoo numeric conference id for the team's standings row. |
| `team_standings_conference_name` | String | Conference on the team's standings row, such as `NFC`. |
| `team_standings_conference_short_name` | String | Short name of the conference on the team's standings row, such as `NFC`. |
| `team_standings_display_name` | String | The team's place in its division, such as `4th`. |
| `team_standings_full_name` | String | The team's place and division, such as `4th NFC East`. |
| `team_standings_position` | Int64 | Rank of the team within the standings grouping it is listed in. |
| `team_standings_sequence` | Int64 | Tie-break ordering value Yahoo uses to sequence teams holding identical records. |
| `team_standings_team_record_display_name` | String | The team's record in the standings, such as `4-10`. |
| `team_standings_team_record_wins` | Int64 | Wins in the team's standings record. |
| `team_standings_team_record_ties` | Int64 | Ties in the team's standings record. |
| `team_standings_team_record_losses` | Int64 | Losses in the team's standings record. |
| `conference_name` | String | Name of the conference, such as `NFC`. |
| `conference_short_name` | String | Short name of the team's conference, such as `NFC`. |
| `conference_conference_id` | String | Yahoo numeric identifier of the conference carried on the team's conference node. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_team-example}

```python
yahoo_playbook_team()
```

## yahoo_playbook_team_basic

Yahoo shangrila persisted query `playbookTeamBasic` -> one row per `teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeamBasic`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeamBasic](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeamBasic)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |
| `imageHeight` | `image_height` |  |  | `Y` | imageHeight query parameter. |
| `imageWidth` | `image_width` |  |  | `Y` | imageWidth query parameter. |

### Returns {#yahoo_playbook_team_basic-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `conference_id` | String | Yahoo's number for the team's conference, such as 2. |
| `full_name` | String | Team's full name, such as `Philadelphia Eagles`. |
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `location` | String | City or place the team is named for, such as `Philadelphia`. |
| `nickname` | String | Team's nickname, such as `Eagles`. |
| `primary_color` | String | Team's main color, as a hex code without the `#`. |
| `secondary_color` | String | Team's second color, as a hex code without the `#`. |
| `last_games` | String | JSON-encoded list of the team's most recently completed games, used for form and streak displays. |
| `next_games` | String | JSON-encoded list of the team's next scheduled games. |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_name` | String | Sport, such as `Football`. |
| `league_name` | String | Full name of the league, such as `National Football League`. |
| `league_short_name` | String | Short name of the league, such as `NFL`. |
| `league_current_season_phase` | String | Phase the league's season is in, such as `REGULAR_SEASON`. |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |
| `alias_navigation_links` | String | JSON-encoded list of links from the Yahoo page, such as its schedule, standings and news. |
| `alias_subpages` | String | JSON-encoded list of subpage aliases (roster, schedule, stats) available beneath the entity's Yahoo page. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `division_name` | String | Name of the team's division, such as `NFC East`. |
| `conference_short_name` | String | Short name of the team's conference, such as `NFC`. |
| `conference_name` | String | Name of the conference, such as `NFC`. |
| `conference_conference_id` | String | Yahoo numeric identifier of the conference carried on the team's conference node. |
| `conference_abbreviation` | String | Abbreviation of the team's conference; null when Yahoo does not send it. |
| `team_standings_team_full_name` | String | Full name of the team on the standings row. |
| `team_standings_team_abbreviation` | String | Team abbreviation on the standings row. |
| `team_standings_team_team_id` | String | Yahoo team id of the team on the standings row. |
| `team_standings_team_alias_url` | String | Yahoo page URL of the team on the standings row. |
| `team_standings_team_team_logo_url` | String | Image URL of the standard logo of the team on the standings row. |
| `team_standings_team_team_logo_white_url` | String | Image URL of the white logo of the team on the standings row. |
| `team_standings_team_team_record` | String | Record nested in the standings row's team object; null where the row's own record columns hold it. |
| `team_standings_team_rank_polls` | String | JSON-encoded list of the team's poll rankings; empty for a team in no poll. |
| `team_standings_conference_id` | String | Yahoo numeric conference id for the team's standings row. |
| `team_standings_conference_name` | String | Conference on the team's standings row, such as `NFC`. |
| `team_standings_conference_short_name` | String | Short name of the conference on the team's standings row, such as `NFC`. |
| `team_standings_display_name` | String | The team's place in its division, such as `4th`. |
| `team_standings_full_name` | String | The team's place and division, such as `4th NFC East`. |
| `team_standings_position` | Int64 | Rank of the team within the standings grouping it is listed in. |
| `team_standings_sequence` | Int64 | Tie-break ordering value Yahoo uses to sequence teams holding identical records. |
| `team_standings_team_record_display_name` | String | The team's record in the standings, such as `4-10`. |
| `team_standings_team_record_wins` | Int64 | Wins in the team's standings record. |
| `team_standings_team_record_ties` | Int64 | Ties in the team's standings record. |
| `team_standings_team_record_losses` | Int64 | Losses in the team's standings record. |
| `team_standings_team_record_win_pct` | String | Winning percentage of the team's standings record, such as .286. |
| `team_standings_conference_position` | Int64 | Rank of the team within its conference standings. |
| `team_standings_clinched_playoff` | Boolean | Flag indicating that the team has clinched a playoff berth. |
| `team_standings_clinched_division` | Boolean | Flag indicating that the team has clinched its division. |
| `team_standings_clinched_home` | Boolean | True once the team has clinched home advantage in the playoffs. |
| `team_standings_streak_display` | String | Formatted current streak for the team (e.g., "W3", "L2"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_team_basic-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_team_basic-example}

```python
yahoo_playbook_team_basic()
```
