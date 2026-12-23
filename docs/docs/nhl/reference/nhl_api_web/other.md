---
title: "NHL — NHL Web API — Other"
sidebar_label: "Other"
sidebar_position: 7
description: "NHL — NHL Web API — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NHL — NHL Web API — Other

## nhl_boxscore

Pull the boxscore for one NHL game.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/gamecenter/{game_id}/boxscore`

**Valid URL:** [https://api-web.nhle.com/v1/gamecenter/2024020001/boxscore](https://api-web.nhle.com/v1/gamecenter/2024020001/boxscore)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | game_id path parameter. |

### Returns {#nhl_boxscore-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `home_away` | String | Home or away indicator. |
| `position_group` | String | Position group name (e.g. Centers). |
| `player_id` | Int64 | Unique player identifier. |
| `sweater_number` | Int64 | Jersey number. |
| `position` | String | Player position. |
| `goals` | Float64 | Goals scored. |
| `assists` | Float64 | Assists. |
| `points` | Float64 | Total points (goals + assists). |
| `plus_minus` | Float64 | Plus/minus rating. |
| `pim` | Int64 | Penalty minutes. |
| `hits` | Float64 | Hits. |
| `power_play_goals` | Float64 | Power-play goals. |
| `sog` | Float64 | Shots on goal from the area. |
| `faceoff_winning_pctg` | Float64 | Faceoff win percentage. |
| `toi` | String | Time on ice. |
| `blocked_shots` | Float64 | Blocked shots. |
| `shifts` | Float64 | Number of shifts. |
| `giveaways` | Float64 | Giveaways. |
| `takeaways` | Float64 | Takeaways. |
| `name_default` | String | Player name (default localization). |
| `even_strength_shots_against` | String | Even-strength shots against (saves/total). |
| `power_play_shots_against` | String | Power-play shots against (saves/total). |
| `shorthanded_shots_against` | String | Shorthanded shots against (saves/total). |
| `save_shots_against` | String | Total shots against (saves/total). |
| `even_strength_goals_against` | Float64 | Even-strength goals against. |
| `power_play_goals_against` | Float64 | Power-play goals against. |
| `shorthanded_goals_against` | Float64 | Shorthanded goals against. |
| `goals_against` | Float64 | Goals against. |
| `starter` | Boolean | Whether the goalie started the game. |
| `shots_against` | Float64 | Shots faced. |
| `saves` | Float64 | Saves made. |
| `save_pctg` | Float64 | Save percentage. |
| `decision` | String | Goalie decision (W/L/O). |
| `name_cs` | String | Player name (Czech localization). |
| `name_fi` | String | Player name (Finnish localization). |
| `name_sk` | String | Player name (Slovak localization). |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_boxscore-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_boxscore-example}

```python
nhl_boxscore(game_id=2024020001)
```

## nhl_landing

Pull the gamecenter landing payload for one NHL game.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/gamecenter/{game_id}/landing`

**Valid URL:** [https://api-web.nhle.com/v1/gamecenter/2024020001/landing](https://api-web.nhle.com/v1/gamecenter/2024020001/landing)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | game_id path parameter. |

### Returns {#nhl_landing-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Unique player identifier. |
| `season` | Int64 | Season year (echoed from arg). |
| `game_type` | Int64 | Game type the row belongs to. |
| `limited_scoring` | Boolean | Boolean flag indicating whether the game is subject to a limited-scoring designation (e.g., a low-scoring or shootout-resolved game) per NHL api-web metadata. |
| `game_date` | String | Game date. |
| `start_time_utc` | String | Scheduled start time in UTC. |
| `eastern_utc_offset` | String | Eastern time UTC offset. |
| `venue_utc_offset` | String | Venue UTC offset. |
| `venue_timezone` | String | Venue time zone. |
| `tv_broadcasts` | String | Nested list of TV broadcast details. |
| `game_state` | String | Game state (e.g., FINAL, LIVE). |
| `game_schedule_state` | String | Schedule state of the game. |
| `shootout_in_use` | Boolean | Boolean flag indicating whether a shootout is in use as the tiebreaker format for this game per NHL api-web game landing metadata. |
| `reg_periods` | Int64 | Number of regulation periods scheduled for this game (typically 3 for NHL, may differ for special-format games). |
| `ot_in_use` | Boolean | Boolean flag indicating whether overtime rules are in effect for this game, as determined by the NHL api-web game landing endpoint. |
| `ties_in_use` | Boolean | Whether ties were in use that season. |
| `venue_default` | String | Venue name (default language). |
| `venue_location_default` | String | Default-language display string for the city or location associated with the game's venue, as provided by the NHL api-web landing endpoint. |
| `period_descriptor_number` | Int64 | Period number. |
| `period_descriptor_period_type` | String | Period type (e.g., REG, OT). |
| `period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods. |
| `away_team_id` | Int64 | Away team identifier. |
| `away_team_common_name_default` | String | Away team common name (default language). |
| `away_team_abbrev` | String | Away team abbreviation. |
| `away_team_place_name_default` | String | Away team place name (default language). |
| `away_team_place_name_with_preposition_default` | String | Away team place name with preposition (default). |
| `away_team_place_name_with_preposition_fr` | String | Away team place name with preposition (French). |
| `away_team_score` | Int64 | Away team final score. |
| `away_team_sog` | Int64 | Away team shots on goal. |
| `away_team_logo` | String | URL to the away team logo. |
| `away_team_dark_logo` | String | URL to the away team dark logo. |
| `home_team_id` | Int64 | Home team identifier. |
| `home_team_common_name_default` | String | Home team common name (default language). |
| `home_team_abbrev` | String | Home team abbreviation. |
| `home_team_place_name_default` | String | Home team place name (default language). |
| `home_team_place_name_fr` | String | Home team place name (French). |
| `home_team_place_name_with_preposition_default` | String | Home team place name with preposition (default). |
| `home_team_place_name_with_preposition_fr` | String | Home team place name with preposition (French). |
| `home_team_score` | Int64 | Home team final score. |
| `home_team_sog` | Int64 | Home team shots on goal. |
| `home_team_logo` | String | URL to the home team logo. |
| `home_team_dark_logo` | String | URL to the home team dark logo. |
| `summary_scoring` | String | Serialized summary of scoring events for the game, flattened from the nested NHL api-web landing payload scoring sub-object. |
| `summary_three_stars` | String | Serialized representation of the three-star selections for the game, flattened from the nested NHL api-web landing payload. |
| `summary_penalties` | String | Serialized summary of penalty events for the game, flattened from the nested NHL api-web landing payload penalties sub-object. |
| `clock_time_remaining` | String | Remaining time in the current period formatted as MM:SS, as provided by the NHL api-web game landing endpoint. |
| `clock_seconds_remaining` | Int64 | Integer count of seconds remaining in the current period at the time the NHL api-web landing payload was captured. |
| `clock_running` | Boolean | Boolean flag indicating whether the game clock is actively counting down at the time the NHL api-web landing payload was captured. |
| `clock_in_intermission` | Boolean | Boolean flag indicating whether the game clock is currently paused during an intermission period between regulation periods. |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_landing-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_landing-example}

```python
nhl_landing(game_id=2024020001)
```

## nhl_right_rail

Pull the gamecenter right-rail payload (in-game widgets).

**Endpoint URL:** `GET https://api-web.nhle.com/v1/gamecenter/{game_id}/right-rail`

**Valid URL:** [https://api-web.nhle.com/v1/gamecenter/2024020001/right-rail](https://api-web.nhle.com/v1/gamecenter/2024020001/right-rail)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | game_id path parameter. |

### Returns {#nhl_right_rail-returns}

**`return_parsed=True`** (default) — a dict of `polars.DataFrame`s (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**season_series**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Unique player identifier. |
| `season` | Int64 | Season year (echoed from arg). |
| `game_type` | Int64 | Game type the row belongs to. |
| `game_date` | String | Game date. |
| `start_time_utc` | String | Scheduled start time in UTC. |
| `eastern_utc_offset` | String | Eastern time UTC offset. |
| `venue_utc_offset` | String | Venue UTC offset. |
| `game_state` | String | Game state (e.g., FINAL, LIVE). |
| `game_schedule_state` | String | Schedule state of the game. |
| `game_center_link` | String | Link to the NHL game center page. |
| `away_team_id` | Int64 | Away team identifier. |
| `away_team_abbrev` | String | Away team abbreviation. |
| `away_team_logo` | String | URL to the away team logo. |
| `away_team_score` | Int64 | Away team final score. |
| `home_team_id` | Int64 | Home team identifier. |
| `home_team_abbrev` | String | Home team abbreviation. |
| `home_team_logo` | String | URL to the home team logo. |
| `home_team_score` | Int64 | Home team final score. |
| `period_descriptor_number` | Int64 | Period number. |
| `period_descriptor_period_type` | String | Period type (e.g., REG, OT). |
| `period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods. |
| `game_outcome_last_period_type` | String | Period type in which the game ended. |

**shots_by_period**

| col_name | type | description |
|---|---|---|
| `away` | Int64 | Away team shots in the period. |
| `home` | Int64 | Whether the player's team was home. |
| `period_descriptor_number` | Int64 | Period number. |
| `period_descriptor_period_type` | String | Period type (e.g., REG, OT). |
| `period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods. |

**team_game_stats**

| col_name | type | description |
|---|---|---|
| `category` | String | Stat leader category. |
| `away_value` | String | Away team's value for the statistic named in `category`, stored as text because the format varies by statistic: a count, a 0 to 1 share, or a pair such as 31/59. |
| `home_value` | String | Home team's value for the statistic named in `category`, stored as text because the format varies by statistic: a count, a 0 to 1 share, or a pair such as 28/59. |

**game_info**

| col_name | type | description |
|---|---|---|
| `referees` | String | List of the referees assigned to the game, each entry holding the official's full name under `default`. |
| `linesmen` | String | List of the linesmen assigned to the game, each entry holding the official's full name under `default`. |
| `away_team_head_coach_default` | String | Full name of the away team's head coach, such as Kris Knoblauch. |
| `away_team_scratches` | String | List of the away team's scratched players, those not dressed for the game, each with an NHL player `id`, `firstName` and `lastName`. |
| `home_team_head_coach_default` | String | Full name of the home team's head coach, such as Paul Maurice. |
| `home_team_scratches` | String | List of the home team's scratched players, those not dressed for the game, each with an NHL player `id`, `firstName` and `lastName`. |

**linescore_by_period**

| col_name | type | description |
|---|---|---|
| `away` | Int64 | Away team shots in the period. |
| `home` | Int64 | Whether the player's team was home. |
| `period_descriptor_number` | Int64 | Period number. |
| `period_descriptor_period_type` | String | Period type (e.g., REG, OT). |
| `period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods. |

**season_series_wins**

| col_name | type | description |
|---|---|---|
| `away_team_wins` | Int64 | Games the away team has won in the season series between the two teams. |
| `home_team_wins` | Int64 | Games the home team has won in the season series between the two teams. |
| `needed_to_win` | Int64 | Total wins a team needs to take the series, not the number still remaining, such as 4. |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_right_rail-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_right_rail-example}

```python
nhl_right_rail(game_id=2024020001)
```

## nhl_score

Pull the single-day scoreboard for `date`.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/score/{date}`

**Valid URL:** [https://api-web.nhle.com/v1/score/now](https://api-web.nhle.com/v1/score/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `date` | `date` |  |  | `Y` | date path parameter. |

### Returns {#nhl_score-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Unique player identifier. |
| `season` | Int64 | Season year (echoed from arg). |
| `game_type` | Int64 | Game type the row belongs to. |
| `game_date` | String | Game date. |
| `start_time_utc` | String | Scheduled start time in UTC. |
| `eastern_utc_offset` | String | Eastern time UTC offset. |
| `venue_utc_offset` | String | Venue UTC offset. |
| `tv_broadcasts` | String | Nested list of TV broadcast details. |
| `game_state` | String | Game state (e.g., FINAL, LIVE). |
| `game_schedule_state` | String | Schedule state of the game. |
| `game_center_link` | String | Link to the NHL game center page. |
| `series_url` | String | URL path to the NHL api-web series landing page providing full details about this playoff series matchup. |
| `three_min_recap` | String | Link to the three-minute recap. |
| `neutral_site` | Boolean | Whether the game is at a neutral site. |
| `venue_timezone` | String | Venue time zone. |
| `period` | Int64 | Period number. |
| `goals` | String | Goals scored. |
| `venue_default` | String | Venue name (default language). |
| `away_team_id` | Int64 | Away team identifier. |
| `away_team_name_default` | String | Default-language full team name for the away team in this game, as provided by the NHL api-web scoreboard endpoint. |
| `away_team_abbrev` | String | Away team abbreviation. |
| `away_team_score` | Int64 | Away team final score. |
| `away_team_sog` | Int64 | Away team shots on goal. |
| `away_team_logo` | String | URL to the away team logo. |
| `home_team_id` | Int64 | Home team identifier. |
| `home_team_name_default` | String | Default-language full team name for the home team in this game, as provided by the NHL api-web scoreboard endpoint. |
| `home_team_abbrev` | String | Home team abbreviation. |
| `home_team_score` | Int64 | Home team final score. |
| `home_team_sog` | Int64 | Home team shots on goal. |
| `home_team_logo` | String | URL to the home team logo. |
| `series_status_round` | Int64 | Numeric identifier for the playoff round (e.g., 1 = First Round, 2 = Second Round) in which this game is being played. |
| `series_status_series_abbrev` | String | Short abbreviation code identifying the specific playoff series matchup, as provided by the NHL api-web score endpoint. |
| `series_status_series_title` | String | Human-readable title describing the playoff series matchup (e.g., team abbreviations and round name), as returned by the NHL api-web score endpoint. |
| `series_status_series_letter` | String | Single-letter label (e.g., 'A', 'B') assigned to the playoff series by the NHL api-web score endpoint to distinguish simultaneous matchups within a round. |
| `series_status_needed_to_win` | Int64 | Number of additional wins required by the series leader to clinch the playoff round at the time of this game. |
| `series_status_top_seed_team_abbrev` | String | Three-letter abbreviation for the higher-seeded team in this playoff series, as reported by the NHL api-web score endpoint. |
| `series_status_top_seed_wins` | Int64 | Number of wins accumulated by the higher-seeded team in the current playoff series as of this game. |
| `series_status_bottom_seed_team_abbrev` | String | Three-letter abbreviation for the lower-seeded team in this playoff series, as reported by the NHL api-web score endpoint. |
| `series_status_bottom_seed_wins` | Int64 | Number of wins accumulated by the lower-seeded team in the current playoff series as of this game. |
| `series_status_game_number_of_series` | Int64 | Sequential game number within the playoff series (e.g., 1 through 7 for a best-of-seven round). |
| `clock_time_remaining` | String | Remaining time in the current period in MM:SS format, as provided by the NHL api-web score endpoint. |
| `clock_seconds_remaining` | Int64 | Integer count of seconds remaining in the current period as reported by the NHL api-web score endpoint. |
| `clock_running` | Boolean | Boolean flag indicating whether the game clock is actively running at the time the NHL api-web score payload was captured. |
| `clock_in_intermission` | Boolean | Boolean flag indicating whether the game clock is paused during an intermission at the time the NHL api-web score payload was captured. |
| `period_descriptor_number` | Int64 | Period number. |
| `period_descriptor_period_type` | String | Period type (e.g., REG, OT). |
| `period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods. |
| `game_outcome_last_period_type` | String | Period type in which the game ended. |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_score-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_score-example}

```python
nhl_score()
```

## nhl_schedule_calendar

Pull the calendar of game-days for the season.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/schedule-calendar/{date}`

**Valid URL:** [https://api-web.nhle.com/v1/schedule-calendar/now](https://api-web.nhle.com/v1/schedule-calendar/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `date` | `date` |  |  | `Y` | date path parameter. |

### Returns {#nhl_schedule_calendar-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` (parser: `parse_nhl_web_schedule`); pass `return_as_pandas=True` for a `pandas.DataFrame`.
**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_schedule_calendar-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_schedule_calendar-example}

```python
nhl_schedule_calendar()
```

## nhl_standings

Pull the NHL standings.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/standings/{date}`

**Valid URL:** [https://api-web.nhle.com/v1/standings/now](https://api-web.nhle.com/v1/standings/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `date` | `date` |  |  | `Y` | date path parameter. |

### Returns {#nhl_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `clinch_indicator` | String | Letter code for the team's clinching status: x for a playoff berth, y for the division, z for the conference, p for the Presidents' Trophy and e for eliminated from the playoffs. |
| `conference_abbrev` | String | Conference abbreviation. |
| `conference_home_sequence` | Int64 | Team's rank within its conference based solely on home-game results in the NHL api-web standings. |
| `conference_l10_sequence` | Int64 | Team's rank within its conference based on performance in the last 10 games played, as reported by the NHL api-web standings endpoint. |
| `conference_name` | String | Conference name. |
| `conference_road_sequence` | Int64 | Team's rank within its conference based solely on road-game results in the NHL api-web standings. |
| `conference_sequence` | Int64 | Team's seeding position within the conference. |
| `date` | String | Game date (ISO 8601 datetime string). |
| `division_abbrev` | String | Division abbreviation. |
| `division_home_sequence` | Int64 | Team's rank within its division based solely on home-game results in the NHL api-web standings. |
| `division_l10_sequence` | Int64 | Team's rank within its division based on performance in the last 10 games played, as reported by the NHL api-web standings endpoint. |
| `division_name` | String | Division name. |
| `division_road_sequence` | Int64 | Team's rank within its division based solely on road-game results in the NHL api-web standings. |
| `division_sequence` | Int64 | Team's seeding position within the division. |
| `game_type_id` | Int64 | Game type identifier (regular/playoffs). |
| `games_played` | Int64 | Matches played. |
| `goal_differential` | Int64 | Goal differential. |
| `goal_differential_pctg` | Float64 | Team's goal differential normalized to a per-game (or percentage) basis, as published in the NHL standings feed. |
| `goal_against` | Int64 | Total number of goals allowed by the team across all games played in the current standings snapshot. |
| `goal_for` | Int64 | Total number of goals scored by the team across all games played in the current standings snapshot. |
| `goals_for_pctg` | Float64 | Team's share of total goals scored in all games involving this team, calculated as goals-for divided by (goals-for + goals-against). |
| `home_games_played` | Int64 | Number of home games the team has completed in the current season as of this standings snapshot. |
| `home_goal_differential` | Int64 | Net goal differential (goals-for minus goals-against) accumulated across all home games played in the current season. |
| `home_goals_against` | Int64 | Total number of goals allowed by the team in home games during the current season. |
| `home_goals_for` | Int64 | Total number of goals scored by the team in home games during the current season. |
| `home_losses` | Int64 | Number of home games the team has lost. |
| `home_ot_losses` | Int64 | Home overtime losses. |
| `home_points` | Int64 | Standings points the team earned in home games, with two for each win and one for each overtime or shootout loss. |
| `home_regulation_plus_ot_wins` | Int64 | Number of home wins achieved in regulation or overtime (excluding shootout decisions) in the current season. |
| `home_regulation_wins` | Int64 | Number of home wins achieved in regulation time (within 60 minutes) in the current season. |
| `home_ties` | Int64 | Number of home games the team has tied. |
| `home_wins` | Int64 | Number of home games the team has won. |
| `l10_games_played` | Int64 | Number of games included in the team's last-10-games performance window (typically 10, may be lower early in the season). |
| `l10_goal_differential` | Int64 | Net goal differential (goals-for minus goals-against) across the team's most recent 10 games. |
| `l10_goals_against` | Int64 | Total goals allowed by the team across its most recent 10 games. |
| `l10_goals_for` | Int64 | Total goals scored by the team across its most recent 10 games. |
| `l10_losses` | Int64 | Losses in the last ten games. |
| `l10_ot_losses` | Int64 | Overtime losses in the last ten games. |
| `l10_points` | Int64 | Total standings points earned by the team across its most recent 10 games. |
| `l10_regulation_plus_ot_wins` | Int64 | Number of wins in regulation or overtime (excluding shootouts) within the team's most recent 10 games. |
| `l10_regulation_wins` | Int64 | Number of regulation-time wins within the team's most recent 10 games. |
| `l10_ties` | Int64 | Number of tied results recorded within the team's most recent 10 games (applicable to seasons using tie rules). |
| `l10_wins` | Int64 | Wins in the last ten games. |
| `league_home_sequence` | Int64 | Team's rank league-wide based solely on home-game results in the NHL api-web standings. |
| `league_l10_sequence` | Int64 | Team's rank league-wide based on performance in the last 10 games played, as reported by the NHL api-web standings endpoint. |
| `league_road_sequence` | Int64 | Team's rank league-wide based solely on road-game results in the NHL api-web standings. |
| `league_sequence` | Int64 | Team's seeding position within the league. |
| `losses` | Int64 | Number of matches the team has lost. |
| `ot_losses` | Int64 | Number of games the team has lost in overtime, as published in the standings stats. |
| `point_pctg` | Float64 | Points percentage. |
| `points` | Int64 | Competition points. |
| `regulation_plus_ot_win_pctg` | Float64 | Fraction of games won in regulation or overtime (excluding shootout decisions), used as a tiebreaker metric in NHL standings. |
| `regulation_plus_ot_wins` | Int64 | Wins in regulation plus overtime. |
| `regulation_win_pctg` | Float64 | Fraction of games won in regulation time only, used as a secondary tiebreaker in NHL standings. |
| `regulation_wins` | Int64 | Wins in regulation. |
| `road_games_played` | Int64 | Number of road games the team has completed in the current season as of this standings snapshot. |
| `road_goal_differential` | Int64 | Net goal differential (goals-for minus goals-against) accumulated across all road games played in the current season. |
| `road_goals_against` | Int64 | Total number of goals allowed by the team in road games during the current season. |
| `road_goals_for` | Int64 | Total number of goals scored by the team in road games during the current season. |
| `road_losses` | Int64 | Number of road (away) games the team has lost. |
| `road_ot_losses` | Int64 | Road overtime losses. |
| `road_points` | Int64 | Total standings points earned by the team in road games during the current season. |
| `road_regulation_plus_ot_wins` | Int64 | Number of road wins achieved in regulation or overtime (excluding shootout decisions) in the current season. |
| `road_regulation_wins` | Int64 | Number of road wins achieved in regulation time (within 60 minutes) in the current season. |
| `road_ties` | Int64 | Number of road (away) games the team has tied. |
| `road_wins` | Int64 | Number of road (away) games the team has won. |
| `season_id` | Int64 | Season identifier. |
| `shootout_losses` | Int64 | Shootout losses. |
| `shootout_wins` | Int64 | Shootout wins. |
| `streak_code` | String | Current streak code (W/L/OT). |
| `streak_count` | Int64 | Length of the current streak. |
| `team_logo` | String | URL to the team logo image. |
| `ties` | Int64 | Number of matches the team has drawn. |
| `waivers_sequence` | Int64 | Team's position in the NHL waiver-claim priority order for the current season, determined by reverse standings order. |
| `wildcard_sequence` | Int64 | Team's wild card seeding position. |
| `win_pctg` | Float64 | Team's overall win percentage (wins divided by games played), as reported by the NHL api-web standings endpoint. |
| `wins` | Int64 | Number of matches the team has won. |
| `place_name_default` | String | Default-language city or place name associated with the team's market (e.g., "Toronto"), as returned by the NHL api-web standings endpoint. |
| `team_name_default` | String | Team name (default locale). |
| `team_name_fr` | String | Team name (French locale). |
| `team_common_name_default` | String | Team common name (default language). |
| `team_abbrev_default` | String | Default three-letter abbreviation for the team (e.g., "TOR"), as provided by the NHL api-web standings endpoint. |
| `place_name_fr` | String | French-language city or place name associated with the team's market, as returned by the NHL api-web standings endpoint. |
| `team_common_name_fr` | String | Team common name (French localization). |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_standings-example}

```python
nhl_standings()
```

## nhl_standings_season

Pull the per-season standings cutover dates.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/standings-season`

**Valid URL:** [https://api-web.nhle.com/v1/standings-season](https://api-web.nhle.com/v1/standings-season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#nhl_standings_season-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Unique player identifier. |
| `conferences_in_use` | Boolean | Whether conferences were in use that season. |
| `divisions_in_use` | Boolean | Whether divisions were in use that season. |
| `point_for_o_tloss_in_use` | Boolean | Whether a point for overtime losses was in use. |
| `regulation_wins_in_use` | Boolean | Whether regulation wins were tracked. |
| `row_in_use` | Boolean | Whether the regulation/overtime/shootout format was in use. |
| `standings_end` | String | End date of the standings period. |
| `standings_start` | String | Start date of the standings period. |
| `ties_in_use` | Boolean | Whether ties were in use that season. |
| `wildcard_in_use` | Boolean | Whether the wild-card playoff format was in use this season. |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_standings_season-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_standings_season-example}

```python
nhl_standings_season()
```

## nhl_roster

Pull a team's roster.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/roster/{team}/{season}`

**Valid URL:** [https://api-web.nhle.com/v1/roster/TOR/current](https://api-web.nhle.com/v1/roster/TOR/current)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team` | `team` |  | `Y` |  | team path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |

### Returns {#nhl_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `position_group` | String | Position group name (e.g. Centers). |
| `id` | Int64 | Unique player identifier. |
| `headshot` | String | URL to the player headshot image. |
| `sweater_number` | Int64 | Jersey number. |
| `position_code` | String | Player position code. |
| `shoots_catches` | String | Handedness (shoots/catches). |
| `height_in_inches` | Int64 | Height in inches. |
| `weight_in_pounds` | Int64 | Weight in pounds. |
| `height_in_centimeters` | Int64 | Height in centimeters. |
| `weight_in_kilograms` | Int64 | Weight in kilograms. |
| `birth_date` | String | Player birth date. |
| `birth_country` | String | Player birth country. |
| `first_name_default` | String | Player first name (default language). |
| `last_name_default` | String | Player last name (default language). |
| `birth_city_default` | String | Birth city (default localization). |
| `birth_state_province_default` | String | Birth state/province (default localization). |
| `birth_city_cs` | String | Birth city (Czech localization). |
| `birth_city_de` | String | Birth city (German localization). |
| `birth_city_fi` | String | Birth city (Finnish localization). |
| `birth_city_sk` | String | Birth city (Slovak localization). |
| `birth_city_sv` | String | Birth city (Swedish localization). |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_roster-example}

```python
nhl_roster(team='TOR')
```

## nhl_roster_season

Pull every season a team has had on file.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/roster-season/{team}`

**Valid URL:** [https://api-web.nhle.com/v1/roster-season/TOR](https://api-web.nhle.com/v1/roster-season/TOR)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team` | `team` |  | `Y` |  | team path parameter. |

### Returns {#nhl_roster_season-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` (parser: `parse_nhl_web_roster`); pass `return_as_pandas=True` for a `pandas.DataFrame`.
**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_roster_season-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_roster_season-example}

```python
nhl_roster_season(team='TOR')
```

## nhl_skater_leaders

Pull skater stat leaders.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/skater-stats-leaders/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/skater-stats-leaders/current](https://api-web.nhle.com/v1/skater-stats-leaders/current)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_skater_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `category` | String | Stat leader category. |
| `id` | Int64 | Unique player identifier. |
| `sweater_number` | Int64 | Jersey number. |
| `headshot` | String | URL to the player headshot image. |
| `team_abbrev` | String | Team abbreviation. |
| `team_logo` | String | URL to the team logo image. |
| `position` | String | Player position. |
| `value` | Int64 | Leader stat numeric value. |
| `first_name_default` | String | Player first name (default language). |
| `first_name_cs` | String | Player first name (Czech localization). |
| `first_name_de` | String | Player first name (German). |
| `first_name_es` | String | Player first name (Spanish). |
| `first_name_fi` | String | Player first name (Finnish). |
| `first_name_sk` | String | Player first name (Slovak localization). |
| `first_name_sv` | String | Player first name (Swedish). |
| `last_name_default` | String | Player last name (default language). |
| `team_name_default` | String | Team name (default locale). |
| `last_name_cs` | String | Player last name (Czech localization). |
| `last_name_fi` | String | Player last name (Finnish localization). |
| `last_name_sk` | String | Player last name (Slovak localization). |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_skater_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_skater_leaders-example}

```python
nhl_skater_leaders()
```

## nhl_goalie_leaders

Pull goalie stat leaders.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/goalie-stats-leaders/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/goalie-stats-leaders/current](https://api-web.nhle.com/v1/goalie-stats-leaders/current)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_goalie_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `category` | String | Stat leader category. |
| `id` | Int64 | Unique player identifier. |
| `sweater_number` | Int64 | Jersey number. |
| `headshot` | String | URL to the player headshot image. |
| `team_abbrev` | String | Team abbreviation. |
| `team_logo` | String | URL to the team logo image. |
| `position` | String | Player position. |
| `value` | Int64 | Leader stat numeric value. |
| `first_name_default` | String | Player first name (default language). |
| `last_name_default` | String | Player last name (default language). |
| `team_name_default` | String | Team name (default locale). |
| `first_name_cs` | String | Player first name (Czech localization). |
| `first_name_sk` | String | Player first name (Slovak localization). |
| `last_name_cs` | String | Player last name (Czech localization). |
| `last_name_sk` | String | Player last name (Slovak localization). |
| `last_name_fi` | String | Player last name (Finnish localization). |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_goalie_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_goalie_leaders-example}

```python
nhl_goalie_leaders()
```

## nhl_partner_game_odds

Pull the NHL betting partner's current odds board for one country.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/partner-game/{country_code}/now`

**Valid URL:** [https://api-web.nhle.com/v1/partner-game/US/now](https://api-web.nhle.com/v1/partner-game/US/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `country_code` | `country_code` |  |  | `Y` | Two-letter country code whose betting partner's board to read (e.g. "US", "CA"). |

### Returns {#nhl_partner_game_odds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `current_odds_date` | String | Date (YYYY-MM-DD) the NHL betting partner's odds board covers. |
| `last_updated_utc` | String | UTC timestamp at which the betting partner last refreshed the odds board. |
| `game_id` | Int64 | Unique game identifier. |
| `game_type` | Int64 | Game type the row belongs to. |
| `start_time_utc` | String | Scheduled start time in UTC. |
| `home_away` | String | Home or away indicator. |
| `odds_description` | String | Market the odds line belongs to (e.g., 'MONEY_LINE_2_WAY', 'MONEY_LINE_2_WAY_TNB', 'MONEY_LINE_3_WAY', 'PUCK_LINE', 'OVER_UNDER'); null when the team carries no lines. |
| `odds_value` | Float64 | American odds for the line (e.g., -145 or 114); null when the team carries no lines. |
| `odds_qualifier` | String | Qualifier of the line: the puck-line spread (e.g., '+1.5'), the over/under total (e.g., 'O6.5'), 'Draw' for the three-way draw price, or empty. |
| `betting_partner_accent_color` | String | Accent color (hex) of the betting partner's branding. |
| `betting_partner_bg_color` | String | Background color (hex) of the betting partner's branding. |
| `betting_partner_country` | String | Country the betting partner's odds board is published for (e.g., 'USA'). |
| `betting_partner_image_url` | String | URL of the betting partner's logo image. |
| `betting_partner_name` | String | Name of the NHL's official betting partner for the country (e.g., 'DraftKings'). |
| `betting_partner_partner_id` | Int64 | NHL api-web identifier of the betting partner. |
| `betting_partner_site_url` | String | Affiliate link to the betting partner's site. |
| `betting_partner_text_color` | String | Text color (hex) of the betting partner's branding. |
| `team_abbrev` | String | Team abbreviation. |
| `team_id` | Int64 | Unique team identifier. |
| `team_logo` | String | URL to the team logo image. |
| `team_name_default` | String | Team name (default locale). |
| `team_name_fr` | String | Team name (French locale). |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_partner_game_odds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_partner_game_odds-example}

```python
nhl_partner_game_odds(country_code='US')
```

## nhl_team_prospects

Pull a team's prospect pool.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/prospects/{team}`

**Valid URL:** [https://api-web.nhle.com/v1/prospects/EDM](https://api-web.nhle.com/v1/prospects/EDM)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team` | `team` |  | `Y` |  | team path parameter. |

### Returns {#nhl_team_prospects-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `birth_country` | String | Player birth country. |
| `birth_date` | String | Player birth date. |
| `headshot` | String | URL to the player headshot image. |
| `height_in_centimeters` | Int64 | Height in centimeters. |
| `height_in_inches` | Int64 | Height in inches. |
| `id` | Int64 | Unique player identifier. |
| `position_code` | String | Player position code. |
| `shoots_catches` | String | Handedness (shoots/catches). |
| `weight_in_kilograms` | Int64 | Weight in kilograms. |
| `weight_in_pounds` | Int64 | Weight in pounds. |
| `prospect_group` | String | Prospect position group the player belongs to. |
| `birth_city_default` | String | Birth city (default localization). |
| `first_name_default` | String | Player first name (default language). |
| `last_name_default` | String | Player last name (default language). |
| `sweater_number` | Float64 | Jersey number. |
| `birth_state_province_default` | String | Birth state/province (default localization). |
| `birth_city_cs` | String | Birth city (Czech localization). |
| `birth_city_fi` | String | Birth city (Finnish localization). |
| `birth_city_sk` | String | Birth city (Slovak localization). |
| `birth_city_sv` | String | Birth city (Swedish localization). |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_team_prospects-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_team_prospects-example}

```python
nhl_team_prospects(team='EDM')
```

## nhl_tv_schedule

Pull the NHL Network TV schedule for one day.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/network/tv-schedule/{date}`

**Valid URL:** [https://api-web.nhle.com/v1/network/tv-schedule/2025-04-01](https://api-web.nhle.com/v1/network/tv-schedule/2025-04-01)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `date` | `date` |  |  | `Y` | date path parameter. |

### Returns {#nhl_tv_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `schedule_date` | String | Day the TV schedule was requested for (YYYY-MM-DD). |
| `broadcast_image_url` | String | Image file name of the program's artwork (e.g., 'onthefly.png'). |
| `broadcast_status` | String | Airing status of the program (e.g., 'LIVE'); empty for a non-live airing. |
| `broadcast_type` | String | Broadcast format of the airing (e.g., 'HD'). |
| `description` | String | Program synopsis. |
| `duration_seconds` | Int64 | Airing length in seconds. |
| `end_time` | String | Airing end, ISO 8601 local time without offset (e.g. "2025-04-01T01:00:00"). |
| `house_number` | String | NHL Network's internal house number for the airing. |
| `start_time` | String | Airing start, ISO 8601 local time without offset (e.g. "2025-04-01T00:00:00"). |
| `title` | String | Title of the program airing in this slot (e.g. "On The Fly"). |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_tv_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_tv_schedule-example}

```python
nhl_tv_schedule(date='2025-04-01')
```

## nhl_where_to_watch

Deprecated, removed in 0.4.0; use `nhl_postal_lookup` instead. Pull the NHL.com where-to-watch (streaming and broadcast availability) payload.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/where-to-watch`

**Valid URL:** [https://api-web.nhle.com/v1/where-to-watch](https://api-web.nhle.com/v1/where-to-watch)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#nhl_where_to_watch-returns}

**`return_parsed=True`** (default) — the output of `parse_nhl_web_flat`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: api-web.nhle.com answers 404 for /v1/where-to-watch with and without arguments (2026-11-30, 2026-12-15); the wrapper warns and names nhl_postal_lookup.

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_where_to_watch-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_where_to_watch-example}

```python
nhl_where_to_watch()
```

## nhl_postal_lookup

Pull the teams holding local broadcast rights (with region and network type) for one postal or ZIP code.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/postal-lookup/{postal_code}`

**Valid URL:** [https://api-web.nhle.com/v1/postal-lookup/10001](https://api-web.nhle.com/v1/postal-lookup/10001)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `postal_code` | `postal_code` |  | `Y` |  | Postal or ZIP code to look up (e.g. "10001"). |

### Returns {#nhl_postal_lookup-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `city` | String | City of the looked-up postal code. |
| `country` | String | Country of the postal code, ISO alpha-2 (e.g. "US"). |
| `county` | String | County of the postal code. |
| `network_type` | String | Regional broadcast network code the NHL assigns to the postal code (e.g., '50 MHT'). |
| `postal_code` | String | The postal code looked up. |
| `state_province` | String | State or province of the postal code. |
| `team_name_default` | String | Club whose regional broadcasts reach this postal code (English name); one row per club. |
| `team_name_fr` | String | Same club name in French. |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_postal_lookup-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_postal_lookup-example}

```python
nhl_postal_lookup(postal_code='10001')
```

## nhl_location

Pull the country the NHL web service places the caller in.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/location`

**Valid URL:** [https://api-web.nhle.com/v1/location](https://api-web.nhle.com/v1/location)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#nhl_location-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `country` | String | Country the requesting IP address resolves to, ISO alpha-2 (e.g. "US"). |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_location-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_location-example}

```python
nhl_location()
```

## nhl_smartlinks

Pull NHL.com smart-link routing entries, optionally for one handle.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/smartlinks`

**Valid URL:** [https://api-web.nhle.com/v1/smartlinks](https://api-web.nhle.com/v1/smartlinks)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `handle` | `handle` |  |  | `Y` | Smart-link handle to narrow the lookup to; omit for every entry. |

### Returns {#nhl_smartlinks-returns}

**`return_parsed=True`** (default) — the output of `parse_nhl_web_flat`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: api-web.nhle.com answers 200 with an empty array for /v1/smartlinks, with or without a handle (2026-11-30, 2026-12-15); nhl.com's /smartlinks route sends no API call either, so there are no rows to tabulate.

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_smartlinks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_smartlinks-example}

```python
nhl_smartlinks()
```
