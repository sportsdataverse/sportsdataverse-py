---
title: "NHL — NHL EDGE API — Skater: distance–landing"
sidebar_label: "Skater: distance–landing"
sidebar_position: 4
description: "NHL — NHL EDGE API — Skater: distance–landing — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NHL — NHL EDGE API — Skater: distance–landing

## nhl_edge_skater_distance_top_10

Pull the EDGE top-10 skaters by skating distance.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-distance-top-10/{positions}/{strength}/{sort_by}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-distance-top-10/defense/all/total/20242025/2](https://api-web.nhle.com/v1/edge/skater-distance-top-10/defense/all/total/20242025/2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `positions` | `positions` |  | `Y` |  | positions path parameter. |
| `strength` | `strength` |  | `Y` |  | strength path parameter. |
| `sort_by` | `sort_by` |  | `Y` |  | sort_by path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_distance_top_10-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `distance_max_per_game_imperial` | Float64 | Maximum single-game skating distance (imperial units). |
| `distance_max_per_game_metric` | Float64 | Maximum distance skated in a single game, in kilometers. |
| `distance_max_per_game_overlay_away_team_abbrev` | String | Away team abbreviation in the max-per-game game. |
| `distance_max_per_game_overlay_away_team_score` | Int64 | Away team score in the max-per-game game. |
| `distance_max_per_game_overlay_game_date` | String | Game date of the max-per-game performance. |
| `distance_max_per_game_overlay_game_outcome_last_period_type` | String | Last period type of the max-per-game game outcome. |
| `distance_max_per_game_overlay_game_type` | Int64 | Game type of the max-per-game performance. |
| `distance_max_per_game_overlay_home_team_abbrev` | String | Home team abbreviation in the max-per-game game. |
| `distance_max_per_game_overlay_home_team_score` | Int64 | Home team score in the max-per-game game. |
| `distance_max_per_game_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum regulation periods for the max-per-game game. |
| `distance_max_per_game_overlay_period_descriptor_number` | Int64 | Period number for the max-per-game game descriptor. |
| `distance_max_per_game_overlay_period_descriptor_period_type` | String | Period type for the max-per-game game descriptor. |
| `distance_max_per_game_overlay_player_first_name_default` | String | Max-per-game player first name (default locale). |
| `distance_max_per_game_overlay_player_last_name_default` | String | Max-per-game player last name (default locale). |
| `distance_max_per_period_imperial` | Float64 | Maximum single-period skating distance (imperial units). |
| `distance_max_per_period_metric` | Float64 | Maximum distance skated in a single period, in kilometers. |
| `distance_max_per_period_overlay_away_team_abbrev` | String | Away team abbreviation in the max-per-period game. |
| `distance_max_per_period_overlay_away_team_score` | Int64 | Away team score in the max-per-period game. |
| `distance_max_per_period_overlay_game_date` | String | Game date of the max-per-period performance. |
| `distance_max_per_period_overlay_game_outcome_last_period_type` | String | Last period type of the max-per-period game outcome. |
| `distance_max_per_period_overlay_game_type` | Int64 | Game type of the max-per-period performance. |
| `distance_max_per_period_overlay_home_team_abbrev` | String | Home team abbreviation in the max-per-period game. |
| `distance_max_per_period_overlay_home_team_score` | Int64 | Home team score in the max-per-period game. |
| `distance_max_per_period_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum regulation periods for the max-per-period game. |
| `distance_max_per_period_overlay_period_descriptor_number` | Int64 | Period number for the max-per-period game descriptor. |
| `distance_max_per_period_overlay_period_descriptor_period_type` | String | Period type for the max-per-period game descriptor. |
| `distance_max_per_period_overlay_player_first_name_default` | String | Max-per-period player first name (default locale). |
| `distance_max_per_period_overlay_player_last_name_default` | String | Max-per-period player last name (default locale). |
| `distance_per60_imperial` | Float64 | Skating distance per 60 minutes (imperial units). |
| `distance_per60_metric` | Float64 | Skating distance per 60 minutes (metric units). |
| `distance_total_imperial` | Float64 | Total skating distance (imperial units). |
| `distance_total_metric` | Float64 | Total skating distance (metric units). |
| `player_first_name_default` | String | Player first name (default language). |
| `player_headshot` | String | URL to the player headshot image. |
| `player_last_name_default` | String | Player last name (default language). |
| `player_position` | String | Primary player position. |
| `player_slug` | String | URL slug for the player. |
| `player_sweater_number` | Int64 | Player jersey number. |
| `player_team_abbrev` | String | Player team abbreviation. |
| `player_team_common_name_default` | String | Player team common name (default locale). |
| `player_team_place_name_with_preposition_default` | String | Player team place name with preposition (default locale). |
| `player_team_place_name_with_preposition_fr` | String | Player team place name with preposition (French locale). |
| `player_team_slug` | String | Player team URL-friendly slug. |
| `player_team_team_logo_dark` | String | Player team dark-mode logo URL. |
| `player_team_team_logo_light` | String | Player team light-mode logo URL. |
| `distance_max_per_game_overlay_game_outcome_ot_periods` | Float64 | Number of overtime periods in the max-per-game game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_distance_top_10-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_distance_top_10-example}

```python
nhl_edge_skater_distance_top_10(positions='defense', strength='all', sort_by='total', season=20242025)
```

## nhl_edge_skater_zone_time

Pull EDGE zone-time detail for a single skater.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-zone-time/{player_id}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-zone-time/8480801/now](https://api-web.nhle.com/v1/edge/skater-zone-time/8480801/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | player_id path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_zone_time-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `strength_code` | String | Strength state code (e.g., all, even, pp, pk). |
| `offensive_zone_pctg` | Float64 | Percentage of time spent in the offensive zone. |
| `offensive_zone_percentile` | Float64 | League percentile rank for offensive-zone time. |
| `offensive_zone_league_avg` | Float64 | League average offensive-zone time percentage. |
| `neutral_zone_pctg` | Float64 | Percentage of time spent in the neutral zone. |
| `neutral_zone_percentile` | Float64 | League percentile rank for neutral-zone time. |
| `neutral_zone_league_avg` | Float64 | League average neutral-zone time percentage. |
| `defensive_zone_pctg` | Float64 | Percentage of time spent in the defensive zone. |
| `defensive_zone_percentile` | Float64 | League percentile rank for defensive-zone time. |
| `defensive_zone_league_avg` | Float64 | League average defensive-zone time percentage. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_zone_time-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_zone_time-example}

```python
nhl_edge_skater_zone_time(player_id=8480801)
```

## nhl_edge_skater_zone_time_top_10

Pull the EDGE top-10 skaters by zone time.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-zone-time-top-10/{positions}/{strength}/{sort_by}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-zone-time-top-10/defense/all/offensive/20242025/2](https://api-web.nhle.com/v1/edge/skater-zone-time-top-10/defense/all/offensive/20242025/2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `positions` | `positions` |  | `Y` |  | positions path parameter. |
| `strength` | `strength` |  | `Y` |  | strength path parameter. |
| `sort_by` | `sort_by` |  | `Y` |  | sort_by path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_zone_time_top_10-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `defensive_zone_time` | Float64 | Percentage of time spent in the defensive zone. |
| `neutral_zone_time` | Float64 | Percentage of time spent in the neutral zone. |
| `offensive_zone_time` | Float64 | Percentage of time spent in the offensive zone. |
| `player_first_name_default` | String | Player first name (default language). |
| `player_headshot` | String | URL to the player headshot image. |
| `player_last_name_default` | String | Player last name (default language). |
| `player_position` | String | Primary player position. |
| `player_slug` | String | URL slug for the player. |
| `player_sweater_number` | Int64 | Player jersey number. |
| `player_team_abbrev` | String | Player team abbreviation. |
| `player_team_common_name_default` | String | Player team common name (default locale). |
| `player_team_place_name_with_preposition_default` | String | Player team place name with preposition (default locale). |
| `player_team_place_name_with_preposition_fr` | String | Player team place name with preposition (French locale). |
| `player_team_slug` | String | Player team URL-friendly slug. |
| `player_team_team_logo_dark` | String | Player team dark-mode logo URL. |
| `player_team_team_logo_light` | String | Player team light-mode logo URL. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_zone_time_top_10-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_zone_time_top_10-example}

```python
nhl_edge_skater_zone_time_top_10(positions='defense', strength='all', sort_by='offensive', season=20242025)
```

## nhl_edge_skater_landing

Pull the EDGE skater landing page (summary across all skaters).

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-landing/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-landing/now](https://api-web.nhle.com/v1/edge/skater-landing/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_landing-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `seasons_with_edge_stats` | String | List of NHL seasons for which this skater has NHL EDGE player-tracking statistics available. |
| `leaders_hardest_shot_player_id` | Int64 | Unique NHL identifier for the skater atop the hardest shot speed leaderboard. |
| `leaders_hardest_shot_player_first_name_default` | String | First name of the skater leading the hardest shot speed leaderboard, in the default display language. |
| `leaders_hardest_shot_player_last_name_default` | String | Last name of the skater leading the hardest shot speed leaderboard, in the default display language. |
| `leaders_hardest_shot_player_sweater_number` | Int64 | Jersey number worn by the skater leading the hardest shot speed leaderboard. |
| `leaders_hardest_shot_player_position` | String | Ice position (e.g., C, LW, RW, D) of the hardest shot speed leaderboard leader. |
| `leaders_hardest_shot_player_slug` | String | URL-safe slug identifying the hardest shot leaderboard leader on the NHL website. |
| `leaders_hardest_shot_player_headshot` | String | URL of the headshot image for the hardest shot leaderboard leader. |
| `leaders_hardest_shot_player_team_common_name_default` | String | Common team name of the hardest shot leaderboard leader's club, in the default language. |
| `leaders_hardest_shot_player_team_place_name_with_preposition_default` | String | Team place name with grammatical preposition in the default language for the hardest shot leader's team. |
| `leaders_hardest_shot_player_team_place_name_with_preposition_fr` | String | Team place name with grammatical preposition in French for the hardest shot leader's team. |
| `leaders_hardest_shot_player_team_abbrev` | String | Three-letter abbreviation of the team the hardest shot leaderboard leader plays for. |
| `leaders_hardest_shot_player_team_team_logo_light` | String | URL of the light-background version of the team logo for the hardest shot leaderboard leader's club. |
| `leaders_hardest_shot_player_team_team_logo_dark` | String | URL of the dark-background version of the team logo for the hardest shot leaderboard leader's club. |
| `leaders_hardest_shot_overlay_player_first_name_default` | String | First name of the skater shown in the hardest shot game overlay, in the default language. |
| `leaders_hardest_shot_overlay_player_last_name_default` | String | Last name of the skater shown in the hardest shot game overlay, in the default language. |
| `leaders_hardest_shot_overlay_game_date` | String | Calendar date of the game in which the hardest shot leader recorded their fastest shot speed. |
| `leaders_hardest_shot_overlay_away_team_abbrev` | String | Three-letter abbreviation of the away team in the game where the hardest shot leader recorded their top shot speed. |
| `leaders_hardest_shot_overlay_away_team_score` | Int64 | Final score of the away team in the game where the hardest shot leader recorded their top shot speed. |
| `leaders_hardest_shot_overlay_home_team_abbrev` | String | Three-letter abbreviation of the home team in the game where the hardest shot leader recorded their top shot speed. |
| `leaders_hardest_shot_overlay_home_team_score` | Int64 | Final score of the home team in the game where the hardest shot leader recorded their top shot speed. |
| `leaders_hardest_shot_overlay_game_outcome_last_period_type` | String | Period type (REG, OT, SO) that decided the outcome of the game where the hardest shot leader set their mark. |
| `leaders_hardest_shot_overlay_game_outcome_ot_periods` | Int64 | Number of overtime periods played in the game where the hardest shot leader recorded their top speed. |
| `leaders_hardest_shot_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods in the game where the hardest shot leader set their record (typically 3). |
| `leaders_hardest_shot_overlay_period_descriptor_number` | Int64 | Period number in which the hardest shot leader's fastest shot was recorded. |
| `leaders_hardest_shot_overlay_period_descriptor_period_type` | String | Period type label (e.g., REG, OT) for the period in which the hardest shot was recorded. |
| `leaders_hardest_shot_overlay_time_in_period` | String | Elapsed time within the period when the hardest shot leader's fastest recorded shot occurred. |
| `leaders_hardest_shot_overlay_game_type` | Int64 | Game type code (e.g., regular season, playoffs) for the game where the hardest shot leader set their record. |
| `leaders_hardest_shot_shot_speed_imperial` | Float64 | Fastest NHL EDGE-tracked shot speed (in mph) recorded by the hardest shot leaderboard leader. |
| `leaders_hardest_shot_shot_speed_metric` | Float64 | Fastest NHL EDGE-tracked shot speed (in km/h) recorded by the hardest shot leaderboard leader. |
| `leaders_max_skating_speed_player_id` | Int64 | Unique NHL identifier for the skater atop the maximum skating speed leaderboard. |
| `leaders_max_skating_speed_player_first_name_default` | String | First name of the skater leading the maximum skating speed leaderboard, in the default display language. |
| `leaders_max_skating_speed_player_last_name_default` | String | Last name of the skater leading the maximum skating speed leaderboard, in the default display language. |
| `leaders_max_skating_speed_player_sweater_number` | Int64 | Jersey number worn by the skater leading the maximum skating speed leaderboard. |
| `leaders_max_skating_speed_player_position` | String | Ice position (e.g., C, LW, RW, D) of the maximum skating speed leaderboard leader. |
| `leaders_max_skating_speed_player_slug` | String | URL-safe slug identifying the maximum skating speed leaderboard leader on the NHL website. |
| `leaders_max_skating_speed_player_headshot` | String | URL of the headshot image for the maximum skating speed leaderboard leader. |
| `leaders_max_skating_speed_player_team_common_name_default` | String | Common team name of the maximum skating speed leaderboard leader's club, in the default language. |
| `leaders_max_skating_speed_player_team_place_name_with_preposition_default` | String | Team place name with grammatical preposition in the default language for the max skating speed leader's team. |
| `leaders_max_skating_speed_player_team_place_name_with_preposition_fr` | String | Team place name with grammatical preposition in French for the max skating speed leader's team. |
| `leaders_max_skating_speed_player_team_abbrev` | String | Three-letter abbreviation of the team the maximum skating speed leaderboard leader plays for. |
| `leaders_max_skating_speed_player_team_team_logo_light` | String | URL of the light-background version of the team logo for the maximum skating speed leaderboard leader's club. |
| `leaders_max_skating_speed_player_team_team_logo_dark` | String | URL of the dark-background version of the team logo for the maximum skating speed leaderboard leader's club. |
| `leaders_max_skating_speed_overlay_player_first_name_default` | String | First name of the skater shown in the max skating speed game overlay, in the default language. |
| `leaders_max_skating_speed_overlay_player_last_name_default` | String | Last name of the skater shown in the max skating speed game overlay, in the default language. |
| `leaders_max_skating_speed_overlay_game_date` | String | Calendar date of the game in which the max skating speed leader recorded their fastest burst speed. |
| `leaders_max_skating_speed_overlay_away_team_abbrev` | String | Three-letter abbreviation of the away team in the game where the max skating speed leader recorded their top speed. |
| `leaders_max_skating_speed_overlay_away_team_score` | Int64 | Final score of the away team in the game where the max skating speed leader set their top burst speed. |
| `leaders_max_skating_speed_overlay_home_team_abbrev` | String | Three-letter abbreviation of the home team in the game where the max skating speed leader recorded their top speed. |
| `leaders_max_skating_speed_overlay_home_team_score` | Int64 | Final score of the home team in the game where the max skating speed leader set their top burst speed. |
| `leaders_max_skating_speed_overlay_game_outcome_last_period_type` | String | Period type (REG, OT, SO) that decided the game where the max skating speed leader set their top mark. |
| `leaders_max_skating_speed_overlay_game_outcome_ot_periods` | Int64 | Number of overtime periods played in the game where the max skating speed leader recorded their fastest speed. |
| `leaders_max_skating_speed_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods in the game where the max skating speed leader set their record (typically 3). |
| `leaders_max_skating_speed_overlay_period_descriptor_number` | Int64 | Period number in which the max skating speed leader's fastest burst was recorded. |
| `leaders_max_skating_speed_overlay_period_descriptor_period_type` | String | Period type label (e.g., REG, OT) for the period in which the max skating speed was recorded. |
| `leaders_max_skating_speed_overlay_time_in_period` | String | Elapsed time within the period when the max skating speed leader's fastest burst was recorded. |
| `leaders_max_skating_speed_overlay_game_type` | Int64 | Game type code (e.g., regular season, playoffs) for the game where the max skating speed leader set their record. |
| `leaders_max_skating_speed_skating_speed_imperial` | Float64 | Peak skating burst speed (in mph) recorded by the maximum skating speed leaderboard leader, per NHL EDGE tracking. |
| `leaders_max_skating_speed_skating_speed_metric` | Float64 | Peak skating burst speed (in km/h) recorded by the maximum skating speed leaderboard leader, per NHL EDGE tracking. |
| `leaders_total_distance_skated_player_id` | Int64 | Unique NHL identifier for the skater atop the total distance skated leaderboard. |
| `leaders_total_distance_skated_player_first_name_default` | String | First name of the skater leading the total distance skated leaderboard, in the default display language. |
| `leaders_total_distance_skated_player_last_name_default` | String | Last name of the skater leading the total distance skated leaderboard, in the default display language. |
| `leaders_total_distance_skated_player_sweater_number` | Int64 | Jersey number worn by the skater leading the total distance skated leaderboard. |
| `leaders_total_distance_skated_player_position` | String | Ice position (e.g., C, LW, RW, D) of the total distance skated leaderboard leader. |
| `leaders_total_distance_skated_player_slug` | String | URL-safe slug identifying the total distance skated leaderboard leader on the NHL website. |
| `leaders_total_distance_skated_player_headshot` | String | URL of the headshot image for the total distance skated leaderboard leader. |
| `leaders_total_distance_skated_player_team_common_name_default` | String | Common team name of the total distance skated leaderboard leader's club, in the default language. |
| `leaders_total_distance_skated_player_team_place_name_with_preposition_default` | String | Team place name with grammatical preposition in the default language for the total distance skated leader's team. |
| `leaders_total_distance_skated_player_team_place_name_with_preposition_fr` | String | Team place name with grammatical preposition in French for the total distance skated leader's team. |
| `leaders_total_distance_skated_player_team_abbrev` | String | Three-letter abbreviation of the team the total distance skated leaderboard leader plays for. |
| `leaders_total_distance_skated_player_team_team_logo_light` | String | URL of the light-background version of the team logo for the total distance skated leaderboard leader's club. |
| `leaders_total_distance_skated_player_team_team_logo_dark` | String | URL of the dark-background version of the team logo for the total distance skated leaderboard leader's club. |
| `leaders_total_distance_skated_distance_skated_imperial` | Float64 | Cumulative skating distance (in miles) recorded by the total distance skated leaderboard leader, per NHL EDGE tracking. |
| `leaders_total_distance_skated_distance_skated_metric` | Float64 | Cumulative skating distance (in kilometers) recorded by the total distance skated leaderboard leader, per NHL EDGE tracking. |
| `leaders_distance_max_game_player_id` | Int64 | Unique NHL identifier for the skater who recorded the highest single-game skating distance. |
| `leaders_distance_max_game_player_first_name_default` | String | First name of the skater who skated the farthest distance in a single game, in the default display language. |
| `leaders_distance_max_game_player_last_name_default` | String | Last name of the skater who skated the farthest distance in a single game, in the default display language. |
| `leaders_distance_max_game_player_sweater_number` | Int64 | Jersey number worn by the skater who recorded the highest single-game skating distance. |
| `leaders_distance_max_game_player_position` | String | Ice position (e.g., C, LW, RW, D) of the single-game distance skating leader. |
| `leaders_distance_max_game_player_slug` | String | URL-safe slug identifying the single-game distance skating leader on the NHL website. |
| `leaders_distance_max_game_player_headshot` | String | URL of the headshot image for the skater atop the single-game distance leaderboard. |
| `leaders_distance_max_game_player_team_common_name_default` | String | Common team name of the single-game distance skating leader's club, in the default language. |
| `leaders_distance_max_game_player_team_place_name_with_preposition_default` | String | Team place name with grammatical preposition in the default language for the single-game distance leader's team. |
| `leaders_distance_max_game_player_team_place_name_with_preposition_fr` | String | Team place name with grammatical preposition in French for the single-game distance leader's team. |
| `leaders_distance_max_game_player_team_abbrev` | String | Three-letter abbreviation of the team the single-game distance skating leader plays for. |
| `leaders_distance_max_game_player_team_team_logo_light` | String | URL of the light-background version of the team logo for the single-game distance skating leader's club. |
| `leaders_distance_max_game_player_team_team_logo_dark` | String | URL of the dark-background version of the team logo for the single-game distance skating leader's club. |
| `leaders_distance_max_game_distance_skated_imperial` | Float64 | Farthest single-game skating distance (in miles) recorded by the distance-max-game leaderboard leader, per NHL EDGE tracking. |
| `leaders_distance_max_game_distance_skated_metric` | Float64 | Farthest single-game skating distance (in kilometers) recorded by the distance-max-game leaderboard leader, per NHL EDGE tracking. |
| `leaders_distance_max_game_overlay_player_first_name_default` | String | First name of the skater displayed in the distance-max-game game overlay, in the default language. |
| `leaders_distance_max_game_overlay_player_last_name_default` | String | Last name of the skater displayed in the distance-max-game game overlay, in the default language. |
| `leaders_distance_max_game_overlay_game_date` | String | Calendar date of the game in which the distance-max-game leader skated their record single-game distance. |
| `leaders_distance_max_game_overlay_away_team_abbrev` | String | Three-letter abbreviation of the away team in the game where the distance-max-game leader set their top mark. |
| `leaders_distance_max_game_overlay_away_team_score` | Int64 | Final score of the away team in the game where the distance-max-game leader set their single-game distance record. |
| `leaders_distance_max_game_overlay_home_team_abbrev` | String | Three-letter abbreviation of the home team in the game where the distance-max-game leader set their top mark. |
| `leaders_distance_max_game_overlay_home_team_score` | Int64 | Final score of the home team in the game where the distance-max-game leader set their single-game distance record. |
| `leaders_distance_max_game_overlay_game_outcome_last_period_type` | String | Period type (REG, OT, SO) that decided the outcome of the game where the distance-max-game leader set their record. |
| `leaders_distance_max_game_overlay_game_outcome_ot_periods` | Int64 | Number of overtime periods played in the game where the distance-max-game leader set their single-game distance record. |
| `leaders_distance_max_game_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods in the game where the distance-max-game leader set their record (typically 3). |
| `leaders_distance_max_game_overlay_period_descriptor_number` | Int64 | Period number in which the distance-max-game leader's record tracking event was most notable. |
| `leaders_distance_max_game_overlay_period_descriptor_period_type` | String | Period type label (e.g., REG, OT) for the period highlighted in the distance-max-game overlay. |
| `leaders_distance_max_game_overlay_game_type` | Int64 | Game type code (e.g., regular season, playoffs) for the game where the distance-max-game leader set their record. |
| `leaders_high_danger_sog_player_id` | Int64 | Unique NHL identifier for the skater atop the high-danger shots-on-goal leaderboard. |
| `leaders_high_danger_sog_player_first_name_default` | String | First name of the skater leading the high-danger shots-on-goal leaderboard, in the default display language. |
| `leaders_high_danger_sog_player_last_name_default` | String | Last name of the skater leading the high-danger shots-on-goal leaderboard, in the default display language. |
| `leaders_high_danger_sog_player_sweater_number` | Int64 | Jersey number worn by the skater leading the high-danger shots-on-goal leaderboard. |
| `leaders_high_danger_sog_player_position` | String | Ice position (e.g., C, LW, RW, D) of the high-danger shots-on-goal leaderboard leader. |
| `leaders_high_danger_sog_player_slug` | String | URL-safe slug identifying the high-danger shots-on-goal leaderboard leader on the NHL website. |
| `leaders_high_danger_sog_player_headshot` | String | URL of the headshot image for the high-danger shots-on-goal leaderboard leader. |
| `leaders_high_danger_sog_player_team_common_name_default` | String | Common team name of the high-danger shots-on-goal leaderboard leader's club, in the default language. |
| `leaders_high_danger_sog_player_team_place_name_with_preposition_default` | String | Team place name with grammatical preposition in the default language for the high-danger shots-on-goal leader's team. |
| `leaders_high_danger_sog_player_team_place_name_with_preposition_fr` | String | Team place name with grammatical preposition in French for the high-danger shots-on-goal leader's team. |
| `leaders_high_danger_sog_player_team_abbrev` | String | Three-letter abbreviation of the team the high-danger shots-on-goal leader plays for. |
| `leaders_high_danger_sog_player_team_team_logo_light` | String | URL of the light-background version of the team logo for the high-danger shots-on-goal leader's club. |
| `leaders_high_danger_sog_player_team_team_logo_dark` | String | URL of the dark-background version of the team logo for the high-danger shots-on-goal leader's club. |
| `leaders_high_danger_sog_sog` | Int64 | Total number of high-danger shots on goal recorded by the leaderboard leader, as tracked by NHL EDGE puck tracking. |
| `leaders_high_danger_sog_shot_location_details` | String | Structured details describing the ice zones or slot locations from which the high-danger shots-on-goal leader's tracked shots originated. |
| `leaders_offensive_zone_time_player_id` | Int64 | Unique NHL identifier for the skater atop the offensive zone time leaderboard. |
| `leaders_offensive_zone_time_player_first_name_default` | String | First name of the skater leading the offensive zone time leaderboard, in the default display language. |
| `leaders_offensive_zone_time_player_last_name_default` | String | Last name of the skater leading the offensive zone time leaderboard, in the default display language. |
| `leaders_offensive_zone_time_player_sweater_number` | Int64 | Jersey number worn by the skater leading the offensive zone time leaderboard. |
| `leaders_offensive_zone_time_player_position` | String | Ice position (e.g., C, LW, RW, D) of the offensive zone time leaderboard leader. |
| `leaders_offensive_zone_time_player_slug` | String | URL-safe slug identifying the offensive zone time leaderboard leader on the NHL website. |
| `leaders_offensive_zone_time_player_headshot` | String | URL of the headshot image for the offensive zone time leaderboard leader. |
| `leaders_offensive_zone_time_player_team_common_name_default` | String | Common team name of the offensive zone time leaderboard leader's club, in the default language. |
| `leaders_offensive_zone_time_player_team_place_name_with_preposition_default` | String | Team place name with grammatical preposition in the default language for the offensive zone time leader's team. |
| `leaders_offensive_zone_time_player_team_place_name_with_preposition_fr` | String | Team place name with grammatical preposition in French for the offensive zone time leader's team. |
| `leaders_offensive_zone_time_player_team_abbrev` | String | Three-letter abbreviation of the team the offensive zone time leaderboard leader plays for. |
| `leaders_offensive_zone_time_player_team_team_logo_light` | String | URL of the light-background version of the team logo for the offensive zone time leaderboard leader's club. |
| `leaders_offensive_zone_time_player_team_team_logo_dark` | String | URL of the dark-background version of the team logo for the offensive zone time leaderboard leader's club. |
| `leaders_offensive_zone_time_zone_time` | Float64 | Total time the offensive zone time leaderboard leader spent in the offensive zone, as tracked by NHL EDGE player tracking. |
| `leaders_defensive_zone_time_player_id` | Int64 | Unique NHL identifier for the skater atop the defensive zone time leaderboard. |
| `leaders_defensive_zone_time_player_first_name_default` | String | First name of the skater leading the defensive zone time leaderboard, in the default display language. |
| `leaders_defensive_zone_time_player_last_name_default` | String | Last name of the skater leading the defensive zone time leaderboard, in the default display language. |
| `leaders_defensive_zone_time_player_sweater_number` | Int64 | Jersey number worn by the skater leading the defensive zone time leaderboard. |
| `leaders_defensive_zone_time_player_position` | String | Ice position (e.g., C, LW, RW, D) of the defensive zone time leaderboard leader. |
| `leaders_defensive_zone_time_player_slug` | String | URL-safe slug identifying the defensive zone time leaderboard leader on the NHL website. |
| `leaders_defensive_zone_time_player_headshot` | String | URL of the headshot image for the defensive zone time leaderboard leader. |
| `leaders_defensive_zone_time_player_team_common_name_default` | String | Common team name (e.g., Maple Leafs) of the defensive zone time leaderboard leader's club, in the default language. |
| `leaders_defensive_zone_time_player_team_place_name_with_preposition_default` | String | Team place name with grammatical preposition in the default language (e.g., "in Toronto") for the defensive zone time leader's team. |
| `leaders_defensive_zone_time_player_team_place_name_with_preposition_fr` | String | Team place name with grammatical preposition in French for the defensive zone time leader's team. |
| `leaders_defensive_zone_time_player_team_abbrev` | String | Three-letter abbreviation of the team the defensive zone time leader plays for. |
| `leaders_defensive_zone_time_player_team_team_logo_light` | String | URL of the light-background version of the team logo for the defensive zone time leaderboard leader's club. |
| `leaders_defensive_zone_time_player_team_team_logo_dark` | String | URL of the dark-background version of the team logo for the defensive zone time leaderboard leader's club. |
| `leaders_defensive_zone_time_zone_time` | Float64 | Total time the defensive zone time leaderboard leader spent in the defensive zone, as tracked by NHL EDGE player tracking. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_landing-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_landing-example}

```python
nhl_edge_skater_landing()
```
