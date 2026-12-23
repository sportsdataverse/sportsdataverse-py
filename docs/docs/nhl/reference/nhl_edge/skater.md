---
title: "NHL — NHL EDGE API — Skater: detail–speed"
sidebar_label: "Skater: detail–speed"
sidebar_position: 3
description: "NHL — NHL EDGE API — Skater: detail–speed — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NHL — NHL EDGE API — Skater: detail–speed

## nhl_edge_skater_detail

Pull EDGE detail stats for a single skater.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-detail/{player_id}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-detail/8480801/now](https://api-web.nhle.com/v1/edge/skater-detail/8480801/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | player_id path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_detail-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `seasons_with_edge_stats` | String | Comma-separated list or serialized array of seasons for which NHL EDGE player-tracking data is available for this skater. |
| `sog_summary` | String | Serialized summary-level shots-on-goal statistics for the skater, as returned in the NHL EDGE skater detail payload. |
| `sog_details` | String | Serialized detail breakdown of shots on goal by game or other sub-category, as returned in the NHL EDGE skater detail payload. |
| `player_id` | Int64 | Unique player identifier. |
| `player_first_name_default` | String | Player first name (default language). |
| `player_last_name_default` | String | Player last name (default language). |
| `player_birth_date` | String | Player date of birth (YYYY-MM-DD). |
| `player_shoots_catches` | String | Handedness indicator for the skater showing the side they shoot from ('L' for left, 'R' for right). |
| `player_sweater_number` | Int64 | Player jersey number. |
| `player_position` | String | Primary player position. |
| `player_slug` | String | URL slug for the player. |
| `player_headshot` | String | URL to the player headshot image. |
| `player_goals` | Int64 | Total regular-season goals scored by the skater in the current NHL season, as returned in the EDGE skater detail. |
| `player_assists` | Int64 | Total regular-season assists recorded by the skater in the current NHL season, as returned in the EDGE skater detail. |
| `player_points` | Int64 | Total points (goals plus assists) recorded by the skater, as returned in the EDGE skater detail. |
| `player_games_played` | Int64 | Total number of regular-season games played by the skater in the current NHL season, as returned in the EDGE skater detail. |
| `player_team_common_name_default` | String | Player team common name (default locale). |
| `player_team_place_name_with_preposition_default` | String | Player team place name with preposition (default locale). |
| `player_team_place_name_with_preposition_fr` | String | Player team place name with preposition (French locale). |
| `player_team_abbrev` | String | Player team abbreviation. |
| `player_team_team_logo_light` | String | Player team light-mode logo URL. |
| `player_team_team_logo_dark` | String | Player team dark-mode logo URL. |
| `top_shot_speed_imperial` | Float64 | Player's highest recorded shot speed for the season measured in miles per hour (imperial), as captured by NHL EDGE puck-tracking. |
| `top_shot_speed_metric` | Float64 | Player's highest recorded shot speed for the season measured in kilometers per hour (metric), as captured by NHL EDGE puck-tracking. |
| `top_shot_speed_percentile` | Float64 | Percentile rank of the player's top shot speed relative to all qualifying skaters in the NHL EDGE dataset. |
| `top_shot_speed_league_avg_imperial` | Float64 | League-average top shot speed among qualifying skaters for the season, measured in miles per hour (imperial). |
| `top_shot_speed_league_avg_metric` | Float64 | League-average top shot speed among qualifying skaters for the season, measured in kilometers per hour (metric). |
| `top_shot_speed_overlay_player_first_name_default` | String | Player's first name as stored in the NHL api-web system, included in the overlay for the top-shot-speed game. |
| `top_shot_speed_overlay_player_last_name_default` | String | Player's last name as stored in the NHL api-web system, included in the overlay for the top-shot-speed game. |
| `top_shot_speed_overlay_game_date` | String | Date (YYYY-MM-DD) of the game in which the player recorded their top shot speed for the season. |
| `top_shot_speed_overlay_away_team_abbrev` | String | Three-letter abbreviation for the away team in the game where the player recorded their top shot speed this season. |
| `top_shot_speed_overlay_away_team_score` | Int64 | Away team's final score in the game where the player recorded their season-high shot speed. |
| `top_shot_speed_overlay_home_team_abbrev` | String | Three-letter abbreviation for the home team in the game where the player achieved their top shot speed this season. |
| `top_shot_speed_overlay_home_team_score` | Int64 | Home team's final score in the game where the player recorded their season-high shot speed. |
| `top_shot_speed_overlay_game_outcome_last_period_type` | String | Type of period that ended the game where the player set their top shot speed (e.g., 'REG', 'OT', 'SO'). |
| `top_shot_speed_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods defined for the game type in which the player recorded their top shot speed. |
| `top_shot_speed_overlay_period_descriptor_number` | Int64 | Period number in which the player recorded their top shot speed during the referenced game. |
| `top_shot_speed_overlay_period_descriptor_period_type` | String | Period type label (e.g., 'REG', 'OT') for the period in which the player hit their top shot speed. |
| `top_shot_speed_overlay_time_in_period` | String | Time elapsed within the period (MM:SS) when the player released their top-speed shot for the season. |
| `top_shot_speed_overlay_game_type` | Int64 | Numeric code for the game type of the game in which the player recorded their top shot speed (e.g., 2 = regular season). |
| `skating_speed_speed_max_imperial` | Float64 | Player's top recorded skating speed for the season measured in miles per hour (imperial), as captured by NHL EDGE player tracking. |
| `skating_speed_speed_max_metric` | Float64 | Player's top recorded skating speed for the season measured in kilometers per hour (metric), as captured by NHL EDGE player tracking. |
| `skating_speed_speed_max_percentile` | Float64 | Percentile rank of the player's top skating speed relative to all qualifying skaters in the NHL EDGE dataset. |
| `skating_speed_speed_max_league_avg_imperial` | Float64 | League-average top skating speed among qualifying skaters for the season, measured in miles per hour (imperial). |
| `skating_speed_speed_max_league_avg_metric` | Float64 | League-average top skating speed among qualifying skaters for the season, measured in kilometers per hour (metric). |
| `skating_speed_speed_max_overlay_player_first_name_default` | String | Player's first name as stored in the NHL api-web system, included in the overlay for the top-skating-speed game. |
| `skating_speed_speed_max_overlay_player_last_name_default` | String | Player's last name as stored in the NHL api-web system, included in the overlay for the top-skating-speed game. |
| `skating_speed_speed_max_overlay_game_date` | String | Date (YYYY-MM-DD) of the game in which the player recorded their top skating speed for the season. |
| `skating_speed_speed_max_overlay_away_team_abbrev` | String | Three-letter abbreviation for the away team in the game where the player achieved their top skating speed this season. |
| `skating_speed_speed_max_overlay_away_team_score` | Int64 | Away team's final score in the game where the player achieved their season-high skating speed. |
| `skating_speed_speed_max_overlay_home_team_abbrev` | String | Three-letter abbreviation for the home team in the game where the player achieved their top skating speed this season. |
| `skating_speed_speed_max_overlay_home_team_score` | Int64 | Home team's final score in the game where the player achieved their season-high skating speed. |
| `skating_speed_speed_max_overlay_game_outcome_last_period_type` | String | Type of period that ended the game where the player set their top skating speed (e.g., 'REG', 'OT', 'SO'). |
| `skating_speed_speed_max_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods defined for the game type in which the player set their top skating speed. |
| `skating_speed_speed_max_overlay_period_descriptor_number` | Int64 | Period number in which the player recorded their top skating speed during the referenced game. |
| `skating_speed_speed_max_overlay_period_descriptor_period_type` | String | Period type label (e.g., 'REG', 'OT') for the period in which the player hit their top skating speed. |
| `skating_speed_speed_max_overlay_time_in_period` | String | Time elapsed within the period (MM:SS) when the player recorded their top skating speed for the season. |
| `skating_speed_speed_max_overlay_game_type` | Int64 | Numeric code for the game type of the game in which the player recorded their top skating speed (e.g., 2 = regular season). |
| `skating_speed_bursts_over20_value` | Int64 | Number of distinct skating speed bursts exceeding 20 mph recorded for the player across the season in NHL EDGE tracking data. |
| `skating_speed_bursts_over20_percentile` | Float64 | Percentile rank of the player's count of skating speed bursts exceeding 20 mph relative to all qualifying skaters in the NHL EDGE dataset. |
| `skating_speed_bursts_over20_league_avg_value` | Float64 | League-average season total of skating speed bursts exceeding 20 mph among qualifying skaters, the EDGE baseline comparator. |
| `total_distance_skated_imperial` | Float64 | Total cumulative distance skated by the player across all tracked games in the season, measured in miles (imperial). |
| `total_distance_skated_metric` | Float64 | Total cumulative distance skated by the player across all tracked games in the season, measured in kilometers (metric). |
| `total_distance_skated_percentile` | Float64 | Percentile rank of the player's total season skating distance relative to all qualifying skaters in the NHL EDGE dataset. |
| `total_distance_skated_league_avg_imperial` | Float64 | League-average total season skating distance among qualifying skaters, measured in miles (imperial). |
| `total_distance_skated_league_avg_metric` | Float64 | League-average total season skating distance among qualifying skaters, measured in kilometers (metric). |
| `distance_max_game_imperial` | Float64 | Maximum distance skated by the player in their single best game of the season, measured in miles (imperial). |
| `distance_max_game_metric` | Float64 | Maximum distance skated by the player in their single best game of the season, measured in kilometers (metric). |
| `distance_max_game_percentile` | Float64 | Percentile rank of the player's maximum single-game skating distance relative to all qualifying skaters in the NHL EDGE dataset. |
| `distance_max_game_league_avg_imperial` | Float64 | League-average maximum single-game distance skated among all qualifying skaters, measured in miles (imperial). |
| `distance_max_game_league_avg_metric` | Float64 | League-average maximum single-game distance skated among all qualifying skaters, measured in kilometers (metric). |
| `distance_max_game_overlay_player_first_name_default` | String | Player's first name as stored in the NHL api-web system, included in the overlay context for the max-distance game. |
| `distance_max_game_overlay_player_last_name_default` | String | Player's last name as stored in the NHL api-web system, included in the overlay context for the max-distance game. |
| `distance_max_game_overlay_game_date` | String | Date (YYYY-MM-DD) of the game where the player achieved their maximum single-game skating distance. |
| `distance_max_game_overlay_away_team_abbrev` | String | Three-letter abbreviation for the away team in the game where the player achieved their maximum single-game skating distance. |
| `distance_max_game_overlay_away_team_score` | Int64 | Away team's final score in the game where the player achieved their maximum single-game skating distance. |
| `distance_max_game_overlay_home_team_abbrev` | String | Three-letter abbreviation for the home team in the game where the player achieved their maximum single-game skating distance. |
| `distance_max_game_overlay_home_team_score` | Int64 | Home team's final score in the game where the player achieved their maximum single-game skating distance. |
| `distance_max_game_overlay_game_outcome_last_period_type` | String | Type of period that ended the game where the player set their maximum single-game skating distance (e.g., 'REG', 'OT', 'SO'). |
| `distance_max_game_overlay_game_outcome_ot_periods` | Int64 | Number of overtime periods played in the game where the player achieved their maximum single-game skating distance. |
| `distance_max_game_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods defined for the game type in which the player set their max-distance performance. |
| `distance_max_game_overlay_period_descriptor_number` | Int64 | Period number during which the player's max-distance game context is anchored in the NHL EDGE overlay data. |
| `distance_max_game_overlay_period_descriptor_period_type` | String | Period type label (e.g., 'REG', 'OT') for the period referenced in the max-distance game overlay. |
| `distance_max_game_overlay_game_type` | Int64 | Numeric code for the game type (e.g., 2 = regular season, 3 = playoffs) of the max-distance game. |
| `zone_time_details_offensive_zone_pctg` | Float64 | Percentage of the player's total tracked ice time spent in the offensive zone across all situations, as measured by NHL EDGE zone-time tracking. |
| `zone_time_details_offensive_zone_percentile` | Float64 | Percentile rank of the player's overall offensive zone time percentage relative to all qualifying skaters in the NHL EDGE dataset. |
| `zone_time_details_offensive_zone_league_avg` | Float64 | League-average percentage of all-situation ice time spent in the offensive zone among qualifying skaters, used as a comparison baseline. |
| `zone_time_details_offensive_zone_ev_pctg` | Float64 | Percentage of the player's even-strength ice time spent in the offensive zone, as measured by NHL EDGE zone-time tracking. |
| `zone_time_details_offensive_zone_ev_percentile` | Float64 | Percentile rank of the player's even-strength offensive zone time percentage relative to all qualifying skaters in the NHL EDGE dataset. |
| `zone_time_details_offensive_zone_ev_league_avg` | Float64 | League-average percentage of even-strength ice time spent in the offensive zone among qualifying skaters, used as a comparison baseline. |
| `zone_time_details_neutral_zone_pctg` | Float64 | Percentage of the player's total tracked ice time spent in the neutral zone, as measured by NHL EDGE zone-time tracking. |
| `zone_time_details_neutral_zone_percentile` | Float64 | Percentile rank of the player's neutral zone time percentage relative to all qualifying skaters in the NHL EDGE dataset. |
| `zone_time_details_neutral_zone_league_avg` | Float64 | League-average percentage of ice time spent in the neutral zone among qualifying skaters, used as a comparison baseline. |
| `zone_time_details_defensive_zone_pctg` | Float64 | Percentage of the player's total tracked ice time spent in the defensive zone, as measured by NHL EDGE zone-time tracking. |
| `zone_time_details_defensive_zone_percentile` | Float64 | Percentile rank of the player's defensive zone time percentage relative to all qualifying skaters in the NHL EDGE dataset. |
| `zone_time_details_defensive_zone_league_avg` | Float64 | League-average percentage of ice time spent in the defensive zone among qualifying skaters, used as a comparison baseline. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_detail-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_detail-example}

```python
nhl_edge_skater_detail(player_id=8480801)
```

## nhl_edge_skater_comparison

Pull EDGE comparison data for a single skater.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-comparison/{player_id}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-comparison/8480801/now](https://api-web.nhle.com/v1/edge/skater-comparison/8480801/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | player_id path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_comparison-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `seasons_with_edge_stats` | String | Serialized list of seasons for which NHL EDGE player-tracking data is available for the skater. |
| `skating_distance_last10` | String | Serialized skating-distance trend data for the skater's most recent 10 games. |
| `shot_location_details` | String | Serialized shot-location breakdown object containing zone-based shot attempt counts and percentages. |
| `shot_location_totals` | String | Serialized aggregate shot-location totals across all zones for the skater. |
| `player_id` | Int64 | Unique player identifier. |
| `player_first_name_default` | String | Player first name (default language). |
| `player_last_name_default` | String | Player last name (default language). |
| `player_birth_date` | String | Player date of birth in YYYY-MM-DD format. |
| `player_shoots_catches` | String | Handedness of the skater's shot or, for goalies, their catching hand (L or R). |
| `player_sweater_number` | Int64 | Player jersey number. |
| `player_position` | String | Primary player position. |
| `player_slug` | String | URL slug for the player. |
| `player_headshot` | String | URL to the player headshot image. |
| `player_goals` | Int64 | Total regular-season goals scored by the skater in the current season. |
| `player_assists` | Int64 | Total regular-season assists recorded by the skater in the current season. |
| `player_points` | Int64 | Total regular-season points (goals plus assists) recorded by the skater in the current season. |
| `player_games_played` | Int64 | Number of regular-season games the skater appeared in during the current season. |
| `player_team_common_name_default` | String | Player team common name (default locale). |
| `player_team_place_name_with_preposition_default` | String | Player team place name with preposition (default locale). |
| `player_team_place_name_with_preposition_fr` | String | Player team place name with preposition (French locale). |
| `player_team_abbrev` | String | Player team abbreviation. |
| `player_team_team_logo_light` | String | Player team light-mode logo URL. |
| `player_team_team_logo_dark` | String | Player team dark-mode logo URL. |
| `player_team_slug` | String | Player team URL-friendly slug. |
| `shot_speed_details_top_shot_speed_imperial` | Float64 | Skater's single highest recorded shot speed in miles per hour for the season. |
| `shot_speed_details_top_shot_speed_metric` | Float64 | Skater's single highest recorded shot speed in kilometers per hour for the season. |
| `shot_speed_details_top_shot_speed_overlay_player_first_name_default` | String | Skater's first name as displayed in the top-shot-speed overlay. |
| `shot_speed_details_top_shot_speed_overlay_player_last_name_default` | String | Skater's last name as displayed in the top-shot-speed overlay. |
| `shot_speed_details_top_shot_speed_overlay_game_date` | String | Calendar date of the game in which the skater recorded their top shot speed. |
| `shot_speed_details_top_shot_speed_overlay_away_team_abbrev` | String | Abbreviation of the away team in the game where the skater recorded their top shot speed. |
| `shot_speed_details_top_shot_speed_overlay_away_team_score` | Int64 | Away team's final score in the game where the skater recorded their top shot speed. |
| `shot_speed_details_top_shot_speed_overlay_home_team_abbrev` | String | Abbreviation of the home team in the game where the skater recorded their top shot speed. |
| `shot_speed_details_top_shot_speed_overlay_home_team_score` | Int64 | Home team's final score in the game where the skater recorded their top shot speed. |
| `shot_speed_details_top_shot_speed_overlay_game_outcome_last_period_type` | String | Period type (REG, OT, or SO) of the final period in the game where the skater's top shot speed was recorded. |
| `shot_speed_details_top_shot_speed_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods played in the top-shot-speed game (typically 3). |
| `shot_speed_details_top_shot_speed_overlay_period_descriptor_number` | Int64 | Period number in which the skater recorded their top shot speed. |
| `shot_speed_details_top_shot_speed_overlay_period_descriptor_period_type` | String | Period type label (REG, OT, or SO) of the period in which the skater's top shot speed occurred. |
| `shot_speed_details_top_shot_speed_overlay_time_in_period` | String | Elapsed time within the period (mm:ss) when the skater's top shot speed was recorded. |
| `shot_speed_details_top_shot_speed_overlay_game_type` | Int64 | Numeric game-type code (e.g. 2 for regular season, 3 for playoffs) for the top-shot-speed game. |
| `shot_speed_details_avg_shot_speed_imperial` | Float64 | Skater's average shot speed in miles per hour, measured by NHL EDGE puck-tracking. |
| `shot_speed_details_avg_shot_speed_metric` | Float64 | Skater's average shot speed in kilometers per hour, measured by NHL EDGE puck-tracking. |
| `shot_speed_details_shot_attempts_over100` | Int64 | Number of shot attempts the skater recorded at speeds exceeding 100 mph. |
| `shot_speed_details_shot_attempts90_to100` | Int64 | Number of shot attempts the skater recorded at speeds between 90 and 100 mph. |
| `shot_speed_details_shot_attempts80_to90` | Int64 | Number of shot attempts the skater recorded at speeds between 80 and 90 mph. |
| `shot_speed_details_shot_attempts70_to80` | Int64 | Number of shot attempts the skater recorded at speeds between 70 and 80 mph. |
| `skating_speed_details_max_skating_speed_imperial` | Float64 | Skater's single highest skating speed recorded during the season, in miles per hour. |
| `skating_speed_details_max_skating_speed_metric` | Float64 | Skater's single highest skating speed recorded during the season, in kilometers per hour. |
| `skating_speed_details_max_skating_speed_overlay_player_first_name_default` | String | Skater's first name as displayed in the top-skating-speed overlay. |
| `skating_speed_details_max_skating_speed_overlay_player_last_name_default` | String | Skater's last name as displayed in the top-skating-speed overlay. |
| `skating_speed_details_max_skating_speed_overlay_game_date` | String | Calendar date of the game in which the skater reached their maximum skating speed. |
| `skating_speed_details_max_skating_speed_overlay_away_team_abbrev` | String | Abbreviation of the away team in the game where the skater recorded their top skating speed. |
| `skating_speed_details_max_skating_speed_overlay_away_team_score` | Int64 | Away team's final score in the game where the skater recorded their top skating speed. |
| `skating_speed_details_max_skating_speed_overlay_home_team_abbrev` | String | Abbreviation of the home team in the game where the skater recorded their top skating speed. |
| `skating_speed_details_max_skating_speed_overlay_home_team_score` | Int64 | Home team's final score in the game where the skater recorded their top skating speed. |
| `skating_speed_details_max_skating_speed_overlay_game_outcome_last_period_type` | String | Period type (REG, OT, or SO) of the final period in the game where the skater's top speed was recorded. |
| `skating_speed_details_max_skating_speed_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods in the game where the skater reached their top skating speed (typically 3). |
| `skating_speed_details_max_skating_speed_overlay_period_descriptor_number` | Int64 | Period number in which the skater reached their maximum skating speed. |
| `skating_speed_details_max_skating_speed_overlay_period_descriptor_period_type` | String | Period type label (REG or OT) for the period in which the skater's top speed occurred. |
| `skating_speed_details_max_skating_speed_overlay_time_in_period` | String | Elapsed time within the period (mm:ss) when the skater reached their maximum skating speed. |
| `skating_speed_details_max_skating_speed_overlay_game_type` | Int64 | Numeric game-type code for the game in which the skater recorded their maximum skating speed. |
| `skating_speed_details_bursts_over22` | Int64 | Number of skating speed bursts the skater recorded exceeding 22 mph during the season. |
| `skating_speed_details_bursts20_to22` | Int64 | Number of skating speed bursts the skater recorded between 20 and 22 mph during the season. |
| `skating_speed_details_bursts18_to20` | Int64 | Number of skating speed bursts the skater recorded between 18 and 20 mph during the season. |
| `skating_distance_details_distance_total_imperial` | Float64 | Total cumulative skating distance the skater covered across all games in the season, in miles. |
| `skating_distance_details_distance_total_metric` | Float64 | Total cumulative skating distance the skater covered across all games in the season, in kilometers. |
| `skating_distance_details_distance_per60_imperial` | Float64 | Skater's average skating distance per 60 minutes of ice time during the season, in miles. |
| `skating_distance_details_distance_per60_metric` | Float64 | Skater's average skating distance per 60 minutes of ice time during the season, in kilometers. |
| `skating_distance_details_distance_max_game_imperial` | Float64 | Greatest total distance the skater covered in any single game during the season, in miles. |
| `skating_distance_details_distance_max_game_metric` | Float64 | Greatest total distance the skater covered in any single game during the season, in kilometers. |
| `skating_distance_details_distance_max_game_overlay_player_first_name_default` | String | Skater's first name as displayed in the single-game maximum distance overlay. |
| `skating_distance_details_distance_max_game_overlay_player_last_name_default` | String | Skater's last name as displayed in the single-game maximum distance overlay. |
| `skating_distance_details_distance_max_game_overlay_game_date` | String | Calendar date of the game in which the skater covered their maximum single-game distance. |
| `skating_distance_details_distance_max_game_overlay_away_team_abbrev` | String | Abbreviation of the away team in the game where the skater set their single-game distance record. |
| `skating_distance_details_distance_max_game_overlay_away_team_score` | Int64 | Away team's final score in the game where the skater set their single-game distance record. |
| `skating_distance_details_distance_max_game_overlay_home_team_abbrev` | String | Abbreviation of the home team in the game where the skater set their single-game distance record. |
| `skating_distance_details_distance_max_game_overlay_home_team_score` | Int64 | Home team's final score in the game where the skater set their single-game distance record. |
| `skating_distance_details_distance_max_game_overlay_game_outcome_last_period_type` | String | Period type (REG, OT, or SO) of the final period in the skater's maximum single-game distance game. |
| `skating_distance_details_distance_max_game_overlay_game_outcome_ot_periods` | Int64 | Number of overtime periods played in the game where the skater set their single-game distance record. |
| `skating_distance_details_distance_max_game_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods in the game where the skater covered their greatest single-game distance. |
| `skating_distance_details_distance_max_game_overlay_period_descriptor_number` | Int64 | Period number being referenced in the skater's maximum single-game distance overlay context. |
| `skating_distance_details_distance_max_game_overlay_period_descriptor_period_type` | String | Period type label for the period referenced in the skater's maximum single-game distance overlay. |
| `skating_distance_details_distance_max_game_overlay_game_type` | Int64 | Numeric game-type code for the game in which the skater covered their maximum single-game distance. |
| `skating_distance_details_distance_max_period_imperial` | Float64 | Greatest distance the skater covered in any single period during the season, in miles. |
| `skating_distance_details_distance_max_period_metric` | Float64 | Greatest distance the skater covered in any single period during the season, in kilometers. |
| `skating_distance_details_distance_max_period_overlay_player_first_name_default` | String | Skater's first name as displayed in the single-period maximum distance overlay. |
| `skating_distance_details_distance_max_period_overlay_player_last_name_default` | String | Skater's last name as displayed in the single-period maximum distance overlay. |
| `skating_distance_details_distance_max_period_overlay_game_date` | String | Calendar date of the game in which the skater covered their maximum single-period distance. |
| `skating_distance_details_distance_max_period_overlay_away_team_abbrev` | String | Abbreviation of the away team in the game where the skater set their single-period distance record. |
| `skating_distance_details_distance_max_period_overlay_away_team_score` | Int64 | Away team's final score in the game where the skater set their single-period distance record. |
| `skating_distance_details_distance_max_period_overlay_home_team_abbrev` | String | Abbreviation of the home team in the game where the skater set their single-period distance record. |
| `skating_distance_details_distance_max_period_overlay_home_team_score` | Int64 | Home team's final score in the game where the skater set their single-period distance record. |
| `skating_distance_details_distance_max_period_overlay_game_outcome_last_period_type` | String | Period type (REG, OT, or SO) of the final period in the skater's maximum single-period distance game. |
| `skating_distance_details_distance_max_period_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods in the game where the skater covered their greatest single-period distance. |
| `skating_distance_details_distance_max_period_overlay_period_descriptor_number` | Int64 | Period number in which the skater covered their maximum single-period skating distance. |
| `skating_distance_details_distance_max_period_overlay_period_descriptor_period_type` | String | Period type label (REG, OT) for the period in which the skater's single-period distance record was set. |
| `skating_distance_details_distance_max_period_overlay_game_type` | Int64 | Numeric game-type code for the game in which the skater covered their maximum single-period distance. |
| `zone_time_details_offensive_zone_pctg` | Float64 | Percentage of the skater's total ice time spent in the offensive zone, per EDGE tracking. |
| `zone_time_details_offensive_zone_league_avg` | Float64 | League-average percentage of ice time that skaters spend in the offensive zone. |
| `zone_time_details_neutral_zone_pctg` | Float64 | Percentage of the skater's total ice time spent in the neutral zone, per EDGE tracking. |
| `zone_time_details_neutral_zone_league_avg` | Float64 | League-average percentage of ice time that skaters spend in the neutral zone. |
| `zone_time_details_defensive_zone_pctg` | Float64 | Percentage of the skater's total ice time spent in the defensive zone, per EDGE tracking. |
| `zone_time_details_defensive_zone_league_avg` | Float64 | League-average percentage of ice time that skaters spend in the defensive zone. |
| `zone_starts_offensive_zone_starts` | Float64 | Percentage of the skater's on-ice faceoffs that were taken in the offensive zone. |
| `zone_starts_neutral_zone_starts` | Float64 | Percentage of the skater's on-ice faceoffs that were taken in the neutral zone. |
| `zone_starts_defensive_zone_starts` | Float64 | Percentage of the skater's on-ice faceoffs that were taken in the defensive zone. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_comparison-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_comparison-example}

```python
nhl_edge_skater_comparison(player_id=8480801)
```

## nhl_edge_skater_shot_location_detail

Pull EDGE shot-location detail for a single skater.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-shot-location-detail/{player_id}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-shot-location-detail/8480801/now](https://api-web.nhle.com/v1/edge/skater-shot-location-detail/8480801/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | player_id path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_shot_location_detail-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `area` | String | Net/ice zone the shots were taken from. |
| `sog` | Int64 | Shots on goal from the area. |
| `goals` | Int64 | Goals scored. |
| `shooting_pctg` | Float64 | Shooting percentage from the area. |
| `sog_percentile` | Float64 | League percentile rank for shots on goal. |
| `goals_percentile` | Float64 | League percentile rank for goals. |
| `shooting_pctg_percentile` | Float64 | League percentile rank for shooting percentage. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_shot_location_detail-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_shot_location_detail-example}

```python
nhl_edge_skater_shot_location_detail(player_id=8480801)
```

## nhl_edge_skater_shot_location_top_10

Pull the EDGE top-10 skaters for a shot-location category.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-shot-location-top-10/{position}/{category}/{sort_by}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-shot-location-top-10/all/sog/all/now](https://api-web.nhle.com/v1/edge/skater-shot-location-top-10/all/sog/all/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `position` | `position` |  | `Y` |  | Skater group: ``all``, ``forwards`` or ``defense``. |
| `category` | `category` |  | `Y` |  | Stat to rank by: ``sog`` (shots on goal), ``goals`` or ``shooting-pctg``. |
| `sort_by` | `sort_by` |  | `Y` |  | Shot location: ``all``, ``high`` (high-danger), ``mid`` (mid-range) or ``long`` (long-range). |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_shot_location_top_10-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `all` | Int64 | The ranked stat over every shot location; the list is sorted by it. The stat is the call's `category`: shots on goal, goals, or shooting percentage (a fraction). |
| `high_danger` | Int64 | The ranked stat on high-danger shots only. The stat is the call's `category`: shots on goal, goals, or shooting percentage (a fraction). |
| `long_range` | Int64 | The ranked stat on long-range shots only. The stat is the call's `category`: shots on goal, goals, or shooting percentage (a fraction). |
| `mid_range` | Int64 | The ranked stat on mid-range shots only. The stat is the call's `category`: shots on goal, goals, or shooting percentage (a fraction). |
| `player_first_name_default` | String | Player's first name (default locale). |
| `player_headshot` | String | URL of the player's headshot image for the season. |
| `player_last_name_default` | String | Player's last name (default locale). |
| `player_position` | String | Position code: C, L, R, D or G. |
| `player_slug` | String | URL slug of the player's NHL.com page (name plus player id, e.g. 'kyle-connor-8478398'). |
| `player_sweater_number` | Int64 | Player's sweater (jersey) number. |
| `player_team_abbrev` | String | Three-letter abbreviation of the player's team (e.g., 'WPG'). |
| `player_team_common_name_default` | String | Team nickname (default locale), e.g. 'Jets'. |
| `player_team_place_name_with_preposition_default` | String | Team's place name (default locale), e.g. 'Winnipeg'. |
| `player_team_place_name_with_preposition_fr` | String | Team's place name with its French preposition (e.g., 'de Winnipeg'). |
| `player_team_slug` | String | URL slug of the team's NHL.com page (e.g., 'winnipeg-jets-52'). |
| `player_team_team_logo_dark` | String | URL of the team's logo for dark backgrounds. |
| `player_team_team_logo_light` | String | URL of the team's logo for light backgrounds. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_shot_location_top_10-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_shot_location_top_10-example}

```python
nhl_edge_skater_shot_location_top_10(position='all', category='sog', sort_by='all')
```

## nhl_edge_skater_shot_speed_detail

Pull EDGE shot-speed detail for a single skater.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-shot-speed-detail/{player_id}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-shot-speed-detail/8480801/now](https://api-web.nhle.com/v1/edge/skater-shot-speed-detail/8480801/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | player_id path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_shot_speed_detail-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `hardest_shots` | String | Serialized list or JSON array of the player's hardest individual shot efforts, including speed and context metadata from NHL EDGE puck tracking. |
| `shot_speed_details_top_shot_speed_imperial` | Float64 | Player's single highest recorded shot speed for the season measured in miles per hour (imperial), from NHL EDGE puck-tracking. |
| `shot_speed_details_top_shot_speed_metric` | Float64 | Player's single highest recorded shot speed for the season measured in kilometers per hour (metric), from NHL EDGE puck-tracking. |
| `shot_speed_details_top_shot_speed_percentile` | Float64 | Percentile rank of the player's top shot speed relative to all qualifying skaters in the NHL EDGE shot-speed dataset. |
| `shot_speed_details_top_shot_speed_league_avg_imperial` | Float64 | League-average highest shot speed among qualifying skaters for the season, measured in miles per hour (imperial). |
| `shot_speed_details_top_shot_speed_league_avg_metric` | Float64 | League-average highest shot speed among qualifying skaters for the season, measured in kilometers per hour (metric). |
| `shot_speed_details_top_shot_speed_overlay_player_first_name_default` | String | Player's first name as stored in the NHL api-web system, included in the overlay for the top-shot-speed event. |
| `shot_speed_details_top_shot_speed_overlay_player_last_name_default` | String | Player's last name as stored in the NHL api-web system, included in the overlay for the top-shot-speed event. |
| `shot_speed_details_top_shot_speed_overlay_game_date` | String | Date (YYYY-MM-DD) of the game in which the player recorded their top shot speed for the season. |
| `shot_speed_details_top_shot_speed_overlay_away_team_abbrev` | String | Three-letter abbreviation for the away team in the game where the player recorded their top shot speed this season. |
| `shot_speed_details_top_shot_speed_overlay_away_team_score` | Int64 | Away team's final score in the game where the player recorded their season-high shot speed. |
| `shot_speed_details_top_shot_speed_overlay_home_team_abbrev` | String | Three-letter abbreviation for the home team in the game where the player achieved their top shot speed this season. |
| `shot_speed_details_top_shot_speed_overlay_home_team_score` | Int64 | Home team's final score in the game where the player recorded their season-high shot speed. |
| `shot_speed_details_top_shot_speed_overlay_game_outcome_last_period_type` | String | Type of period that ended the game where the player set their top shot speed (e.g., 'REG', 'OT', 'SO'). |
| `shot_speed_details_top_shot_speed_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods defined for the game type in which the player recorded their top shot speed. |
| `shot_speed_details_top_shot_speed_overlay_period_descriptor_number` | Int64 | Period number in which the player released their top-speed shot during the referenced game. |
| `shot_speed_details_top_shot_speed_overlay_period_descriptor_period_type` | String | Period type label (e.g., 'REG', 'OT') for the period in which the player recorded their top shot speed. |
| `shot_speed_details_top_shot_speed_overlay_time_in_period` | String | Time elapsed within the period (MM:SS) when the player released their top-speed shot for the season. |
| `shot_speed_details_top_shot_speed_overlay_game_type` | Int64 | Numeric code for the game type of the game in which the player recorded their top shot speed (e.g., 2 = regular season). |
| `shot_speed_details_avg_shot_speed_imperial` | Float64 | Player's average shot speed across all tracked shot attempts for the season, measured in miles per hour (imperial). |
| `shot_speed_details_avg_shot_speed_metric` | Float64 | Player's average shot speed across all tracked shot attempts for the season, measured in kilometers per hour (metric). |
| `shot_speed_details_avg_shot_speed_percentile` | Float64 | Percentile rank of the player's average shot speed relative to all qualifying skaters in the NHL EDGE shot-speed dataset. |
| `shot_speed_details_avg_shot_speed_league_avg_imperial` | Float64 | League-average shot speed across all qualifying skaters' tracked attempts for the season, measured in miles per hour (imperial). |
| `shot_speed_details_avg_shot_speed_league_avg_metric` | Float64 | League-average shot speed across all qualifying skaters' tracked attempts for the season, measured in kilometers per hour (metric). |
| `shot_speed_details_shot_attempts_over100_value` | Int64 | Number of the player's tracked shot attempts for the season with a recorded speed exceeding 100 mph. |
| `shot_speed_details_shot_attempts_over100_percentile` | Float64 | Percentile rank of the player's count of shot attempts exceeding 100 mph relative to all qualifying skaters in the NHL EDGE dataset. |
| `shot_speed_details_shot_attempts_over100_league_avg` | Float64 | League-average number of shot attempts with a recorded speed above 100 mph among qualifying skaters for the season. |
| `shot_speed_details_shot_attempts90_to100_value` | Int64 | Number of the player's tracked shot attempts for the season with a recorded speed between 90 and 100 mph. |
| `shot_speed_details_shot_attempts90_to100_percentile` | Float64 | Percentile rank of the player's count of shot attempts in the 90–100 mph speed band relative to all qualifying skaters in the NHL EDGE dataset. |
| `shot_speed_details_shot_attempts90_to100_league_avg` | Float64 | League-average number of shot attempts falling in the 90–100 mph speed band among qualifying skaters for the season. |
| `shot_speed_details_shot_attempts80_to90_value` | Int64 | Number of the player's tracked shot attempts for the season with a recorded speed between 80 and 90 mph. |
| `shot_speed_details_shot_attempts80_to90_percentile` | Float64 | Percentile rank of the player's count of shot attempts in the 80–90 mph speed band relative to all qualifying skaters in the NHL EDGE dataset. |
| `shot_speed_details_shot_attempts80_to90_league_avg` | Float64 | League-average number of shot attempts falling in the 80–90 mph speed band among qualifying skaters for the season. |
| `shot_speed_details_shot_attempts70_to80_value` | Int64 | Number of the player's tracked shot attempts for the season with a recorded speed between 70 and 80 mph. |
| `shot_speed_details_shot_attempts70_to80_percentile` | Float64 | Percentile rank of the player's count of shot attempts in the 70–80 mph speed band relative to all qualifying skaters in the NHL EDGE dataset. |
| `shot_speed_details_shot_attempts70_to80_league_avg` | Float64 | League-average number of shot attempts falling in the 70–80 mph speed band among qualifying skaters for the season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_shot_speed_detail-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_shot_speed_detail-example}

```python
nhl_edge_skater_shot_speed_detail(player_id=8480801)
```

## nhl_edge_skater_shot_speed_top_10

Pull the EDGE top-10 skaters by shot speed.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-shot-speed-top-10/{positions}/{sort_by}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-shot-speed-top-10/defense/max/20242025/2](https://api-web.nhle.com/v1/edge/skater-shot-speed-top-10/defense/max/20242025/2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `positions` | `positions` |  | `Y` |  | positions path parameter. |
| `sort_by` | `sort_by` |  | `Y` |  | sort_by path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_shot_speed_top_10-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `shot_attempts70_to80` | Int64 | Number of the player's shot attempts recorded at 70 to 80 mph. |
| `shot_attempts80_to90` | Int64 | Number of the player's shot attempts recorded at 80 to 90 mph. |
| `shot_attempts90_to100` | Int64 | Number of the player's shot attempts recorded at 90 to 100 mph. |
| `shot_attempts_over100` | Int64 | Number of the player's shot attempts recorded at over 100 mph. |
| `hardest_shot_imperial` | Float64 | Speed of the player's hardest shot, in miles per hour. |
| `hardest_shot_metric` | Float64 | Speed of the player's hardest shot, in kilometers per hour. |
| `hardest_shot_overlay_away_team_abbrev` | String | Abbreviation of the away team in the game where the player's hardest shot was recorded. |
| `hardest_shot_overlay_away_team_score` | Int64 | Away team score in the game where the player's hardest shot was recorded. |
| `hardest_shot_overlay_game_date` | String | Date of the game where the player's hardest shot was recorded, in YYYY-MM-DD format. |
| `hardest_shot_overlay_game_outcome_last_period_type` | String | Type of the last period in the game where the player's hardest shot was recorded: `REG` for regulation, `OT` for overtime or `SO` for shootout. |
| `hardest_shot_overlay_game_outcome_ot_periods` | Float64 | Number of overtime periods in the game where the player's hardest shot was recorded, null when the game ended in regulation. |
| `hardest_shot_overlay_game_type` | Int64 | NHL game type code of the game where the player's hardest shot was recorded, where 2 is the regular season. |
| `hardest_shot_overlay_home_team_abbrev` | String | Abbreviation of the home team in the game where the player's hardest shot was recorded. |
| `hardest_shot_overlay_home_team_score` | Int64 | Home team score in the game where the player's hardest shot was recorded. |
| `hardest_shot_overlay_period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods in the game where the player's hardest shot was recorded. |
| `hardest_shot_overlay_period_descriptor_number` | Int64 | Number of the period in which the player's hardest shot was recorded, such as 1 for the first period. |
| `hardest_shot_overlay_period_descriptor_period_type` | String | Type of the period in which the player's hardest shot was recorded, such as `REG` for regulation. |
| `hardest_shot_overlay_player_first_name_default` | String | First name of the player who took the hardest shot (default language). |
| `hardest_shot_overlay_player_last_name_default` | String | Last name of the player who took the hardest shot (default language). |
| `hardest_shot_overlay_time_in_period` | String | Time in the period at which the player's hardest shot was recorded, in MM:SS format. |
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
| `player_team_common_name_fr` | String | Player team common name (French locale). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_shot_speed_top_10-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_shot_speed_top_10-example}

```python
nhl_edge_skater_shot_speed_top_10(positions='defense', sort_by='max', season=20242025)
```

## nhl_edge_skater_skating_distance_detail

Pull EDGE skating-distance detail for a single skater.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-skating-distance-detail/{player_id}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-skating-distance-detail/8480801/now](https://api-web.nhle.com/v1/edge/skater-skating-distance-detail/8480801/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | player_id path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_skating_distance_detail-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `skating_distance_last10` | String | JSON-serialized rolling summary of total distance skated by the player across the last 10 games. |
| `skating_distance_details` | String | JSON-serialized per-game breakdown of total distance skated by the player during the tracking period. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_skating_distance_detail-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_skating_distance_detail-example}

```python
nhl_edge_skater_skating_distance_detail(player_id=8480801)
```

## nhl_edge_skater_skating_speed_detail

Pull EDGE skating-speed detail for a single skater.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-skating-speed-detail/{player_id}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-skating-speed-detail/8480801/now](https://api-web.nhle.com/v1/edge/skater-skating-speed-detail/8480801/now)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | player_id path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_skating_speed_detail-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `top_skating_speeds` | String | JSON-serialized list of the skater's top individual speed bursts, typically the ten highest speed readings recorded during the tracking period. |
| `skating_speed_details_max_skating_speed_imperial` | Float64 | Skater's maximum recorded skating speed in miles per hour captured by EDGE tracking during the tracking period. |
| `skating_speed_details_max_skating_speed_metric` | Float64 | Skater's maximum recorded skating speed in kilometers per hour captured by EDGE tracking during the tracking period. |
| `skating_speed_details_max_skating_speed_percentile` | Float64 | Percentile rank among all NHL skaters for maximum skating speed recorded during the tracking period. |
| `skating_speed_details_max_skating_speed_league_avg_imperial` | Float64 | League-average maximum skating speed in miles per hour, used as the baseline for this skater's max-speed percentile. |
| `skating_speed_details_max_skating_speed_league_avg_metric` | Float64 | League-average maximum skating speed in kilometers per hour, used as the baseline for this skater's max-speed percentile. |
| `skating_speed_details_max_skating_speed_overlay_player_first_name_default` | String | First name of the skater for whom the maximum skating speed overlay data is displayed. |
| `skating_speed_details_max_skating_speed_overlay_player_last_name_default` | String | Last name of the skater for whom the maximum skating speed overlay data is displayed. |
| `skating_speed_details_max_skating_speed_overlay_game_date` | String | Date on which the game occurred where the skater's maximum skating speed was recorded. |
| `skating_speed_details_max_skating_speed_overlay_away_team_abbrev` | String | Abbreviation of the away team in the game where the skater's maximum skating speed was recorded. |
| `skating_speed_details_max_skating_speed_overlay_away_team_score` | Int64 | Score of the away team at the conclusion of the game in which the skater's maximum skating speed was recorded. |
| `skating_speed_details_max_skating_speed_overlay_home_team_abbrev` | String | Abbreviation of the home team in the game where the skater's maximum skating speed was recorded. |
| `skating_speed_details_max_skating_speed_overlay_home_team_score` | Int64 | Score of the home team at the conclusion of the game in which the skater's maximum skating speed was recorded. |
| `skating_speed_details_max_skating_speed_overlay_game_outcome_last_period_type` | String | Type of the final period that determined the outcome of the game where the max speed was recorded (REG, OT, or SO). |
| `skating_speed_details_max_skating_speed_overlay_period_descriptor_max_regulation_periods` | Int64 | Number of regulation periods in the game format where the skater's maximum skating speed was recorded. |
| `skating_speed_details_max_skating_speed_overlay_period_descriptor_number` | Int64 | Period number within the game in which the skater's maximum skating speed was recorded. |
| `skating_speed_details_max_skating_speed_overlay_period_descriptor_period_type` | String | Period type (REG, OT) identifying the phase of the game when the skater's maximum skating speed was recorded. |
| `skating_speed_details_max_skating_speed_overlay_time_in_period` | String | Elapsed time within the period (mm:ss) at which the skater's career or season maximum skating speed was recorded. |
| `skating_speed_details_max_skating_speed_overlay_game_type` | Int64 | NHL game type code (e.g., 2 = regular season, 3 = playoffs) for the game where the skater's maximum speed was recorded. |
| `skating_speed_details_bursts_over22_value` | Int64 | Average number of skating bursts per game in which the skater reached or exceeded 22 mph during the tracking period. |
| `skating_speed_details_bursts_over22_percentile` | Float64 | Percentile rank among all NHL skaters for frequency of skating speed bursts exceeding 22 mph per game. |
| `skating_speed_details_bursts_over22_league_avg` | Float64 | League-average number of skating speed bursts exceeding 22 mph per game, used as the baseline for this skater's percentile. |
| `skating_speed_details_bursts20_to22_value` | Int64 | Average number of skating bursts per game in which the skater's speed fell in the 20-22 mph range. |
| `skating_speed_details_bursts20_to22_percentile` | Float64 | Percentile rank among all NHL skaters for frequency of skating speed bursts in the 20-22 mph speed band. |
| `skating_speed_details_bursts20_to22_league_avg` | Float64 | League-average number of skating speed bursts in the 20-22 mph band per game, used as the baseline for percentile calculation. |
| `skating_speed_details_bursts18_to20_value` | Int64 | Average number of skating bursts per game in which the skater's speed fell in the 18-20 mph range. |
| `skating_speed_details_bursts18_to20_percentile` | Float64 | Percentile rank among all NHL skaters for frequency of skating speed bursts in the 18-20 mph speed band. |
| `skating_speed_details_bursts18_to20_league_avg` | Float64 | League-average number of skating speed bursts in the 18-20 mph band per game, used as the baseline for percentile calculation. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_skating_speed_detail-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_skating_speed_detail-example}

```python
nhl_edge_skater_skating_speed_detail(player_id=8480801)
```

## nhl_edge_skater_speed_top_10

Pull the EDGE top-10 skaters by skating speed.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/edge/skater-speed-top-10/{positions}/{sort_by}/{season}/{game_type}`

**Valid URL:** [https://api-web.nhle.com/v1/edge/skater-speed-top-10/defense/max/20242025/2](https://api-web.nhle.com/v1/edge/skater-speed-top-10/defense/max/20242025/2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `positions` | `positions` |  | `Y` |  | positions path parameter. |
| `sort_by` | `sort_by` |  | `Y` |  | sort_by path parameter. |
| `season` | `season` |  |  | `Y` | season path parameter. |
| `game_type` | `game_type` |  |  | `Y` | game_type path parameter. |

### Returns {#nhl_edge_skater_speed_top_10-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `bursts18_to20` | Int64 | Number of skating bursts by the player at speeds from 18 to 20 miles per hour. |
| `bursts20_to22` | Int64 | Number of skating bursts by the player at speeds from 20 to 22 miles per hour. |
| `bursts_over22` | Int64 | Number of skating bursts by the player at speeds over 22 miles per hour. |
| `max_speed_imperial` | Float64 | Player's top skating speed, in miles per hour. |
| `max_speed_metric` | Float64 | Player's top skating speed, in kilometers per hour. |
| `max_speed_overlay_away_team_abbrev` | String | Abbreviation of the away team in the game where the player reached top speed, such as VAN. |
| `max_speed_overlay_away_team_score` | Int64 | Goals credited to the away team in the game where the player reached top speed. |
| `max_speed_overlay_game_date` | String | Date of the game where the player reached top speed, in YYYY-MM-DD format. |
| `max_speed_overlay_game_outcome_last_period_type` | String | Type of the last period of the game where the player reached top speed: REG for regulation, OT for overtime or SO for shootout. |
| `max_speed_overlay_game_type` | Int64 | NHL game type code for the game where the player reached top speed, where 2 is the regular season. |
| `max_speed_overlay_home_team_abbrev` | String | Abbreviation of the home team in the game where the player reached top speed, such as NYR. |
| `max_speed_overlay_home_team_score` | Int64 | Goals credited to the home team in the game where the player reached top speed. |
| `max_speed_overlay_period_descriptor_max_regulation_periods` | Int64 | Number of regulation periods in the format of the game where the player reached top speed. |
| `max_speed_overlay_period_descriptor_number` | Int64 | Number of the period in which the player reached top speed, with 4 being the first overtime period. |
| `max_speed_overlay_period_descriptor_period_type` | String | Type of the period in which the player reached top speed: REG for regulation or OT for overtime. |
| `max_speed_overlay_player_first_name_default` | String | First name of the player who reached the top speed (default language). |
| `max_speed_overlay_player_last_name_default` | String | Last name of the player who reached the top speed (default language). |
| `max_speed_overlay_time_in_period` | String | Time elapsed within the period when the player reached top speed, in MM:SS format. |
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
| `max_speed_overlay_game_outcome_ot_periods` | Float64 | Number of overtime periods in the game where the player reached top speed. |
| `player_team_common_name_fr` | String | Player team common name (French locale). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nhl_edge_skater_speed_top_10-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_edge_skater_speed_top_10-example}

```python
nhl_edge_skater_speed_top_10(positions='defense', sort_by='max', season=20242025)
```
