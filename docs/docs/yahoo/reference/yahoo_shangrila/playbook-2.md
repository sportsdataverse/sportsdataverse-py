---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: race–tennis"
sidebar_label: "Playbook: race–tennis"
sidebar_position: 4
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: race–tennis — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: race–tennis

**See also** (this API family):

- [cfbfastR](https://cfbfastR.sportsdataverse.org) — R sister package for college football
- [Yahoo Sports](https://sports.yahoo.com) — data origin (unofficial, undocumented endpoints)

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
| `type` | String |  |
| `season` | Int64 |  |
| `has_points` | Boolean |  |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `race_id` | String |  |
| `display_name` | String |  |
| `laps_completed` | Int64 |  |
| `distance_km` | String |  |
| `laps` | Int64 |  |
| `distance_mi` | String |  |
| `start_time` | String |  |
| `results` | String |  |
| `practice_sessions` | String |  |
| `qualifying_sessions` | String |  |
| `short_name` | String |  |
| `start_date` | String |  |
| `status` | String |  |
| `venue_alias_path` | String |  |
| `venue_display_name` | String | Name of the venue hosting the event. |
| `venue_country` | String | Country the venue is located in. |
| `venue_city` | String |  |
| `venue_state` | String |  |
| `venue_country_details_flag_image` | String |  |
| `venue_venue_image_cropped` | String |  |
| `pole_winner_player_id` | String |  |
| `pole_winner_display_name` | String |  |
| `pole_winner_alias_path` | String |  |
| `pole_winner_short_display_name` | String |  |
| `pole_winner_car_owner` | String |  |
| `pole_winner_car_number` | Int64 |  |
| `pole_winner_car_engine` | String |  |
| `pole_winner_car_model` | String |  |
| `pole_winner_driver_race_results` | String |  |
| `pole_winner_team_team_logo_url` | String |  |
| `pole_winner_team_team_logo_white_url` | String |  |
| `pole_winner_suggested_headshot` | String |  |
| `league_sport_name` | String |  |
| `league_name` | String |  |
| `league_full_name` | String | Full league name (e.g., "NCAA Football"). |
| `league_short_name` | String |  |
| `race_winner_player_id` | String |  |
| `race_winner_display_name` | String |  |
| `race_winner_alias_path` | String |  |
| `race_winner_short_display_name` | String |  |
| `race_winner_car_owner` | String |  |
| `race_winner_car_number` | Int64 |  |
| `race_winner_car_engine` | String |  |
| `race_winner_car_model` | String |  |
| `race_winner_driver_race_results` | String |  |
| `race_winner_team_team_logo_url` | String |  |
| `race_winner_team_team_logo_white_url` | String |  |
| `race_winner_suggested_headshot` | String |  |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `sprint_qualifying_sessions` | String |  |
| `sprint_type` | String |  |
| `sprint_start_date` | String |  |
| `sprint_start_time` | String |  |
| `sprint_status` | String |  |
| `sprint_results` | String |  |
| `previous_winner_player_id` | String |  |
| `previous_winner_display_name` | String |  |
| `previous_winner_alias_path` | String |  |
| `previous_winner_short_display_name` | String |  |
| `previous_winner_car_owner` | String |  |
| `previous_winner_car_number` | Int64 |  |
| `previous_winner_car_engine` | String |  |
| `previous_winner_car_model` | String |  |
| `previous_winner_driver_race_results` | String |  |
| `previous_winner_team_team_logo_url` | String |  |
| `previous_winner_team_team_logo_white_url` | String |  |
| `previous_winner_suggested_headshot` | String |  |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_name` | String |  |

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
| `team_id` | String |  |
| `conference_id` | String |  |
| `full_name` | String |  |
| `display_name` | String |  |
| `location` | String |  |
| `nickname` | String |  |
| `primary_color` | String |  |
| `secondary_color` | String |  |
| `last_games` | String | JSON-encoded list of the team's most recently completed games, used for form and streak displays. |
| `next_games` | String | JSON-encoded list of the team's next scheduled games. |
| `next_game_ticket_data` | String |  |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `sport_name` | String |  |
| `league_name` | String |  |
| `league_short_name` | String |  |
| `league_current_season_phase` | String | Phase the league's season is currently in (e.g., "season.phase.season"). |
| `league_current_season` | Int64 | Yahoo league-season identifier for the league's season currently in progress. |
| `league_stat_season` | String |  |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `alias_subpages` | String | JSON-encoded list of subpage aliases (roster, schedule, stats) available beneath the entity's Yahoo page. |
| `team_standings_conference_id` | String | Yahoo numeric conference id for the team's standings row. |
| `team_standings_conference_name` | String |  |
| `team_standings_conference_short_name` | String |  |
| `team_standings_display_name` | String | Display name of the team on its standings row. |
| `team_standings_full_name` | String | Full name of the team on its standings row. |
| `team_standings_position` | Int64 | Rank of the team within the standings grouping it is listed in. |
| `team_standings_sequence` | Int64 | Tie-break ordering value Yahoo uses to sequence teams holding identical records. |
| `team_standings_team_record_display_name` | String |  |
| `team_standings_team_record_wins` | Int64 |  |
| `team_standings_team_record_ties` | Int64 |  |
| `team_standings_team_record_losses` | Int64 |  |
| `conference_name` | String |  |
| `conference_short_name` | String |  |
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
| `team_id` | String |  |
| `conference_id` | String |  |
| `full_name` | String |  |
| `display_name` | String |  |
| `location` | String |  |
| `nickname` | String |  |
| `primary_color` | String |  |
| `secondary_color` | String |  |
| `last_games` | String | JSON-encoded list of the team's most recently completed games, used for form and streak displays. |
| `next_games` | String | JSON-encoded list of the team's next scheduled games. |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_name` | String |  |
| `league_name` | String |  |
| `league_short_name` | String |  |
| `league_current_season_phase` | String | Phase the league's season is currently in (e.g., "season.phase.season"). |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |
| `alias_navigation_links` | String | JSON-encoded map of navigation links (scores, standings, teams) hanging off the entity's Yahoo alias. |
| `alias_subpages` | String | JSON-encoded list of subpage aliases (roster, schedule, stats) available beneath the entity's Yahoo page. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `division_name` | String |  |
| `conference_short_name` | String |  |
| `conference_name` | String |  |
| `conference_conference_id` | String | Yahoo numeric identifier of the conference carried on the team's conference node. |
| `conference_abbreviation` | String |  |
| `team_standings_team_full_name` | String |  |
| `team_standings_team_abbreviation` | String |  |
| `team_standings_team_team_id` | String |  |
| `team_standings_team_alias_url` | String |  |
| `team_standings_team_team_logo_url` | String |  |
| `team_standings_team_team_logo_white_url` | String |  |
| `team_standings_team_team_record` | String |  |
| `team_standings_team_rank_polls` | String |  |
| `team_standings_conference_id` | String | Yahoo numeric conference id for the team's standings row. |
| `team_standings_conference_name` | String |  |
| `team_standings_conference_short_name` | String |  |
| `team_standings_display_name` | String | Display name of the team on its standings row. |
| `team_standings_full_name` | String | Full name of the team on its standings row. |
| `team_standings_position` | Int64 | Rank of the team within the standings grouping it is listed in. |
| `team_standings_sequence` | Int64 | Tie-break ordering value Yahoo uses to sequence teams holding identical records. |
| `team_standings_team_record_display_name` | String |  |
| `team_standings_team_record_wins` | Int64 |  |
| `team_standings_team_record_ties` | Int64 |  |
| `team_standings_team_record_losses` | Int64 |  |
| `team_standings_team_record_win_pct` | String |  |
| `team_standings_conference_position` | Int64 | Rank of the team within its conference standings. |
| `team_standings_clinched_playoff` | Boolean | Flag indicating that the team has clinched a playoff berth. |
| `team_standings_clinched_division` | Boolean | Flag indicating that the team has clinched its division. |
| `team_standings_clinched_home` | Boolean |  |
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

## yahoo_playbook_team_social_share

Yahoo shangrila persisted query `playbookTeamSocialShare` -> one row per `teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeamSocialShare`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeamSocialShare](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeamSocialShare)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |

### Returns {#yahoo_playbook_team_social_share-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String |  |
| `primary_color` | String |  |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_name` | String |  |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_team_social_share-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_team_social_share-example}

```python
yahoo_playbook_team_social_share()
```

## yahoo_playbook_tennis_match

Yahoo shangrila persisted query `playbookTennisMatch` -> one row per `events` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTennisMatch`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTennisMatch](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTennisMatch)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |

### Returns {#yahoo_playbook_tennis_match-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String |  |
| `start_time` | String |  |
| `start_date` | String |  |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `status` | String |  |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `side1_players` | String |  |
| `side1_seed` | Int64 |  |
| `side2_players` | String |  |
| `side2_seed` | Int64 |  |
| `winner_ids` | String |  |
| `current_set` | String |  |
| `set_scores` | String |  |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `sport_name` | String |  |
| `tennis_round_round_number` | Int64 |  |
| `tennis_round_display_name` | String |  |
| `tennis_round_display_short_name` | String |  |
| `tournament_events` | String |  |
| `tournament_season` | Int64 |  |
| `tournament_previous_champions` | String |  |
| `tournament_display_name` | String |  |
| `tournament_purse_amount` | Int64 |  |
| `tournament_purse_currency_symbol` | String |  |
| `tournament_surface` | String |  |
| `tournament_venue_country` | String |  |
| `tournament_venue_cover_type` | String |  |
| `tournament_venue_city` | String |  |
| `tournament_venue_state` | String |  |
| `tournament_venue_display_name` | String |  |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `league_name` | String |  |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_short_name` | String |  |
| `league_sport_name` | String |  |
| `league_alias` | String | JSON-encoded Yahoo alias object for the league, carrying its site URL and path. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_tennis_match-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_tennis_match-example}

```python
yahoo_playbook_tennis_match()
```
