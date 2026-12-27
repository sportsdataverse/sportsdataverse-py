---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Other: oly_medal–module_game"
sidebar_label: "Other: oly_medal–module_game"
sidebar_position: 10
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Other: oly_medal–module_game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Other: oly_medal–module_game

**See also** (this API family):

- [cfbfastR](https://cfbfastR.sportsdataverse.org) — R sister package for college football
- [Yahoo Sports](https://sports.yahoo.com) — data origin (unofficial, undocumented endpoints)

## yahoo_oly_medal_count

Yahoo shangrila persisted query `OlyMedalCount` -> one row per `olympics` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/OlyMedalCount`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/OlyMedalCount](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/OlyMedalCount)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `sortMethod` | `sort_method` |  |  | `Y` | sortMethod query parameter. |

### Returns {#yahoo_oly_medal_count-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `display_name` | String | Name of the Games, such as `Paris 2024 Summer Olympics`. |
| `short_display_name` | String | Short name of the Games, such as `Paris`. |
| `start_date` | String | When the Games start, with its UTC offset. |
| `end_date` | String | When the Games end, with its UTC offset. |
| `season` | Int64 | Year of the Games. |
| `alias` | String | JSON-encoded Yahoo alias object for the entity, carrying the site URL, path and subpage routing used to build links to its page. |
| `olympic_team` | String | JSON-encoded national team node whose medal count this row reports. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_oly_medal_count-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_oly_medal_count-example}

```python
yahoo_oly_medal_count()
```

## yahoo_oly_seasons

Yahoo shangrila persisted query `OlySeasons` -> one row per `olympics` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/OlySeasons`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/OlySeasons](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/OlySeasons)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `seasons` | `seasons` |  |  | `Y` | seasons query parameter. |

### Returns {#yahoo_oly_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Year of the Games. |
| `display_name` | String | Name of the Games, such as `Paris 2024 Summer Olympics`. |
| `type` | String | Summer or winter Games, such as `SUMMER_OLYMPICS`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_oly_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_oly_seasons-example}

```python
yahoo_oly_seasons()
```

## yahoo_alias

Yahoo shangrila persisted query `alias` -> one row per `pageMetaData` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/alias`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/alias](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/alias)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `alias` | `alias` |  |  | `Y` | alias query parameter. |

### Returns {#yahoo_alias-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `page_type` | String | Kind of Yahoo page the alias opens, such as `entity_home`. |
| `league_short_name` | String | Section of the site the page belongs to, such as `top`. |
| `league_display_name` | String | Display name of the league as rendered on the aliased page. |
| `entity_type` | String | Kind of entity the alias record points at (e.g., "team", "player", "league"). |
| `subpage_translation` | String | Localized display label for the subpage this alias record describes. |
| `entity_alias` | String | Alias template Yahoo serves the entity's own page under. |
| `subpage_alias` | String | Alias template for the subpage this alias record describes. |
| `game` | String | Game the page is about; null when the page is about something else. |
| `match` | String | Alias template Yahoo serves the match page under for this league. |
| `race` | String | Alias template Yahoo serves the motorsport race page under for this league. |
| `league` | String | League the page is about; null when the page is about something else. |
| `team` | String | Team the page is about; null when the page is about something else. |
| `golf_tournament` | String | Alias template Yahoo serves the golf-tournament page under for this league. |
| `tennis_tournament` | String | Alias template Yahoo serves the tennis-tournament page under for this league. |
| `player` | String | Player the page is about; null when the page is about something else. |
| `hotlist_data_desktop_space_id` | String | Content-space identifier for the desktop hotlist module rendered on the aliased page. |
| `hotlist_data_tablet_space_id` | String | Content-space identifier for the tablet hotlist module rendered on the aliased page. |
| `hotlist_data_mobile_space_id` | String | Content-space identifier for the mobile hotlist module rendered on the aliased page. |
| `entity_list_id_desktop_list_id` | String | Identifier of the curated desktop entity list rendered on the aliased page. |
| `entity_list_id_mobile_list_id` | String | Identifier of the curated mobile entity list rendered on the aliased page. |
| `entity_list_id_tablet_list_id` | String | Identifier of the curated tablet entity list rendered on the aliased page. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_alias-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_alias-example}

```python
yahoo_alias()
```

## yahoo_article_list_card_players

Yahoo shangrila persisted query `articleListCardPlayers` -> one row per `players` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/articleListCardPlayers`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/articleListCardPlayers](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/articleListCardPlayers)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerIds` | `player_ids` |  |  | `Y` | playerIds query parameter. |

### Returns {#yahoo_article_list_card_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Yahoo player id, such as `mlb.p.10215`. |
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `short_display_name` | String | Player's initial and last name, such as `T. O'Neill`. |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `alias_lang` | String | Language/locale tag attached to the entity's Yahoo alias (e.g., "en-US"). |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_domain` | String | Site the Yahoo page belongs to, `https://sports.yahoo.com`. |
| `player_cutout_width` | Int64 | Width in pixels of the player's cutout photo. |
| `player_cutout_image_type` | String | Yahoo's image type of the player's cutout photo. |
| `player_cutout_url` | String | URL of the player's cutout photo. |
| `player_cutout_height` | Int64 | Height in pixels of the player's cutout photo. |
| `player_cutout_player_id` | String | Yahoo player id the cutout photo belongs to. |
| `team_alias_path` | String | Path of the team's Yahoo page. |
| `team_alias_lang` | String | Language of the team's Yahoo page, such as `en-US`. |
| `team_alias_url` | String | Yahoo page URL of the team. |
| `team_alias_domain` | String | Site the team's Yahoo page is on, such as `https://sports.yahoo.com`. |
| `team_display_name` | String | Team's short name, such as `Dallas`. |
| `team_primary_color` | String | Primary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_secondary_color` | String | Secondary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_team_id` | String | Yahoo team id, read from the nested team object. |
| `team_team_logo_white_width` | Int64 | Width in pixels of the team's white logo. |
| `team_team_logo_white_last_updated` | String | When the team's white logo was last updated. |
| `team_team_logo_white_image_type` | String | Yahoo's image type of the team's white logo, `TEAM_LOGO_WHITE`. |
| `team_team_logo_white_url` | String | Image URL of the team's white logo. |
| `team_team_logo_white_height` | Int64 | Height in pixels of the team's white logo. |
| `team_team_logo_white_team_id` | String | Yahoo team id the white logo belongs to. |
| `team_team_logo_width` | Int64 | Width in pixels of the team's standard logo. |
| `team_team_logo_last_updated` | String | When the team's standard logo was last updated. |
| `team_team_logo_image_type` | String | Yahoo's image type of the team's standard logo, `TEAM_LOGO`. |
| `team_team_logo_url` | String | Image URL of the team's standard logo. |
| `team_team_logo_height` | Int64 | Height in pixels of the team's standard logo. |
| `team_team_logo_team_id` | String | Yahoo team id the standard logo belongs to. |
| `team_gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the team's home games. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_article_list_card_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_article_list_card_players-example}

```python
yahoo_article_list_card_players()
```

## yahoo_article_list_card_teams

Yahoo shangrila persisted query `articleListCardTeams` -> one row per `teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/articleListCardTeams`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/articleListCardTeams](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/articleListCardTeams)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamIds` | `team_ids` |  |  | `Y` | teamIds query parameter. |

### Returns {#yahoo_article_list_card_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `nickname` | String | Team's nickname, such as `Eagles`. |
| `primary_color` | String | Team's main color, as a hex code without the `#`. |
| `secondary_color` | String | Team's second color, as a hex code without the `#`. |
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `alias_lang` | String | Language/locale tag attached to the entity's Yahoo alias (e.g., "en-US"). |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_domain` | String | Site the Yahoo page belongs to, `https://sports.yahoo.com`. |
| `team_logo_white_width` | Int64 | Pixel width of the team's white knockout logo image. |
| `team_logo_white_last_updated` | String | Timestamp at which the team's white knockout logo asset was last refreshed. |
| `team_logo_white_image_type` | String | Yahoo's image type of the team's white logo, `TEAM_LOGO_WHITE`. |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |
| `team_logo_white_height` | Int64 | Pixel height of the team's white knockout logo image. |
| `team_logo_white_team_id` | String | Yahoo composite team id the white knockout logo asset belongs to. |
| `team_logo_width` | Int64 | Pixel width of the team's standard logo image. |
| `team_logo_last_updated` | String | Timestamp at which the team's standard logo asset was last refreshed. |
| `team_logo_image_type` | String | Yahoo's image type of the team's standard logo, `TEAM_LOGO`. |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |
| `team_logo_height` | Int64 | Pixel height of the team's standard logo image. |
| `team_logo_team_id` | String | Yahoo composite team id the standard logo asset belongs to. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_article_list_card_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_article_list_card_teams-example}

```python
yahoo_article_list_card_teams()
```

## yahoo_basic_players

Yahoo shangrila persisted query `basicPlayers` -> one row per `players` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/basicPlayers`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/basicPlayers](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/basicPlayers)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `players` | `players` |  |  | `Y` | players query parameter. |

### Returns {#yahoo_basic_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Yahoo player id, such as `mlb.p.10215`. |
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `suggested_headshot_url` | String | URL of the headshot Yahoo suggests for the player. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_basic_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_basic_players-example}

```python
yahoo_basic_players()
```

## yahoo_betting_disclaimer

Yahoo shangrila persisted query `bettingDisclaimer` -> one row per `bettingDisclaimers` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/bettingDisclaimer`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/bettingDisclaimer](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/bettingDisclaimer)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `bettingDisclaimerId` | `betting_disclaimer_id` |  |  | `Y` | bettingDisclaimerId query parameter. |

### Returns {#yahoo_betting_disclaimer-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `disclaimer_id` | String | Identifier of the responsible-gambling disclaimer block to render alongside the odds. |
| `text` | String | Betting disclaimer Yahoo shows beside its odds. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_betting_disclaimer-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_betting_disclaimer-example}

```python
yahoo_betting_disclaimer()
```

## yahoo_combat_event_fights

Yahoo shangrila persisted query `combatEventFights` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/combatEventFights`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/combatEventFights](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/combatEventFights)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `eventGroupId` | `event_group_id` |  |  | `Y` | eventGroupId query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `league` | `league` |  |  | `Y` | league query parameter. |

### Returns {#yahoo_combat_event_fights-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the promotion, such as `UFC`. |
| `full_name` | String | Yahoo's key for the league, such as `combat.l.ufc`. |
| `events` | String | JSON-encoded list of fight cards, each with its Yahoo event id and name. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_combat_event_fights-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_combat_event_fights-example}

```python
yahoo_combat_event_fights()
```

## yahoo_combat_schedule

Yahoo shangrila persisted query `combatSchedule` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/combatSchedule`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/combatSchedule](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/combatSchedule)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `league` | `league` |  |  | `Y` | league query parameter. |

### Returns {#yahoo_combat_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the promotion, such as `UFC`. |
| `full_name` | String | Yahoo's key for the league, such as `combat.l.ufc`. |
| `league_seasons` | String | JSON-encoded list of the seasons for which Yahoo carries data for this league. |
| `events` | String | JSON-encoded list of fight cards, each with its Yahoo event id and name. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_combat_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_combat_schedule-example}

```python
yahoo_combat_schedule()
```

## yahoo_common_pills

Deprecated, removed in 0.4.0. Yahoo shangrila persisted query `common/pills` (response body not captured; shape unknown)

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/common/pills`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/common/pills](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/common/pills)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `addTeamLogos` | `add_team_logos` |  |  | `Y` | addTeamLogos query parameter. |
| `date` | `date` |  |  | `Y` | date query parameter. |
| `teamIds` | `team_ids` |  |  | `Y` | teamIds query parameter. |

### Returns {#yahoo_common_pills-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` (parser: `parse_yahoo_shangrila`); pass `return_as_pandas=True` for a `pandas.DataFrame`.
**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_common_pills-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_common_pills-example}

```python
yahoo_common_pills()
```

## yahoo_consensus_rankings_php

Deprecated, removed in 0.4.0. Yahoo shangrila persisted query `consensus-rankings.php` (response body not captured; shape unknown)

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/consensus-rankings.php`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/consensus-rankings.php](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/consensus-rankings.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  |  | `Y` | sport query parameter. |
| `position` | `position` |  |  | `Y` | position query parameter. |
| `filters` | `filters` |  |  | `Y` | filters query parameter. |
| `experts` | `experts` |  |  | `Y` | experts query parameter. |
| `scoring` | `scoring` |  |  | `Y` | scoring query parameter. |
| `type` | `type` |  |  | `Y` | type query parameter. |

### Returns {#yahoo_consensus_rankings_php-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` (parser: `parse_yahoo_shangrila`); pass `return_as_pandas=True` for a `pandas.DataFrame`.
**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_consensus_rankings_php-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_consensus_rankings_php-example}

```python
yahoo_consensus_rankings_php()
```

## yahoo_draft

Yahoo shangrila persisted query `draft` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/draft`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/draft](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/draft)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#yahoo_draft-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `draft_order` | String | JSON-encoded list of draft picks, each with its round, pick numbers, team id, season and notes. |
| `draft_results` | String | JSON-encoded list of the prospect's draft picks, each with its round, overall pick, team id, grade and comment. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_draft-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_draft-example}

```python
yahoo_draft()
```

## yahoo_draft_prospects

Yahoo shangrila persisted query `draftProspects` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/draftProspects`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/draftProspects](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/draftProspects)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `imageHeight` | `image_height` |  |  | `Y` | imageHeight query parameter. |
| `imageWidth` | `image_width` |  |  | `Y` | imageWidth query parameter. |

### Returns {#yahoo_draft_prospects-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `url` | String | Path of the prospect's Yahoo page, such as `/ncaaf/players/313674/`. |
| `player_id` | String | Yahoo id of the draft prospect, such as `nflprospects.p.26903`. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `height` | Int64 | Player's height in inches. |
| `weight` | Int64 | Player's weight in pounds. |
| `college_name` | String | College the prospect plays for, such as `Georgia`. |
| `player_unique_id` | String | Yahoo player id of the player, such as `ncaaf.p.3743295`. |
| `player_image` | String | Photo of the player; null when Yahoo has none. |
| `player_image_mobile` | String | Photo of the player for small screens; null when Yahoo has none. |
| `draft_ranking` | String | JSON-encoded list of the prospect's draft rankings, overall and at the position. |
| `team_display_name` | String | Short name of the prospect's college team, such as `Georgia`. |
| `team_abbreviation` | String | Abbreviation of the prospect's college team, such as `UGA`. |
| `team_primary_color` | String | Primary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_secondary_color` | String | Secondary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_team_logo_url` | String | Image URL of the team's standard logo. |
| `team_team_logo_white_url` | String | Image URL of the team's white logo. |
| `position_name` | String | Player's position, such as `Defensive Tackle`. |
| `position_abbreviation` | String | Abbreviation of the player's position, such as `DT`. |
| `player_headshot_url` | String | URL of the player's headshot. |
| `player_headshot_mobile_url` | String | URL of the player's headshot for small screens. |
| `player_headshot` | String | Headshot of the player; null when Yahoo has none. |
| `player_headshot_mobile` | String | Headshot of the player for small screens; null when Yahoo has none. |
| `team` | String | Team that drafted the prospect; null before the draft. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_draft_prospects-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_draft_prospects-example}

```python
yahoo_draft_prospects()
```

## yahoo_driver_results

Yahoo shangrila persisted query `driverResults` -> one row per `players` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/driverResults`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/driverResults](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/driverResults)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerId` | `player_id` |  |  | `Y` | playerId query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#yahoo_driver_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `race_id` | String | Yahoo id of the race, such as `motorsports.g.2957`. |
| `race` | String | Alias template Yahoo serves the motorsport race page under for this league. |
| `place` | Int64 | Place the driver finished in. |
| `points` | Int64 | Championship points the driver earned in the race. |
| `race_start_date` | String | Date of the race, with its UTC offset. |
| `race_display_name` | String | Name of the race. |
| `race_alias_url` | String | Yahoo page URL of the race. |
| `race_league_display_abbr` | String | Abbreviation of the racing series, such as `F1`. |
| `race_league_display_short` | String | Short name of the racing series, such as `F1`. |
| `race_league_full_name` | String | Yahoo's key for the racing series, such as `motorsports.l.f1`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_driver_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_driver_results-example}

```python
yahoo_driver_results()
```

## yahoo_driver_splits

Yahoo shangrila persisted query `driverSplits` -> one row per `players` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/driverSplits`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/driverSplits](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/driverSplits)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerId` | `player_id` |  |  | `Y` | playerId query parameter. |

### Returns {#yahoo_driver_splits-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as Yahoo numbers it, such as 2025. |
| `stats` | String | JSON-encoded list of the driver's stats, each with its `statId`, stat type and value. |
| `league_season_season` | Int64 | Season the league is in, as Yahoo numbers it. |
| `league_short_name` | String | Short name of the racing series, such as `F1`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_driver_splits-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_driver_splits-example}

```python
yahoo_driver_splits()
```

## yahoo_featured_game_ids

Yahoo shangrila persisted query `featuredGameIds` -> one row per `featuredGames` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/featuredGameIds`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/featuredGameIds](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/featuredGameIds)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#yahoo_featured_game_ids-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Yahoo game id, such as `nfl.g.20261224021`. |
| `season_phase` | String | Phase of the season the game is in, such as `REGULAR_SEASON` or `POSTSEASON`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_featured_game_ids-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_featured_game_ids-example}

```python
yahoo_featured_game_ids()
```

## yahoo_gametime_game

Yahoo shangrila persisted query `gametimeGame` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/gametimeGame`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/gametimeGame](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/gametimeGame)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |

### Returns {#yahoo_gametime_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Yahoo game id, such as `nfl.g.20261224021`. |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `game_ticket_price_currency_symbol` | String | Currency symbol of the ticket price, such as `$`. |
| `game_ticket_price_price` | String | Ticket price Yahoo shows for the game, such as 17.00. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_gametime_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_gametime_game-example}

```python
yahoo_gametime_game()
```

## yahoo_gametime_team

Yahoo shangrila persisted query `gametimeTeam` -> one row per `teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/gametimeTeam`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/gametimeTeam](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/gametimeTeam)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |

### Returns {#yahoo_gametime_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_gametime_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_gametime_team-example}

```python
yahoo_gametime_team()
```

## yahoo_golf_tournament_seasons

Yahoo shangrila persisted query `golfTournamentSeasons` -> one row per `golfTournaments` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/golfTournamentSeasons`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/golfTournamentSeasons](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/golfTournamentSeasons)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `eventGroupId` | `event_group_id` |  |  | `Y` | eventGroupId query parameter. |

### Returns {#yahoo_golf_tournament_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_group_id` | String | Yahoo event id shared by the editions of one event, such as `golf.e.792`, `ten.e.2041` or `combat.e.2144`. |
| `season` | Int64 | Season of the tour, such as 2027. |
| `association` | String | Governing tour that sanctions the event (e.g., "pga"). |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_golf_tournament_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_golf_tournament_seasons-example}

```python
yahoo_golf_tournament_seasons()
```

## yahoo_golf_tournaments

Yahoo shangrila persisted query `golfTournaments` -> one row per `golfTournaments` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/golfTournaments`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/golfTournaments](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/golfTournaments)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `association` | `association` |  |  | `Y` | association query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `showDefendingChamps` | `show_defending_champs` |  |  | `Y` | showDefendingChamps query parameter. |

### Returns {#yahoo_golf_tournaments-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_group_id` | String | Yahoo event id shared by the editions of one event, such as `golf.e.792`, `ten.e.2041` or `combat.e.2144`. |
| `name` | String | Name of the golf event. |
| `display_name` | String | Display name of the golf event; null where `name` holds it. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `end_date` | String | Date it ends, with its UTC offset, such as `2026-11-29-08:00`. |
| `status` | String | Status, such as `PREGAME` or `FINAL`. |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `player_tournament_stats` | String | JSON-encoded per-player statistics recorded at the golf tournament. |
| `purse` | String | Total prize money on offer at the tournament, in US dollars. |
| `major` | Boolean | Flag indicating that the golf tournament is one of the sport's majors. |
| `par` | Int64 | Total par of the event's rounds, such as 288 for four rounds of par 72; 0 before Yahoo sets it. |
| `yardage` | Int64 | Total yardage of the event's rounds, such as 27640 for four rounds of 6910; 0 before Yahoo sets it. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `venue_display_name` | String | Name of the venue hosting the event. |
| `venue_country` | String | Country the venue is located in. |
| `venue_city` | String | City of the venue. |
| `venue_state` | String | State of the venue; null when Yahoo has none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_golf_tournaments-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_golf_tournaments-example}

```python
yahoo_golf_tournaments()
```

## yahoo_golf_tournaments_basic

Yahoo shangrila persisted query `golfTournamentsBasic` -> one row per `golfTournaments` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/golfTournamentsBasic`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/golfTournamentsBasic](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/golfTournamentsBasic)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `eventGroupId` | `event_group_id` |  |  | `Y` | eventGroupId query parameter. |
| `association` | `association` |  |  | `Y` | association query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#yahoo_golf_tournaments_basic-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_group_id` | String | Yahoo event id shared by the editions of one event, such as `golf.e.792`, `ten.e.2041` or `combat.e.2144`. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `end_date` | String | Date it ends, with its UTC offset, such as `2026-11-29-08:00`. |
| `season` | Int64 | Season the event counts for; an event played in November 2026 can belong to season 2027. |
| `clubs` | String | JSON-encoded list of the golf clubs hosting the tournament. |
| `courses` | String | JSON-encoded list of the courses in play at the tournament, with their par and yardage. |
| `name` | String | Name of the golf event. |
| `status` | String | Status, such as `PREGAME` or `FINAL`. |
| `association` | String | Governing tour that sanctions the event (e.g., "pga"). |
| `purse` | String | Total prize money on offer at the tournament, in US dollars. |
| `scoring_system` | String | Scoring system of the golf event, such as `STROKE`. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `league_short_name` | String | Short name of the tour, such as `EURO`. |
| `league_full_name` | String | Yahoo's key for the league, such as `mlb`, `golf.l.euro` or `motorsports.l.f1`. |
| `league_alias_path` | String | Path of the league's Yahoo page. |
| `league_alias` | String | JSON-encoded Yahoo alias object for the league, carrying its site URL and path. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_golf_tournaments_basic-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_golf_tournaments_basic-example}

```python
yahoo_golf_tournaments_basic()
```

## yahoo_module_game

Yahoo shangrila persisted query `moduleGame` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/moduleGame`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/moduleGame](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/moduleGame)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |
| `imageHeight` | `image_height` |  |  | `Y` | imageHeight query parameter. |
| `imageWidth` | `image_width` |  |  | `Y` | imageWidth query parameter. |

### Returns {#yahoo_module_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Yahoo game id, such as `nfl.g.20261224021`. |
| `display_name` | String | Name of the game, such as `Baltimore @ Texas`. |
| `season` | Int64 | Season as Yahoo numbers it, such as 2025. |
| `away_team_id` | String | Yahoo team id of the away team, such as `mlb.t.1`. |
| `home_team_id` | String | Yahoo team id of the home team, such as `mlb.t.1`. |
| `away_score` | Int64 | Away team's score. |
| `home_score` | Int64 | Home team's score. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `if_necessary` | Boolean | True for a playoff game that is played only if the series needs it. |
| `status` | String | Status, such as `PREGAME` or `FINAL`. |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `season_phase` | String | Phase of the season the game is in, such as `REGULAR_SEASON` or `POSTSEASON`. |
| `time_left` | String | Time left in the period in progress; null once the game is final. |
| `tournament_id` | String | Yahoo's number for the tournament the game belongs to; null outside a tournament. |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `game_ticket_price` | String | Lowest available ticket price for the game from the Gametime affiliate feed, in US dollars. |
| `playoff_series` | String | JSON-encoded playoff-series node the game belongs to. |
| `winning_team_id` | String | Composite Yahoo team id of the side that won the game (e.g., "ncaaf.t.29"). |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `news_break` | String | Breaking-news item attached to the game; null when there is none. |
| `brief` | String | Short editorial blurb summarizing the game's state or result. |
| `event_extended_display_name` | String | Long-form event title used for marquee games, such as a bowl or rivalry name. |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `tv_coverage` | String | Network carrying the game, as a short broadcast abbreviation (e.g., "CBS", "ESPN"). |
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
| `league_name` | String | Full name of the league, such as `National Football League`. |
| `league_full_name` | String | Yahoo's key for the league, such as `mlb`, `golf.l.euro` or `motorsports.l.f1`. |
| `league_display_abbr` | String | Compact league abbreviation used in dense UI alongside the game. |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_short_name` | String | Short name of the league, such as `NFL`. |
| `league_sport_name` | String | Sport the league plays, such as `Baseball`. |
| `league_alias_url` | String | Yahoo page URL of the league. |
| `league_alias_subpages` | String | JSON-encoded list of the pages under the league's Yahoo page, each with a `url` and a `type`. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `away_team_record_display_name` | String | Win-loss record Yahoo shows for the away team with this game, such as `36-47`. |
| `away_team_full_name` | String | Away team's full name, such as `Baltimore Orioles`. |
| `away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"). |
| `away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_display_name` | String | Short name of the away team, such as `Chi Cubs`. |
| `away_team_abbreviation` | String | Away team's abbreviation, such as `BAL`. |
| `away_team_location` | String | City or place the away team is named for, such as `Baltimore`. |
| `away_team_gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the away team's games. |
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
| `away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season. |
| `home_team_record_display_name` | String | Win-loss record Yahoo shows for the home team with this game, such as `36-47`. |
| `home_team_full_name` | String | Home team's full name, such as `Baltimore Orioles`. |
| `home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"). |
| `home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_display_name` | String | Short name of the home team, such as `Chi Cubs`. |
| `home_team_abbreviation` | String | Home team's abbreviation, such as `BAL`. |
| `home_team_location` | String | City or place the home team is named for, such as `Baltimore`. |
| `home_team_gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the home team's games. |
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
| `home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season. |
| `game_odds_summary_favorite_id` | String | Yahoo composite team id of the pregame betting favorite. |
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
| `current_period_period` | Int64 | Ordinal number of the period currently in progress within the game. |
| `current_period_inning_stage` | String | Stage of the inning: `TOP`, `BOTTOM` or `END`. |
| `home_starting_pitcher_batting_side` | String | Side the home team's starting pitcher bats from, such as `LEFT`. |
| `home_starting_pitcher_display_name` | String | Full name of the home team's starting pitcher. |
| `home_starting_pitcher_team_id` | String | Yahoo team id of the home team's starting pitcher's team, such as `mlb.t.16`. |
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
| `away_starting_pitcher_display_name` | String | Full name of the away team's starting pitcher. |
| `away_starting_pitcher_team_id` | String | Yahoo team id of the away team's starting pitcher's team, such as `mlb.t.16`. |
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
| `winning_pitcher_display_name` | String | Full name of the winning pitcher. |
| `winning_pitcher_team_id` | String | Yahoo team id of the winning pitcher's team, such as `mlb.t.16`. |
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
| `losing_pitcher_display_name` | String | Full name of the losing pitcher. |
| `losing_pitcher_team_id` | String | Yahoo team id of the losing pitcher's team, such as `mlb.t.16`. |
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

### Raises {#yahoo_module_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_module_game-example}

```python
yahoo_module_game()
```
