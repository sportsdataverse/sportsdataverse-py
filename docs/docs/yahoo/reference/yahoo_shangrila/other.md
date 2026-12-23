---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Other: oly_medal–polymarket_game"
sidebar_label: "Other: oly_medal–polymarket_game"
sidebar_position: 8
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Other: oly_medal–polymarket_game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Other: oly_medal–polymarket_game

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
| `display_name` | String |  |
| `short_display_name` | String |  |
| `start_date` | String |  |
| `end_date` | String |  |
| `season` | Int64 |  |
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
| `season` | Int64 |  |
| `display_name` | String |  |
| `type` | String |  |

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
| `page_type` | String |  |
| `league_short_name` | String |  |
| `league_display_name` | String | Display name of the league as rendered on the aliased page. |
| `entity_type` | String | Kind of entity the alias record points at (e.g., "team", "player", "league"). |
| `subpage_translation` | String | Localized display label for the subpage this alias record describes. |
| `entity_alias` | String | Alias template Yahoo serves the entity's own page under. |
| `subpage_alias` | String | Alias template for the subpage this alias record describes. |
| `game` | String |  |
| `match` | String | Alias template Yahoo serves the match page under for this league. |
| `race` | String | Alias template Yahoo serves the motorsport race page under for this league. |
| `league` | String |  |
| `team` | String |  |
| `golf_tournament` | String | Alias template Yahoo serves the golf-tournament page under for this league. |
| `tennis_tournament` | String | Alias template Yahoo serves the tennis-tournament page under for this league. |
| `player` | String |  |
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
| `player_id` | String |  |
| `display_name` | String |  |
| `short_display_name` | String |  |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `alias_lang` | String | Language/locale tag attached to the entity's Yahoo alias (e.g., "en-US"). |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_domain` | String | Host the entity's Yahoo alias resolves against (e.g., "sports.yahoo.com"). |
| `player_cutout_width` | Int64 |  |
| `player_cutout_image_type` | String |  |
| `player_cutout_url` | String |  |
| `player_cutout_height` | Int64 |  |
| `player_cutout_player_id` | String |  |
| `team_alias_path` | String |  |
| `team_alias_lang` | String |  |
| `team_alias_url` | String |  |
| `team_alias_domain` | String |  |
| `team_display_name` | String |  |
| `team_primary_color` | String | Primary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_secondary_color` | String | Secondary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_team_id` | String |  |
| `team_team_logo_white_width` | Int64 |  |
| `team_team_logo_white_last_updated` | String |  |
| `team_team_logo_white_image_type` | String |  |
| `team_team_logo_white_url` | String |  |
| `team_team_logo_white_height` | Int64 |  |
| `team_team_logo_white_team_id` | String |  |
| `team_team_logo_width` | Int64 |  |
| `team_team_logo_last_updated` | String |  |
| `team_team_logo_image_type` | String |  |
| `team_team_logo_url` | String |  |
| `team_team_logo_height` | Int64 |  |
| `team_team_logo_team_id` | String |  |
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
| `display_name` | String |  |
| `nickname` | String |  |
| `primary_color` | String |  |
| `secondary_color` | String |  |
| `team_id` | String |  |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `alias_lang` | String | Language/locale tag attached to the entity's Yahoo alias (e.g., "en-US"). |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_domain` | String | Host the entity's Yahoo alias resolves against (e.g., "sports.yahoo.com"). |
| `team_logo_white_width` | Int64 | Pixel width of the team's white knockout logo image. |
| `team_logo_white_last_updated` | String | Timestamp at which the team's white knockout logo asset was last refreshed. |
| `team_logo_white_image_type` | String | File format of the team's white knockout logo asset (e.g., "png"). |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |
| `team_logo_white_height` | Int64 | Pixel height of the team's white knockout logo image. |
| `team_logo_white_team_id` | String | Yahoo composite team id the white knockout logo asset belongs to. |
| `team_logo_width` | Int64 | Pixel width of the team's standard logo image. |
| `team_logo_last_updated` | String | Timestamp at which the team's standard logo asset was last refreshed. |
| `team_logo_image_type` | String | File format of the team's standard logo asset (e.g., "png"). |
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
| `player_id` | String |  |
| `display_name` | String |  |
| `suggested_headshot_url` | String |  |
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
| `text` | String |  |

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
| `short_name` | String |  |
| `full_name` | String |  |
| `events` | String |  |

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
| `short_name` | String |  |
| `full_name` | String |  |
| `league_seasons` | String | JSON-encoded list of the seasons for which Yahoo carries data for this league. |
| `events` | String |  |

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

Yahoo shangrila persisted query `common/pills` (response body not captured; shape unknown)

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

Yahoo shangrila persisted query `consensus-rankings.php` (response body not captured; shape unknown)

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
| `draft_order` | String | JSON-encoded object mapping each Sleeper user id to that user's draft slot number. |
| `draft_results` | String |  |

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
| `url` | String |  |
| `player_id` | String |  |
| `first_name` | String |  |
| `last_name` | String |  |
| `height` | Int64 |  |
| `weight` | Int64 |  |
| `college_name` | String |  |
| `player_unique_id` | String |  |
| `player_image` | String |  |
| `player_image_mobile` | String |  |
| `draft_ranking` | String |  |
| `team_display_name` | String |  |
| `team_abbreviation` | String |  |
| `team_primary_color` | String | Primary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_secondary_color` | String | Secondary brand color of the entity's team, as a hex RGB string without the leading hash. |
| `team_team_logo_url` | String |  |
| `team_team_logo_white_url` | String |  |
| `position_name` | String |  |
| `position_abbreviation` | String |  |
| `player_headshot_url` | String |  |
| `player_headshot_mobile_url` | String |  |
| `player_headshot` | String |  |
| `player_headshot_mobile` | String |  |
| `team` | String |  |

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
| `race_id` | String |  |
| `race` | String | Alias template Yahoo serves the motorsport race page under for this league. |
| `place` | Int64 |  |
| `points` | Int64 |  |
| `race_start_date` | String |  |
| `race_display_name` | String |  |
| `race_alias_url` | String |  |
| `race_league_display_abbr` | String |  |
| `race_league_display_short` | String |  |
| `race_league_full_name` | String |  |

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
| `season` | Int64 |  |
| `stats` | String |  |
| `league_season_season` | Int64 |  |
| `league_short_name` | String |  |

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
| `game_id` | String |  |
| `season_phase` | String | Phase of the season the game falls in (e.g., "season.phase.season"). |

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
| `game_id` | String |  |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `game_ticket_price_currency_symbol` | String |  |
| `game_ticket_price_price` | String |  |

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
| `team_id` | String |  |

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
| `event_group_id` | String | Yahoo identifier that groups the rounds or legs making up a single tournament. |
| `season` | Int64 |  |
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
| `event_group_id` | String | Yahoo identifier that groups the rounds or legs making up a single tournament. |
| `name` | String |  |
| `display_name` | String |  |
| `start_time` | String |  |
| `start_date` | String |  |
| `end_date` | String |  |
| `status` | String |  |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `player_tournament_stats` | String | JSON-encoded per-player statistics recorded at the golf tournament. |
| `purse` | String | Total prize money on offer at the tournament, in US dollars. |
| `major` | Boolean | Flag indicating that the golf tournament is one of the sport's majors. |
| `par` | Int64 | Par of the golf course in play for the tournament. |
| `yardage` | Int64 | Total yardage of the golf course in play for the tournament. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `venue_display_name` | String | Name of the venue hosting the event. |
| `venue_country` | String | Country the venue is located in. |
| `venue_city` | String |  |
| `venue_state` | String |  |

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
| `event_group_id` | String | Yahoo identifier that groups the rounds or legs making up a single tournament. |
| `start_time` | String |  |
| `start_date` | String |  |
| `end_date` | String |  |
| `season` | Int64 |  |
| `clubs` | String | JSON-encoded list of the golf clubs hosting the tournament. |
| `courses` | String | JSON-encoded list of the courses in play at the tournament, with their par and yardage. |
| `name` | String |  |
| `status` | String |  |
| `association` | String | Governing tour that sanctions the event (e.g., "pga"). |
| `purse` | String | Total prize money on offer at the tournament, in US dollars. |
| `scoring_system` | String |  |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `league_short_name` | String |  |
| `league_full_name` | String | Full league name (e.g., "NCAA Football"). |
| `league_alias_path` | String |  |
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
| `game_id` | String |  |
| `display_name` | String |  |
| `season` | Int64 |  |
| `away_team_id` | String |  |
| `home_team_id` | String |  |
| `away_score` | Int64 |  |
| `home_score` | Int64 |  |
| `start_time` | String |  |
| `start_date` | String |  |
| `if_necessary` | Boolean |  |
| `status` | String |  |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `season_phase` | String | Phase of the season the game falls in (e.g., "season.phase.season"). |
| `time_left` | String |  |
| `tournament_id` | String |  |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `game_ticket_price` | String | Lowest available ticket price for the game from the Gametime affiliate feed, in US dollars. |
| `playoff_series` | String | JSON-encoded playoff-series node the game belongs to. |
| `winning_team_id` | String | Composite Yahoo team id of the side that won the game (e.g., "ncaaf.t.29"). |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `news_break` | String |  |
| `brief` | String | Short editorial blurb summarizing the game's state or result. |
| `event_extended_display_name` | String | Long-form event title used for marquee games, such as a bowl or rivalry name. |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `tv_coverage` | String | Network carrying the game, as a short broadcast abbreviation (e.g., "CBS", "ESPN"). |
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
| `league_name` | String |  |
| `league_full_name` | String | Full league name (e.g., "NCAA Football"). |
| `league_display_abbr` | String | Compact league abbreviation used in dense UI alongside the game. |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_short_name` | String |  |
| `league_sport_name` | String |  |
| `league_alias_url` | String |  |
| `league_alias_subpages` | String |  |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `away_team_record_display_name` | String |  |
| `away_team_full_name` | String |  |
| `away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"). |
| `away_team_primary_color` | String | Primary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_secondary_color` | String | Secondary brand color of the away team, as a hex RGB string without the leading hash. |
| `away_team_display_name` | String |  |
| `away_team_abbreviation` | String |  |
| `away_team_location` | String |  |
| `away_team_gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the away team's games. |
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
| `away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season. |
| `home_team_record_display_name` | String |  |
| `home_team_full_name` | String |  |
| `home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"). |
| `home_team_primary_color` | String | Primary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_secondary_color` | String | Secondary brand color of the home team, as a hex RGB string without the leading hash. |
| `home_team_display_name` | String |  |
| `home_team_abbreviation` | String |  |
| `home_team_location` | String |  |
| `home_team_gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the home team's games. |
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
| `home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season. |
| `game_odds_summary_favorite_id` | String | Yahoo composite team id of the pregame betting favorite. |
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
| `current_period_period` | Int64 | Ordinal number of the period currently in progress within the game. |
| `current_period_inning_stage` | String |  |
| `home_starting_pitcher_batting_side` | String |  |
| `home_starting_pitcher_display_name` | String |  |
| `home_starting_pitcher_team_id` | String |  |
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
| `away_starting_pitcher_display_name` | String |  |
| `away_starting_pitcher_team_id` | String |  |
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
| `winning_pitcher_display_name` | String |  |
| `winning_pitcher_team_id` | String |  |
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
| `losing_pitcher_display_name` | String |  |
| `losing_pitcher_team_id` | String |  |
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

## yahoo_motorsport_standings

Yahoo shangrila persisted query `motorsportStandings` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/motorsportStandings`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/motorsportStandings](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/motorsportStandings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#yahoo_motorsport_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `name` | String |  |
| `full_name` | String |  |
| `current_league_season` | String | Yahoo league-season identifier for the season currently in progress. |
| `league_seasons` | String | JSON-encoded list of the seasons for which Yahoo carries data for this league. |
| `driver_season_stats` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_motorsport_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_motorsport_standings-example}

```python
yahoo_motorsport_standings()
```

## yahoo_nascar_drivers

Yahoo shangrila persisted query `nascarDrivers` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/nascarDrivers`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/nascarDrivers](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/nascarDrivers)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |

### Returns {#yahoo_nascar_drivers-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String |  |
| `players` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_nascar_drivers-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_nascar_drivers-example}

```python
yahoo_nascar_drivers()
```

## yahoo_nav_dropdown_tray

Yahoo shangrila persisted query `navDropdownTray` -> tables: nfl, nhl, nba, mlb, wnba, ncaab, ncaaf, ncaaw, sportsbook_legal_states

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/navDropdownTray`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/navDropdownTray](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/navDropdownTray)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `getSoccerData` | `get_soccer_data` |  |  | `Y` | getSoccerData query parameter. |
| `soccerLeagueIds` | `soccer_league_ids` |  |  | `Y` | soccerLeagueIds query parameter. |
| `soccerTeamIds` | `soccer_team_ids` |  |  | `Y` | soccerTeamIds query parameter. |

### Returns {#yahoo_nav_dropdown_tray-returns}

**`return_parsed=True`** (default) — A dict of polars/pandas DataFrames keyed by the payload's `data` collections (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**nfl**

| col_name | type | description |
|---|---|---|
| `short_name` | String |  |
| `teams` | String |  |

**nhl**

| col_name | type | description |
|---|---|---|
| `short_name` | String |  |
| `teams` | String |  |

**nba**

| col_name | type | description |
|---|---|---|
| `short_name` | String |  |
| `teams` | String |  |

**mlb**

| col_name | type | description |
|---|---|---|
| `short_name` | String |  |
| `teams` | String |  |

**wnba**

| col_name | type | description |
|---|---|---|
| `short_name` | String |  |
| `teams` | String |  |

**ncaab**

| col_name | type | description |
|---|---|---|
| `poll_name` | String |  |
| `rank` | Int64 |  |
| `team_id` | String |  |
| `team_team_id` | String |  |
| `team_display_name` | String |  |
| `team_alias_url` | String |  |
| `team_team_logo_url` | String |  |
| `team_team_logo_white_url` | String |  |
| `team_team_standings_team_record_display_name` | String |  |

**ncaaf**

| col_name | type | description |
|---|---|---|
| `poll_name` | String |  |
| `rank` | Int64 |  |
| `team_id` | String |  |
| `team_team_id` | String |  |
| `team_display_name` | String |  |
| `team_alias_url` | String |  |
| `team_team_logo_url` | String |  |
| `team_team_logo_white_url` | String |  |
| `team_division_division_id` | String |  |
| `team_division_name` | String |  |
| `team_conference_conference_id` | String |  |
| `team_conference_name` | String |  |
| `team_team_standings_team_record_display_name` | String |  |

**ncaaw**

| col_name | type | description |
|---|---|---|
| `poll_name` | String |  |
| `rank` | Int64 |  |
| `team_id` | String |  |
| `team_team_id` | String |  |
| `team_display_name` | String |  |
| `team_alias_url` | String |  |
| `team_team_logo_url` | String |  |
| `team_team_logo_white_url` | String |  |
| `team_team_standings_team_record_display_name` | String |  |

**sportsbook_legal_states**

| col_name | type | description |
|---|---|---|
| `value` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_nav_dropdown_tray-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_nav_dropdown_tray-example}

```python
yahoo_nav_dropdown_tray()
```

## yahoo_pick_distribution

Yahoo shangrila persisted query `pickDistribution` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/pickDistribution`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/pickDistribution](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/pickDistribution)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `count` | `count` |  |  | `Y` | count query parameter. |

### Returns {#yahoo_pick_distribution-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `ncaaf_games` | String | JSON-encoded list of NCAAF game nodes carrying the pick or odds distribution for the slate. |
| `conferences` | String | JSON-encoded list of the league's conference nodes, each carrying an id, a name and its member teams. |
| `nfl_games` | String |  |
| `nba_games` | String |  |
| `ncaab_games` | String |  |
| `mlb_games` | String |  |
| `nhl_games` | String |  |
| `wnba_games` | String |  |
| `soccer_games` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_pick_distribution-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_pick_distribution-example}

```python
yahoo_pick_distribution()
```

## yahoo_playoff_bracket

Yahoo shangrila persisted query `playoffBracket` -> one row per `leagues.bracketSlots` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffBracket`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffBracket](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffBracket)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `tournament` | `tournament` |  |  | `Y` | tournament query parameter. |
| `type` | `type` |  |  | `Y` | type query parameter. |
| `playoffRounds` | `playoff_rounds` |  |  | `Y` | playoffRounds query parameter. |

### Returns {#yahoo_playoff_bracket-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String |  |
| `location` | String |  |
| `display_order` | Int64 | Position of the bracket slot within its round, controlling top-to-bottom rendering. |
| `season` | Int64 |  |
| `max_games` | Int64 | Maximum number of games the playoff series can run to. |
| `winner_bracket_slot_id` | String | Identifier of the bracket slot the winner of this slot advances into. |
| `playoff_series` | String | JSON-encoded playoff-series node the game belongs to. |
| `predictive_playoff_matchup` | String |  |
| `conference_name` | String |  |
| `playoff_round_round_number` | Int64 |  |
| `playoff_round_display_name` | String |  |
| `conference` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playoff_bracket-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playoff_bracket-example}

```python
yahoo_playoff_bracket()
```

## yahoo_playoff_series_game

Yahoo shangrila persisted query `playoffSeriesGame` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffSeriesGame`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffSeriesGame](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffSeriesGame)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |

### Returns {#yahoo_playoff_series_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String |  |
| `playoff_series_series_scores` | String |  |
| `playoff_series_series_scores_short` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playoff_series_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playoff_series_game-example}

```python
yahoo_playoff_series_game()
```

## yahoo_polymarket_game

Yahoo shangrila persisted query `polymarketGame` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/polymarketGame`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/polymarketGame](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/polymarketGame)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |

### Returns {#yahoo_polymarket_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String |  |
| `polymarket_url` | String | Polymarket prediction-market URL for wagering on the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_polymarket_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_polymarket_game-example}

```python
yahoo_polymarket_game()
```
