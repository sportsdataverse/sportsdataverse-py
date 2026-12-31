---
title: "Fox Sports — Fox Sports API (api.foxsports.com) — Event"
sidebar_label: "Event"
sidebar_position: 1
description: "Fox Sports — Fox Sports API (api.foxsports.com) — Event — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Fox Sports — Fox Sports API (api.foxsports.com) — Event

**See also** (this API family):

- [Fox Sports](https://www.foxsports.com/) — the public site this API renders
- [sdv-swagger Fox Sports OpenAPI](https://github.com/sportsdataverse/sdv-swagger) — the endpoint spec these wrappers were cleaned from

## fox_api_event_data

GET /bifrost/v1/{sport}/event/{event_id}/data -- Fox Sports API event data.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/event/{event_id}/data`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/event/11195/data?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/event/11195/data?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `event_id` | `event_id` |  | `Y` |  | Numeric Fox game (event) id, e.g. ``11195``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_event_data-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `columns` | String | JSON-style list of the row's display cells, each with its `text`, `index` position and `emphasized` flag, starting with the abbreviated player name. |
| `entity_link_alternate_image_url` | String | URL of the alternate headshot image for the linked player, hosted by Fox Sports. |
| `entity_link_analytics_name` | String | Lowercase, hyphenated name of the linked player used for analytics, such as `cj-henderson`. |
| `entity_link_analytics_sport` | String | Lowercase league code for the linked player used for analytics, such as `nfl`. |
| `entity_link_color` | String | Color of the linked team or player, as four comma-separated numbers: an apparent alpha of 1, then red, green and blue from 0 to 255 (e.g., "1, 8, 31, 87"). |
| `entity_link_content_type` | String | Kind of Fox Sports content the row links to, such as `athlete`. |
| `entity_link_content_uri` | String | Fox Sports content path for the linked player, made up of sport, league and athlete id, such as `football/nfl/athletes/21475`. |
| `entity_link_image_alt_text` | String | Alternative text for the linked player's headshot, giving the player's full name. |
| `entity_link_image_type` | String | Type of image supplied for the linked player, such as `image-headshot`. |
| `entity_link_image_url` | String | URL of the linked player's headshot image, hosted by Fox Sports. |
| `entity_link_layout_path` | String | Relative Fox Sports path, with query parameters, for the page layout used by the linked player's league. |
| `entity_link_layout_tokens_content_uri` | String | Fox Sports content path for the linked player, supplied as a token for the page layout, such as `football/nfl/athletes/21475`. |
| `entity_link_layout_tokens_id` | String | Fox Sports athlete id of the linked player, supplied as a token for the page layout. |
| `entity_link_title` | String | Full name of the linked player in capital letters, used as the link title. |
| `entity_link_type` | String | Type of link attached to the row, such as `playermodal`. |
| `entity_link_web_url` | String | Relative Fox Sports web path to the linked player's page, such as `/nfl/cj-henderson-player`. |
| `is_cutoff` | Boolean |  |
| `is_faded` | Boolean |  |
| `selected` | Boolean |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_event_data-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_event_data-example}

```python
fox_api_event_data(sport='nfl', event_id='11195')
```

## fox_api_event_matchup

GET /bifrost/v1/{sport}/event/{event_id}/matchup -- Fox Sports API event matchup.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/event/{event_id}/matchup`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/event/11195/matchup?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/event/11195/matchup?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `event_id` | `event_id` |  | `Y` |  | Numeric Fox game (event) id, e.g. ``11195``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_event_matchup-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `entity_image_alt_text` | String | Alternative text for the player's headshot, giving the player's full name. |
| `entity_image_alt_url` | String | Alternate URL for the headshot of the player featured in the note. |
| `entity_image_type` | String | Kind of image supplied for the player, such as image-headshot. |
| `entity_image_url` | String | URL of the headshot of the player featured in the note. |
| `entity_link_alternate_image_url` | String | Alternate URL for the headshot attached to the player's link. |
| `entity_link_analytics_name` | String | Player's name as a lowercase hyphenated slug in the link's analytics fields, such as drake-london. |
| `entity_link_analytics_sport` | String | Lowercase league code in the link's analytics fields, such as nfl. |
| `entity_link_color` | String | Color attached to the player's link, as comma-separated alpha, red, green and blue values, such as 1, 240, 31, 65. |
| `entity_link_content_type` | String | Kind of content the link points to, such as athlete. |
| `entity_link_content_uri` | String | Fox Sports content path for the player, made of sport, league and player id, such as football/nfl/athletes/22760. |
| `entity_link_image_alt_text` | String | Alternative text for the headshot attached to the player's link, giving the player's full name. |
| `entity_link_image_type` | String | Kind of image attached to the player's link, such as image-headshot. |
| `entity_link_image_url` | String | URL of the headshot attached to the player's link. |
| `entity_link_layout_path` | String | Relative Fox Sports path, with query parameters, for the page layout used by the player's link. |
| `entity_link_layout_tokens_content_uri` | String | Fox Sports content path for the player, supplied as a token for the link's page layout, such as football/nfl/athletes/22760. |
| `entity_link_layout_tokens_id` | String | Player id issued by Fox Sports, supplied as a token for the link's page layout. |
| `entity_link_title` | String | Title of the player's link, giving the player's full name in capitals, such as DRAKE LONDON. |
| `entity_link_type` | String | Fox Sports type label for the player's link, such as entity. |
| `entity_link_web_url` | String | Relative URL of the player's page on the Fox Sports website, such as /nfl/drake-london-player. |
| `text` | String | Text of the note on the player's statistical milestone, such as a season high, a career high or a move up a team's all-time list. |
| `title` | String | Heading for the type of player note given in `text`, such as STAT HIGH for a season or career high. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_event_matchup-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_event_matchup-example}

```python
fox_api_event_matchup(sport='nfl', event_id='11195')
```

## fox_api_event_odds

GET /bifrost/v1/{sport}/event/{event_id}/odds -- Fox Sports API event odds.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/event/{event_id}/odds`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/event/11195/odds?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/event/11195/odds?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `event_id` | `event_id` |  | `Y` |  | Numeric Fox game (event) id, e.g. ``11195``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_event_odds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `odds1` | String | American moneyline odds, with a plus or minus sign, on the team named in `text1` at the time in `timestamp`. |
| `odds2` | String | American moneyline odds, with a plus or minus sign, on the team named in `text2` at the time in `timestamp`. |
| `point` | Int64 | Win probability of the team in `text1` minus 50, in percentage points, so positive values favor that team and negative values favor the team in `text2`. |
| `text` | String | Both teams' abbreviations with their win probabilities as whole percentages, such as ATL 25% GB 75%. |
| `text1` | String | Abbreviation and win probability, as a whole percentage, of the first team listed, such as ATL 25%. |
| `text2` | String | Abbreviation and win probability, as a whole percentage, of the second team listed, such as GB 75%. |
| `timestamp` | String | Date and time of the odds reading, in ISO 8601 format with a UTC offset, such as 2026-06-28T00:00:36+00:00. |
| `annotation_color` | String | Color of the annotation attached to the odds reading, as four comma-separated numbers, null when the reading has no annotation. |
| `annotation_text` | String | Label of the annotation attached to the odds reading, such as CLOSING ODDS, null when the reading has no annotation. |
| `annotation_type` | String | Kind of annotation attached to the odds reading, such as pin, null when the reading has no annotation. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_event_odds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_event_odds-example}

```python
fox_api_event_odds(sport='nfl', event_id='11195')
```

## fox_api_event_recap

GET /bifrost/v1/{sport}/event/{event_id}/recap -- Fox Sports API event recap.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/event/{event_id}/recap`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/event/11195/recap?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/event/11195/recap?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `event_id` | `event_id` |  | `Y` |  | Numeric Fox game (event) id, e.g. ``11195``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_event_recap-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `entity_image_alt_text` | String | Alternative text for the image of the player the recap note is about, given as the player's full name. |
| `entity_image_alt_url` | String | Alternate URL for the headshot image of the player the recap note is about. |
| `entity_image_type` | String | Type of image supplied for the player, such as image-headshot. |
| `entity_image_url` | String | URL of the headshot image of the player the recap note is about. |
| `entity_link_alternate_image_url` | String | Alternate URL for the headshot image attached to the player's link. |
| `entity_link_analytics_name` | String | Lowercase, hyphenated player name carried in the link's analytics fields, such as drake-london. |
| `entity_link_analytics_sport` | String | Lowercase league code carried in the link's analytics fields, such as nfl. |
| `entity_link_color` | String | Color attached to the player's link, written as four comma-separated numbers, such as 1, 240, 31, 65. |
| `entity_link_content_type` | String | Kind of content the link points to, such as athlete for a player. |
| `entity_link_content_uri` | String | Fox Sports content path for the linked player, made up of sport, league and athlete id, such as football/nfl/athletes/22760. |
| `entity_link_image_alt_text` | String | Alternative text for the image attached to the player's link, given as the player's full name. |
| `entity_link_image_type` | String | Type of image attached to the player's link, such as image-headshot. |
| `entity_link_image_url` | String | URL of the headshot image attached to the player's link. |
| `entity_link_layout_path` | String | Relative Fox Sports path, with query parameters, for the page layout used by the linked player's page. |
| `entity_link_layout_tokens_content_uri` | String | Fox Sports content path for the linked player, supplied as a token for the page layout, such as football/nfl/athletes/22760. |
| `entity_link_layout_tokens_id` | String | Fox Sports athlete id of the linked player, supplied as a token for the page layout. |
| `entity_link_title` | String | Title of the player's link, given as the player's full name in capitals. |
| `entity_link_type` | String | Type of link attached to the recap note, such as entity. |
| `entity_link_web_url` | String | Relative URL of the linked player's page on the Fox Sports website, such as /nfl/drake-london-player. |
| `text` | String | Text of the recap note, describing a player's statistical milestone such as a season high, career high or move up a team's all-time list. |
| `title` | String | Heading for the kind of recap note given in `text`, such as STAT HIGH or MILESTONE. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_event_recap-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_event_recap-example}

```python
fox_api_event_recap(sport='nfl', event_id='11195')
```

## fox_api_event_standings

GET /bifrost/v1/{sport}/event/{event_id}/standings -- Fox Sports API event standings.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/event/{event_id}/standings`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/event/11195/standings?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/event/11195/standings?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `event_id` | `event_id` |  | `Y` |  | Numeric Fox game (event) id, e.g. ``11195``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_event_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `section` | String | Name of the standings grouping the row was listed under, such as a division, conference or preseason view. |
| `nfc_north` | String | Team's place in the NFC North standings, with 1 as first; null for teams listed under another division. |
| `v1` | String | Team nickname, such as Vikings. |
| `w_l_t` | String | Team's win-loss-tie record as hyphen-separated text with wins first, such as 3-1, where only wins and losses are given. |
| `div` | String | Team's record in games against division opponents, written as wins-losses, such as 2-0. |
| `strk` | String | Team's current streak, written as W for wins or L for losses followed by the number of straight games, such as W4. |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `nfc_south` | String | Team's place in the NFC South standings, with 1 as first; null for teams listed under another division. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_event_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_event_standings-example}

```python
fox_api_event_standings(sport='nfl', event_id='11195')
```
