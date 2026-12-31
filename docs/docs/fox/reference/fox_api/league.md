---
title: "Fox Sports — Fox Sports API (api.foxsports.com) — League"
sidebar_label: "League"
sidebar_position: 2
description: "Fox Sports — Fox Sports API (api.foxsports.com) — League — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Fox Sports — Fox Sports API (api.foxsports.com) — League

**See also** (this API family):

- [Fox Sports](https://www.foxsports.com/) — the public site this API renders
- [sdv-swagger Fox Sports OpenAPI](https://github.com/sportsdataverse/sdv-swagger) — the endpoint spec these wrappers were cleaned from

## fox_api_league_conferences

GET /bifrost/v1/{sport}/league/conferences -- Fox Sports API league conferences.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/conferences`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/cfb/league/conferences?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/cfb/league/conferences?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_league_conferences-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group` | String |  |
| `fox_id` | String | Fox Sports id of the conference, matching the number at the end of `content_uri`. |
| `abbreviation` | String | Short name of the conference, such as Big Ten or SEC. |
| `name` | String | Conference name in capitals followed by the sport, such as BIG TEN FOOTBALL. |
| `content_uri` | String | Fox Sports content path for the conference, made up of sport, league and group id, such as football/cfb/groups/9. |
| `content_type` | String | Fox Sports content type of the entry, given as league for conferences. |
| `web_url` | String | Relative path of the conference's page on the Fox Sports website, such as /college-football/big-ten. |
| `color` | String | Conference color as four comma-separated numbers, an opacity value followed by red, green and blue from 0 to 255, such as 1, 0, 61, 166. |
| `logo_url` | String | URL of the conference's logo image, hosted by Fox Sports. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_conferences-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_conferences-example}

```python
fox_api_league_conferences(sport='cfb')
```

## fox_api_league_header

GET /bifrost/v1/{sport}/league/header -- Fox Sports API league header.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/header`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/league/header?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/league/header?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_league_header-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `template` | String | Fox Sports layout template name for the header, such as `entity-header`. |
| `title` | String | Full league name shown as the header title, in capitals, such as NATIONAL FOOTBALL LEAGUE. |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `content_uri` | String | Fox Sports content path for the league, made up of sport, league, content type and league id, such as football/nfl/league/1. |
| `content_type` | String | Type of Fox Sports entity the header describes, such as league. |
| `color` | String | Color of the league, as four comma-separated numbers: an apparent alpha of 1, then red, green and blue from 0 to 255 (e.g., "1, 8, 31, 87"). |
| `logo_url` | String | URL of the league logo image hosted by Fox Sports. |
| `image_alt_text` | String | Alternative text for the league logo image, giving the league name, such as National Football League. |
| `rank` | String |  |
| `details` | String | Header text giving a week of the league schedule and its date range, such as WEEK 5: OCT 8 - OCT 12. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_header-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_header-example}

```python
fox_api_league_header(sport='nfl')
```

## fox_api_league_odds

GET /bifrost/v1/{sport}/league/odds -- Fox Sports API league odds.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/odds`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/league/odds?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/league/odds?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |
| `groupId` | `group_id` |  |  | `Y` | Conference / group id filter. |

### Returns {#fox_api_league_odds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `model_gambling_text_bet_text` | String | Display text giving the example stake that leads into the winnings text, such as Bet $10 to win. |
| `model_gambling_text_winnings_text` | String | Display text giving the total returned on the example stake in `model_gambling_text_bet_text`, stake included, such as $19 total. |
| `model_image_alt_text` | String | Alternative text for the prop's image, giving the player's full name, such as Joe Burrow. |
| `model_image_alt_url` | String | Alternate URL for the player's headshot image on the Fox Sports image host. |
| `model_image_type` | String | Type label for the image at `model_image_url`, such as image-headshot for a player headshot. |
| `model_image_url` | String | URL of the headshot image of the player the prop bet is about. |
| `model_info_date` | String | Scheduled start date and time of the game the prop bet is on, as an ISO 8601 UTC timestamp. |
| `model_info_sub_text` | String | Game matchup as team abbreviations in away at home order, such as CIN at MIA. |
| `model_main_text` | String | Player the prop bet is about, shown as first initial and last name, such as J. Burrow. |
| `model_odds_bet_slip_bet_display` | String | Side of the betting line selected on the bet slip, such as OVER. |
| `model_odds_bet_slip_bet_increment` | Int64 | Step in dollars by which the stake can be changed on the bet slip. |
| `model_odds_bet_slip_bet_index` | Int64 |  |
| `model_odds_bet_slip_bet_max` | Int64 | Largest stake in dollars that can be selected on the bet slip. |
| `model_odds_bet_slip_bet_min` | Int64 | Smallest stake in dollars that can be selected on the bet slip. |
| `model_odds_bet_slip_description` | String | Bet slip prompt that poses the prop as a question about the player's next game, such as how many passing yards he will have. |
| `model_odds_bet_slip_disclaimer_text` | String |  |
| `model_odds_bet_slip_event_time` | String | Scheduled start date and time of the game on the bet slip, as an ISO 8601 UTC timestamp. |
| `model_odds_bet_slip_event_title` | String | Game matchup shown on the bet slip as team nicknames, away team first, such as BENGALS vs DOLPHINS. |
| `model_odds_bet_slip_image_alt_text` | String | Alternative text for the bet slip image, giving the player's full name, such as Joe Burrow. |
| `model_odds_bet_slip_image_alt_url` | String | Alternate URL for the player's headshot image shown on the bet slip. |
| `model_odds_bet_slip_image_type` | String | Type label for the bet slip image at `model_odds_bet_slip_image_url`, such as image-headshot for a player headshot. |
| `model_odds_bet_slip_image_url` | String | URL of the player headshot shown on the bet slip, hosted by Fox Sports. |
| `model_odds_bet_slip_odds_display` | String | American odds for the bet as displayed on the bet slip, such as -114. |
| `model_odds_bet_slip_payout_multiplier` | Float64 | Total payout per unit staked, stake included, equal to the decimal form of the American odds. |
| `model_odds_bet_slip_tracking_data_bet_entity_name` | String | Full name of the player the prop bet is on. |
| `model_odds_bet_slip_tracking_data_bet_entity_uri` | String | Fox Sports URI of the player the bet is on, prefixed with the entity type, such as athlete:football/nfl/athletes/21450. |
| `model_odds_bet_slip_tracking_data_bet_event_status` | Int64 |  |
| `model_odds_bet_slip_tracking_data_bet_event_uri` | String | Fox Sports URI of the game the bet applies to, such as football/nfl/events/11063. |
| `model_odds_bet_slip_tracking_data_bet_outcome_line` | String | American odds for the bet outcome as recorded in the tracking data, such as -114, not the over/under yardage line. |
| `model_odds_bet_slip_tracking_data_bet_outcome_title` | String | Bet type label recorded in the tracking data for the outcome, such as prop. |
| `model_odds_bet_slip_tracking_data_content_entity_uri` | String | Comma-separated Fox Sports URIs of the entities tied to the bet, covering the player, the game and team, each prefixed with its type. |
| `model_odds_bet_slip_tracking_data_page_start_source` | String |  |
| `model_odds_sub_text` | String | American odds shown beneath the over/under line, such as -114. |
| `model_odds_text` | String | Over/under line for the player prop, in passing yards for passing props, such as 235.5. |
| `model_odds_title` | String | Side of the over/under line that the odds are for, such as OVER. |
| `model_sub_text` | String | Player's per-game average in the stat the prop covers, with its label, such as 292.8 Pass Yds/G. |
| `template` | String | Name of the Fox Sports display template for the odds item, such as prop-future. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_odds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_odds-example}

```python
fox_api_league_odds(sport='nfl')
```

## fox_api_league_playernews

GET /bifrost/v1/{sport}/league/playernews -- Fox Sports API league playernews.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/playernews`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/league/playernews?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/league/playernews?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_league_playernews-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `alternate_image_url` | String | URL of the alternate headshot image for the player the news item is about. |
| `date` | String | Date and time of the news item in UTC, as an ISO 8601 string such as 2026-10-07T22:55:41Z. |
| `description` | String | Text of the news item, reporting the latest update on the player. |
| `entity_link_alternate_image_url` | String | URL of the alternate headshot image attached to the link to the player's Fox Sports page. |
| `entity_link_analytics_name` | String | Lowercase, hyphenated player name carried in the player link for analytics, such as ladd-mcconkey. |
| `entity_link_analytics_sport` | String | Lowercase league code carried in the player link for analytics, such as nfl. |
| `entity_link_color` | String | Color attached to the player link, written as four comma-separated numbers such as 1, 82, 181, 255. |
| `entity_link_content_type` | String | Type of content the player link points to, such as athlete. |
| `entity_link_content_uri` | String | Fox Sports content path for the linked player, made up of sport, league and athlete id, such as football/nfl/athletes/327719. |
| `entity_link_image_alt_text` | String | Alternative text for the player link's image, giving the player's full name. |
| `entity_link_image_type` | String | Type of image attached to the player link, such as image-headshot. |
| `entity_link_image_url` | String | URL of the player headshot image attached to the player link. |
| `entity_link_layout_path` | String | Relative Fox Sports path, with query parameters, for the page layout used by the linked player's page. |
| `entity_link_layout_tokens_content_uri` | String | Fox Sports content path of the linked player, supplied as a token for the page layout, such as football/nfl/athletes/327719. |
| `entity_link_layout_tokens_id` | String | Fox Sports athlete id of the linked player, supplied as a token for the page layout. |
| `entity_link_title` | String | Title of the player link, giving the player's full name in capital letters, such as LADD MCCONKEY. |
| `entity_link_type` | String | Kind of link attached to the news item, such as entity. |
| `entity_link_web_url` | String | Relative URL of the linked player's page on the Fox Sports website, such as /nfl/ladd-mcconkey-player. |
| `headline` | String | Short headline of the player news item, such as No practice Wednesday. |
| `image_alt_text` | String | Alternative text for the news item's image, giving the player's full name. |
| `image_type` | String | Kind of image shown with the news item, such as `image-headshot` for a player headshot. |
| `image_url` | String | URL of the headshot image of the player the news item is about, hosted by Fox Sports. |
| `impact` | String | Longer analysis text that follows up the news in `description` with background and context on the player's situation. |
| `impact_title` | String | Heading for the analysis text in `impact`, such as Impact. |
| `source` | String | Name of the outlet credited for the player news item, such as Rotowire. |
| `subtitle` | String | Player's team abbreviation, jersey number and position in one line, such as LAC #15 - WR. |
| `title` | String | Full name of the player the news item is about, such as Ladd McConkey. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_playernews-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_playernews-example}

```python
fox_api_league_playernews(sport='nfl')
```

## fox_api_league_polls

GET /bifrost/v1/{sport}/league/polls -- Fox Sports API league polls.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/polls`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/cfb/league/polls?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/cfb/league/polls?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_league_polls-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `section` | String | Name of the poll the ranking belongs to, such as ASSOCIATED PRESS. |
| `ranking` | String | Team's rank in the poll named in `section`, stored as text, with 1 the highest. |
| `v1` | String | Depends on `section`. In the polls: places the team moved since the previous poll, as unsigned text (e.g. '3'), null when it did not move; `rank_change` gives the direction. On 'RPI RANKINGS' rows (college basketball): the team name. |
| `v2` | String | Team name as displayed in the poll table, with any first-place votes in parentheses, such as Texas (61); same text as `team` in the poll row. Null on 'RPI RANKINGS' rows (college basketball), where the name is in `v1`. |
| `pts` | String | Total voting points the team received in the poll, stored as text; higher is better. |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `team` | String | Name of the ranked team, followed by its first-place votes in parentheses when shown, such as Texas (61). |
| `rank_change` | Int64 | Number of places the team moved in the poll rankings since the previous poll, as a signed integer. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_polls-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_polls-example}

```python
fox_api_league_polls(sport='cfb')
```

## fox_api_league_schedule

GET /bifrost/v1/{sport}/league/schedule -- Fox Sports API league schedule.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/schedule`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/league/schedule?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/league/schedule?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_league_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Fox Sports id of the schedule segment, starting with the season year and week number, such as 2026-1-1. |
| `parameters_season_type` | String | Season type code used in the schedule link's `seasonType` query parameter, such as reg for the regular season. |
| `parameters_week` | String | Week number of the schedule segment, stored as text and used in the schedule link's `week` query parameter. |
| `subtitle` | String | Date range the schedule week covers, as abbreviated month and day without a year, such as Sep 9 - Sep 14. |
| `title` | String | Display name of the schedule week, such as Week 1. |
| `uri` | String | Full Fox Sports API URL for the schedule segment, ending in the segment's `id`. |
| `web_url` | String | Relative path of the schedule web page for the week, with season type and week as query parameters. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_schedule-example}

```python
fox_api_league_schedule(sport='nfl')
```

## fox_api_league_scores

GET /bifrost/v1/{sport}/league/scores -- Fox Sports API league scores.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/scores`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/league/scores?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/league/scores?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_league_scores-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Fox Sports id of the scores segment, with the season year first and the week number second, such as `2026-1-1`. |
| `parameters_season_type` | String | Season type used in the scores page link, such as `reg` for the regular season. |
| `parameters_week` | String | Week number of the scores segment, stored as text and used as the `week` value in the scores page link. |
| `subtitle` | String | Date range the week covers, as abbreviated month and day without a year, such as `Sep 9 - Sep 14`. |
| `title` | String | Display name of the week, such as `Week 1`. |
| `uri` | String | Full Fox Sports API URL of the scores segment for the week, ending in the segment `id`. |
| `web_url` | String | Relative path of the Fox Sports scores page for the week, with season type and week as query parameters. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_scores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_scores-example}

```python
fox_api_league_scores(sport='nfl')
```

## fox_api_league_scores_segment

GET /bifrost/v1/{sport}/league/scores-segment/{segment_id} -- Fox Sports API league scores segment.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/scores-segment/{segment_id}`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/league/scores-segment/2026-3-1?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/league/scores-segment/2026-3-1?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `segment_id` | `segment_id` |  | `Y` |  | Scores segment id, ``<season>-<week>-<seasonTypeCode>``, e.g. ``2026-3-1``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |
| `groupId` | `group_id` |  |  | `Y` | Conference / group id filter. |

### Returns {#fox_api_league_scores_segment-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `segment_id` | String |  |
| `section_id` | String | Fox Sports identifier for the scores section the game is listed under, built from season, week and day of the week, such as 2026-3-1sun. |
| `section_title` | String | Display title of the scores section the game is listed under, such as Week 3. |
| `game_id` | String | Fox Sports identifier for the game. |
| `chip_id` | String | Fox Sports identifier for the game's score chip, made of the lowercase league code followed by `game_id`, such as nfl11195. |
| `league` | String | Abbreviation of the league the game belongs to, such as NFL. |
| `date` | String | Scheduled start date and time of the game in UTC, in ISO 8601 format. |
| `event_status` | Int64 | Fox Sports numeric code for the game's status, where 3 goes with a `status` of FINAL. |
| `status` | String | Display text for the game's status, such as FINAL for a completed game. |
| `tv_station` | String | TV network or streaming service carrying the game. |
| `headline` | String | Short news-style headline summing up the game's result and standout performances. |
| `odds_line` | String | Point spread for the game, given as a team abbreviation and that team's handicap in points, where minus marks the favorite and plus the underdog, such as KC -9.5. |
| `over_under_line` | String | Over/under result for a finished game: OVER or UNDER, the side the combined score landed on, followed by the betting total, such as OVER 43.5. |
| `home_team` | String | Full name of the home team, such as Green Bay Packers. |
| `home_team_id` | String | Fox Sports identifier for the home team. |
| `home_score` | Int64 | Points scored by the home team in the game. |
| `home_record` | String | Home team's season record as wins-losses, including this game once it is final, such as 2-1. |
| `away_team` | String | Full name of the away team, such as Atlanta Falcons. |
| `away_team_id` | String | Fox Sports identifier for the away team. |
| `away_score` | Int64 | Points scored by the away team in the game. |
| `away_record` | String | Away team's season record as wins-losses, including this game once it is final, such as 1-2. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_scores_segment-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_scores_segment-example}

```python
fox_api_league_scores_segment(sport='nfl', segment_id='2026-3-1')
```

## fox_api_league_standings

GET /bifrost/v1/{sport}/league/standings -- Fox Sports API league standings.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/standings`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/league/standings?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/league/standings?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_league_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `section` | String | Standings view the row belongs to: `DIVISION`, `CONFERENCE` or `PRESEASON`. |
| `afc_east` | String | Team's position in the AFC East standings, where 1 is first place; null on rows outside that division's table. |
| `v1` | String | Team nickname, such as Bills. |
| `w_l_t` | String | Team's win-loss-tie record, with wins listed first, such as 3-1. |
| `pct` | String | Team's winning percentage as a decimal from 0 to 1, stored as text such as .750. |
| `pf` | String | Total points the team has scored (points for). |
| `pa` | String | Total points the team has allowed (points against). |
| `home` | String | Team's record in home games, with wins listed first, such as 2-1. |
| `away` | String | Team's record in away games, with wins listed first, such as 1-0. |
| `conf` | String | Team's record against opponents in its own conference, with wins listed first, such as 2-1. |
| `div` | String | Team's record against opponents in its own division, with wins listed first, such as 0-1. |
| `strk` | String | Team's current streak, given as W for wins or L for losses followed by the number of games, such as W2. |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `afc_north` | String | Team's position in the AFC North standings, where 1 is first place; null on rows outside that division's table. |
| `afc_south` | String | Team's position in the AFC South standings, where 1 is first place; null on rows outside that division's table. |
| `afc_west` | String | Team's position in the AFC West standings, where 1 is first place; null on rows outside that division's table. |
| `nfc_east` | String | Team's position in the NFC East standings, where 1 is first place; null on rows outside that division's table. |
| `nfc_north` | String | Team's position in the NFC North standings, where 1 is first place; null on rows outside that division's table. |
| `nfc_south` | String | Team's position in the NFC South standings, where 1 is first place; null on rows outside that division's table. |
| `nfc_west` | String | Team's position in the NFC West standings, where 1 is first place; null on rows outside that division's table. |
| `american_football_conference` | String | Team's position in the American Football Conference standings, where 1 is first place; null on rows outside that conference's table. |
| `national_football_conference` | String | Team's position in the National Football Conference standings, where 1 is first place; null on rows from other standings groups. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_standings-example}

```python
fox_api_league_standings(sport='nfl')
```

## fox_api_league_stats

GET /bifrost/v1/{sport}/league/stats -- Fox Sports API league stats.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/stats`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/league/stats?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/league/stats?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_league_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `condensed_uri` | String | Fox Sports API URL for the condensed league stats of the category the statistic belongs to, such as passing or rushing. |
| `image_alt_text` | String | Alternative text for the leader's headshot image, giving the player's full name. |
| `image_type` | String | Fox Sports label for the kind of image supplied, such as `image-headshot` for a player headshot. |
| `image_url` | String | URL of the league leader's headshot image, hosted by Fox Sports. |
| `name` | String | Full name of the player shown as the league leader in the statistic. |
| `selection_id` | String | Fox Sports identifier for the statistic, such as `p_yds` for passing yards, also used as the `sort` value in `web_url`. |
| `short_name` | String | Player's name shortened to first initial and last name, such as `B. Young`. |
| `stat_abbreviation` | String | Abbreviation of the statistic the player leads, such as `PYDS` for passing yards. |
| `stat_value` | String | Player's value for the statistic named in `title`, stored as text with commas in thousands, such as `1,268`. |
| `team_abbreviation` | String | Abbreviation of the player's team, such as `CAR`. |
| `template` | String | Fox Sports display template name for the leader entry, such as `leader-image`. |
| `title` | String | Full name of the statistic the player leads, such as `Passing Yards`. |
| `web_url` | String | Relative Fox Sports website path to the stats page for the category, sorted by the statistic for the given season and season type. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_stats-example}

```python
fox_api_league_stats(sport='nfl')
```

## fox_api_league_stats_con

GET /bifrost/v1/{sport}/league/stats-con/{who}/{category}/{page} -- Fox Sports API league stats con.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/stats-con/{who}/{category}/{page}`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/league/stats-con/player/passing/1?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/league/stats-con/player/passing/1?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `who` | `who` |  | `Y` |  | Stat subject, e.g. ``player`` or ``team``. |
| `category` | `category` |  | `Y` |  | Stat category slug, e.g. ``passing``. |
| `page` | `page` |  | `Y` |  | Results page number. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |
| `groupId` | `group_id` |  |  | `Y` | Conference / group id filter. |

### Returns {#fox_api_league_stats_con-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `columns` | String | JSON-style list of the cells in the player's row of the stats table, each with its `text`, its position in `index` counted from 0, and an `emphasized` flag. |
| `entity_link_alternate_image_url` | String | URL of the alternate headshot image Fox Sports supplies for the player. |
| `entity_link_analytics_name` | String | Lowercase hyphenated form of the player's name that Fox Sports supplies for analytics, such as jaxson-dart. |
| `entity_link_analytics_sport` | String | Lowercase league code that Fox Sports supplies for analytics on the player link, such as nfl. |
| `entity_link_color` | String | Color of the linked team or player, as four comma-separated numbers: an apparent alpha of 1, then red, green and blue from 0 to 255 (e.g., "1, 8, 31, 87"). |
| `entity_link_content_type` | String | Kind of Fox Sports content the row's link points to, such as athlete. |
| `entity_link_content_uri` | String | Fox Sports content path for the player, made up of sport, league, athletes and the player's Fox Sports id, such as football/nfl/athletes/328573. |
| `entity_link_image_alt_text` | String | Alternative text for the player's headshot image, given as the player's full name. |
| `entity_link_image_type` | String | Fox Sports label for the kind of image used in the player link, such as image-headshot. |
| `entity_link_image_url` | String | URL of the player's headshot image on Fox Sports. |
| `entity_link_layout_path` | String | Relative Fox Sports path, with query parameters, for the page layout used by the player link. |
| `entity_link_layout_tokens_content_uri` | String | Fox Sports content path for the player supplied as a token for the page layout, such as football/nfl/athletes/328573. |
| `entity_link_layout_tokens_id` | String | Fox Sports id of the player, supplied as a token for the page layout. |
| `entity_link_title` | String | Player's full name in capital letters, used as the title of the player link. |
| `entity_link_type` | String | Fox Sports label for the type of link attached to the row, such as entity. |
| `entity_link_web_url` | String | Relative URL of the player's page on the Fox Sports website, such as /nfl/jaxson-dart-player. |
| `is_cutoff` | Boolean |  |
| `is_faded` | Boolean |  |
| `selected` | Boolean |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_stats_con-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_stats_con-example}

```python
fox_api_league_stats_con(sport='nfl', who='player', category='passing', page='1')
```

## fox_api_league_teamnav

GET /bifrost/v1/{sport}/league/teamnav -- Fox Sports API league teamnav.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/league/teamnav`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/league/teamnav?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/league/teamnav?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_league_teamnav-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group` | String |  |
| `fox_id` | String | Fox Sports id for the team, matching the number at the end of `content_uri`. |
| `abbreviation` | String | Team abbreviation in capital letters, such as DAL. |
| `name` | String | Full team name in capital letters, such as DALLAS COWBOYS. |
| `content_uri` | String | Fox Sports content path for the team, made up of sport, league, `teams` and the team id, such as football/nfl/teams/15. |
| `content_type` | String | Type of Fox Sports content the entry points to, such as team. |
| `web_url` | String | Relative path of the team's page on the Fox Sports website, such as /nfl/dallas-cowboys-team. |
| `color` | String | Color of the team, as four comma-separated numbers: an apparent alpha of 1, then red, green and blue from 0 to 255 (e.g., "1, 8, 31, 87"). |
| `logo_url` | String | URL of the team's logo image, hosted by Fox Sports. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_league_teamnav-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_league_teamnav-example}

```python
fox_api_league_teamnav(sport='nfl')
```
