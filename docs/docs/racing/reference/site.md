---
title: Racing (F1, IndyCar, NASCAR) — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "Racing (F1, IndyCar, NASCAR) — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# Racing (F1, IndyCar, NASCAR) — ESPN site API (v2)

`sportsdataverse.racing` — 4 endpoints.

## espn_racing_scoreboard

Scoreboard.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/racing/f1/scoreboard`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/racing/f1/scoreboard?dates=20261204&limit=500](https://site.api.espn.com/apis/site/v2/sports/racing/f1/scoreboard?dates=20261204&limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `dates` | `dates` |  |  | `Y` | One day (YYYYMMDD), a range (YYYYMMDD-YYYYMMDD), a month (YYYYMM) or a season (YYYY); omitted, the current or next race weekend. |
| `week` | `week` |  |  | `Y` | Not a racing filter: any week returns no events. |
| `seasontype` | `season_type` |  |  | `Y` | ESPN ignores it for racing. |
| `groups` | `groups` |  |  | `Y` | Not a racing filter: ESPN refuses it with HTTP 400 (ValueError). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_racing_scoreboard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | ESPN event id for the match. |
| `event_name` | String | Race weekend name (e.g. "Qatar Airways Australian Grand Prix"). |
| `event_short_name` | String | Race weekend short name. |
| `event_date` | String | Start of the weekend as ESPN sends it (ISO 8601, UTC). |
| `event_end_date` | String | End of the weekend as ESPN sends it (ISO 8601, UTC). |
| `event_status` | String | Weekend status name (e.g. "STATUS_FINAL", "STATUS_SCHEDULED"). |
| `season` | Int64 | Season the race belongs to. |
| `season_type` | Int64 | ESPN season-type id of the event's season: 1 preseason, 2 regular season, 3 postseason, 4 offseason for the US leagues; soccer competitions carry their own competition-specific ids (e.g. 13481). |
| `circuit_id` | Int64 | ESPN circuit id; null when ESPN names no circuit. |
| `circuit` | String | Full name of the circuit the event is run at. |
| `circuit_city` | String | City of the circuit. |
| `circuit_country` | String | Country of the circuit. |
| `session_id` | Int64 | ESPN competition id of the session; the wrappers' cid argument. NASCAR and IndyCar reuse the event id. |
| `session` | String | Session as ESPN codes it (e.g. "Race", "Qual", "FP1"); null when ESPN names none, as for NASCAR and IndyCar. |
| `session_date` | String | Scheduled start of the session as ESPN sends it (ISO 8601, UTC). |
| `session_status` | String | Session status name (e.g. "STATUS_FINAL"). |
| `completed` | Boolean | True once the session is over. |
| `laps` | Int64 | Laps completed in the session, from the session status. |
| `broadcast` | String | Every network name of the competition in feed order, deduped and ", "-joined (an entry with no names gives its market); "" when the game lists no broadcast. |
| `position` | Int64 | Place in the session's order, 1 the best; null when ESPN gives none. |
| `athlete_id` | Int64 | ESPN athlete id of the driver. |
| `athlete_name` | String | Full name of the driver in the row. |
| `athlete_country` | String | Country the driver represents, from the flag ESPN shows. |
| `winner` | Boolean | True for the driver ESPN flags as the winner. Null when ESPN flags nobody, as in several 2026 NASCAR races. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_scoreboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_scoreboard-example}

```python
espn_racing_scoreboard(league='f1', dates='20261204')
```

## espn_racing_news

News.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/racing/f1/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/racing/f1/news?limit=50](https://site.api.espn.com/apis/site/v2/sports/racing/f1/news?limit=50)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `team` | `team` |  |  | `Y` | Not a racing filter; a driver's id returns no articles. |

### Returns {#espn_racing_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the article. |
| `now_id` | String | ESPN 'now' feed id. |
| `content_key` | String | Internal content key. |
| `data_source_identifier` | String | Source-system identifier. |
| `type` | String | Article type (Story, Media, HeadlineNews, etc.). |
| `headline` | String | Article headline. |
| `description` | String | Article summary/description. |
| `last_modified` | String | Last-modified timestamp (ISO 8601). |
| `published` | String | Publish timestamp (ISO 8601). |
| `images` | String | Article images (list, stringified). |
| `categories` | String | Article categories (list, stringified). |
| `byline` | String | Author byline string as published by ESPN. |
| `premium` | Boolean | Whether the article is premium/paywalled. |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_web_href` | String | Web article URL. |
| `links_sportscenter_href` | String | Deep-link URL to this news article within the ESPN SportsCenter app or web experience. |
| `links_web_self_href` | String | Primary canonical web URL for this news article on ESPN.com. |
| `links_web_self_dsi_href` | String | Alternate canonical web URL for this news article using ESPN's DSI routing. |
| `links_api_artwork_href` | String | ESPN API URL for the artwork image associated with this news article. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_news-example}

```python
espn_racing_news(league='f1')
```

## espn_racing_teams_site

Teams site.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/racing/f1/teams`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/racing/f1/teams?limit=1000](https://site.api.espn.com/apis/site/v2/sports/racing/f1/teams?limit=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_racing_teams_site-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_abbreviation` | String | Team abbreviation. |
| `team_color` | String | Main team color, as a hex code without the #. |
| `team_display_name` | String | Constructor's name as ESPN shows it. |
| `team_id` | Int64 | ESPN numeric identifier for the team. |
| `team_is_active` | Boolean | True while ESPN lists the team as active. |
| `team_is_all_star` | Boolean | ESPN's flag for an all-star team. |
| `team_location` | String | Team location; for a constructor, its name again. |
| `team_name` | String | Name of the team as ESPN lists it. |
| `team_nickname` | String | Nickname ESPN gives the team, often the same as its name. |
| `team_short_display_name` | String | Team name shortened for narrow tables. |
| `team_slug` | String | URL slug of the team. |
| `team_uid` | String | ESPN uid of the team. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_teams_site-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_teams_site-example}

```python
espn_racing_teams_site(league='f1')
```

### See Also {#espn_racing_teams_site-see-also}

- [`espn_racing_teams_core`](core/other.md#espn_racing_teams_core) — the Core v2 index of team `$ref` pointers.


## espn_racing_standings

Standings.

**Endpoint URL:** `GET https://site.api.espn.com/apis/v2/sports/racing/f1/standings`

**Valid URL:** [https://site.api.espn.com/apis/v2/sports/racing/f1/standings](https://site.api.espn.com/apis/v2/sports/racing/f1/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `season` | `season` |  |  | `Y` | Season (YYYY). |
| `group` | `group` |  |  | `Y` | ``1`` returns the constructors for Formula 1; the other series have drivers only and refuse it (AssetFetchError). |
| `type` | `standings_type` |  |  | `Y` | ESPN ignores it for racing. |

### Returns {#espn_racing_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the table. |
| `table_id` | Int64 | ESPN id of the standings table: 0 for drivers, 1 for constructors where the series has them. |
| `table` | String | Table name (e.g. "Driver Standings"). |
| `rank` | Int64 | Position within the group/table. |
| `athlete_id` | Int64 | ESPN athlete id of the driver; null in a constructor table. |
| `athlete_name` | String | Driver's name; null in a constructor table. |
| `athlete_country` | String | Country the driver represents, from the flag ESPN shows. |
| `team_id` | Int64 | ESPN numeric identifier for the team. |
| `team_name` | String | Constructor's name; null in a driver table. |
| `points` | Float64 | Competition points. |
| `wins` | Int64 | Number of matches the team has won. |
| `poles` | Int64 | Pole positions. |
| `top5` | Int64 | Top-five finishes. |
| `top10` | Int64 | Top-ten finishes. |
| `race_aus` | Float64 | Points scored at the Australian Grand Prix weekend (Formula 1 only); ESPN's AUS column. |
| `race_chn` | Float64 | Points scored at the Chinese Grand Prix weekend (Formula 1 only); ESPN's CHN column. |
| `race_jpn` | Float64 | Points scored at the Japanese Grand Prix weekend (Formula 1 only); ESPN's JPN column. |
| `race_brn` | Float64 | Points scored at the Bahrain Grand Prix weekend (Formula 1 only); ESPN's BRN column. |
| `race_sau` | Float64 | Points scored at the Saudi Arabian Grand Prix weekend (Formula 1 only); ESPN's SAU column. |
| `race_mia` | Float64 | Points scored at the Miami Grand Prix weekend (Formula 1 only); ESPN's MIA column. |
| `race_can` | Float64 | Points scored at the Canadian Grand Prix weekend (Formula 1 only); ESPN's CAN column. |
| `race_mco` | Float64 | Points scored at the Monaco Grand Prix weekend (Formula 1 only); ESPN's MCO column. |
| `race_bar` | Float64 | Points scored at the Barcelona Grand Prix weekend (Formula 1 only); ESPN's BAR column. |
| `race_aut` | Float64 | Points scored at the Austrian Grand Prix weekend (Formula 1 only); ESPN's AUT column. |
| `race_gbr` | Float64 | Points scored at the British Grand Prix weekend (Formula 1 only); ESPN's GBR column. |
| `race_bel` | Float64 | Points scored at the Belgian Grand Prix weekend (Formula 1 only); ESPN's BEL column. |
| `race_hun` | Float64 | Points scored at the Hungarian Grand Prix weekend (Formula 1 only); ESPN's HUN column. |
| `race_nld` | Float64 | Points scored at the Dutch Grand Prix weekend (Formula 1 only); ESPN's NLD column. |
| `race_ita` | Float64 | Points scored at the Italian Grand Prix weekend (Formula 1 only); ESPN's ITA column. |
| `race_esp` | Float64 | Points scored at the Spanish Grand Prix weekend (Formula 1 only); ESPN's ESP column. |
| `race_aze` | Float64 | Points scored at the Azerbaijan Grand Prix weekend (Formula 1 only); ESPN's AZE column. |
| `race_mys` | Float64 | Points scored at the Malaysian Grand Prix weekend (Formula 1 only); ESPN's MYS column. |
| `race_sgp` | Float64 | Points scored at the Singapore Grand Prix weekend (Formula 1 only); ESPN's SGP column. |
| `race_usa` | Float64 | Points scored at the United States Grand Prix weekend (Formula 1 only); ESPN's USA column. |
| `race_mex` | Float64 | Points scored at the Mexico City Grand Prix weekend (Formula 1 only); ESPN's MEX column. |
| `race_bra` | Float64 | Points scored at the Sao Paulo Grand Prix weekend (Formula 1 only); ESPN's BRA column. |
| `race_las` | Float64 | Points scored at the Las Vegas Grand Prix weekend (Formula 1 only); ESPN's LAS column. |
| `race_qat` | Float64 | Points scored at the Qatar Grand Prix weekend (Formula 1 only); ESPN's QAT column. |
| `race_uae` | Float64 | Points scored at the Abu Dhabi Grand Prix weekend (Formula 1 only); ESPN's UAE column. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_standings-example}

```python
espn_racing_standings(league='f1')
```
