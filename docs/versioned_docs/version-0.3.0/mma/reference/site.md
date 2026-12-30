---
title: MMA — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "MMA — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# MMA — ESPN site API (v2)

`sportsdataverse.mma` — 2 endpoints.

## espn_mma_scoreboard

Scoreboard.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/mma/ufc/scoreboard`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/mma/ufc/scoreboard?dates=20261212&limit=500](https://site.api.espn.com/apis/site/v2/sports/mma/ufc/scoreboard?dates=20261212&limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `dates` | `dates` |  |  | `Y` | One day (YYYYMMDD), a range (YYYYMMDD-YYYYMMDD), a month (YYYYMM) or a season (YYYY); omitted, the current or next card. |
| `week` | `week` |  |  | `Y` | Not an MMA filter: any week returns no events. |
| `seasontype` | `season_type` |  |  | `Y` | ESPN ignores it for MMA. |
| `groups` | `groups` |  |  | `Y` | Not an MMA filter: ESPN refuses it (AssetFetchError). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_mma_scoreboard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | ESPN event id for the match. |
| `event_name` | String | Card name (e.g. "UFC 322: Della Maddalena vs. Makhachev"). |
| `event_short_name` | String | Abbreviated name of the card the bout is on. |
| `event_date` | String | Start of the card as ESPN sends it (ISO 8601, UTC). |
| `event_status` | String | Card status name (e.g. "STATUS_FINAL"). |
| `season` | Int64 | Season the card belongs to. |
| `season_type` | Int64 | ESPN season-type id of the event's season: 1 preseason, 2 regular season, 3 postseason, 4 offseason for the US leagues; soccer competitions carry their own competition-specific ids (e.g. 13481). |
| `bout_id` | Int64 | ESPN competition id of the bout; the wrappers' cid argument. |
| `bout_date` | String | Scheduled start of the bout as ESPN sends it (ISO 8601, UTC). |
| `weight_class_id` | Int64 | ESPN id of the weight class. |
| `weight_class` | String | Weight class (e.g. "Heavyweight"). |
| `scheduled_rounds` | Int64 | Rounds the bout is scheduled for. |
| `bout_status` | String | Bout status name (e.g. "STATUS_FINAL"). |
| `completed` | Boolean | True once the bout is over. |
| `winner` | Int64 | Fighter who won: 1 for the fighter_1 columns, 2 for fighter_2. Null before a result, and for a draw or a no contest. |
| `method` | String | How the bout was won: "decision", "ko_tko" or "submission". Null when ESPN's play labels name none or more than one. |
| `end_round` | Int64 | Round the bout ended in. |
| `end_time` | String | Clock when the bout ended, as minutes:seconds into the round. |
| `venue_id` | Int64 | ESPN identifier of the venue where the game is played. |
| `venue` | String | Full name of the venue where the match was played. |
| `venue_city` | String | City where the venue is located (e.g., "Tempe"). |
| `venue_state` | String | State abbreviation of the venue's address (e.g., "AZ"). |
| `venue_country` | String | Country the venue is located in. |
| `broadcast` | String | Every network name of the competition in feed order, deduped and ", "-joined (an entry with no names gives its market); "" when the game lists no broadcast. |
| `fighter_1_id` | Int64 | ESPN athlete id of the first fighter ESPN lists. |
| `fighter_1_name` | String | Name of the first fighter. |
| `fighter_1_country` | String | Country the first fighter represents, from the flag ESPN shows. |
| `fighter_1_record` | String | Record of the first fighter as wins-losses-draws. |
| `fighter_1_judge_1` | Int64 | Total of judge 1 for the first fighter; null when the bout did not go to the judges. |
| `fighter_1_judge_2` | Int64 | Total of judge 2 for the first fighter; null when the bout did not go to the judges. |
| `fighter_1_judge_3` | Int64 | Total of judge 3 for the first fighter; null when the bout did not go to the judges. |
| `fighter_2_id` | Int64 | ESPN athlete id of the second fighter ESPN lists. |
| `fighter_2_name` | String | Name of the second fighter. |
| `fighter_2_country` | String | Country the second fighter represents, from the flag ESPN shows. |
| `fighter_2_record` | String | Record of the second fighter as wins-losses-draws. |
| `fighter_2_judge_1` | Int64 | Total of judge 1 for the second fighter; null when the bout did not go to the judges. |
| `fighter_2_judge_2` | Int64 | Total of judge 2 for the second fighter; null when the bout did not go to the judges. |
| `fighter_2_judge_3` | Int64 | Total of judge 3 for the second fighter; null when the bout did not go to the judges. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_scoreboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_scoreboard-example}

```python
espn_mma_scoreboard(league='ufc', dates='20261212')
```

## espn_mma_news

News.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/mma/ufc/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/mma/ufc/news?limit=50](https://site.api.espn.com/apis/site/v2/sports/mma/ufc/news?limit=50)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `team` | `team` |  |  | `Y` | Not an MMA filter; a fighter's id returns no articles. |

### Returns {#espn_mma_news-returns}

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
| `links_web_short_href` | String | Short espn.com link of the article. |
| `links_api_artwork_href` | String | ESPN API URL for the artwork image associated with this news article. |
| `links_sportscenter_href` | String | Deep-link URL to this news article within the ESPN SportsCenter app or web experience. |
| `links_web_self_href` | String | Primary canonical web URL for this news article on ESPN.com. |
| `links_web_self_dsi_href` | String | Alternate canonical web URL for this news article using ESPN's DSI routing. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_news-example}

```python
espn_mma_news(league='ufc')
```
