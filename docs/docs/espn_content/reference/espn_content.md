---
title: ESPN content (news) — ESPN content API (content.core.api.espn.com/v1, news)
sidebar_label: ESPN content API (content.core.api.espn.com/v1, news)
description: "ESPN content (news) — ESPN content API (content.core.api.espn.com/v1, news) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# ESPN content (news) — ESPN content API (content.core.api.espn.com/v1, news)

`sportsdataverse.providers.espn_content` — 3 endpoints.

**See also** (this API family):

- [ESPN content.core endpoints](https://content.core.api.espn.com/v1/sports/news) — keyless; list routes page with limit/offset, and team=/athlete= filters are ignored by the host

## espn_content_league_news

Headlines for one league (limit, offset).

**Endpoint URL:** `GET https://content.core.api.espn.com/v1/sports/{sport_slug}/{league_slug}/news`

**Valid URL:** [https://content.core.api.espn.com/v1/sports/football/nfl/news](https://content.core.api.espn.com/v1/sports/football/nfl/news)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport_slug` | `sport_slug` |  | `Y` |  | ESPN sport slug (football, basketball, soccer, ...). |
| `league_slug` | `league_slug` |  | `Y` |  | ESPN league slug (nfl, college-football, nba, mens-college-basketball, eng.1, ...). |
| `limit` | `limit` |  |  | `Y` | Page size (default 10; the body echoes resultsLimit). |
| `offset` | `offset` |  |  | `Y` | Page offset (body echoes resultsOffset). |

### Returns {#espn_content_league_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN content id of the news story (e.g., 50115183). |
| `now_id` | String | ESPN Now feed identifier for the story, formed as a prefix plus the story id (e.g., "1-50115183"). |
| `content_key` | String | Composite content key combining the story id with version or type segments (e.g., "50115183-1-5-1"). |
| `data_source_identifier` | String | Hexadecimal data-source identifier (DSI) ESPN assigns to the story (e.g., "c96c3917bcaa5"). |
| `publishedkey` | String | Published key of the story as a string, typically matching its content id (e.g., "50115183"). |
| `type` | String | Content type of the news item (e.g., "HeadlineNews"). |
| `feed_display_type` | String | Display treatment the item uses in the news feed (e.g., "Default"). |
| `headline` | String | Main headline of the story. |
| `description` | String | Short summary or teaser text for the story. |
| `title` | String | Title of the story, often identical to the headline. |
| `link_text` | String | Alternate promotional text used when linking to the story, which can differ from the headline. |
| `categorized` | String | UTC timestamp when the story was categorized, as an ISO 8601 string (e.g., "2026-10-06T06:26:42Z"). |
| `originally_posted` | String | UTC timestamp when the story was first posted, as an ISO 8601 string. |
| `last_modified` | String | UTC timestamp of the story's most recent modification, as an ISO 8601 string. |
| `published` | String | UTC publication timestamp of the story, as an ISO 8601 string. |
| `root` | String | Lowercase root site section of the story (e.g., "nfl"). |
| `section` | String | Display name of the site section the story belongs to (e.g., "NFL"). |
| `images` | String | JSON-encoded list of image nodes attached to the story, each with fields such as id, type, name, credit, height, width and URL. |
| `related` | String | JSON-encoded list of related stories, each with fields such as id, headline, title, byline, images and links. |
| `categories` | String | JSON-encoded list of category tags on the story, such as topic, league, team or athlete nodes with their ids and descriptions. |
| `keywords` | String | JSON-encoded list of keyword strings tagged on the story (e.g., "news"). |
| `story` | String | Full story body as HTML markup, including embedded player and team links. |
| `allow_amp` | Boolean | Whether the story may be served as an AMP (Accelerated Mobile Pages) page. |
| `allow_ads` | Boolean | Whether advertising may be shown alongside the story. |
| `allow_comments` | Boolean | Whether reader comments are enabled on the story. |
| `allow_commerce` | Boolean | Whether commerce or affiliate modules may appear with the story. |
| `allow_content_reactions` | Boolean | Whether reader content reactions are enabled on the story. |
| `allow_search` | Boolean | Whether the story is eligible to appear in search results. |
| `byline` | String | Author credit for the story, as a name string. |
| `is_live_blog` | Boolean | Whether the story is a live blog. |
| `premium` | Boolean | Whether the story is premium (subscriber-only) content. |
| `links_api_self_href` | String | URL of the story's resource in ESPN's content API. |
| `links_app_sportscenter_href` | String | Deep link that opens the story in the ESPN SportsCenter app. |
| `links_mobile_href` | String | URL of the story on ESPN's mobile site. |
| `links_web_href` | String | URL of the story on ESPN's website. |
| `video` | String | JSON-encoded list of video clips attached to the story, each with fields such as id, headline, description, links, plays and categories. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_content_league_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Content.core answered 404 (unknown story id, sport or league slug). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_content_league_news-example}

```python
espn_content_league_news(league_slug='nfl', sport_slug='football')
```

## espn_content_news

Cross-sport headlines (limit, offset).

**Endpoint URL:** `GET https://content.core.api.espn.com/v1/sports/news`

**Valid URL:** [https://content.core.api.espn.com/v1/sports/news](https://content.core.api.espn.com/v1/sports/news)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Page size (default 10; the body echoes resultsLimit). |
| `offset` | `offset` |  |  | `Y` | Page offset (body echoes resultsOffset). |

### Returns {#espn_content_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the article. |
| `now_id` | String | ESPN 'now' feed id. |
| `content_key` | String | Internal content key. |
| `data_source_identifier` | String | Source-system identifier. |
| `publishedkey` | String | Published-content key for the article, carried as a string; usually the same as the article id (e.g., "49778940"). |
| `type` | String | Article type (Story, Media, HeadlineNews, etc.). |
| `feed_display_type` | String | Display treatment the article uses in ESPN feeds (e.g., "Default"). |
| `headline` | String | Article headline. |
| `description` | String | Article summary/description. |
| `title` | String | Article title as carried on the content record, often identical to the headline. |
| `link_text` | String | Promotional link text used when the article is linked from other pages, which may differ from the headline. |
| `categorized` | String | Timestamp (ISO 8601, UTC) recording when the article was categorized. |
| `originally_posted` | String | Timestamp (ISO 8601) when the article was originally posted. |
| `last_modified` | String | Last-modified timestamp (ISO 8601). |
| `published` | String | Publish timestamp (ISO 8601). |
| `root` | String | Lowercase root site section the article belongs to (e.g., "soccer"). |
| `section` | String | Display name of the site section the article is filed under (e.g., "Soccer"). |
| `images` | String | Article images (list, stringified). |
| `categories` | String | Article categories (list, stringified). |
| `keywords` | String | Article keyword tags (list, stringified). |
| `story` | String | Full article body as HTML markup, including inline placeholders such as photo tags. |
| `allow_amp` | Boolean | Whether the article may be served as an AMP (Accelerated Mobile Pages) page. |
| `allow_ads` | Boolean | Whether advertising may be shown alongside the article. |
| `allow_comments` | Boolean | Whether reader comments are enabled on the article. |
| `allow_commerce` | Boolean | Whether commerce placements are permitted on the article. |
| `allow_content_reactions` | Boolean | Whether reader content reactions are enabled on the article. |
| `allow_search` | Boolean | Whether the article is eligible to appear in search results. |
| `byline` | String | Author byline string as published by ESPN. |
| `is_live_blog` | Boolean | Whether the article is a live blog. |
| `premium` | Boolean | Whether the article is premium/paywalled. |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_web_href` | String | Web article URL. |
| `video` | String | Videos attached to the article (list, stringified), with fields such as `id`, `dataSourceIdentifier` and `cerebroId` for each video. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_content_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Content.core answered 404 (unknown story id, sport or league slug). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_content_news-example}

```python
espn_content_news()
```

## espn_content_story

One story (same envelope, one headline).

**Endpoint URL:** `GET https://content.core.api.espn.com/v1/sports/news/{id}`

**Valid URL:** [https://content.core.api.espn.com/v1/sports/news/49778940](https://content.core.api.espn.com/v1/sports/news/49778940)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  | `Y` |  | Story id (headlines[].id; links.api.self.href points here). |

### Returns {#espn_content_story-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN content id of the story (e.g., 49778940). |
| `now_id` | String | ESPN Now feed identifier for the story, formed as a prefix and the content id (e.g., "1-49778940"). |
| `content_key` | String | Composite content key combining the story id with version or type segments (e.g., "49778940-1-6-1"). |
| `data_source_identifier` | String | Hexadecimal data-source identifier (DSI) ESPN assigns to the story (e.g., "57a453fcb27bb"). |
| `publishedkey` | String | Published-content key of the story, carried as a string (e.g., "49778940"). |
| `type` | String | Content type of the item (e.g., "Story"). |
| `feed_display_type` | String | Display treatment the item gets in news feeds (e.g., "Default"). |
| `headline` | String | Main headline of the story. |
| `description` | String | Short summary or teaser text for the story. |
| `title` | String | Title of the story, often identical to the headline. |
| `link_text` | String | Text used when linking to the story, which can differ from the headline. |
| `categorized` | String | UTC timestamp, in ISO 8601 form, when the story was categorized in the content system. |
| `originally_posted` | String | UTC timestamp, in ISO 8601 form, of the story's original posting date. |
| `last_modified` | String | UTC timestamp, in ISO 8601 form, when the story was last modified. |
| `published` | String | UTC timestamp, in ISO 8601 form, when the story was published. |
| `root` | String | Root sport path of the story (e.g., "soccer"). |
| `section` | String | Site section the story belongs to (e.g., "Soccer"). |
| `images` | String | JSON-encoded list of image nodes for the story, each with id, type, name, credit, height, width and URL. |
| `categories` | String | JSON-encoded list of category tags (league, team, topic) attached to the story, with ids, descriptions and links. |
| `keywords` | String | JSON-encoded list of keyword strings tagged on the story. |
| `story` | String | Full HTML body of the story, including inline placeholder tags such as <photo1>. |
| `allow_amp` | Boolean | Whether the story may be served as an AMP page. |
| `allow_ads` | Boolean | Whether ads may be shown alongside the story. |
| `allow_comments` | Boolean | Whether user comments are enabled on the story. |
| `allow_commerce` | Boolean | Whether commerce or affiliate content is allowed on the story. |
| `allow_content_reactions` | Boolean | Whether user content reactions are enabled on the story. |
| `allow_search` | Boolean | Whether the story is eligible to appear in search. |
| `byline` | String | Author credit of the story (e.g., "Chris Wright"). |
| `is_live_blog` | Boolean | Whether the story is a live blog. |
| `premium` | Boolean | Whether the story is premium (subscriber-only) content. |
| `links_api_self_href` | String | URL of the story's own resource in ESPN's content API. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link that opens the story. |
| `links_mobile_href` | String | URL of the story on ESPN's mobile site. |
| `links_web_href` | String | URL of the story on ESPN's website. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_content_story-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. Content.core answered 404 (unknown story id, sport or league slug). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_content_story-example}

```python
espn_content_story(id='49778940')
```
