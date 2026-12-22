---
title: Boxing — Boxerbook API v1 (boxerbook.com/v1; credit with a link, 50 calls a day without a key)
sidebar_label: Boxerbook API v1 (boxerbook.com/v1; credit with a link, 50 calls a day without a key)
description: "Boxing — Boxerbook API v1 (boxerbook.com/v1; credit with a link, 50 calls a day without a key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Boxing — Boxerbook API v1 (boxerbook.com/v1; credit with a link, 50 calls a day without a key)

`sportsdataverse.boxing` — 4 endpoints.

> **Note:** Data from Boxerbook (https://boxerbook.com). Its terms ask for that credit, with a link, wherever the data is shown.

> **Note:** Runtime only, one GET a call. These routes need no key; an address gets 60 requests a minute and 50 a day, and a refused call (HTTP 429) raises `AssetFetchError`.

**See also** (this API family):

- [Boxerbook](https://boxerbook.com) — the source; credit it with a link

## boxerbook_schedule

Professional boxing bouts to come: one row per bout with both boxers, titles, venue and broadcasters.

**Endpoint URL:** `GET https://boxerbook.com/v1/schedule`

**Valid URL:** [https://boxerbook.com/v1/schedule?when=30d](https://boxerbook.com/v1/schedule?when=30d)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `when` | `when` |  |  | `Y` | Window: today, tonight, weekend or 30d. |
| `country` | `country` |  |  | `Y` | Two-letter country code of the bout, e.g. ``GB``. |
| `division` | `division` |  |  | `Y` | Division code, e.g. ``hea`` (heavyweight), ``w_fea`` (women's featherweight). |

### Returns {#boxerbook_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `bout_id` | Int64 | Boxerbook id of the bout. |
| `event_id` | Int64 | Boxerbook id of the event. |
| `date` | Date | Date of the bout. |
| `start_time` | Datetime | Start of the event, UTC; null until announced. |
| `status` | String | State of the bout, such as scheduled. |
| `venue` | String | Venue of the bout. |
| `city` | String | City of the bout. |
| `country` | String | Country of the bout, two-letter code. |
| `promoter` | String | Promoter of the event, as published. |
| `broadcasters` | List | Broadcasters showing the event. |
| `division` | String | Division code, such as hea or w_atom. |
| `scheduled_rounds` | Int64 | Rounds the bout is scheduled for. |
| `title_text` | String | Titles at stake, in words. |
| `a_id` | Int64 | Boxerbook id of boxer A. |
| `a_slug` | String | Boxer A's part of the boxerbook.com address. |
| `a_name` | String | Name of boxer A. |
| `a_country` | String | Country of boxer A, two-letter code. |
| `a_record` | String | Record of boxer A as wins-losses-draws. |
| `b_id` | Int64 | Boxerbook id of boxer B. |
| `b_slug` | String | Boxer B's part of the boxerbook.com address. |
| `b_name` | String | Name of boxer B. |
| `b_country` | String | Country of boxer B, two-letter code. |
| `b_record` | String | Record of boxer B as wins-losses-draws. |
| `forecast_a_win_probability` | Float64 | Boxerbook's probability that boxer A wins, 0 to 1. |
| `forecast_date` | Date | Date Boxerbook made its forecast. |
| `market_a_win_probability` | Float64 | Bookmakers' average probability that boxer A wins, 0 to 1. |
| `market_favorite` | String | Bookmakers' favorite: a or b. |
| `market_books` | Int64 | Number of bookmakers in the average. |
| `market_time` | Datetime | Time the odds were read, UTC. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#boxerbook_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such division: rankings take a code (`hea`, `w_fea`, `p4p`), not a name. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also past the keyless limit of 60 requests a minute and 50 a day (HTTP 429). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#boxerbook_schedule-example}

```python
boxerbook_schedule()
```

## boxerbook_results

Recent professional boxing results: one row per bout with the winner, method and round.

**Endpoint URL:** `GET https://boxerbook.com/v1/results`

**Valid URL:** [https://boxerbook.com/v1/results?days=7](https://boxerbook.com/v1/results?days=7)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `days` | `days` |  |  | `Y` | Days to look back, 1 to 14. |
| `country` | `country` |  |  | `Y` | Two-letter country code of the bout, e.g. ``GB``. |
| `division` | `division` |  |  | `Y` | Division code, e.g. ``hea`` (heavyweight), ``w_fea`` (women's featherweight). |

### Returns {#boxerbook_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `bout_id` | Int64 | Boxerbook id of the bout. |
| `event_id` | Int64 | Boxerbook id of the event. |
| `date` | Date | Date of the bout. |
| `division` | String | Division code, such as hea or w_atom. |
| `title_text` | String | Titles at stake, in words. |
| `a_id` | Int64 | Boxerbook id of boxer A. |
| `a_slug` | String | Boxer A's part of the boxerbook.com address. |
| `a_name` | String | Name of boxer A. |
| `a_country` | String | Country of boxer A, two-letter code. |
| `a_record` | String | Record of boxer A as wins-losses-draws. |
| `b_id` | Int64 | Boxerbook id of boxer B. |
| `b_slug` | String | Boxer B's part of the boxerbook.com address. |
| `b_name` | String | Name of boxer B. |
| `b_country` | String | Country of boxer B, two-letter code. |
| `b_record` | String | Record of boxer B as wins-losses-draws. |
| `winner` | String | Winner: a, b or draw. |
| `method` | String | How the bout ended, such as TKO, UD or MD. |
| `round` | Int64 | Round the bout ended in. |
| `time` | String | Time in the round when the bout ended, M:SS. |
| `confirmation` | String | How the result was confirmed: official or single_source. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#boxerbook_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such division: rankings take a code (`hea`, `w_fea`, `p4p`), not a name. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also past the keyless limit of 60 requests a minute and 50 a day (HTTP 429). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#boxerbook_results-example}

```python
boxerbook_results()
```

## boxerbook_boxer_search

Find boxers by name.

**Endpoint URL:** `GET https://boxerbook.com/v1/boxers/search`

**Valid URL:** [https://boxerbook.com/v1/boxers/search?q=canelo](https://boxerbook.com/v1/boxers/search?q=canelo)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `q` | `query` |  | `Y` |  | Name, or part of one. |

### Returns {#boxerbook_boxer_search-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `boxer_id` | Int64 | Boxerbook id of the boxer. |
| `slug` | String | Boxer's part of the boxerbook.com address. |
| `name` | String | Boxer's full name. |
| `country` | String | Country the boxer represents, two-letter code. |
| `division` | String | Division code, such as hea or w_atom. |
| `record` | String | Record as wins-losses-draws. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#boxerbook_boxer_search-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such division: rankings take a code (`hea`, `w_fea`, `p4p`), not a name. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also past the keyless limit of 60 requests a minute and 50 a day (HTTP 429). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#boxerbook_boxer_search-example}

```python
boxerbook_boxer_search(query='canelo')
```

## boxerbook_rankings

A division's rankings by Boxerbook, a sanctioning body, The Ring, the TBRB or WBAN.

**Endpoint URL:** `GET https://boxerbook.com/v1/rankings/{division}`

**Valid URL:** [https://boxerbook.com/v1/rankings/hea?publisher=boxerbook](https://boxerbook.com/v1/rankings/hea?publisher=boxerbook)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `division` | `division` |  | `Y` |  | Division code, e.g. ``hea`` (heavyweight), ``w_fea`` (women's featherweight); ``p4p`` and ``w_p4p`` are pound for pound. |
| `publisher` | `publisher` |  |  | `Y` | Whose rankings: boxerbook, wbc, wba, ibf, wbo, ring, tbrb or wban. |

### Returns {#boxerbook_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `publisher` | String | Whose ranking the row comes from. |
| `division` | String | Division code, such as hea or w_atom. |
| `division_name` | String | Name of the division. |
| `sex` | String | male or female division. |
| `list_date` | Date | Date of the ranking list. |
| `position` | Int64 | Position in the ranking. |
| `boxer_id` | Int64 | Boxerbook id of the boxer. |
| `slug` | String | Boxer's part of the boxerbook.com address. |
| `name` | String | Boxer's full name. |
| `record` | String | Record as wins-losses-draws. |
| `rating` | Float64 | Boxerbook rating; null in other publishers' lists. |
| `rating_deviation` | Float64 | Uncertainty of the Boxerbook rating. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#boxerbook_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such division: rankings take a code (`hea`, `w_fea`, `p4p`), not a name. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also past the keyless limit of 60 requests a minute and 50 a day (HTTP 429). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#boxerbook_rankings-example}

```python
boxerbook_rankings(division='hea')
```
