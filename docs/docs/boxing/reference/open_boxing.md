---
title: Boxing — Open Boxing title history (openboxing.org; MIT License)
sidebar_label: Open Boxing title history (openboxing.org; MIT License)
description: "Boxing — Open Boxing title history (openboxing.org; MIT License) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 11
toc_max_heading_level: 2
---
# Boxing — Open Boxing title history (openboxing.org; MIT License)

`sportsdataverse.boxing` — 4 endpoints.

> **Note:** Data from Open Boxing (https://openboxing.org), copyright its authors, MIT License. The project calls itself early and expects mistakes.

> **Note:** Each function reads one static file holding the whole table, back to the 1880s: filter the frame rather than calling again. No key.

**See also** (this API family):

- [Open Boxing](https://openboxing.org) — the open data project behind these functions (MIT License)

## open_boxing_bouts

Every world title bout since the 1880s: boxers, result, method, rounds, titles and place.

**Endpoint URL:** `GET https://openboxing.org/api/bouts/all/index.json`

**Valid URL:** [https://openboxing.org/api/bouts/all/index.json](https://openboxing.org/api/bouts/all/index.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#open_boxing_bouts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `bout_id` | Int64 | Open Boxing bout id. |
| `date` | Date | Date of the bout. |
| `status` | String | FINISHED or SCHEDULED. |
| `weight_class` | String | Name of the weight class. |
| `weight_limit_lb` | String | Class limit in pounds, as text (175+ for heavyweight). |
| `boxer_a_id` | Int64 | Open Boxing id of boxer A. |
| `boxer_a_name` | String | Name of boxer A. |
| `boxer_a_birth_date` | Date | Date of birth of boxer A. |
| `boxer_b_id` | Int64 | Open Boxing id of boxer B. |
| `boxer_b_name` | String | Name of boxer B. |
| `boxer_b_birth_date` | Date | Date of birth of boxer B. |
| `winner` | String | BOXER A, BOXER B, DRAW or NO CONTEST; null before the bout. |
| `method` | String | How the bout ended, such as KO, TKO, UD or DQ. |
| `total_rounds` | Int64 | Rounds boxed; null for a scheduled bout. |
| `scheduled_rounds` | Int64 | Rounds the bout was scheduled for. |
| `titles` | List | Organizations whose title was at stake. |
| `location_id` | Int64 | Open Boxing id of the place. |
| `venue` | String | Venue of the bout. |
| `locality` | String | City and region of the bout. |
| `country` | String | Country of the bout. |
| `latitude` | Float64 | Latitude of the venue in degrees. |
| `longitude` | Float64 | Longitude of the venue in degrees. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#open_boxing_bouts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#open_boxing_bouts-example}

```python
open_boxing_bouts()
```

## open_boxing_scheduled_bouts

World title bouts to come.

**Endpoint URL:** `GET https://openboxing.org/api/bouts/scheduled/index.json`

**Valid URL:** [https://openboxing.org/api/bouts/scheduled/index.json](https://openboxing.org/api/bouts/scheduled/index.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#open_boxing_scheduled_bouts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `bout_id` | Int64 | Open Boxing bout id. |
| `date` | Date | Date of the bout. |
| `status` | String | FINISHED or SCHEDULED. |
| `weight_class` | String | Name of the weight class. |
| `weight_limit_lb` | String | Class limit in pounds, as text (175+ for heavyweight). |
| `boxer_a_id` | Int64 | Open Boxing id of boxer A. |
| `boxer_a_name` | String | Name of boxer A. |
| `boxer_a_birth_date` | Date | Date of birth of boxer A. |
| `boxer_b_id` | Int64 | Open Boxing id of boxer B. |
| `boxer_b_name` | String | Name of boxer B. |
| `boxer_b_birth_date` | Date | Date of birth of boxer B. |
| `winner` | String | BOXER A, BOXER B, DRAW or NO CONTEST; null before the bout. |
| `method` | String | How the bout ended, such as KO, TKO, UD or DQ. |
| `total_rounds` | Int64 | Rounds boxed; null for a scheduled bout. |
| `scheduled_rounds` | Int64 | Rounds the bout was scheduled for. |
| `titles` | List | Organizations whose title was at stake. |
| `location_id` | Int64 | Open Boxing id of the place. |
| `venue` | String | Venue of the bout. |
| `locality` | String | City and region of the bout. |
| `country` | String | Country of the bout. |
| `latitude` | Float64 | Latitude of the venue in degrees. |
| `longitude` | Float64 | Longitude of the venue in degrees. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#open_boxing_scheduled_bouts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#open_boxing_scheduled_bouts-example}

```python
open_boxing_scheduled_bouts()
```

## open_boxing_reigns

Every world title reign: champion, title, start, end and how it ended.

**Endpoint URL:** `GET https://openboxing.org/api/reigns/all/index.json`

**Valid URL:** [https://openboxing.org/api/reigns/all/index.json](https://openboxing.org/api/reigns/all/index.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#open_boxing_reigns-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `reign_id` | Int64 | Open Boxing id of the reign. |
| `champion_id` | Int64 | Open Boxing boxer id of the champion. |
| `champion_name` | String | Champion's full name. |
| `weight_class` | String | Name of the weight class. |
| `organization` | String | Code of the sanctioning organization, such as WBA. |
| `organization_name` | String | Full name of the sanctioning organization. |
| `title_active` | Boolean | True when the title still exists. |
| `begins` | Date | First day of the reign. |
| `ends` | Date | Last day of the reign; null for a current champion. |
| `end_reason` | String | How the reign ended, such as lost, stripped or vacated. |
| `current` | Boolean | True for a reign that has not ended. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#open_boxing_reigns-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#open_boxing_reigns-example}

```python
open_boxing_reigns()
```

## open_boxing_champions

Every world champion with birth date.

**Endpoint URL:** `GET https://openboxing.org/api/champions/all/index.json`

**Valid URL:** [https://openboxing.org/api/champions/all/index.json](https://openboxing.org/api/champions/all/index.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#open_boxing_champions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `champion_id` | Int64 | Open Boxing boxer id of the champion. |
| `champion_name` | String | Champion's full name. |
| `first_name` | String | Champion's first name. |
| `last_name` | String | Champion's last name. |
| `short_name` | String | Name used in tables, usually the last name. |
| `birth_date` | Date | Champion's date of birth. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#open_boxing_champions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#open_boxing_champions-example}

```python
open_boxing_champions()
```
