---
title: "College softball — ESPN core API (v2) — Recruiting"
sidebar_label: "Recruiting"
sidebar_position: 5
description: "College softball — ESPN core API (v2) — Recruiting — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# College softball — ESPN core API (v2) — Recruiting

## espn_college_softball_recruiting_years

Recruiting years.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-softball/recruiting`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-softball/recruiting](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-softball/recruiting)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_college_softball_recruiting_years-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API recruiting year resource for a recruiting class, one per row, e.g. http://sports.core.api.espn.com/v2/sports/football/leagues/college-football/recruiting/2024. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_softball_recruiting_years-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_softball_recruiting_years-example}

```python
espn_college_softball_recruiting_years()
```

## espn_college_softball_recruiting_players

Recruiting athletes.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-softball/recruiting/{year}/athletes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-softball/recruiting/2026/athletes?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-softball/recruiting/2026/athletes?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `year` |  | `Y` |  | year path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_college_softball_recruiting_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this recruit's recruiting-class entry in the recruiting rankings. |
| `activity` | String | Activity indicator for the recruit as reported by ESPN (e.g., "1"); the digest does not define its scale. |
| `analysis` | String | JSON-encoded list of ESPN analysis entries for the recruit, each with an id and a type (e.g., "raw"). |
| `attributes` | String | JSON-encoded list of the recruit's ranking attributes, each with an abbreviation, display name, display value, name, type and numeric value (e.g., overall rank "RK"). |
| `grade` | Int64 | ESPN's numeric scouting grade for the recruit (e.g., 94). |
| `grade_display_value` | String | Scouting grade formatted as display text (e.g., "94"). |
| `recruiting_class` | Int64 | Year of the recruiting class the athlete belongs to, generally the year of high school graduation (e.g., 2026). |
| `schools` | String | JSON-encoded list of schools tied to the recruit, each with a recruiting status, a team $ref link to the ESPN Core API team resource, and a visit timestamp. |
| `athlete_alternate_id` | Int64 | Alternate numeric identifier for the recruit in ESPN's system (e.g., 5158949). |
| `athlete_display_name` | String | Recruit's full name as displayed (e.g., "Lamar Brown"). |
| `athlete_first_name` | String | Recruit's first name (e.g., "Lamar"). |
| `athlete_full_name` | String | Recruit's full name (e.g., "Lamar Brown"). |
| `athlete_height` | Float64 | Recruit's height in inches (e.g., 77.0). |
| `athlete_high_school_address_address1` | String | Street address of the recruit's high school (e.g., "46 Dalrymple Dr"). |
| `athlete_high_school_address_city` | String | City where the recruit's high school is located (e.g., "Baton Rouge"). |
| `athlete_high_school_address_state` | String | Full state name where the recruit's high school is located (e.g., "Louisiana"). |
| `athlete_high_school_address_state_abbreviation` | String | Two-letter state abbreviation for the recruit's high school location (e.g., "LA"). |
| `athlete_high_school_address_zip_code` | String | ZIP code of the recruit's high school (e.g., "70803"). |
| `athlete_high_school_id` | Int64 | ESPN identifier for the recruit's high school (e.g., 14166). |
| `athlete_high_school_name` | String | Name of the recruit's high school (e.g., "University Laboratory School"). |
| `athlete_high_school_proper_name` | String | Formal name of the recruit's high school (e.g., "University Laboratory School"). |
| `athlete_hometown_city` | String | City of the recruit's hometown (e.g., "Baton Rouge"). |
| `athlete_hometown_state` | String | Full state name of the recruit's hometown (e.g., "Louisiana"). |
| `athlete_hometown_state_abbreviation` | String | Two-letter state abbreviation of the recruit's hometown (e.g., "LA"). |
| `athlete_id` | Int64 | ESPN recruiting identifier for the athlete (e.g., 256474). |
| `athlete_last_name` | String | Recruit's last name (e.g., "Brown"). |
| `athlete_links` | String | JSON-encoded list of ESPN web links for the recruit, such as the player card, each with href, rel, text and language. |
| `athlete_position_abbreviation` | String | Abbreviation of the recruit's position (e.g., "DT"). |
| `athlete_position_id` | Int64 | ESPN identifier for the recruit's position (e.g., 7). |
| `athlete_short_name` | String | Recruit's abbreviated name, first initial and last name (e.g., "L. Brown"). |
| `athlete_weight` | Float64 | Recruit's weight in pounds (e.g., 285.0). |
| `status_description` | String | Text description of the recruit's current recruiting status (e.g., "Signed"). |
| `status_id` | Int64 | Numeric code for the recruit's current recruiting status (e.g., 3 for "Signed"). |
| `athlete_hometown_zip_code` | String | ZIP code of the recruit's hometown. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_softball_recruiting_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_softball_recruiting_players-example}

```python
espn_college_softball_recruiting_players(year=2026)
```

## espn_college_softball_recruiting_rankings

Recruiting rankings.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-softball/recruiting/{year}/rankings`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-softball/recruiting/2026/rankings](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-softball/recruiting/2026/rankings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `year` |  | `Y` |  | year path parameter. |

### Returns {#espn_college_softball_recruiting_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for a recruiting class ranking item, which the row links to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_softball_recruiting_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_softball_recruiting_rankings-example}

```python
espn_college_softball_recruiting_rankings(year=2026)
```
