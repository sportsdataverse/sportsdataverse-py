---
title: "Soccer (all) — additional Python functions — International soccer results (CC0)"
sidebar_label: "International soccer results (CC0)"
sidebar_position: 5
description: "Soccer (all) — additional Python functions — International soccer results (CC0) — function reference in sdv-py, the SportsDataverse Python package."
---
# Soccer (all) — additional Python functions — International soccer results (CC0)

### load_soccer_international_former_names {#load_soccer_international_former_names}

`load_soccer_international_former_names(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the earlier names of national teams that the other files list under their current name.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

pl.DataFrame | pd.DataFrame: one row per former name. The source's notes do not define these columns.

| col_name | type | description |
|---|---|---|
| `current` | String | Team's current name, the one the other international results files use. |
| `former` | String | An earlier name of the same team. |
| `start_date` | Date | First date of the earlier name, as the source lists it (its notes do not define the column). |
| `end_date` | Date | Last date of the earlier name, as the source lists it (its notes do not define the column). |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | If the file is gone (404). |
| `AssetFetchError` | If the file could not be read (a rate limit, a server error, a dropped connection), is not a CSV, or lacks a column. |

**Example**

```python
from sportsdataverse.soccer import load_soccer_international_former_names
print(load_soccer_international_former_names())
```

### load_soccer_international_goalscorers {#load_soccer_international_goalscorers}

`load_soccer_international_goalscorers(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load goals scored in men's internationals since 1916, one row per goal.

Not every match in `load_soccer_international_results` has its goals here, so a player's rows are not a
career total.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

pl.DataFrame | pd.DataFrame: one row per goal. `scorer`, `minute` and `assist` are null where the source has `NA`; `assist` is null in most rows.

| col_name | type | description |
|---|---|---|
| `date` | Date | Date of the match. |
| `home_team` | String | Home team, under the name it has now. |
| `away_team` | String | Away team, under the name it has now. |
| `team` | String | Team the goal counts for. |
| `scorer` | String | Name of the player who scored; null where the source has NA. |
| `minute` | Int64 | Minute of the goal as the source gives it; the source's notes do not define it. Null where the source has NA. |
| `own_goal` | Boolean | True if the goal was an own goal. |
| `penalty` | Boolean | True if the goal was a penalty. |
| `assist` | String | Name of the player with the assist. The source's notes do not describe it, and it is null in most rows. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | If the file is gone (404). |
| `AssetFetchError` | If the file could not be read (a rate limit, a server error, a dropped connection), is not a CSV, or lacks a column. |

**Example**

```python
from sportsdataverse.soccer import load_soccer_international_goalscorers
goals = load_soccer_international_goalscorers()
print(goals.tail())

# Penalties by scorer

import polars as pl
goals.filter(pl.col("penalty") == True)["scorer"].value_counts(sort=True).head(10)
```

### load_soccer_international_results {#load_soccer_international_results}

`load_soccer_international_results(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load every men's full international since 1872, one row per match.

Scores include extra time and leave out penalty shootouts, which are in
`load_soccer_international_shootouts`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

pl.DataFrame | pd.DataFrame: one row per match, in the file's order (by date).

| col_name | type | description |
|---|---|---|
| `date` | Date | Date of the match. |
| `home_team` | String | Home team, under the name it has now. |
| `away_team` | String | Away team, under the name it has now. |
| `home_score` | Int64 | Home team's goals, extra time included and penalty shootouts left out. |
| `away_score` | Int64 | Away team's goals, extra time included and penalty shootouts left out. |
| `tournament` | String | Name of the tournament, such as 'FIFA World Cup' or 'Friendly'. |
| `city` | String | City, town or administrative unit where the match was played. |
| `country` | String | Country where the match was played, under its name at the time. |
| `neutral` | Boolean | True if the match was played at a neutral venue. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | If the file is gone (404). |
| `AssetFetchError` | If the file could not be read (a rate limit, a server error, a dropped connection), is not a CSV, or lacks a column. |

**Example**

```python
from sportsdataverse.soccer import load_soccer_international_results
results = load_soccer_international_results()
print(results.shape)

# World Cup matches

import polars as pl
results.filter(pl.col("tournament") == "FIFA World Cup").tail()
```

### load_soccer_international_shootouts {#load_soccer_international_shootouts}

`load_soccer_international_shootouts(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the penalty shootouts of men's internationals since 1967, one row per shootout.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

pl.DataFrame | pd.DataFrame: one row per shootout. `first_shooter` is null where the source does not record it, which is most rows.

| col_name | type | description |
|---|---|---|
| `date` | Date | Date of the match. |
| `home_team` | String | Home team, under the name it has now. |
| `away_team` | String | Away team, under the name it has now. |
| `winner` | String | Team that won the penalty shootout. |
| `first_shooter` | String | Team that took the first penalty of the shootout; null where the source has none. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | If the file is gone (404). |
| `AssetFetchError` | If the file could not be read (a rate limit, a server error, a dropped connection), is not a CSV, or lacks a column. |

**Example**

```python
from sportsdataverse.soccer import load_soccer_international_shootouts
shootouts = load_soccer_international_shootouts()
print(shootouts.tail())

# Most shootouts won

shootouts["winner"].value_counts(sort=True).head(10)
```
