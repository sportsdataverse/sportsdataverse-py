---
title: "MLB — additional Python functions — Chadwick Baseball Bureau register"
sidebar_label: "Chadwick Baseball Bureau register"
sidebar_position: 5
description: "MLB — additional Python functions — Chadwick Baseball Bureau register — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — Chadwick Baseball Bureau register

### load_mlb_chadwick_countries {#load_mlb_chadwick_countries}

`load_mlb_chadwick_countries(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the Chadwick register's country code table.

License: ODC-By 1.0; credit the Chadwick Baseball Bureau when you redistribute derived data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per country.

| col_name | type | description |
|---|---|---|
| `key_iso_alpha2` | String | Two-letter ISO 3166 country code. |
| `key_iso_alpha3` | String | Three-letter ISO 3166 country code. |
| `key_ioc` | String | International Olympic Committee country code. |
| `key_fifa` | String | FIFA country code. |
| `name_full_en` | String | Country's name in English. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The file answered 404 (the register moved or renamed it). |
| `AssetFetchError` | The fetch failed (429, 5xx, a dropped connection) or returned something other than CSV. |
| `ValueError` | The file answered 400 / 422. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_chadwick_countries
countries = load_mlb_chadwick_countries()

# One code to another

countries.select("key_ioc", "key_fifa", "name_full_en")
```

### load_mlb_chadwick_links {#load_mlb_chadwick_links}

`load_mlb_chadwick_links(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the Chadwick register's ids at sites outside its main table.

License: ODC-By 1.0; credit the Chadwick Baseball Bureau when you redistribute derived data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per person and site. A person can have several rows for a site.

| col_name | type | description |
|---|---|---|
| `key_person` | String | Register person key (key_person in load_mlb_chadwick_register). |
| `source` | String | Site the id is for: tsncards (The Sporting News contract cards) or findagrave. |
| `value` | String | The person's id on that site, as text. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The file answered 404 (the register moved or renamed it). |
| `AssetFetchError` | The fetch failed (429, 5xx, a dropped connection) or returned something other than CSV. |
| `ValueError` | The file answered 400 / 422. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_chadwick_links
links = load_mlb_chadwick_links()

# Contract cards at The Sporting News

import polars as pl
cards = links.filter(pl.col("source") == "tsncards")
```

### load_mlb_chadwick_names {#load_mlb_chadwick_names}

`load_mlb_chadwick_names(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the Chadwick register's table of other names people have gone by.

License: ODC-By 1.0; credit the Chadwick Baseball Bureau when you redistribute derived data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per person and other name: birth names, legal changes, aliases and spellings.

| col_name | type | description |
|---|---|---|
| `key_person` | String | Register person key (key_person in load_mlb_chadwick_register). |
| `name_last` | String | Person's last name in the register. |
| `name_first` | String | Person's first name in the register. |
| `name_given` | String | Person's given name in the register. |
| `birth_year` | Int64 | Person's birth year. |
| `birth_month` | Int64 | Person's birth month. |
| `birth_day` | Int64 | Person's birth day. |
| `altname_type` | String | Kind of other name: alias, alt-spelling, birth, legal or anglicized. |
| `altname_lang` | String | Language code of the other name. |
| `altname_last` | String | Last name in the other form. |
| `altname_first` | String | First name in the other form. |
| `altname_given` | String | Given name in the other form. |
| `altname_matrilineal` | String | Mother's family name in the other form. |
| `altname_nick` | String | Nickname in the other form. |
| `altname_date_start` | String | Date the name came into use, as text. |
| `altname_date_end` | String | Date the name went out of use, as text. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The file answered 404 (the register moved or renamed it). |
| `AssetFetchError` | The fetch failed (429, 5xx, a dropped connection) or returned something other than CSV. |
| `ValueError` | The file answered 400 / 422. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_chadwick_names
names = load_mlb_chadwick_names()

# Everyone who played under an alias

import polars as pl
names.filter(pl.col("altname_type") == "alias")
```

### load_mlb_chadwick_register {#load_mlb_chadwick_register}

`load_mlb_chadwick_register(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the Chadwick Baseball Bureau person register (every baseball person id crosswalk).

One row per person (players, managers, umpires, coaches in any league) with their id in each
provider the register tracks, names, birth/death dates and first/last seasons. The 16
`people` shards are read from the register's GitHub repository on every call. License:
ODC-By 1.0; credit the Chadwick Baseball Bureau when you redistribute derived data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per person (about 528,000; `key_person` is unique). `key_mlbam` is Int64 and joins the Int64 MLBAM ids of `load_mlb_pbp` (`batter_id`, `pitcher_id`) and `load_mlb_statcast`; `key_npb` keeps its zero padding as Utf8. An Int64 column holding a value upstream that is not an integer comes back as Utf8 with a `SchemaDriftWarning`.

| col_name | type | description |
|---|---|---|
| `key_person` | String | Register primary person key (8 hex characters), unique per row. |
| `key_uuid` | String | Register UUID for the person. |
| `key_mlbam` | Int64 | MLB Advanced Media (MLB Stats API / Statcast) person id. |
| `key_retro` | String | Retrosheet's id for the person (player, manager, coach or umpire). |
| `key_bbref` | String | Baseball-Reference major-league player id. |
| `key_bbref_minors` | String | Baseball-Reference minor-league / register id. |
| `key_fangraphs` | Int64 | FanGraphs player id (the playerid in FanGraphs URLs and leaderboards). |
| `key_npb` | String | Nippon Professional Baseball player id, zero-padded text (8 digits). |
| `key_sr_nfl` | String | Sports-Reference pro football id, for multi-sport athletes. |
| `key_sr_nba` | String | Sports-Reference pro basketball id, for multi-sport athletes. |
| `key_sr_nhl` | String | Sports-Reference hockey id, for multi-sport athletes. |
| `key_wikidata` | String | Wikidata entity id of the person. |
| `name_last` | String | Last name as the register records it. |
| `name_first` | String | First name as commonly used. |
| `name_given` | String | Given (full first and middle) name. |
| `name_suffix` | String | Name suffix such as Jr. or III. |
| `name_matrilineal` | String | Matrilineal surname, where recorded. |
| `name_nick` | String | Nickname, where recorded. |
| `birth_year` | Int64 | Calendar year of birth. |
| `birth_month` | Int64 | Month of birth (1-12). |
| `birth_day` | Int64 | Day of the month the person was born. |
| `death_year` | Int64 | Calendar year of death; null for the living. |
| `death_month` | Int64 | Month of death (1-12); null for the living. |
| `death_day` | Int64 | Day of the month of death; null for the living. |
| `pro_played_first` | Int64 | First season played professionally. |
| `pro_played_last` | Int64 | Last season played professionally. |
| `mlb_played_first` | Int64 | First season played in the major leagues. |
| `mlb_played_last` | Int64 | Last season played in the major leagues. |
| `col_played_first` | Int64 | First season played in college. |
| `col_played_last` | Int64 | Last season played in college. |
| `pro_managed_first` | Int64 | First season managed professionally. |
| `pro_managed_last` | Int64 | Last season managed professionally. |
| `mlb_managed_first` | Int64 | First season managed in the major leagues. |
| `mlb_managed_last` | Int64 | Last season managed in the major leagues. |
| `col_managed_first` | Int64 | First season managed in college. |
| `col_managed_last` | Int64 | Last season managed in college. |
| `pro_umpired_first` | Int64 | First season umpired professionally. |
| `pro_umpired_last` | Int64 | Last season umpired professionally. |
| `mlb_umpired_first` | Int64 | First season umpired in the major leagues. |
| `mlb_umpired_last` | Int64 | Last season umpired in the major leagues. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | A shard answered 404 (the register moved or renamed its files). |
| `AssetFetchError` | A shard fetch failed (429, 5xx, a dropped connection) or returned something other than CSV. A partial register is never returned. |
| `ValueError` | A shard answered 400 / 422. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_chadwick_register
people = load_mlb_chadwick_register()

# MLBAM to Baseball-Reference / FanGraphs / Retrosheet ids for major leaguers

import polars as pl
mlb_ids = (
    load_mlb_chadwick_register()
    .filter(pl.col("key_mlbam").is_not_null() & pl.col("mlb_played_first").is_not_null())
    .select("key_mlbam", "key_bbref", "key_fangraphs", "key_retro", "name_first", "name_last")
)
```

### mlb_playerid_lookup {#mlb_playerid_lookup}

`mlb_playerid_lookup(last: 'str | None' = None, first: 'str | None' = None, *, players: 'Sequence[tuple[str, str | None]] | None' = None, fuzzy: 'bool' = False, ignore_accents: 'bool' = False, mlb_only: 'bool' = True, register: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Find players' ids (MLBAM, Retrosheet, Baseball-Reference, FanGraphs) from their names.

Names are matched whole and without regard to case, against the Chadwick Baseball Bureau
register. baseballr's `playerid_lookup()` matches part of a name (`"Trout"` also finds
`"Troutman"`); this one does not.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `last` | `str` | `None` | Last name. Leave it out when `players` is given. |
| `first` | `str` | `None` | First name as commonly used (`"Mike"`, not `"Michael"`). Without it, every player with the last name is returned. |
| `players` | `Sequence[tuple[str, str \| None]]` | `None` | Several `(last, first)` pairs to look up in one call, in place of `last` and `first`. Rows come back in the order of the pairs. |
| `fuzzy` | `bool` | `False` | When a name matches nobody, return the 5 most similar names instead. |
| `ignore_accents` | `bool` | `False` | Treat accented letters as plain ones, so `"Acuna"` finds `"Acuña"`. |
| `mlb_only` | `bool` | `True` | Search only people with a major league record (default). False searches the whole register: minor leaguers, foreign leagues, umpires and college players too. |
| `register` | `pl.DataFrame` | `None` | A register from `load_mlb_chadwick_register` to search. Without it the register is downloaded on every call, so pass one when making many lookups. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per matching player; no rows when nobody matches.

| col_name | type | description |
|---|---|---|
| `name_first` | String | First name (as commonly used) |
| `name_last` | String | Last name, suffix not included |
| `name_given` | String | Given (full first and middle) name |
| `name_suffix` | String | Name suffix (Jr., III, ...) |
| `name_nick` | String | Nickname, where the register has one |
| `birth_year` | Int64 | Year the person was born |
| `mlb_played_first` | Int64 | First season played in the major leagues |
| `mlb_played_last` | Int64 | Last season played in the major leagues |
| `key_mlbam` | Int64 | MLB Advanced Media (MLB Stats API / Statcast) person id |
| `key_retro` | String | Retrosheet person id, such as troum001 |
| `key_bbref` | String | Baseball-Reference major-league player id |
| `key_fangraphs` | Int64 | FanGraphs major-league player id, the number in the address of a player's FanGraphs page |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Neither or both of `last` and `players` were given. |
| `NoDataError` | The register moved or renamed its files. |
| `AssetFetchError` | The register could not be read. |

**Example**

```python
from sportsdataverse.mlb import mlb_playerid_lookup
mlb_playerid_lookup("Trout", "Mike")

# Several players from one download

from sportsdataverse.mlb import load_mlb_chadwick_register
people = load_mlb_chadwick_register()
mlb_playerid_lookup(players=[("Trout", "Mike"), ("Judge", "Aaron")], register=people)

# A misspelled name

mlb_playerid_lookup("Yastremski", "Carl", fuzzy=True)
```

### mlb_playerid_reverse_lookup {#mlb_playerid_reverse_lookup}

`mlb_playerid_reverse_lookup(player_ids: 'Iterable[int | str] | int | str', key_type: 'str' = 'mlbam', *, register: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Find players' names and other ids from one provider's ids.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_ids` | `Iterable[int \| str] \| int \| str` |  | One id or several. |
| `key_type` | `str` | `'mlbam'` | Whose ids they are: `"mlbam"` (MLB Stats API and Statcast, the default), `"retro"`, `"bbref"`, `"fangraphs"`, or `"any"` to look in all four. An MLBAM and a FanGraphs id can be the same number, so `"any"` can return two people for one id. |
| `register` | `pl.DataFrame` | `None` | A register from `load_mlb_chadwick_register` to search. Without it the register is downloaded on every call, so pass one when making many lookups. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per person found, in register order; an unknown id adds no row.

| col_name | type | description |
|---|---|---|
| `name_first` | String | First name (as commonly used) |
| `name_last` | String | Last name, suffix not included |
| `name_given` | String | Given (full first and middle) name |
| `name_suffix` | String | Name suffix (Jr., III, ...) |
| `name_nick` | String | Nickname, where the register has one |
| `birth_year` | Int64 | Year the person was born |
| `mlb_played_first` | Int64 | First season played in the major leagues |
| `mlb_played_last` | Int64 | Last season played in the major leagues |
| `key_mlbam` | Int64 | MLB Advanced Media (MLB Stats API / Statcast) person id |
| `key_retro` | String | Retrosheet person id, such as troum001 |
| `key_bbref` | String | Baseball-Reference major-league player id |
| `key_fangraphs` | Int64 | FanGraphs major-league player id, the number in the address of a player's FanGraphs page |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `key_type` is not one of the names above. |
| `NoDataError` | The register moved or renamed its files. |
| `AssetFetchError` | The register could not be read. |

**Example**

```python
from sportsdataverse.mlb import mlb_playerid_reverse_lookup
mlb_playerid_reverse_lookup([545361, 592450])

# From Retrosheet ids

mlb_playerid_reverse_lookup(["troum001", "judga001"], key_type="retro")
```
