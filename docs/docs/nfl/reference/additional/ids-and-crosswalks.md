---
title: "NFL — additional Python functions — IDs and crosswalks"
sidebar_label: "IDs and crosswalks"
sidebar_position: 35
description: "NFL — additional Python functions — IDs and crosswalks — function reference in sdv-py, the SportsDataverse Python package."
---
# NFL — additional Python functions — IDs and crosswalks

### build_nfl_players {#build_nfl_players}

`build_nfl_players(*, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Build an SDV-native NFL players frame from ESPN's public athletes endpoint.

Walks ESPN's public NFL athletes index
(`sports.core.api.espn.com/v2/sports/football/leagues/nfl/athletes`),
resolves each athlete's detail resource, flattens it onto the SDV-native
players schema, **dedups to the highest numeric `espn_id` per
`(full_name, birth_date)`** (the ESPN ~2007 4-digit -> 7-digit id
migration left some players with two ids), and enriches `gsis_id` +
other cross-IDs by a best-effort join against
`sportsdataverse.nfl.load_nfl_players`.

This is the **public ESPN-athletes tier only** — a partial mirror of
nflverse's full seven-source `players.parquet` (three of those sources,
PFR / OTC / PFF, require private credentials). ESPN-native rows with no
nflverse match keep only their ESPN fields (cross-IDs left null). For the
full identity master prefer `sportsdataverse.nfl.load_nfl_players`;
use `build_nfl_players` when you need an SDV-native frame that depends
only on the live public ESPN API.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If `True`, return a `pandas.DataFrame`; otherwise a `polars.DataFrame` (default). |

**Returns**

A one-row-per-player `DataFrame` with the documented schema (`espn_id`, `full_name`, `first_name`, `last_name`, `position`, `team`, `jersey`, `height`, `weight`, `birth_date`, `status`, `headshot_url`, `gsis_id`, `esb_id`, `pfr_id`, `pff_id`, `smart_id`, `college`). An empty fetch yields a zero-row frame carrying the same column set.

| col_name | type | description |
|---|---|---|
| `espn_id` | String | ESPN ID - usual format is an integer with ~5 digits |
| `full_name` | String | Full name as per NFL.com |
| `first_name` | String | First name of player |
| `last_name` | String | Last name of player |
| `position` | String | Primary position as reported by NFL.com |
| `team` | String | NFL team. Uses official abbreviations as per NFL.com |
| `jersey` | String | Jersey number of the player as listed by ESPN, stored as text. |
| `height` | Float64 | Official height, in inches |
| `weight` | Float64 | Official weight, in pounds |
| `birth_date` | String | Player birth date (sourced from NFL. Other sources may differ) |
| `status` | String | Player's roster status as reported by ESPN, stored as text. |
| `headshot_url` | String | A URL string that points to player photos used by NFL.com (or sometimes ESPN) |
| `gsis_id` | String | Game Stats and Info Service ID: the primary ID for play-by-play data. |
| `esb_id` | String | Player ID for Elias Sports Bureau |
| `pfr_id` | String | Pro-Football-Reference ID for player |
| `pff_id` | String | Pro Football Focus ID - usually an integer with between 3 and 6 digits. |
| `smart_id` | String | SMART ID for player (that's in raw pbp. It includes a hashed ESB_ID) |
| `college` | String | Official college (usually the last one attended) |

**Raises**

| Exception | Description |
|---|---|
| `AssetFetchError` | An athletes index page failed after retries (a 403, 429 or 5xx, an empty or non-JSON 200, or a connection failure). |
| `CrosswalkSourceError` | Every athlete detail fetch failed; isolated failures are skipped and logged instead. |

**Example**

```python
from sportsdataverse.nfl import build_nfl_players
players = build_nfl_players()
print(players.shape)

# Pandas output

df = build_nfl_players(return_as_pandas=True)

# Pipeline next step (one line)

import polars as pl
build_nfl_players().filter(pl.col("position") == "QB").head()
```

### nfl_player_moves {#nfl_player_moves}

`nfl_player_moves(seasons: 'int | list[int] | bool | None' = None, *, espn: 'pl.DataFrame | None' = None, yahoo: 'pl.DataFrame | None' = None, players: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

List NFL roster moves as one row per player and move, from ESPN's and Yahoo's feeds together.

Reads the saved feeds (`load_nfl_espn_transactions` and `load_nfl_transactions`), splits ESPN's day entries into
players and moves, drops Yahoo's second copy of a trade or claim, and joins the two where they report the same
player, club and kind of move within three days (two weeks for a trade). A move only one feed has is kept. Coaches and
staff, and rows with no date, are left out.

`move` is one of `signed`, `re_signed`, `extended`, `tendered`, `reserve_future`,
`signed_practice_squad`, `signed_from_practice_squad`, `elevated`, `activated`, `return_window`,
`claimed`, `traded`, `waived`, `waived_injured`, `released`, `injured_reserve`,
`injured_reserve_return`, `returned_to_practice_squad`, `physically_unable`,
`non_football_injury`, `reserve_list`, `reverted`, `suspended`, `reinstated`, `retired`,
`free_agent`, `contract_expired` or `other`.

Neither feed is complete. ESPN's lists about three in four traded players, so use `load_nfl_trades` for trades.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int] \| bool \| None` | `None` | Seasons to read, as the starting year (2026 = 2026-27). `None` is the current one, `True` all. Not used for a feed passed in. |
| `espn` | `DataFrame \| None` | `None` | A frame shaped like `load_nfl_espn_transactions()`, in place of reading it. |
| `yahoo` | `DataFrame \| None` | `None` | A frame shaped like `load_nfl_transactions()`, in place of reading it. |
| `players` | `DataFrame \| None` | `None` | A frame shaped like `load_nfl_players()`, in place of reading it. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

pl.DataFrame or pandas.DataFrame: One row per player and move, by date. The date is ESPN's where both have the move. `team_id` and `from_team_id` are ESPN's club ids.

| col_name | type | description |
|---|---|---|
| `transaction_date` | Date | Day of the move; ESPN's where both feeds have it. |
| `move` | String | Kind of move, from the list above. |
| `team_id` | Int64 | ESPN id of the club that made the move; of a trade or claim, the new club. Null if unclear. |
| `from_team_id` | Int64 | ESPN id of the club a traded or claimed player left, where a feed names it. |
| `player_name` | String | Name as Yahoo gives it, else as ESPN's entry does. |
| `position` | String | Position as the feed gives it. |
| `gsis_id` | String | nflverse player id; null when the name fits no player or several. |
| `yahoo_player_id` | String | Yahoo player id (Yahoo only). |
| `in_espn` | Boolean | True when ESPN's feed has the move. |
| `in_yahoo` | Boolean | True when Yahoo's feed has the move. |
| `espn_text` | String | ESPN's sentence. |
| `yahoo_text` | String | Yahoo's sentence. |
| `espn_transaction_key` | String | Key of the row in `load_nfl_espn_transactions`. |
| `yahoo_transaction_key` | String | Key of the row in `load_nfl_transactions`. |

**Raises**

| Exception | Description |
|---|---|
| `SeasonNotFoundError` | If a requested season is before 2026. |
| `NoDataError` | If a requested season has no published file. |

**Example**

```python
from sportsdataverse.nfl import nfl_player_moves
moves = nfl_player_moves(2026)
print(moves.group_by("move").len().sort("len", descending=True))

# Players one club brought in

import polars as pl
joined = ["signed", "signed_from_practice_squad", "claimed", "traded"]
print(moves.filter(pl.col("team_id") == 9, pl.col("move").is_in(joined)))
```

### nfl_players_crosswalk {#nfl_players_crosswalk}

`nfl_players_crosswalk(*, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Pure-consumer ID crosswalk sliced from `load_nfl_players`.

Reads nflverse's published players master and projects it down to just the
cross-system identifier columns it carries (`gsis_id`, `esb_id`,
`espn_id`, `pfr_id`, `pff_id`, `otc_id`, `nfl_id`, `smart_id` —
whichever the parquet exposes) plus `full_name` and `position`, deduped
on `gsis_id`. The players master has no Yahoo or CBS ids, so `yahoo_id`
and `cbs_id` are joined on `gsis_id` from
`load_nfl_ff_playerids` (DynastyProcess). A `gsis_id` that
DynastyProcess lists twice is ambiguous upstream and gets null provider ids.
It is a convenience for joining identity IDs onto PBP / rosters / stats
frames without carrying the full ~40-column master.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If `True`, return a `pandas.DataFrame`; otherwise a `polars.DataFrame` (default). |

**Returns**

A one-row-per-`gsis_id` `DataFrame` of cross-system IDs (all `Utf8`) + `full_name` / `position`, with `yahoo_id` / `cbs_id` null where DynastyProcess has no unambiguous match (or its load fails, with a `UserWarning`). An absent (404) or empty players asset yields a zero-row frame carrying the same column set.

| col_name | type | description |
|---|---|---|
| `full_name` | String | Full name as per NFL.com |
| `position` | String | Primary position as reported by NFL.com |
| `gsis_id` | String | Game Stats and Info Service ID: the primary ID for play-by-play data. |
| `esb_id` | String | Player ID for Elias Sports Bureau |
| `espn_id` | String | ESPN ID - usual format is an integer with ~5 digits |
| `pfr_id` | String | Pro-Football-Reference ID for player |
| `pff_id` | String | Pro Football Focus ID - usually an integer with between 3 and 6 digits. |
| `otc_id` | String | Over the Cap ID for player |
| `nfl_id` | String | NFL ID of player (this is used in Big Data Bowl Data) |
| `smart_id` | String | SMART ID for player (that's in raw pbp. It includes a hashed ESB_ID) |
| `yahoo_id` | String | Yahoo ID - usual format is an integer with ~5 digits |
| `cbs_id` | String | CBS ID - usual format is an integer with ~ 7 digits. |

**Raises**

| Exception | Description |
|---|---|
| `AssetFetchError` | The players master could not be fetched (403, rate limit, 5xx): a zero-row crosswalk would null every id in a join. |

**Example**

```python
from sportsdataverse.nfl import nfl_players_crosswalk
xwalk = nfl_players_crosswalk()
print(xwalk.columns)

# Join nflverse IDs onto a PBP frame (one line)

pbp.join(nfl_players_crosswalk(), left_on="passer_player_id", right_on="gsis_id", how="left")
```
