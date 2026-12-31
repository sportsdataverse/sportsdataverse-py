---
title: "Package — additional Python functions — sportsdataverse-data releases"
sidebar_label: "sportsdataverse-data releases"
sidebar_position: 9
description: "Package — additional Python functions — sportsdataverse-data releases — function reference in sdv-py, the SportsDataverse Python package."
---
# Package — additional Python functions — sportsdataverse-data releases

### load_source_pbp {#load_source_pbp}

`load_source_pbp(source: 'str', seasons: 'int | list[int] | range', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load play-by-play as one source supplies it, with nothing repaired, reordered or modeled.

One row per play in the source's own order, under the source's own column names. Nested fields have dotted
names (`period.number`, `details.xCoord`) and lists are JSON text. For cleaned play-by-play use the
league's own loader, such as `load_nfl_pbp` or `load_nba_pbp`.

- **Seasons:** basketball and hockey seasons that span two years are named by the year they end (2026 is
  2025-26), football by the year it starts, and the rest by their year.
- **ESPN football** (`espn_cfb`, `espn_nfl`) and `ncaa_mfb` repeat the drive's fields on each play as
  `drive.*`.
- **MLB** (`mlb_stats_api`): a row is a plate appearance. Its pitches and runner movements are JSON text in
  `playEvents` and `runners`. The newest season is about 200 MB, so load one at a time.
- **NCAA** (`ncaa_*`): a row is a row of the printed stats.ncaa.org page and every value is text.
  `team_1` and `team_2` hold the names the page heads its two team columns with. Football prints every
  overtime of a game as `1st OT`. Baseball is Division I only, and most games from 2013 to 2016 have no
  plays.

The provider's own terms apply to the plays: the releases' CC BY 4.0 license covers only the compilation.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `source` | `str` |  | A name in `SOURCE_PBP_FIRST_SEASONS`, such as `"espn_nfl"`, `"nhl"` or `"mlb_stats_api"`. |
| `seasons` | `int \| list[int] \| range` |  | Season or seasons to load. A season with no file (`espn_mbb` has none for 2004 and 2005) is skipped with a warning. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

pl.DataFrame | pd.DataFrame: `season` (Int64, the season asked for), `source_game_id` (text, the source's game id), then the source's columns. Seasons are combined by column name, so a column the source lacks in one season is null there, and a column whose type changes between seasons takes a type that holds both (whole numbers and text become text). Without any published season asked for, an empty frame with no columns.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | The season asked for, named as the seasons argument names it. |
| `source_game_id` | String | The source's own game id. The source's own columns follow, under its own names. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `source` is not in `SOURCE_PBP_FIRST_SEASONS` (before any request). |
| `SeasonNotFoundError` | If a season is before the source's first (before any request). |
| `AssetFetchError` | If a file could not be read (a rate limit, a server error, a dropped connection). |

**Example**

```python
from sportsdataverse import load_source_pbp
plays = load_source_pbp("pwhl", 2026)
print(plays.shape)

# Which sources there are, and where each starts

from sportsdataverse.source_pbp import SOURCE_PBP_FIRST_SEASONS
print(SOURCE_PBP_FIRST_SEASONS)

# Plays per game

plays.group_by("season", "source_game_id").len()
```
