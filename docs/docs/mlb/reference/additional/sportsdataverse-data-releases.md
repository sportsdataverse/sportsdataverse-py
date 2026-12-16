---
title: "MLB — additional Python functions — sportsdataverse-data releases"
sidebar_label: "sportsdataverse-data releases"
sidebar_position: 2
description: "MLB — additional Python functions — sportsdataverse-data releases — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — sportsdataverse-data releases

### load_mlb_savant_leaderboard {#load_mlb_savant_leaderboard}

`load_mlb_savant_leaderboard(board: 'str', seasons: 'int | list[int] | range', return_as_pandas: 'bool' = False) -> 'Any'`

Load one Baseball Savant leaderboard from its `mlb_savant_<board>` release, one file per season.

The archived counterpart of the live `mlb_statcast_leaderboard_<board>` wrappers: every season a
board offers, as Savant served it on the capture date the release notes give. Savant's own columns
follow `season` and `variant` (the player type, position or metric view; most boards with
one view call it `all`). Filter to one `variant` before counting players.

Five boards need care: `outs_above_average` has one variant per position beside `all`, and some
players appear only under a position; `swing_take` holds only the 300 players with the most pitches per variant and
season; `home_runs` counts the postseason; `year_to_year` repeats each player's values for every
season in every file, so read one season at a time; `park_factors` is a rolling 3-year window ending
in the file's season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `board` | `str` |  | A `MLB_SAVANT_BOARDS` name, such as `"expected_stats"` or `"catcher_framing"`. |
| `seasons` | `int \| list[int] \| range` |  | Season or seasons to load. A season with no file (`year_to_year` has none for the newest season) is skipped with a warning. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

`season`, `variant` and the board's columns; seasons are unioned, and a column Savant added later is null before it. Player and team ids are Int64. Without any published season asked for, an empty frame with no columns.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `board` is not one of `MLB_SAVANT_BOARDS` (before any request). |
| `SeasonNotFoundError` | If a season is before the board's first. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_savant_leaderboard
df = load_mlb_savant_leaderboard("expected_stats", seasons=[2025, 2026])
batters = df.filter(df["variant"] == "batter")
```
