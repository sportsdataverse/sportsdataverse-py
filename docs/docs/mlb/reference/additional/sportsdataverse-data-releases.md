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

### mlb_spin_direction_comparison {#mlb_spin_direction_comparison}

`mlb_spin_direction_comparison(season: 'int', pitch_a: 'str' = 'FF', pitch_b: 'str' = 'CH', *, min_pitches: 'int' = 100, pitcher_view: 'bool' = True, board: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Compare the spin direction of two pitches for every pitcher who throws both.

A pair whose spin leaves the hand in the same or the opposite direction, then moves apart, is hard to tell
apart. Each direction is given twice: as measured by Hawk-Eye at release, and as inferred from the
pitch's movement. Directions are degrees clockwise from 12 o'clock on a clock face (30 degrees is 1:00), and each
difference is `pitch_b` minus `pitch_a` the short way round, so 180 is a mirrored pair.

Built from Savant's spin direction leaderboard (`load_mlb_savant_leaderboard("spin_direction")`, 2020 on),
which lists a pitch only when the pitcher threw it often enough to qualify (324 times at least in 2026).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season, 2020 or later. |
| `pitch_a` | `str` | `'FF'` | First pitch, as a Savant code (`"FF"`) or name (`"4-Seam Fastball"`). |
| `pitch_b` | `str` | `'CH'` | Second pitch. It must differ from `pitch_a`. |
| `min_pitches` | `int` | `100` | Fewest times a pitcher must have thrown each of the two. Below the leaderboard's own minimum it changes nothing. |
| `pitcher_view` | `bool` | `True` | True (default) gives directions as the pitcher sees them, False as the batter does, which mirrors them left to right. |
| `board` | `pl.DataFrame` | `None` | A spin direction leaderboard to use in place of the archived one, such as `mlb_statcast_leaderboard_spin_direction()` returns. Only the rows of `season` are used. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

One row per pitcher, the closest measured directions first.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the comparison covers |
| `player_id` | Int64 | Pitcher's MLB id |
| `player_name` | String | Pitcher, last name first |
| `pitch_hand` | String | Throwing hand, R or L |
| `pitch_a` | String | First pitch's Savant code |
| `pitch_b` | String | Second pitch's Savant code |
| `n_pitches_a` | Int64 | Times the first pitch was thrown |
| `n_pitches_b` | Int64 | Times the second pitch was thrown |
| `release_speed_a` | Float64 | First pitch's average speed, mph |
| `release_speed_b` | Float64 | Second pitch's average speed, mph |
| `spin_rate_a` | Int64 | First pitch's average spin, rpm |
| `spin_rate_b` | Int64 | Second pitch's average spin, rpm |
| `movement_inches_a` | Float64 | First pitch's average movement, inches |
| `movement_inches_b` | Float64 | Second pitch's average movement, inches |
| `active_spin_a` | Float64 | Share of the first pitch's spin that makes it move, 0 to 1 |
| `active_spin_b` | Float64 | Share of the second pitch's spin that makes it move, 0 to 1 |
| `measured_direction_a` | Float64 | First pitch's spin direction measured at release, degrees |
| `measured_direction_b` | Float64 | Second pitch's spin direction measured at release, degrees |
| `inferred_direction_a` | Float64 | First pitch's spin direction inferred from its movement, degrees |
| `inferred_direction_b` | Float64 | Second pitch's spin direction inferred from its movement, degrees |
| `measured_diff` | Float64 | Second pitch's measured direction minus the first's, degrees, the short way round: from -180 up to, not including, 180 |
| `inferred_diff` | Float64 | Second pitch's inferred direction minus the first's, degrees, the short way round: from -180 up to, not including, 180 |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | An unknown pitch, or the same pitch twice (before any request). |
| `SeasonNotFoundError` | The season is before 2020. |

**Example**

```python
from sportsdataverse.mlb import mlb_spin_direction_comparison
mlb_spin_direction_comparison(2026)

# Mirrored fastballs and curveballs

pairs = mlb_spin_direction_comparison(2026, "FF", "CU")
pairs.filter(pairs["measured_diff"].abs() > 165)
```
