---
title: "College football — additional Python functions — sportsdataverse-data releases"
sidebar_label: "sportsdataverse-data releases"
sidebar_position: 3
description: "College football — additional Python functions — sportsdataverse-data releases — function reference in sdv-py, the SportsDataverse Python package."
---
# College football — additional Python functions — sportsdataverse-data releases

### load_cfb_betting_lines {#load_cfb_betting_lines}

`load_cfb_betting_lines(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Load college football betting lines information

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

Polars dataframe containing betting lines available for the available seasons.

| col_name | type | description |
|---|---|---|
| `id` | Float64 | Id of the game in the odds data, shared by all of its rows. Equal to `game_id` on part of the 2020 and later rows, a different number before that. |
| `game_id` | Int64 | ESPN game identifier. |
| `season` | Float64 | Season (4-digit year). |
| `game_desc` | String | Human-readable description of the game, typically including team names and context. |
| `date_time` | String | Date and time of the game to which the betting line applies, as a string. |
| `market_type` | String | Geographic market type (e.g. `National`). |
| `abbr` | String | Selection/side this odds row applies to — a team abbreviation for spread and moneyline markets, or 'over'/'under' for total markets (the data is long-format, one row per book per selection per market_type). |
| `lines` | Float64 | Numeric line for this row's market — the per-side point spread for spread markets or the over/under total points for total markets; null for moneyline rows. |
| `odds` | Int64 | American-odds price for this selection — the juice/vig on spread and total rows, or the moneyline price itself on moneyline rows. |
| `opening_lines` | Float64 | Opening numeric line for this row's market (per-side spread or over/under total points) before line movement; null for moneyline rows. |
| `opening_odds` | Int64 | Opening American-odds price for this selection before line movement (vig on spread/total rows, moneyline price on moneyline rows). |
| `book` | String | Name of the sportsbook or oddsmaker that provided the betting line. |
| `season_type` | String | ESPN season type (2 = regular, 3 = postseason). |
| `week` | Int64 | Game week of the season. |
| `home_team_id` | Int64 | ESPN home team id (parsed from `home_team_ref`). |
| `away_team_id` | Int64 | ESPN away team id (parsed from `away_team_ref`). |

**Example**

```python
from sportsdataverse.cfb import load_cfb_betting_lines
lines = load_cfb_betting_lines()
print(lines.shape)

# Pandas round-trip

lines_pd = load_cfb_betting_lines(return_as_pandas=True)
lines_pd.head()

# Pipeline next step (filter to one provider in 2023)

import polars as pl
consensus_2023 = load_cfb_betting_lines().filter(
    (pl.col("season") == 2023) & (pl.col("provider") == "consensus")
)
```

### load_cfb_rosters_crosswalk {#load_cfb_rosters_crosswalk}

`load_cfb_rosters_crosswalk(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Load the current ESPN x Fox CFB rosters crosswalk (single snapshot).

Unlike the per-season `load_cfb_teams_crosswalk` / `load_cfb_schedule_crosswalk`
loaders, this one is **season-less**: ESPN's and Fox's team-roster endpoints
only expose the *current* roster, so the published artifact is a single
snapshot rather than a historical per-season series. It is built by
`cfbfastR-cfb-data`'s `scripts/build_cfb_crosswalk.py` (which fans the
per-team `sportsdataverse.cfb.cfb_rosters_crosswalk` builder out over
the current season's ESPN<->Fox team-id pairs) and refreshed on that repo's
cadence.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

one row per matched player, carrying `espn_team_id` / `fox_team_id` provenance plus each provider's athlete id, name, jersey, position, and the `match_method` / `matched_sources` flags.

| col_name | type | description |
|---|---|---|
| `espn_team_id` | Int64 | ESPN team id of the roster the player was matched on (e.g., 194), carried as provenance for the ESPN<->Fox team pair. |
| `fox_team_id` | String | Fox Sports team id paired with the ESPN team for the roster crosswalk, stored as text. |
| `person_key` | String | Normalized player-name join key: 'Last, First' flipped, lowercased, ASCII-folded, punctuation stripped and runs of initials merged, so 'C.J.' and 'CJ' both give 'cj' (e.g. 'josh brown'). |
| `espn_athlete_id` | Int64 | ESPN athlete id of the player; null when the player is not on the ESPN roster. |
| `fox_athlete_id` | String | Fox Sports athlete id of the player, stored as text; null when the player has no Fox roster match. |
| `yahoo_athlete_id` | String | Yahoo Sports player id, such as "ncaaf.p.336280"; null when the player has no Yahoo roster match. |
| `name` | String | Player's name as the matched rosters list it. |
| `espn_jersey` | String | Jersey number from the ESPN roster, stored as text. |
| `fox_jersey` | String | Jersey number from the Fox Sports roster; empty in the published file. |
| `espn_position` | String | Position abbreviation from the ESPN roster (e.g., 'QB'); null when the player is not on the ESPN roster. |
| `fox_position` | String | Position abbreviation from the Fox Sports roster (e.g. 'QB', 'OL', 'DB'); null when the player has no Fox roster match or Fox lists no position. |
| `yahoo_position` | String | Position abbreviation from the Yahoo Sports roster; null when the player has no Yahoo roster match. |
| `match_method` | String | How the rosters were joined: "name" when the player was matched on name, "unmatched" when only one roster lists the player. |
| `matched_sources` | String | Rosters that list the player, joined with a plus sign, such as "espn+fox+yahoo", "espn+fox" or "yahoo". |

**Example**

```python
from sportsdataverse.cfb import load_cfb_rosters_crosswalk
xwalk = load_cfb_rosters_crosswalk()
print(xwalk.shape)

# Pandas round-trip

xwalk_pd = load_cfb_rosters_crosswalk(return_as_pandas=True)

# Pipeline next step (one team's ESPN<->Fox athlete map)

import polars as pl
osu = load_cfb_rosters_crosswalk().filter(pl.col("espn_team_id") == 194)
```
