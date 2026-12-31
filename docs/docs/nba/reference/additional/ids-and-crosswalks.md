---
title: "NBA — additional Python functions — IDs and crosswalks"
sidebar_label: "IDs and crosswalks"
sidebar_position: 32
description: "NBA — additional Python functions — IDs and crosswalks — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — IDs and crosswalks

### nba_bbref_player_ids {#nba_bbref_player_ids}

`nba_bbref_player_ids(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Basketball-Reference player id for each nba.com player id.

The list covers 5,008 players, 1946-47 to December 2024; 4,990 have an id. Players who arrived after that
are not in it. Eighteen ids are empty because the source gives one id to two players, names the wrong
player or has none. Ids are never built from a player's name.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per nba.com player: `player_id` (Int64), `player_name` (nba.com's), `bbref_player_id` (null when not known; no id appears twice), `match_method` (`by_name`: the source matched the names; `by_hand`: the source's author typed the id in; `unresolved`: no id) and `note` (why an id is empty).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | nba.com player id. |
| `player_name` | String | nba.com's name for the player. |
| `bbref_player_id` | String | Basketball-Reference player id (null when not known; no id appears twice). |
| `match_method` | String | How the pair was made: by_name (the source matched the names), by_hand (its author typed the id in) or unresolved (no id). |
| `note` | String | Why the id is empty; null when there is an id. |

**Example**

```python
from sportsdataverse.nba import nba_bbref_player_ids
ids = nba_bbref_player_ids()

# Add the id to player game logs

from sportsdataverse.nba import load_nba_stats_player_game_logs
logs = load_nba_stats_player_game_logs([2024])
logs.join(ids.select("player_id", "bbref_player_id"), on="player_id", how="left")

# The player crosswalk keeps nba.com ids as text, so cast first

import polars as pl
from sportsdataverse.nba import load_nba_player_crosswalk
xwalk = load_nba_player_crosswalk([2024]).with_columns(player_id=pl.col("nba_player_id").cast(pl.Int64))
xwalk.join(ids.select("player_id", "bbref_player_id"), on="player_id", how="left")

# The empty ids and why

ids.filter(pl.col("match_method") == "unresolved")
```

### nba_crosswalks_from_archive {#nba_crosswalks_from_archive}

`nba_crosswalks_from_archive(season: 'int', espn_schedule: 'pl.DataFrame', espn_game_rosters: 'pl.DataFrame', stats_dir: 'str | Path', min_confidence: 'float' = 0.92, *, fox: 'bool' = False, fox_games: 'bool' = False, alt_root: 'str | Path | None' = None) -> 'dict[str, pl.DataFrame]'`

Build the NBA team, schedule and player crosswalks for a past season, offline.

Use the season's ESPN schedule and game rosters (2002+) with local
stats.nba.com `boxscoretraditionalv3` files. Prefer the played date
in `leaguegamelog` to the original date in `boxscoresummaryv2`.

Teams pair by shared home/away dates (`game_dates`, confidence is
the fraction of ESPN dates shared). Games join on US-Eastern date and
home and away team ids. Exhibition games stay in the schedule only.
Players match by normalized name and jersey within a game and team.
Reordered names (`name_order`) must be unique among unmatched players.
Each ESPN athlete gets one row per team, with `match_confidence` equal
to the fraction of matched games agreeing on the chosen NBA id.

NBA Yahoo team and game ids are computed from 2014 onward.
Live lookups are off by default. Provider failures log a warning
and leave missing ids null.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season, ending year (`2025` = 2024-25). |
| `espn_schedule` | `DataFrame` |  | That season's ESPN schedule parquet. |
| `espn_game_rosters` | `DataFrame` |  | That season's ESPN game rosters parquet. |
| `stats_dir` | `str \| Path` |  | The stats archive's `json` root. |
| `min_confidence` | `float` | `0.92` | Jaro-Winkler floor for a fuzzy player match. |
| `fox` | `bool` | `False` | Fetch live Fox team ids by normalized name for any season. Live rosters supply player ids only for the current season. |
| `fox_games` | `bool` | `False` | Query the Fox scoreboard once per game date. Match on US-Eastern date and both teams in either order, using Fox team ids when available or the season's ESPN names. |
| `alt_root` | `str \| Path \| None` | `None` | Local `*-alt-data` checkout. Fill missing Fox and Yahoo player ids from the season's `{provider}/games` and `{provider}/game_rosters` parquet using date, team pair and player votes. Skip providers with no parsed season. |

**Returns**

`{"team": ..., "schedule": ..., "player": ...}`, with the same columns as `nba_team_crosswalk`, `nba_schedule_crosswalk` and `nba_player_crosswalk`.

**Raises**

| Exception | Description |
|---|---|
| `FileNotFoundError` | `stats_dir` holds no box scores for `season`. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import nba_crosswalks_from_archive

out = nba_crosswalks_from_archive(
    2015,
    pl.read_parquet("nba/schedules/parquet/nba_schedule_2015.parquet"),
    pl.read_parquet("nba/game_rosters/parquet/game_rosters_2015.parquet"),
    "../hoopR-nba-stats-raw/nba_stats/json",
)
print(out["schedule"]["match_method"].value_counts())

# Pipeline next step (one line)

out["player"].filter(pl.col("match_method") == "unmatched").head()
```

### nba_player_crosswalk {#nba_player_crosswalk}

`nba_player_crosswalk(season: 'int | None' = None, min_confidence: 'float' = 0.92, *, return_as_pandas: 'bool' = False, strict: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Build the NBA cross-source player crosswalk (ESPN / NBA Stats / Fox).

One row per ESPN athlete per team. `match_method` / `match_confidence`
describe the **Stats API** match (normalized exact name, then
Jaro-Winkler with jersey and DOB tiebreaks); Fox contributes
`fox_athlete_id` only.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year per hoopR convention. Defaults to the most recent NBA season. |
| `min_confidence` | `float` | `0.92` | Jaro-Winkler floor for fuzzy matches (R default 0.92). |
| `return_as_pandas` | `bool` | `False` | Return pandas instead of polars. |
| `strict` | `bool` | `False` | Raise on the first failed per-team ESPN or Fox roster fetch (a 404 is still skipped) instead of skipping isolated failures. Default `False` matches the R producers; a provider whose every item failed raises either way. An item the host *answered* -- including a 404 -- counts as answered. |

**Returns**

`pl.DataFrame` (or pandas), one row per ESPN athlete, 21 columns.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `espn_team_id` | Int64 | ESPN team id (canonical key). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `player_name` | String | Player name. |
| `espn_athlete_id` | String | ESPN athlete id. |
| `espn_full_name` | String | ESPN full name. |
| `espn_jersey` | String | ESPN jersey number. |
| `espn_position` | String | ESPN position abbreviation. |
| `nba_player_id` | String | NBA Stats API (stats.nba.com) player id as a string, matched to the ESPN athlete within the same team by normalized exact name, then Jaro-Winkler fuzzy name match (min_confidence, default 0.92) with jersey and birth-date tiebreaks; null when the athlete had no Stats match. |
| `nba_player_name` | String | Player name from the NBA Stats commonteamroster row matched to the ESPN athlete; null when the athlete had no Stats match. |
| `nba_jersey_num` | String | Jersey number as a string from the NBA Stats commonteamroster row matched to the ESPN athlete; null when the athlete had no Stats match. |
| `nba_position` | String | Position from the NBA Stats commonteamroster row matched to the ESPN athlete; null when the athlete had no Stats match. |
| `fox_athlete_id` | String | Fox athlete id (NA if unmatched). |
| `fox_player` | String | Fox player name (NA if unmatched). |
| `fox_jersey` | String | Fox jersey number (NA if unmatched). |
| `fox_position_group` | String | Fox position group label (NA if unmatched). |
| `yahoo_player_id` | String | Yahoo player id (NA placeholder). |
| `yahoo_player_name` | String | Yahoo player name (NA placeholder). |
| `match_method` | String | Combination of matched sources, e.g. "fox+bart" / "fox_only" / "bart_only" / "espn_only". |
| `match_confidence` | Float64 | Jaro-Winkler score or 1 for exact (NA if none). |
| `match_keys` | String | NA (reserved for future use). |

**Raises**

| Exception | Description |
|---|---|
| `CrosswalkSourceError` | A Stats team-directory or `commonteamroster` call for any team failed or was refused (stats.nba.com answers a throttle or block with an empty body), so `nba_*` would otherwise be silently null. Throttles are retried only when `SDV_PY_NBA_STATS_RETRIES` is set (default `0`, backoff `SDV_PY_NBA_STATS_BACKOFF`); without it one transient refusal aborts the whole build. The per-team ESPN or Fox rosters failed every per-item fetch and answered none -- the signature of an unreachable or rate-limited host -- or, with `strict`, any one fetch failed. Isolated failures are skipped and logged as a warning. |

**Example**

```python
from sportsdataverse.nba import nba_player_crosswalk
df = nba_player_crosswalk(season=2026)
print(df["match_method"].value_counts())

# Tighten the fuzzy floor

strict = nba_player_crosswalk(season=2026, min_confidence=0.97)

# Pipeline next step (one line)

df.filter(pl.col("match_method") == "fuzzy_jw").head()
```

### nba_schedule_crosswalk {#nba_schedule_crosswalk}

`nba_schedule_crosswalk(season: 'int | None' = None, *, stats_games: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False, strict: 'bool' = False, fox: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Build the NBA cross-source schedule crosswalk (ESPN / NBA Stats / Fox).

One row per game. Both sides reduce to the Eastern-Time game date before
joining on `(game_date, home_espn_team_id, away_espn_team_id)`. The
Stats CDN serves the current season only, so the live builder is
effectively current-season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year per hoopR convention. Defaults to the most recent NBA season. |
| `stats_games` | `DataFrame \| None` | `None` | Pre-fetched Stats schedule frame; `None` fetches live. |
| `return_as_pandas` | `bool` | `False` | Return pandas instead of polars. |
| `strict` | `bool` | `False` | Raise on the first failed per-date ESPN scoreboard fetch (a 404 is still skipped) instead of skipping isolated failures. Default `False` matches the R producers; a provider whose every item failed raises either way. An item the host *answered* -- including a 404 -- counts as answered. |
| `fox` | `bool` | `False` | Fill `fox_game_id` / `fox_home_team_id` / `fox_away_team_id` from Fox's scoreboard, one Fox call per game date. A Fox game matches the row with the same US-Eastern date and the same teams (in either home/away order); the Fox home/away ids are Fox's own. A failed Fox fetch logs a warning and leaves the columns null. |

**Returns**

`pl.DataFrame` (or pandas) with `SCHEDULE_COLUMNS`.

No returns table is published for this function: no capture: it reads stats.nba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Raises**

| Exception | Description |
|---|---|
| `CrosswalkSourceError` | The per-date ESPN scoreboard failed every per-item fetch and answered none -- the signature of an unreachable or rate-limited host -- or, with `strict`, any one fetch failed. Isolated failures are skipped and logged as a warning. |

**Example**

```python
from sportsdataverse.nba import nba_schedule_crosswalk
df = nba_schedule_crosswalk(season=2026)
print(df["match_method"].value_counts())

# Pipeline next step (one line)

df.filter(pl.col("match_method") == "both").select("espn_game_id", "nba_game_id").head()
```

### nba_team_crosswalk {#nba_team_crosswalk}

`nba_team_crosswalk(season: 'int | None' = None, *, stats: 'pl.DataFrame | None' = None, fox: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Build the NBA cross-source team crosswalk (ESPN / NBA Stats / Fox).

One row per ESPN team, keyed on `espn_team_id`. ESPN and Stats team
endpoints are current-season snapshots, so `season` is a stamp;
historical relocations are not back-modeled.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year per hoopR convention (`2026` = 2025-26). Defaults to the most recent NBA season. |
| `stats` | `DataFrame \| None` | `None` | Pre-fetched Stats team directory (`espn_team_id` + `nba_team_*`). `None` derives it from `nba_stats_leaguestandingsv3` joined to ESPN on the normalized team nickname. |
| `fox` | `DataFrame \| None` | `None` | Pre-fetched Fox directory. `None` fetches live. |
| `return_as_pandas` | `bool` | `False` | Return pandas instead of polars. |

**Returns**

`pl.DataFrame` (or pandas), one row per ESPN team, with `TEAM_COLUMNS`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `espn_team_id` | Int64 | ESPN team id (canonical key). |
| `espn_abbreviation` | String | ESPN abbreviation. |
| `espn_display_name` | String | ESPN display name (school + mascot). |
| `espn_short_name` | String | ESPN short name. |
| `espn_location` | String | ESPN school/location only. |
| `espn_mascot` | String | ESPN mascot/nickname. |
| `nba_team_id` | String | NBA Stats API (stats.nba.com) team id as a string, attached to the ESPN team row on espn_team_id after the Stats team nickname is matched to ESPN's short_name; null when no Stats team matched the ESPN team. |
| `nba_team_abbreviation` | String | NBA Stats team tricode, taken from nba_stats_leaguegamelog's team_abbreviation because leaguestandingsv3 publishes none; null when no Stats team matched the ESPN team. |
| `nba_team_name` | String | Full NBA Stats team name built as team_city plus team_name (city then nickname) from nba_stats_leaguestandingsv3; null when no Stats team matched the ESPN team. |
| `nba_team_city` | String | Team city (team_city) from nba_stats_leaguestandingsv3; null when no Stats team matched the ESPN team. |
| `nba_team_slug` | String | URL slug for the team (team_slug) from nba_stats_leaguestandingsv3; null when no Stats team matched the ESPN team. |
| `nba_conference` | String | Team's conference as NBA Stats labels it (conference) from nba_stats_leaguestandingsv3; null when no Stats team matched the ESPN team. |
| `nba_division` | String | Team's division as NBA Stats labels it (division) from nba_stats_leaguestandingsv3; null when no Stats team matched the ESPN team. |
| `fox_team_id` | String | Fox Bifrost team id (NA if unmatched). |
| `fox_team_name` | String | Fox team name (NA if unmatched). |
| `yahoo_team_id` | String | Yahoo Sports team id, nba.t.<espn_team_id> (Yahoo's NBA ids equal ESPN's), from the 2014 season on; null for earlier seasons. |
| `yahoo_team_abbreviation` | String | Yahoo abbreviation (NA placeholder). |
| `yahoo_team_name` | String | Yahoo team name (NA placeholder). |
| `match_method` | String | Combination of matched sources, e.g. "fox+bart" / "fox_only" / "bart_only" / "espn_only". |
| `match_confidence` | Float64 | Jaro-Winkler score or 1 for exact (NA if none). |

**Raises**

| Exception | Description |
|---|---|
| `CrosswalkSourceError` | A source that was not passed in pre-fetched could not be produced (Fox or the Stats endpoints). Building on a missing source would emit a well-formed crosswalk whose `fox_*` / `nba_*` columns are silently all-null, so it fails here instead. |

**Example**

```python
from sportsdataverse.nba import nba_team_crosswalk
df = nba_team_crosswalk(season=2026)
print(df.shape)

# Offline with a pre-fetched Stats frame

df = nba_team_crosswalk(season=2026, stats=my_stats, fox=my_fox)

# Pipeline next step (one line)

df.select("espn_team_id", "nba_team_id", "match_method").head()
```
