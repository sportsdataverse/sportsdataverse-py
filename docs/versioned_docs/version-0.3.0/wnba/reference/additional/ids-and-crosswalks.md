---
title: "WNBA — additional Python functions — IDs and crosswalks"
sidebar_label: "IDs and crosswalks"
sidebar_position: 18
description: "WNBA — additional Python functions — IDs and crosswalks — function reference in sdv-py, the SportsDataverse Python package."
---
# WNBA — additional Python functions — IDs and crosswalks

### wnba_crosswalks_from_archive {#wnba_crosswalks_from_archive}

`wnba_crosswalks_from_archive(season: 'int', espn_schedule: 'pl.DataFrame', espn_game_rosters: 'pl.DataFrame', stats_dir: 'str | Path', min_confidence: 'float' = 0.92, *, fox: 'bool' = False, fox_games: 'bool' = False, yahoo: 'bool' = False, alt_root: 'str | Path | None' = None) -> 'dict[str, pl.DataFrame]'`

Build the WNBA team, schedule and player crosswalks for a past season, offline.

Use the season's ESPN schedule and game rosters (2002+) with local
stats.wnba.com `boxscoretraditionalv3` files. Prefer the played date
in `leaguegamelog` to the original date in `boxscoresummaryv2`.

Teams pair by shared home/away dates (`game_dates`, confidence is
the fraction of ESPN dates shared). Games join on US-Eastern date and
home and away team ids. Exhibition games stay in the schedule only.
Players match by normalized name and jersey within a game and team.
Reordered names (`name_order`) must be unique among unmatched players.
Each ESPN athlete gets one row per team, with `match_confidence` equal
to the fraction of matched games agreeing on the chosen WNBA id.

Live lookups are off by default. Provider failures log a warning
and leave missing ids null.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season (calendar year). |
| `espn_schedule` | `DataFrame` |  | That season's ESPN schedule parquet. |
| `espn_game_rosters` | `DataFrame` |  | That season's ESPN game rosters parquet. |
| `stats_dir` | `str \| Path` |  | The stats archive's `json` root. |
| `min_confidence` | `float` | `0.92` | Jaro-Winkler floor for a fuzzy player match. |
| `fox` | `bool` | `False` | Fetch live Fox team ids by normalized name for any season. Live rosters supply player ids only for the current season. |
| `fox_games` | `bool` | `False` | Query the Fox scoreboard once per game date. Match on US-Eastern date and both teams in either order, using Fox team ids when available or the season's ESPN names. |
| `yahoo` | `bool` | `False` | Fetch Yahoo teams by name once (renamed franchises may stay null). Yahoo ids differ from ESPN's. Keep `wnba.g.` plus ET date (YYYYMMDD) and three-digit home Yahoo id only for games listed in Yahoo's weekly results. |
| `alt_root` | `str \| Path \| None` | `None` | Local `*-alt-data` checkout. Fill missing Fox and Yahoo player ids from the season's `{provider}/games` and `{provider}/game_rosters` parquet using date, team pair and player votes. Skip providers with no parsed season. |

**Returns**

`{"team": ..., "schedule": ..., "player": ...}`, with the same columns as `wnba_team_crosswalk`, `wnba_schedule_crosswalk` and `wnba_player_crosswalk`.

**Raises**

| Exception | Description |
|---|---|
| `FileNotFoundError` | `stats_dir` holds no box scores for `season`. |

**Example**

```python
import polars as pl
from sportsdataverse.wnba import wnba_crosswalks_from_archive

out = wnba_crosswalks_from_archive(
    2015,
    pl.read_parquet("wnba/schedules/parquet/wnba_schedule_2015.parquet"),
    pl.read_parquet("wnba/game_rosters/parquet/game_rosters_2015.parquet"),
    "../wehoop-wnba-stats-raw/wnba_stats/json",
)
print(out["player"]["match_method"].value_counts())

# Pipeline next step (one line)

out["schedule"].filter(pl.col("match_method") != "both").head()
```

### wnba_player_crosswalk {#wnba_player_crosswalk}

`wnba_player_crosswalk(season: 'int | None' = None, min_confidence: 'float' = 0.92, *, return_as_pandas: 'bool' = False, strict: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Build the WNBA cross-source player crosswalk (ESPN / WNBA Stats / Fox).

One row per ESPN athlete per team. `match_method` / `match_confidence`
describe the **Stats API** match (normalized exact name, then
Jaro-Winkler with jersey and DOB tiebreaks); Fox contributes
`fox_athlete_id` only.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year (e.g. `2026`). Defaults to the most recent WNBA season. |
| `min_confidence` | `float` | `0.92` | Jaro-Winkler floor for fuzzy matches (R default 0.92). |
| `return_as_pandas` | `bool` | `False` | Return pandas instead of polars. |
| `strict` | `bool` | `False` | Raise on the first failed per-team ESPN or Fox roster fetch (a 404 is still skipped) instead of skipping isolated failures. Default `False` matches the R producers; a provider whose every item failed raises either way. An item the host *answered* -- including a 404 -- counts as answered. |

**Returns**

`pl.DataFrame` (or pandas), one row per ESPN athlete, 21 columns.

No returns table is published for this function: no capture: it reads stats.wnba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Raises**

| Exception | Description |
|---|---|
| `CrosswalkSourceError` | A Stats team-directory or `commonteamroster` call for any team failed or was refused (stats.wnba.com answers a throttle or block with an empty body), so `wnba_*` would otherwise be silently null. Throttles are retried only when `SDV_PY_NBA_STATS_RETRIES` is set (default `0`, backoff `SDV_PY_NBA_STATS_BACKOFF`); without it one transient refusal aborts the whole build. The per-team ESPN or Fox rosters failed every per-item fetch and answered none -- the signature of an unreachable or rate-limited host -- or, with `strict`, any one fetch failed. Isolated failures are skipped and logged as a warning. |

**Example**

```python
from sportsdataverse.wnba import wnba_player_crosswalk
df = wnba_player_crosswalk(season=2026)
print(df["match_method"].value_counts())

# Tighten the fuzzy floor

strict = wnba_player_crosswalk(season=2026, min_confidence=0.97)

# Pipeline next step (one line)

df.filter(pl.col("match_method") == "fuzzy_jw").head()
```

### wnba_schedule_crosswalk {#wnba_schedule_crosswalk}

`wnba_schedule_crosswalk(season: 'int | None' = None, *, stats_games: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False, strict: 'bool' = False, fox: 'bool' = False, yahoo: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Build the WNBA cross-source schedule crosswalk (ESPN / WNBA Stats / Fox / Yahoo).

One row per game, joined on `(game_date, home_espn_team_id,
away_espn_team_id)` after both sides reduce to the Eastern-Time date. The
Stats CDN serves the current season only, so the live builder is
effectively current-season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year (e.g. `2026`). Defaults to the most recent WNBA season. |
| `stats_games` | `DataFrame \| None` | `None` | Pre-fetched Stats schedule frame; `None` fetches live. |
| `return_as_pandas` | `bool` | `False` | Return pandas instead of polars. |
| `strict` | `bool` | `False` | Raise on the first failed per-date ESPN scoreboard fetch (a 404 is still skipped) instead of skipping isolated failures. Default `False` matches the R producers; a provider whose every item failed raises either way. An item the host *answered* -- including a 404 -- counts as answered. |
| `fox` | `bool` | `False` | Fill `fox_game_id` / `fox_home_team_id` / `fox_away_team_id` from Fox's scoreboard, one Fox call per game date. A Fox game matches the row with the same US-Eastern date and the same teams (in either home/away order); the Fox home/away ids are Fox's own. A failed Fox fetch logs a warning and leaves the columns null. |
| `yahoo` | `bool` | `False` | Fill `yahoo_game_id` = `wnba.g.{YYYYMMDD ET}{home Yahoo id, 3 digits}`, checked against the ids Yahoo lists for the season's dates so a neutral-site game takes Yahoo's home side and a game Yahoo does not list stays null. The Yahoo team ids come from `wnba_team_crosswalk` with `yahoo=True`. A failed Yahoo fetch logs a warning; without the team listing the ids stay null, without the id list the unverified home-side id is kept. |

**Returns**

`pl.DataFrame` (or pandas) with `SCHEDULE_COLUMNS`.

No returns table is published for this function: no capture: it reads stats.wnba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Raises**

| Exception | Description |
|---|---|
| `CrosswalkSourceError` | The per-date ESPN scoreboard failed every per-item fetch and answered none -- the signature of an unreachable or rate-limited host -- or, with `strict`, any one fetch failed. Isolated failures are skipped and logged as a warning. |

**Example**

```python
from sportsdataverse.wnba import wnba_schedule_crosswalk
df = wnba_schedule_crosswalk(season=2026)
print(df["match_method"].value_counts())

# Pipeline next step (one line)

df.filter(pl.col("match_method") == "both").select("espn_game_id", "wnba_game_id").head()
```

### wnba_team_crosswalk {#wnba_team_crosswalk}

`wnba_team_crosswalk(season: 'int | None' = None, *, stats: 'pl.DataFrame | None' = None, fox: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False, yahoo: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Build the WNBA cross-source team crosswalk (ESPN / WNBA Stats / Fox / Yahoo).

One row per ESPN team, keyed on `espn_team_id`. The Stats side is
derived from the season schedule's home/away team fields (as in wehoop)
and joined on the normalized `city + name`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year (e.g. `2026`). Defaults to the most recent WNBA season. |
| `stats` | `DataFrame \| None` | `None` | Pre-fetched Stats team directory. `None` derives it from the Stats schedule. |
| `fox` | `DataFrame \| None` | `None` | Pre-fetched `fox_wnba_teams()` frame. `None` fetches live. |
| `return_as_pandas` | `bool` | `False` | Return pandas instead of polars. |
| `yahoo` | `bool` | `False` | Fill `yahoo_team_id` / `yahoo_team_abbreviation` / `yahoo_team_name` from Yahoo's team listing (one call), joined on the normalized name. A failed Yahoo fetch logs a warning and leaves them null; Yahoo teams no ESPN team took are logged. |

**Returns**

`pl.DataFrame` (or pandas), one row per ESPN team, with `TEAM_COLUMNS`.

No returns table is published for this function: no capture: it reads stats.wnba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Raises**

| Exception | Description |
|---|---|
| `CrosswalkSourceError` | A source that was not passed in pre-fetched could not be produced (Fox or the Stats schedule). Building on a missing source would emit a well-formed crosswalk whose `fox_*` / `wnba_*` columns are silently all-null, so it fails here instead. |

**Example**

```python
from sportsdataverse.wnba import wnba_team_crosswalk
df = wnba_team_crosswalk(season=2026)
print(df.shape)

# Offline with pre-fetched provider frames

df = wnba_team_crosswalk(season=2026, stats=my_stats, fox=my_fox)

# Pipeline next step (one line)

df.select("espn_team_id", "wnba_team_id", "match_method").head()
```
