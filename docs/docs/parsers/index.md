---
title: The parser layer
sidebar_label: Parsers
sidebar_position: 1
description: "How sportsdataverse-py turns raw API payloads into tidy polars or pandas DataFrames, and how to call a parser directly."
---

# The parser layer

Parser-backed wrappers return a tidy polars DataFrame by default;
pass `return_parsed=False` to recover the raw `Dict`. The parser layer in
[`sportsdataverse._common_espn_parsers`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/sportsdataverse/_common_espn_parsers.py)
turns those payloads into tidy polars (or pandas) DataFrames. Parsers
are league-agnostic: the same parser handles MLB, NFL, NBA, WBB, etc.
because ESPN's payload shapes are identical across leagues.

## Two ways to invoke a parser

### 1. The `return_parsed` default (recommended)

Wrappers whose short name is in `ENDPOINT_PARSERS` return a polars
DataFrame by default. Pass `return_parsed=False` for the raw
`Dict`, or `return_as_pandas=True` for pandas:

```python
from sportsdataverse.nba import espn_nba_team_roster

df  = espn_nba_team_roster(team_id=13)                            # → polars (default)
pdf = espn_nba_team_roster(team_id=13, return_as_pandas=True)     # → pandas
raw = espn_nba_team_roster(team_id=13, return_parsed=False)       # → raw Dict
```

This is the shortest path and the right default for most callers.

### 2. Direct parser call (works for any payload)

You can always parse a previously-fetched payload — useful when chaining
calls or operating on cached responses:

```python
from sportsdataverse._common_espn_parsers import parse_team_roster
from sportsdataverse.nba import espn_nba_team_roster

raw = espn_nba_team_roster(team_id=13)
df  = parse_team_roster(raw)
df  = parse_team_roster(raw, return_as_pandas=True)
```

## The ESPN cross-league parsers

| Parser | Endpoint family | Output shape |
|---|---|---|
| `parse_scoreboard` | `*_scoreboard` | One row per event |
| `parse_teams` | `*_teams_site` | One row per team |
| `parse_standings` | `*_standings` | One row per team standing |
| `parse_groups` | `*_conferences` | One row per group, flattened depth |
| `parse_athlete_overview` | `*_athlete_overview` (Web v3) | Single-entity summary |
| `parse_athlete_stats` | `*_athlete_stats` | One row per stat category |
| `parse_athlete_gamelog` | `*_athlete_gamelog` | One row per game |
| `parse_athlete_splits` | `*_athlete_splits` | One row per split |
| `parse_leaders` | `*_leaders` | One row per athlete, stats as `{category}_{stat}` columns |
| `parse_coaches` | `*_coaches`, `*_season_coaches` | One row per coach |
| `parse_draft` | `*_season_draft` | One row per pick |
| `parse_event_competitor_roster` | `*_event_competitor_roster` | One row per athlete |
| `parse_event_competitor_statistics` | `*_event_competitor_statistics` | One row per stat |
| `parse_athlete_career_stats` | `*_player_career_stats` (Core v2) | One row per stat |
| `parse_athlete_eventlog` | `*_player_eventlog` (Core v2) | One row per game |
| `parse_core_leaders` | `*_season_type_leaders` (Core v2) | One row per (category × leader) |
| `parse_event_competitor_linescores` | `*_event_competitor_linescores` | One row per period |
| `parse_event_plays` | `*_event_plays` | One row per play |
| `parse_team_schedule` | `*_team_schedule` | One row per event |
| `parse_team_roster` | `*_team_roster` | One row per athlete |
| `parse_news` | `*_news` (and the deprecated `*_team_news`, `*_player_news`) | One row per article |
| `parse_injuries` | `*_injuries`, `*_team_injuries` | One row per team with injuries |
| `parse_items` | Generic — Core v2 paginated `{items: [...]}` + Core v2 `{entries: [...]}` (athlete_statisticslog, `*_teams_core`, `*_player_injuries`, etc.) | One row per item |
| `parse_summary` | Site v2 `summary` (dispatcher) | Dict of 21 sub-frames |
| `parse_summary_boxscore_player` | summary section: per-athlete boxscore | One row per (team × athlete) |
| `parse_summary_boxscore_team` | summary section: per-team boxscore | One row per (team × stat) |
| `parse_summary_plays` | summary section: play-by-play | One row per play |
| `parse_summary_winprobability` | summary section: win-prob over time | One row per probability tick |
| `parse_summary_leaders` | summary section: per-game stat leaders | One row per (team × category × leader) |
| `parse_summary_game_info` | summary section: venue + attendance | Single row |
| `parse_summary_officials` | summary section: refs / umpires | One row per official |
| `parse_summary_header` | summary section: event header + competition shell | Single row |
| `parse_summary_season_series` | summary section: head-to-head series | One row per series entry |
| `parse_summary_against_the_spread` | summary section: per-team ATS records | One row per (team × record) |
| `parse_summary_standings` | summary section: league standings snapshot | One row per team standing |
| `parse_summary_broadcasts` | summary section: TV broadcasts | One row per broadcast (sparse on past games) |
| `parse_summary_format` | summary section: game format (regulation + OT) | Single row |
| `parse_summary_pickcenter` | summary section: pre-game odds / picks | One row per provider (sparse) |
| `parse_summary_odds` | summary section: odds providers / markets | One row per entry (sparse) |
| `parse_summary_article` | summary section: recap article metadata | Single row |
| `parse_summary_injuries` | summary section: per-team injury lists | One row per team |
| `parse_summary_news` | summary section: embedded news feed | One row per article |
| `parse_summary_drives` | summary section: NFL/CFB drives (`drives.previous[]`) | One row per drive |
| `parse_summary_drive_plays` | summary section: NFL/CFB plays nested under drives | One row per play across every drive, with `drive_id` + `drive_sequence` for joinability |
| `parse_summary_scoring_plays` | summary section: NFL/CFB scoring summary | One row per scoring play |

## Contract guarantees

Every parser obeys these rules:

1. **Returns polars by default**; `pandas.DataFrame` via
   `return_as_pandas=True`.
2. **Empty / malformed payloads return a zero-row frame** rather than
   raising — callers guard the `height == 0` case.
3. **Output columns are snake-cased** via
   [`sportsdataverse.dl_utils.underscore`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/sportsdataverse/dl_utils.py)
   (e.g. `displayName` → `display_name`, `shotsOnGoal` → `shots_on_goal`).
4. **Flattens nested JSON through pandas**, then converts to
   polars at the end. Mixed-type object columns are stringified to
   keep polars ingestion clean.
5. **Keeps whole numbers whole.** A JSON column whose values are all integers
   is `Int64` even when some rows have no value. In pandas such a column
   is the nullable `Int64` (a gap is `pd.NA`); with no gap it is `int64`
   (an id column is always `Int64`).
   Statcast search files are CSV, so their columns have the documented types.

## ENDPOINT_PARSERS registry

The registry maps each wrapper *short name* to its parser. **All 153 entries are
registered**, so every generated wrapper accepts `return_parsed=` without any
per-league wiring. (The wrapper factory this page once described is retired: the
`*_espn_ext.py` modules are codegen output — see
[Codegen](../architecture/codegen.md).)

The package ships one parser module per data surface
(`find sportsdataverse -name '*_parsers.py'` lists them); `_common_espn_parsers.py`
holds the ESPN cross-league parsers, including the 21-section `parse_summary`
dispatcher. A sport whose payloads do not fit the generic shape routes a short to its own
module (soccer, cricket, golf, tennis, racing and MMA). `golf_espn_parsers.parse_golf_leaderboard`
gives one row per player in a field, and the tennis, racing and MMA scoreboards give one row per match,
session entry and bout, because one ESPN event there is a whole tournament, race weekend or card.

**Errors.** A parser never raises on an empty or malformed payload — it
returns a zero-row frame with the documented schema. The *fetch* is what raises:
`NoDataError` when the answer is "nothing here", `AssetFetchError` when the fetch
failed, and `ValueError` on a 400 / 422.

```python
>>> from sportsdataverse._common_espn_parsers import ENDPOINT_PARSERS, parser_for
>>> parser_for("scoreboard").__name__
'parse_scoreboard'
>>> parser_for("venue").__name__
'parse_single_entity'
>>> len(ENDPOINT_PARSERS)
153
```

The registry uses three generic parsers as fall-throughs for
endpoint families that share a shape:

- **`parse_single_entity`** — for any Core v2 single-resource payload
  (`team`, `venue`, `franchise`, `coach`, `award`, `position`,
  `season_info`, `athlete_core`, `event_competitor`, `standings_core`, etc.). Returns a
  one-row frame flattened via `pandas.json_normalize`.
- **`parse_items`** — for any Core v2 paginated `{items: [...]}` or
  Core v2 `{entries: [...]}` payload (athlete_statisticslog, calendar
  variants, draft, event lists, season_powerindex, talentpicks, teams_core,
  player_injuries, etc.).
- **`parse_summary`** — for the rich Site v2 summary dispatcher
  (returns a dict of 21 sub-frames).

## Provider-specific parsers

Parsers for sources other than ESPN live next to their fetcher and are not in
`ENDPOINT_PARSERS`. The generated reference pages leave out `parse_*`
functions, so their input contracts are listed here.

### `parse_nba_injury_report` {#parse_nba_injury_report}

`sportsdataverse.nba.parse_nba_injury_report(pdf, *, return_as_pandas=False)`
parses one official NBA injury report PDF, the document
[`nba_injury_report`](../nba/reference/additional/nba-official-injury-report.md#nba_injury_report)
fetches. It needs the `[pdf]` extra (`pip install sportsdataverse[pdf]`).

- `pdf` is either the PDF's **bytes** (e.g. a fetched response body) or a
  **path** (`str` or `pathlib.Path`) to a saved file. Both give the same frame.
- It returns one row per listed player, plus one row per team whose report
  was `NOT YET SUBMITTED` (`player_name` and `current_status` null). A PDF
  with no rows gives a zero-row frame with the full schema.
- Every layout from 2018-12-17 onward is handled: the 2018-19 nine-column
  report (`category` and `previous_status` populated) and the later
  seven-column one, with or without a ruled grid.

```python
from sportsdataverse.nba import parse_nba_injury_report

df = parse_nba_injury_report("Injury-Report_2026-01-15_05_30PM.pdf")  # path
df = parse_nba_injury_report(pdf_bytes)                                # bytes
```

### `parse_wnba_injury_report` {#parse_wnba_injury_report}

`sportsdataverse.wnba.parse_wnba_injury_report(pdf, *, return_as_pandas=False)`
parses one official WNBA injury report PDF, the document
[`wnba_injury_report`](../wnba/reference/additional/wnba-official-injury-report.md#wnba_injury_report)
fetches. It takes the same input as `parse_nba_injury_report` above and needs the same
`[pdf]` extra. The frame has no `category` or `previous_status` column, and the NBA Summer
League games listed on the July 3-6, 2026 reports are dropped.

```python
from sportsdataverse.wnba import parse_wnba_injury_report

df = parse_wnba_injury_report("Injury-Report_2026-06-24_05_00PM.pdf")
```

### `parse_nba_game_report` {#parse_nba_game_report}

`sportsdataverse.nba.parse_nba_game_report(payload, *, pregame=False, return_as_pandas=False)`
parses one NBA.com Inside the Game blueprint report, the page
[`nba_game_report`](../nba/reference/additional/nba-com-inside-the-game.md#nba_game_report)
fetches.

- `payload` is either the page's `__NEXT_DATA__` JSON document (the report sits at
  `props.pageProps.report`) or the bare report dict `nba_game_report(..., raw=True)` returns.
- It returns a dict of frames: the postgame tables, or the pregame ones with `pregame=True`.
- It never raises on a page without a report (a game before 2026-27, a WNBA or unknown id, a
  pregame page after tip-off) or without a module: those frames have zero rows and the full schema.

```python
import json
from sportsdataverse.nba import parse_nba_game_report

frames = parse_nba_game_report(json.load(open("0022600300.json")))
frames["shots"].select("shooter_last_name", "exp_fg_pct", "shot_made")
```

## Adding a new parser

1. Write the parser in `sportsdataverse/_common_espn_parsers.py`
   following the existing pattern (empty-payload guard,
   `_json_normalize`, `_snake_columns`, `_to_output`).
2. Add an entry to `ENDPOINT_PARSERS` mapping the short name to the
   parser.
3. The `return_parsed=True` shim picks it up automatically on next
   import — no extension-module changes needed.
4. Drop a captured fixture in `tests/fixtures/espn/` and a test in
   `tests/test_espn_universal_parsers.py`.

## See also

- [NHL EDGE reference](../nhl/reference/nhl_edge.md) — the EDGE
  Statcast surface (parsers documented per endpoint).
- [ESPN cross-league architecture](../architecture/espn-cross-league) —
  how each generated wrapper is paired with its parser.
