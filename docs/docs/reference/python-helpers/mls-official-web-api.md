---
title: "Package — additional Python functions — MLS official web API"
sidebar_label: "MLS official web API"
sidebar_position: 10
description: "Package — additional Python functions — MLS official web API — function reference in sdv-py, the SportsDataverse Python package."
---
# Package — additional Python functions — MLS official web API

### mls_match_report {#mls_match_report}

`mls_match_report(match_id: 'str', *, return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame] | dict[str, pd.DataFrame]'`

One MLS match as a report: score, team and player totals, shot map, running xG and key moments.

Three requests: the match, its key events and its text commentary.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `match_id` | `str` |  | the league's match id, such as `"MLS-MAT-0009HM"` (`mls_season_matches` lists them). |
| `return_as_pandas` | `bool` | `False` | return pandas DataFrames instead of polars. |

**Returns**

A dict of six frames. A penalty shootout is counted in `match` only. * `"match"` -- one row: teams, score, shootout score (null without one), kickoff, stadium, attendance, referee. The goals are the feed's own. * `"teams"` -- one row per team: goals, own goals by the other side included, shots, shots on target (saved or scored), shots inside the box, xG with and without penalties, corners, fouls, offsides, cards. * `"players"` -- one row per player in the squad: when they came on or went off, goals, shots, xG, assists, chances created and the xG of those shots, fouls made and won, offsides, cards. * `"shots"` -- one row per shot with location, xG, shooter and assist, every shot turned to one goal. * `"xg_timeline"` -- one row per shot or own goal with both teams' running xG and goals after it. An own goal's `side` is the team it counted for, and it has no xG. * `"key_moments"` -- goals, missed penalties, disallowed goals, cards and substitutions with the commentary's sentence. `player_name` came on for `other_player_name`. An own goal's `side` is here the scorer's own team. xG is null throughout when the feed gives none: it has only been seen for the MLS regular season.

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | No such match, or one not played yet. |
| `sportsdataverse.errors.AssetFetchError` | A request failed, or the match or its events came back empty. |

**Example**

```python
from sportsdataverse.soccer.mls import mls_match_report

report = mls_match_report("MLS-MAT-0009HM")
print(report["teams"].select("team_name", "goals", "shots", "shots_on_target", "xg"))

# The match in sentences

for row in report["key_moments"].iter_rows(named=True):
    print(row["minute"], row["commentary"])

# Pipeline next step (one line)

report["players"].sort("xg", descending=True).select("player_name", "shots", "goals", "xg").head()
```

### mls_match_report_tables {#mls_match_report_tables}

`mls_match_report_tables(match: 'Mapping[str, pl.DataFrame]', events: 'Mapping[str, pl.DataFrame]', commentary: 'Mapping[str, pl.DataFrame] | None' = None, *, return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame] | dict[str, pd.DataFrame]'`

Build a match report from the match, its key events and its commentary, already read.

The same tables as `mls_match_report`, without a request: for matches you have saved, or for reading the
three routes yourself.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `match` | `Mapping[str, DataFrame]` |  | the polars tables of `mls_match` (or `parse_mls_match`). |
| `events` | `Mapping[str, DataFrame]` |  | the polars tables of `mls_match_events` (or `parse_mls_match_events`). |
| `commentary` | `Mapping[str, DataFrame] \| None` | `None` | the polars tables of `mls_match_commentary`; without them `"key_moments"` has no sentences and no disallowed goals. |
| `return_as_pandas` | `bool` | `False` | return pandas DataFrames instead of polars. |

**Returns**

A dict of six frames: `match`, `teams`, `players`, `shots`, `xg_timeline` and `key_moments`. See `mls_match_report` for what each holds.

**Example**

```python
from sportsdataverse.soccer.mls import mls_match, mls_match_events, mls_match_report_tables

match_id = "MLS-MAT-0009HM"
report = mls_match_report_tables(mls_match(match_id), mls_match_events(match_id))
print(report["teams"].select("team_name", "goals", "shots", "xg"))
```
