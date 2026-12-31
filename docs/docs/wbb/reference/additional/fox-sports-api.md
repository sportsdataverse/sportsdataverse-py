---
title: "Women's college basketball — additional Python functions — Fox Sports API"
sidebar_label: "Fox Sports API"
sidebar_position: 8
description: "Women's college basketball — additional Python functions — Fox Sports API — function reference in sdv-py, the SportsDataverse Python package."
---
# Women's college basketball — additional Python functions — Fox Sports API

### fox_wbb_boxscore {#fox_wbb_boxscore}

`fox_wbb_boxscore(game_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

WBB boxscore (long: one row per player-stat).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | Fox Bifrost event id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the per-team stat tables to long form; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `team` | String | Team-side label or team identifier. |
| `stat_group` | String | Label from the first header cell of the Fox boxscore table the row came from, naming the stat group of that table. It is the same for every player-stat row parsed from that table. |
| `player` | String | Player name. |
| `athlete_id` | String | Unique athlete identifier (ESPN). |
| `stat` | String | Stat. |
| `value` | String | Numeric or string value field. |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | Fox returned 404 for the requested id. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_boxscore
df = fox_wbb_boxscore("389046")
```

### fox_wbb_event_matchup {#fox_wbb_event_matchup}

`fox_wbb_event_matchup(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk pregame team-stat comparison (one row per stat).

Wraps `wcbk/event/{game_id}/matchup`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.wbb import fox_wbb_event_matchup
df = fox_wbb_event_matchup("...")
```

### fox_wbb_event_recap {#fox_wbb_event_recap}

`fox_wbb_event_recap(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk postgame top performers (one row per player).

Wraps `wcbk/event/{game_id}/recap`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.wbb import fox_wbb_event_recap
df = fox_wbb_event_recap("...")
```

### fox_wbb_event_standings {#fox_wbb_event_standings}

`fox_wbb_event_standings(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk the two teams' standings context.

Wraps `wcbk/event/{game_id}/standings`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.wbb import fox_wbb_event_standings
df = fox_wbb_event_standings("...")
```

### fox_wbb_league_conferences {#fox_wbb_league_conferences}

`fox_wbb_league_conferences(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk conference / group directory.

Wraps `wcbk/league/conferences`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `group` | String | Group identifier (e.g. conference 'group_id'). |
| `fox_id` | String | Fox Sports conference id as a string, the trailing number of content_uri; ids are assigned per feed and usually differ between the men's and women's feeds (ACC 11 vs 12), though some coincide (America East is 9 in both), so never join the two feeds on it. |
| `abbreviation` | String | Short abbreviation. |
| `name` | String | Display name. |
| `content_uri` | String | Fox Bifrost content URI identifying the conference (e.g. 'basketball/wcbk/groups/11'); fox_id is its trailing number. |
| `content_type` | String | Fox entity type from the conference's entity link; always 'league' in sampled data, even though each row is a conference. |
| `web_url` | String | Site-relative foxsports.com path of the conference page (e.g. '/womens-college-basketball/acc'). |
| `color` | String | Primary color (hex without leading '#'). |
| `logo_url` | String | NBA CDN primary logo URL. |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_league_conferences
df = fox_wbb_league_conferences()
```

### fox_wbb_league_header {#fox_wbb_league_header}

`fox_wbb_league_header(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk league header (one row).

Wraps `wcbk/league/header`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `template` | String | Fox layout template name for the header block; always 'entity-header' in sampled data. |
| `title` | String | Title or label for the record. |
| `entity_id` | String | Fox id of the league entity as a string: the trailing number of the league's Fox contentUri. |
| `content_uri` | String | Fox Bifrost content URI of the league entity ('basketball/wcbk/league/1' in sampled data). |
| `content_type` | String | Fox entity type of the header's entity; 'league' in sampled data. |
| `color` | String | Primary color (hex without leading '#'). |
| `logo_url` | String | NBA CDN primary logo URL. |
| `image_alt_text` | String | Alt text Fox attaches to the header image, which reads as the league's display name ('Women's College Basketball' in sampled data). |
| `rank` | String | Rank. |
| `details` | String | Details. |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_league_header
df = fox_wbb_league_header()
```

### fox_wbb_league_leaders {#fox_wbb_league_leaders}

`fox_wbb_league_leaders(category: 'str' = 'scoring', who: 'str' = 'player', page: 'int' = 0, *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

WBB statistical leaders (`stats-con`); who=player|team.

One page stacks several top-25 leaderboards, and `leaderboard` names the stat each row is ranked
by. A stat is filled only on the boards that show it, so filter to one board before reading a column.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `category` | `str` | `'scoring'` | Stat category. Defaults to `"scoring"`. |
| `who` | `str` | `'player'` | `"player"` or `"team"`. Defaults to `"player"`. |
| `page` | `int` | `0` | 0-based group of leaderboards, not a further page of the same one. Defaults to `0`. The category's other stats are on `1` and up. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the leader tables to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `leaderboard` | String | Which of Fox's boards the row is from, named after the stat it ranks. Fox stacks several top-25 boards in one answer, each with its own columns, so filter on this first. |
| `players` | String | Nested list of per-player box scores. |
| `v1` | String | Leader's name as Fox abbreviates it, first initial plus surname (e.g. 'T. Sides'); the column is named v1 because its table header cell is blank. |
| `gp` | String | Games played. |
| `entity_id` | String | Fox id of the row's linked player or team as a string: the trailing number of the row's entityLink contentUri. |
| `gs` | String | Games started. |
| `mpg` | String | Minutes per game. |
| `ppg` | String | Points per game. |
| `pts` | String | Points scored. |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | Fox returned 404 for the requested id. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_league_leaders
df = fox_wbb_league_leaders("scoring")

# Which leaderboards the page holds

df["leaderboard"].unique(maintain_order=True).to_list()
```

### fox_wbb_league_odds {#fox_wbb_league_odds}

`fox_wbb_league_odds(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk league odds board (one row per team per game).

Wraps `wcbk/league/odds`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.wbb import fox_wbb_league_odds
df = fox_wbb_league_odds()
```

### fox_wbb_league_player_news {#fox_wbb_league_player_news}

`fox_wbb_league_player_news(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk league-wide player news feed.

Wraps `wcbk/league/playernews`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.wbb import fox_wbb_league_player_news
df = fox_wbb_league_player_news()
```

### fox_wbb_league_polls {#fox_wbb_league_polls}

`fox_wbb_league_polls(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk rankings / polls rendered as standings tables.

Wraps `wcbk/league/polls`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `section` | String | Ranking the row belongs to: 'ASSOCIATED PRESS', 'USA TODAY COACHES POLL' or 'RPI RANKINGS' (25 rows each in sampled data). |
| `ranking` | String | Team recruiting ranking. |
| `v1` | String | Unlabeled second table column whose meaning depends on section: in the two polls it is Fox's rank-change cell, an unsigned number string (e.g. '5') that is null when no change is shown; on 'RPI RANKINGS' rows it holds the team name. |
| `v2` | String | Team name on poll rows, with first-place votes in parentheses when the team received any (e.g. 'UCLA (31)'); null on 'RPI RANKINGS' rows, where the name is in v1. |
| `pts` | String | Points scored. |
| `entity_id` | String | Fox id of the row's linked team as a string: the trailing number of the row's entityLink contentUri. |
| `rpi` | String | RPI value as a decimal string with a leading dot (e.g. '.7007'); populated only on 'RPI RANKINGS' rows and null on both poll sections. |
| `sos` | String | Strength of schedule. |
| `home` | String | Home. |
| `away` | String | Away record. |
| `neutral` | String | Neutral. |
| `team` | String | Team-side label or team identifier. |
| `rank_change` | Int64 | Number of places the team's position changed in the ranking named in `section`, as a nullable integer. |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_league_polls
df = fox_wbb_league_polls()
```

### fox_wbb_league_schedule {#fox_wbb_league_schedule}

`fox_wbb_league_schedule(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk league schedule nav selections.

Wraps `wcbk/league/schedule`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `selection_list` | String | Which Fox navigation list the row came from: 'groupList' (group filters such as FEATURED, TOP 25 and each conference; uri is null) or 'dailyList' (one row per game date). |
| `id` | String | Unique play identification number |
| `title` | String | Title or label for the record. |
| `date` | String | Date in YYYY-MM-DD format. |
| `uri` | String | Absolute api.foxsports.com Bifrost URL of that date's segment payload (.../league/schedule-segment/<season start year>-YYYYMMDD?groupId=...); null on groupList rows. |
| `web_url` | String | Site-relative foxsports.com path of the page the selection opens (e.g. '/womens-college-basketball/schedule?groupId=top25'). |
| `selected` | Boolean | Fox's default-selection flag: True on the one group filter (a groupList row) Fox pre-selects, and null (never False) on every other row. |
| `group_id` | String | ESPN group id. |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_league_schedule
df = fox_wbb_league_schedule()
```

### fox_wbb_league_scores {#fox_wbb_league_scores}

`fox_wbb_league_scores(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk league scores nav selections.

Wraps `wcbk/league/scores`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `selection_list` | String | Which Fox navigation list the row came from: 'groupList' (group filters such as FEATURED, TOP 25 and each conference; uri is null) or 'dailyList' (one row per game date). |
| `id` | String | Unique play identification number |
| `title` | String | Title or label for the record. |
| `date` | String | Date in YYYY-MM-DD format. |
| `uri` | String | Absolute api.foxsports.com Bifrost URL of that date's segment payload (.../league/scores-segment/YYYYMMDD?groupId=...); null on groupList rows. |
| `web_url` | String | Site-relative foxsports.com path of the page the selection opens (e.g. '/womens-college-basketball/scores?groupId=top25'). |
| `selected` | Boolean | Fox's default-selection flag: True on the one group filter (a groupList row) Fox pre-selects, and null (never False) on every other row. |
| `group_id` | String | ESPN group id. |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_league_scores
df = fox_wbb_league_scores()
```

### fox_wbb_league_standings {#fox_wbb_league_standings}

`fox_wbb_league_standings(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk league-wide standings tables.

Wraps `wcbk/league/standings`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `section` | String | Title of the Fox standings section the row came from; always 'CONFERENCE' in sampled data. |
| `wcbk` | String | Team's position number from Fox's rank cell, as a string; it restarts down the single flattened table (1 for UConn on the first row, 41 on the last), so it is a position within a block of that table, not one national ordering. Named after the header cell text 'WCBK'. |
| `v1` | String | Team name as Fox displays it (e.g. 'UConn', 'South Carolina'); the column is named v1 because its table header cell is blank. |
| `conf` | String | character. |
| `w_l` | String | W l. |
| `top_25` | String | Record against Top 25 opponents as a 'W-L' string (e.g. '7-1'). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `pf` | String | Personal fouls. |
| `pa` | String | Season total points allowed, as an integer string (e.g. '1966' for a 38-1 UConn). |
| `strk` | String | Current streak. |
| `entity_id` | String | Fox id of the row's linked team as a string: the trailing number of the row's entityLink contentUri. |
| `di` | String |  |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_league_standings
df = fox_wbb_league_standings()
```

### fox_wbb_league_stat_leaders {#fox_wbb_league_stat_leaders}

`fox_wbb_league_stat_leaders(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk league stats landing leaders.

Wraps `wcbk/league/stats`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `category` | String | Category label. |
| `stat` | String | Stat. |
| `stat_abbreviation` | String | Fox's short code for the leader stat, such as 'PPG', 'RPG', '3FGM/G', 'TS%' or 'HIGH'; the spelled-out name is in stat. |
| `player` | String | Player name. |
| `value` | String | Numeric or string value field. |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_league_stat_leaders
df = fox_wbb_league_stat_leaders()
```

### fox_wbb_odds {#fox_wbb_odds}

`fox_wbb_odds(game_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

WBB game odds six-pack (spread / to-win / total per team).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | Fox Bifrost event id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the six-pack market to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Fox Bifrost event id the odds belong to, echoed from the call as a string (e.g., '389046'). |
| `team` | String | Full team name as Fox shows it on the six-pack row (e.g., 'UConn Huskies'). |
| `spread` | String | Team's point spread as a signed string (e.g., '+7.5', '-7.5'). |
| `to_win` | String | Team's moneyline in American odds, as a signed string (e.g., '+221', '-271'). |
| `total` | String | Game total with the side this row shows, 'O' (over) on the first team's row and 'U' (under) on the second's (e.g., 'O 136.5'). |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | Fox returned 404 for the requested id. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_odds
df = fox_wbb_odds("389046")
```

### fox_wbb_pbp {#fox_wbb_pbp}

`fox_wbb_pbp(game_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

WBB play-by-play (one row per play; period-based).

Few games have plays, and none of those asked before 2025-26 did.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | Fox Bifrost event id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the pbp layout to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | String | Period of the game (1-4 quarters; 5+ for OT). |
| `left_team` | String | Abbreviation of the team in the left score column of Fox's play-by-play layout, taken from the period group and repeated on every play in that period. |
| `right_team` | String | Abbreviation of the team in the right score column of Fox's play-by-play layout, taken from the period group and repeated on every play in that period. |
| `play_id` | String | Unique play identifier within a game. |
| `clock` | String | Game clock value. |
| `team` | String | Team-side label or team identifier. |
| `left_score_change` | Boolean | True when the play changed the score of the team Fox shows on the left. |
| `right_score_change` | Boolean | True when the play changed the score of the team Fox shows on the right. |
| `left_score` | Int64 | Running score of the left team (left_team) after the play. Fox sends it with scoring plays, so most other rows are null. The left team is the away team, except at some neutral sites. A 0-0 score is null. |
| `right_score` | Int64 | Running score of the right team (right_team) after the play. Fox sends it with scoring plays, so most other rows are null. The right team is the home team, except at some neutral sites. A 0-0 score is null. |
| `play_text` | String | Play description text. |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | Fox returned 404 for the requested id. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_pbp
df = fox_wbb_pbp("389046")
```

### fox_wbb_scoreboard {#fox_wbb_scoreboard}

`fox_wbb_scoreboard(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk scoreboard nav selections (weeks / dates / groups).

Wraps `wcbk/scoreboard/main`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `selection_list` | String | Which Fox navigation list the row came from: 'groupList' (group filters such as FEATURED, TOP 25 and each conference; uri is null) or 'dailyList' (one row per game date). |
| `id` | String | Unique play identification number |
| `title` | String | Title or label for the record. |
| `date` | String | Date in YYYY-MM-DD format. |
| `uri` | String | Absolute api.foxsports.com Bifrost URL of that date's segment payload (.../scoreboard/segment/YYYYMMDD?groupId=...); null on groupList rows. |
| `web_url` | String | Site-relative foxsports.com path of the page the selection opens (e.g. '/scores/womens-college-basketball?groupId=top25'). |
| `selected` | Boolean | Fox's default-selection flag: True on the one group filter (a groupList row) Fox pre-selects, and null (never False) on every other row. |
| `group_id` | String | ESPN group id. |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_scoreboard
df = fox_wbb_scoreboard()
```

### fox_wbb_scorechip {#fox_wbb_scorechip}

`fox_wbb_scorechip(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk compact live score chip (raw dict -- live-only, uncaptured shape).

Wraps `wcbk/scorechip/{chip_id}`.

**Returns**

The raw JSON `dict`.

**Example**

```python
from sportsdataverse.wbb import fox_wbb_scorechip
df = fox_wbb_scorechip("nfl12345")
```

### fox_wbb_scores_segment {#fox_wbb_scores_segment}

`fox_wbb_scores_segment(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk one row per game in a scoreboard segment.

Wraps `wcbk/league/scores-segment/{segment_id}`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.wbb import fox_wbb_scores_segment
df = fox_wbb_scores_segment("...")
```

### fox_wbb_standings {#fox_wbb_standings}

`fox_wbb_standings(team_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

WBB standings for a team's conference/division.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | Fox Bifrost team id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the standings tables to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Unique team identifier. |
| `section` | String | Title of the Fox standings section the row was listed under, taken from the section's title field. |
| `big_east` | String | Rank cell from the table's first column: the team's place in the conference table, as text (e.g., "1"). The column takes its name from that column's header, the conference name, so the name follows the requested team's conference (e.g., "big_east"). |
| `v1` | String | Team name as displayed in the standings row. |
| `conf` | String | character. |
| `w_l` | String | W l. |
| `top_25` | String | Team's win-loss record against Top 25 opponents, as "W-L" text. |
| `home` | String | Home. |
| `away` | String | Away record. |
| `pf` | String | Personal fouls. |
| `pa` | String | Points against, meaning points scored by opponents against the team, stored as text. |
| `strk` | String | Current streak. |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | Fox returned 404 for the requested id. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_standings
df = fox_wbb_standings("11")
```

### fox_wbb_team_gamelog {#fox_wbb_team_gamelog}

`fox_wbb_team_gamelog(team_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

WBB team game log (long: one row per game-stat).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | Fox Bifrost team id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten to long form; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Unique team identifier. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `category` | String | Category label. |
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `opponent` | String | Opponent. |
| `stat` | String | Stat. |
| `value` | String | Numeric or string value field. |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | Fox returned 404 for the requested id. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_team_gamelog
df = fox_wbb_team_gamelog("11")
```

### fox_wbb_team_header {#fox_wbb_team_header}

`fox_wbb_team_header(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk team header (one row).

Wraps `wcbk/team/{team_id}/header`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.wbb import fox_wbb_team_header
df = fox_wbb_team_header("...")
```

### fox_wbb_team_roster {#fox_wbb_team_roster}

`fox_wbb_team_roster(team_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

WBB team roster (one row per player).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | Fox Bifrost team id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the position-group tables to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Unique team identifier. |
| `position_group` | String | Label of the roster group the player is listed under, taken from the group's title or, when there is none, the first header cell of the group's table. |
| `player` | String | Player name. |
| `pos` | String | Position. |
| `cls` | String | Player's class year (FR, SO, JR or SR). |
| `ht` | String | Listed height. |
| `athlete_id` | String | Unique athlete identifier (ESPN). |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | Fox returned 404 for the requested id. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_team_roster
df = fox_wbb_team_roster("11")
```

### fox_wbb_team_stats {#fox_wbb_team_stats}

`fox_wbb_team_stats(team_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

WBB team stat leaders by category.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | Fox Bifrost team id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the leader sections to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Unique team identifier. |
| `category` | String | Category label. |
| `stat` | String | Stat. |
| `stat_abbreviation` | String | Short abbreviation Fox shows for the stat this leader row ranks, as text, taken from the leader entry's statAbbreviation field. |
| `player` | String | Player name. |
| `value` | String | Numeric or string value field. |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | Fox returned 404 for the requested id. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_team_stats
df = fox_wbb_team_stats("11")
```

### fox_wbb_teamnav {#fox_wbb_teamnav}

`fox_wbb_teamnav(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports wcbk team directory (one row per team).

Wraps `wcbk/league/teamnav`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `group` | String | Group identifier (e.g. conference 'group_id'). |
| `fox_id` | String | Fox Sports team id as a string, the trailing number of content_uri; ids are league-specific, so a school can have different ids in the men's and women's feeds. |
| `abbreviation` | String | Short abbreviation. |
| `name` | String | Display name. |
| `content_uri` | String | Fox Bifrost content URI identifying the team, shaped 'basketball/wcbk/teams/<fox_id>'. |
| `content_type` | String | Fox entity type from the team's entity link; always 'team' in sampled data. |
| `web_url` | String | Site-relative foxsports.com path of the team page (e.g. '/womens-college-basketball/michigan-wolverines-team'). |
| `color` | String | Primary color (hex without leading '#'). |
| `logo_url` | String | NBA CDN primary logo URL. |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_teamnav
df = fox_wbb_teamnav()
```

### fox_wbb_teams {#fox_wbb_teams}

`fox_wbb_teams(team_id: 'int | str' = '11', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

WBB team directory (`fox_team_id` / `fox_team_name` / `fox_section`).

Derived from the seed team's standings endpoint, so a single call only
covers that team's conference — see `fox_wbb_teams_all` for the full
directory. This is the frame the wehoop WBB team crosswalk consumes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` | `'11'` | Seed Fox Bifrost team id whose conference standings are read. Defaults to `"11"` (UConn, Big East). |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the standings to the team directory; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `fox_team_id` | String | Fox Bifrost team id (NA if unmatched). |
| `fox_team_name` | String | Fox team name (NA if unmatched). |
| `fox_section` | String | Fox conference/section label (NA if unmatched). |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | Fox returned 404 for the requested id. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_teams
df = fox_wbb_teams("11")
```

### fox_wbb_teams_all {#fox_wbb_teams_all}

`fox_wbb_teams_all(max_id: 'int' = 500, max_calls: 'int' = 60, *, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Full WBB team directory by walking seed ids across conferences.

A single `fox_wbb_teams` call only returns the seed team's
conference, so this walks candidate team ids (skipping ids already seen in
an earlier conference) and unions the results, spending at most
`max_calls` standings fetches. Mirrors R `wehoop::fox_wbb_teams_all()`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `max_id` | `int` | `500` | Highest candidate team id to try. Defaults to `500`. |
| `max_calls` | `int` | `60` | Budget of standings fetches. Defaults to `60`. Warns when the budget runs out while the last fetch that answered (not a 404) was still finding new teams. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. |

**Returns**

A polars DataFrame (default) or pandas DataFrame, one row per team: `fox_team_id` / `fox_team_name` / `fox_section`.

| col_name | type | description |
|---|---|---|
| `fox_team_id` | String | Fox Bifrost team id (NA if unmatched). |
| `fox_team_name` | String | Fox team name (NA if unmatched). |
| `fox_section` | String | Fox conference/section label (NA if unmatched). |

**Raises**

| Exception | Description |
|---|---|
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). A 404 on an individual candidate id (`NoDataError`) is expected during the scan and is skipped; every other failure propagates rather than silently truncating the directory. |

**Example**

```python
from sportsdataverse.wbb import fox_wbb_teams_all
df = fox_wbb_teams_all()
```
