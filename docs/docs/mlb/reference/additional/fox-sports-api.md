---
title: "MLB — additional Python functions — Fox Sports API"
sidebar_label: "Fox Sports API"
sidebar_position: 11
description: "MLB — additional Python functions — Fox Sports API — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — Fox Sports API

### fox_mlb_event_matchup {#fox_mlb_event_matchup}

`fox_mlb_event_matchup(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb pregame team-stat comparison (one row per stat).

Wraps `mlb/event/{game_id}/matchup`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.mlb import fox_mlb_event_matchup
df = fox_mlb_event_matchup("...")
```

### fox_mlb_event_recap {#fox_mlb_event_recap}

`fox_mlb_event_recap(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb postgame top performers (one row per player).

Wraps `mlb/event/{game_id}/recap`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.mlb import fox_mlb_event_recap
df = fox_mlb_event_recap("...")
```

### fox_mlb_event_standings {#fox_mlb_event_standings}

`fox_mlb_event_standings(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb the two teams' standings context.

Wraps `mlb/event/{game_id}/standings`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.mlb import fox_mlb_event_standings
df = fox_mlb_event_standings("...")
```

### fox_mlb_league_conferences {#fox_mlb_league_conferences}

`fox_mlb_league_conferences(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb conference / group directory.

Wraps `mlb/league/conferences`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.mlb import fox_mlb_league_conferences
df = fox_mlb_league_conferences()
```

### fox_mlb_league_header {#fox_mlb_league_header}

`fox_mlb_league_header(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb league header (one row).

Wraps `mlb/league/header`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `template` | String | Fox layout template name for the header payload; always 'entity-header' in sampled data. |
| `title` | String | Specific role title for the assignment. |
| `entity_id` | String | Fox id of the league entity as a string: the trailing number of the league's Fox contentUri. |
| `content_uri` | String | Fox content URI of the league entity (e.g., 'baseball/mlb/league/1'); entity_id is its trailing number. |
| `content_type` | String | Fox entity type of the header payload; always 'league' for the league header. |
| `color` | String | Primary color (hex, no leading '#'). |
| `logo_url` | String | URL of the league's logo image, as served in the Fox league header. |
| `image_alt_text` | String | Image alt text Fox ships with the header, the full league name (e.g., 'Major League Baseball'). |
| `rank` | String | Rank within the team leaderboard. |
| `details` | String | Details. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_league_header
df = fox_mlb_league_header()
```

### fox_mlb_league_leaders {#fox_mlb_league_leaders}

`fox_mlb_league_leaders(category: 'str' = 'batting', who: 'str' = 'player', page: 'int' = 0, *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> "Union[pl.DataFrame, 'pd.DataFrame', Dict[str, Any]]"`

MLB statistical leaders (`stats-con`); who=player|team.

One page stacks several top-25 leaderboards, and `leaderboard` names the stat each row is ranked
by. A stat is filled only on the boards that show it, so filter to one board before reading a column.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `category` | `str` | `'batting'` | Stat category. Defaults to `"batting"`. |
| `who` | `str` | `'player'` | `"player"` or `"team"`. Defaults to `"player"`. |
| `page` | `int` | `0` | 0-based group of leaderboards, not a further page of the same one. Defaults to `0`. The category's other stats are on `1` and up. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the leader tables to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `leaderboard` | String | Which of Fox's boards the row is from, named after the stat it ranks. Fox stacks several top-25 boards in one answer, each with its own columns, so filter on this first. |
| `players` | String |  |
| `v1` | String | Abbreviated player name (e.g., 'M. Olson'), from the leader table's unlabeled second column. |
| `g` | String | Games played from the leader table's G column, as a string. Null on rows whose leader table has no G column. |
| `entity_id` | String | Fox id of the row's linked player or team as a string: the trailing number of the row's entityLink contentUri. |
| `pa` | String | Plate appearances from the PA leader table, as a string (e.g., '687'); null on rows that come from another stat's leader table (G, AB, H). |
| `ab` | String | At-bats. |
| `h` | String | Hits. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_league_leaders
df = fox_mlb_league_leaders("batting")

# Which leaderboards the page holds

df["leaderboard"].unique(maintain_order=True).to_list()
```

### fox_mlb_league_odds {#fox_mlb_league_odds}

`fox_mlb_league_odds(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb league odds board (one row per team per game).

Wraps `mlb/league/odds`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `section` | String | Title of the odds-board section the game sits in; always 'GAMES' in sampled data. |
| `game_id` | String | Unique ESPN game/event identifier. |
| `event_time` | String | Scheduled start time as an ISO 8601 UTC timestamp (e.g., '2026-09-17T16:35:00Z'). |
| `event_status` | Int64 | Fox numeric event status code; 2 for every sampled game, all scheduled to start after the sample was taken (Fox uses 3 for final). |
| `team` | String | Team. |
| `run_line` | String | Team's run-line spread as a signed string ('-1.5' or '+1.5'). |
| `to_win` | String | Team's moneyline in American odds, as a signed string (e.g., '-142', '+118'). |
| `total` | String | Total. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_league_odds
df = fox_mlb_league_odds()
```

### fox_mlb_league_player_news {#fox_mlb_league_player_news}

`fox_mlb_league_player_news(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb league-wide player news feed.

Wraps `mlb/league/playernews`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `title` | String | Specific role title for the assignment. |
| `subtitle` | String | Player's team abbreviation, jersey number and position formatted 'TEAM #NN - POS' (e.g., 'AZ #14 - C'). |
| `headline` | String | News headline. |
| `description` | String | Long-form description text. |
| `impact_title` | String | Heading label for the impact paragraph; always 'Impact' in sampled data. |
| `impact` | String | Free-text analysis paragraph Fox shows under the item's impact_title heading. |
| `date` | String | Date in YYYY-MM-DD format. |
| `source` | String | Source. |
| `athlete_id` | String | Unique ESPN athlete identifier. |
| `content_uri` | String | Fox content URI of the player the item is about (e.g., 'baseball/mlb/athletes/11258'); athlete_id is its trailing number. |
| `web_url` | String | Site-relative foxsports.com path of the player's page (e.g., '/mlb/gabriel-moreno-player'). |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_league_player_news
df = fox_mlb_league_player_news()
```

### fox_mlb_league_polls {#fox_mlb_league_polls}

`fox_mlb_league_polls(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb rankings / polls rendered as standings tables.

Wraps `mlb/league/polls`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.mlb import fox_mlb_league_polls
df = fox_mlb_league_polls()
```

### fox_mlb_league_schedule {#fox_mlb_league_schedule}

`fox_mlb_league_schedule(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb league schedule nav selections.

Wraps `mlb/league/schedule`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `selection_list` | String | Which Fox navigation list the row came from ('groupList', 'dailyList' or 'selectionList'); always 'dailyList' (one row per date) in sampled data. |
| `id` | String | Id. |
| `title` | String | Specific role title for the assignment. |
| `date` | String | Date in YYYY-MM-DD format. |
| `uri` | String | Absolute Bifrost API URL of that date's schedule segment payload (e.g., 'https://api.foxsports.com/bifrost/v1/mlb/league/schedule-segment/2026-20260220'). |
| `web_url` | String | Site-relative foxsports.com schedule page path for that date (e.g., '/mlb/schedule?date=2026-02-20'). |
| `selected` | String | Fox's default-selection flag, which Fox sets only on group-filter (groupList) items; this league's navigation payload has no groupList, so the column is null on every row. The current date or week is marked by the payload-level currentSelectionId, which the parser does not return. |
| `group_id` | String | ESPN group id. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_league_schedule
df = fox_mlb_league_schedule()
```

### fox_mlb_league_scores {#fox_mlb_league_scores}

`fox_mlb_league_scores(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb league scores nav selections.

Wraps `mlb/league/scores`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `selection_list` | String | Which Fox navigation list the row came from ('groupList', 'dailyList' or 'selectionList'); always 'dailyList' (one row per date) in sampled data. |
| `id` | String | Id. |
| `title` | String | Specific role title for the assignment. |
| `date` | String | Date in YYYY-MM-DD format. |
| `uri` | String | Absolute Bifrost API URL of that date's scores segment payload (e.g., 'https://api.foxsports.com/bifrost/v1/mlb/league/scores-segment/20260220'). |
| `web_url` | String | Site-relative foxsports.com scores page path for that date (e.g., '/mlb/scores?date=2026-02-20'). |
| `selected` | String | Fox's default-selection flag, which Fox sets only on group-filter (groupList) items; this league's navigation payload has no groupList, so the column is null on every row. The current date or week is marked by the payload-level currentSelectionId, which the parser does not return. |
| `group_id` | String | ESPN group id. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_league_scores
df = fox_mlb_league_scores()
```

### fox_mlb_league_standings {#fox_mlb_league_standings}

`fox_mlb_league_standings(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb league-wide standings tables.

Wraps `mlb/league/standings`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `section` | String | Title of the standings section the row's table sits in ('DIVISION', 'WILD CARD' or 'SPRING TRAINING'); each team appears once per section. |
| `al_east` | String | Position number ('1'-'5') from the first column of Fox's AL EAST division table, whose header text names this column; null on rows from every other table. |
| `v1` | String | Team nickname (e.g., 'Rays'), from the standings table's unlabeled second column. |
| `w_l` | String |  |
| `pct` | String |  |
| `gb` | String | Average exit velocity on ground balls (mph). |
| `home` | String | Home. |
| `away` | String | Team's win-loss record in away games, as a string. |
| `rs` | String | Runs scored (RS column), as a string (e.g., '688'); null on SPRING TRAINING rows, whose tables carry no RS column. |
| `ra` | String | Runs allowed (RA column), as a string (e.g., '617'); null on SPRING TRAINING rows, whose tables carry no RA column. |
| `diff` | String |  |
| `l10` | String |  |
| `strk` | String |  |
| `entity_id` | String | Fox id of the row's linked team as a string: the trailing number of the row's entityLink contentUri. |
| `al_central` | String | Position number ('1'-'5') from the first column of Fox's AL CENTRAL division table, whose header text names this column; null on rows from every other table. |
| `al_west` | String | Position number ('1'-'5') from the first column of Fox's AL WEST division table, whose header text names this column; null on rows from every other table. |
| `nl_east` | String | Position number ('1'-'5') from the first column of Fox's NL EAST division table, whose header text names this column; null on rows from every other table. |
| `nl_central` | String | Position number ('1'-'5') from the first column of Fox's NL CENTRAL division table, whose header text names this column; null on rows from every other table. |
| `nl_west` | String | Position number ('1'-'5') from the first column of Fox's NL WEST division table, whose header text names this column; null on rows from every other table. |
| `division_leaders` | String | Number string from the first column of Fox's DIVISION LEADERS tables (one per league, WILD CARD section); Fox does not label it, sampled values '1'-'4' repeat and do not follow row order. Null on rows from every other table. |
| `wild_card` | String | Position number ('1'-'12') from the first column of Fox's WILD CARD tables (one per league, WILD CARD section), whose header text names this column; null on rows from every other table. |
| `cactus_league` | String | Position number ('1'-'15') from the first column of Fox's CACTUS LEAGUE spring-training table, not ordered by win percentage in sampled data; null on rows from every other table. |
| `grapefruit_league` | String | Position number ('1'-'15') from the first column of Fox's GRAPEFRUIT LEAGUE spring-training table, whose header text names this column; null on rows from every other table. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_league_standings
df = fox_mlb_league_standings()
```

### fox_mlb_league_stat_leaders {#fox_mlb_league_stat_leaders}

`fox_mlb_league_stat_leaders(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb league stats landing leaders.

Wraps `mlb/league/stats`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `category` | String | Category label. |
| `stat` | String | Fox's title for the statistic the leader is ranked on, the longer counterpart to `stat_abbreviation`. |
| `stat_abbreviation` | String | Fox's short label for the leader's stat (e.g., 'HR', 'ERA', 'ISO'). |
| `player` | String | Name of the player listed as the leader for the stat, as given by Fox Sports. |
| `value` | String | Numeric value. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_league_stat_leaders
df = fox_mlb_league_stat_leaders()
```

### fox_mlb_odds {#fox_mlb_odds}

`fox_mlb_odds(game_id: 'Union[int, str]', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> "Union[pl.DataFrame, 'pd.DataFrame', Dict[str, Any]]"`

MLB game odds six-pack (run line / to-win / total per team).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `Union[int, str]` |  | Fox Bifrost event id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the six-pack market to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique ESPN game/event identifier. |
| `team` | String | Team. |
| `run_line` | String | Run line for the team, baseball's version of the point spread, stored as text. |
| `to_win` | String | Moneyline odds for the team to win the game outright, stored as text. |
| `total` | String | Total. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_odds
df = fox_mlb_odds("...")
```

### fox_mlb_scoreboard {#fox_mlb_scoreboard}

`fox_mlb_scoreboard(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb scoreboard nav selections (weeks / dates / groups).

Wraps `mlb/scoreboard/main`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `selection_list` | String | Which Fox navigation list the row came from ('groupList', 'dailyList' or 'selectionList'); always 'dailyList' (one row per date) in sampled data. |
| `id` | String | Id. |
| `title` | String | Specific role title for the assignment. |
| `date` | String | Date in YYYY-MM-DD format. |
| `uri` | String | Absolute Bifrost API URL of that date's scoreboard segment payload (e.g., 'https://api.foxsports.com/bifrost/v1/mlb/scoreboard/segment/20260220'). |
| `web_url` | String | Site-relative foxsports.com scoreboard page path for that date (e.g., '/scores/mlb?date=2026-02-20'). |
| `selected` | String | Fox's default-selection flag, which Fox sets only on group-filter (groupList) items; this league's navigation payload has no groupList, so the column is null on every row. The current date or week is marked by the payload-level currentSelectionId, which the parser does not return. |
| `group_id` | String | ESPN group id. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_scoreboard
df = fox_mlb_scoreboard()
```

### fox_mlb_scorechip {#fox_mlb_scorechip}

`fox_mlb_scorechip(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb compact live score chip (raw dict -- live-only, uncaptured shape).

Wraps `mlb/scorechip/{chip_id}`.

**Returns**

The raw JSON `dict`.

**Example**

```python
from sportsdataverse.mlb import fox_mlb_scorechip
df = fox_mlb_scorechip("nfl12345")
```

### fox_mlb_scores_segment {#fox_mlb_scores_segment}

`fox_mlb_scores_segment(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb one row per game in a scoreboard segment.

Wraps `mlb/league/scores-segment/{segment_id}`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.mlb import fox_mlb_scores_segment
df = fox_mlb_scores_segment("...")
```

### fox_mlb_standings {#fox_mlb_standings}

`fox_mlb_standings(team_id: 'Union[int, str]', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> "Union[pl.DataFrame, 'pd.DataFrame', Dict[str, Any]]"`

MLB standings for a team's division/league.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `Union[int, str]` |  | Fox Bifrost team id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the standings tables to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Unique ESPN team identifier. |
| `section` | String | Title of the standings section the row came from, taken from the section's `title` in the feed. A section can hold several tables. |
| `al_east` | String | Rank cell from the first column of the AL East table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `v1` | String |  |
| `w_l` | String |  |
| `pct` | String | Team's winning percentage, as displayed text. |
| `gb` | String | Average exit velocity on ground balls (mph). |
| `home` | String | Home. |
| `away` | String | Team's record in road games, as displayed text. |
| `rs` | String |  |
| `ra` | String |  |
| `diff` | String | Team's run differential (runs scored minus runs allowed), as displayed text. |
| `l10` | String | Team's win-loss record over its last 10 games, as displayed text. |
| `strk` | String | Team's current winning or losing streak, as displayed text. |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `al_central` | String | Rank cell from the first column of the AL Central table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `al_west` | String | Rank cell from the first column of the AL West table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `nl_east` | String | Rank cell from the first column of the NL East table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `nl_central` | String | Rank cell from the first column of the NL Central table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `nl_west` | String | Rank cell from the first column of the NL West table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `division_leaders` | String | Rank cell from the first column of the Division Leaders table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `wild_card` | String | Rank cell from the first column of the Wild Card table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `grapefruit_league` | String | Rank cell from the first column of the Grapefruit League spring-training table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `cactus_league` | String | Rank cell from the first column of the Cactus League spring-training table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_standings
df = fox_mlb_standings("...")
```

### fox_mlb_team_gamelog {#fox_mlb_team_gamelog}

`fox_mlb_team_gamelog(team_id: 'Union[int, str]', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> "Union[pl.DataFrame, 'pd.DataFrame', Dict[str, Any]]"`

MLB team game log (long: one row per game-stat).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `Union[int, str]` |  | Fox Bifrost team id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten to long form; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Unique ESPN team identifier. |
| `season_type` | String | Season-type id. |
| `category` | String | Category label. |
| `game_id` | String | Unique ESPN game/event identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `opponent` | String | Opponent cell text from the second column of the Fox game-log row, as displayed (may include a home/away marker). |
| `stat` | String | Stat name taken from the table's header label, lowercased with non-word characters replaced by underscores; a repeated header within a table gets a numeric suffix (e.g., "_2"). |
| `value` | String | Numeric value. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_team_gamelog
df = fox_mlb_team_gamelog("...")
```

### fox_mlb_team_header {#fox_mlb_team_header}

`fox_mlb_team_header(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb team header (one row).

Wraps `mlb/team/{team_id}/header`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.mlb import fox_mlb_team_header
df = fox_mlb_team_header("...")
```

### fox_mlb_team_roster {#fox_mlb_team_roster}

`fox_mlb_team_roster(team_id: 'Union[int, str]', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> "Union[pl.DataFrame, 'pd.DataFrame', Dict[str, Any]]"`

MLB team roster (one row per player).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `Union[int, str]` |  | Fox Bifrost team id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the position-group tables to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Unique ESPN team identifier. |
| `position_group` | String | Label of the roster position group the player is listed under, taken from the group's title or else its first header cell. |
| `player` | String | Player's display name as shown in the first cell of the Fox roster row. |
| `pos` | String | Player position. |
| `age` | String | Player age (in years). |
| `ht` | String | Player's listed height as display text from the Fox roster table. |
| `wt` | String | Player's listed weight as display text from the Fox roster table. |
| `school` | String | Team name. |
| `athlete_id` | String | Unique ESPN athlete identifier. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_team_roster
df = fox_mlb_team_roster("...")
```

### fox_mlb_team_stats {#fox_mlb_team_stats}

`fox_mlb_team_stats(team_id: 'Union[int, str]', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> "Union[pl.DataFrame, 'pd.DataFrame', Dict[str, Any]]"`

MLB team stat leaders by category.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `Union[int, str]` |  | Fox Bifrost team id. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the leader sections to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Unique ESPN team identifier. |
| `category` | String | Category label. |
| `stat` | String | Title of the leader stat within the category, as Fox labels the leader entry (the leader's `title` field). |
| `stat_abbreviation` | String | Short abbreviation Fox gives the leader stat, taken from the leader entry's `statAbbreviation` field. |
| `player` | String | Name of the team's leader for the stat, as Fox displays it on the leader entry. |
| `value` | String | Numeric value. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_team_stats
df = fox_mlb_team_stats("...")
```

### fox_mlb_teamnav {#fox_mlb_teamnav}

`fox_mlb_teamnav(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports mlb team directory (one row per team).

Wraps `mlb/league/teamnav`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `group` | String | Stat group (e.g. "hitting", "pitching", "fielding"). |
| `fox_id` | String | Fox Sports team id as a string (e.g., '18'), the trailing number of content_uri. |
| `abbreviation` | String | Short abbreviation. |
| `name` | String | Display name. |
| `content_uri` | String | Fox content URI of the team (e.g., 'baseball/mlb/teams/18'); fox_id is its trailing number. |
| `content_type` | String | Fox entity type of the nav item; always 'team' in sampled data. |
| `web_url` | String | Site-relative foxsports.com path of the team page (e.g., '/mlb/philadelphia-phillies-team'). |
| `color` | String | Primary color (hex, no leading '#'). |
| `logo_url` | String | Absolute URL of the team's logo image on the Fox Sports image CDN, taken from the team navigation entry. |

**Example**

```python
from sportsdataverse.mlb import fox_mlb_teamnav
df = fox_mlb_teamnav()
```
