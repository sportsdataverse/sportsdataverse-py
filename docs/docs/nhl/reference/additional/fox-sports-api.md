---
title: "NHL — additional Python functions — Fox Sports API"
sidebar_label: "Fox Sports API"
sidebar_position: 6
description: "NHL — additional Python functions — Fox Sports API — function reference in sdv-py, the SportsDataverse Python package."
---
# NHL — additional Python functions — Fox Sports API

### fox_nhl_boxscore {#fox_nhl_boxscore}

`fox_nhl_boxscore(game_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

NHL boxscore (long: one row per player-stat).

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
| `team` | String | Team name. |
| `stat_group` | String | Stat group name ("forwards","defenses","goalies"). |
| `player` | String | Penalized player name. |
| `athlete_id` | String | ESPN athlete identifier (echoed from arg). |
| `stat` | String | Stat name taken from the boxscore table's column header after the first, lowercased with runs of non-word characters replaced by underscores (an empty header becomes "v"). Pairs with `value` to give one stat per row. |
| `value` | String | Leader stat numeric value. |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_boxscore
df = fox_nhl_boxscore("...")
```

### fox_nhl_event_matchup {#fox_nhl_event_matchup}

`fox_nhl_event_matchup(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl pregame team-stat comparison (one row per stat).

Wraps `nhl/event/{game_id}/matchup`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.nhl import fox_nhl_event_matchup
df = fox_nhl_event_matchup("...")
```

### fox_nhl_event_recap {#fox_nhl_event_recap}

`fox_nhl_event_recap(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl postgame top performers (one row per player).

Wraps `nhl/event/{game_id}/recap`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.nhl import fox_nhl_event_recap
df = fox_nhl_event_recap("...")
```

### fox_nhl_event_standings {#fox_nhl_event_standings}

`fox_nhl_event_standings(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl the two teams' standings context.

Wraps `nhl/event/{game_id}/standings`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.nhl import fox_nhl_event_standings
df = fox_nhl_event_standings("...")
```

### fox_nhl_league_conferences {#fox_nhl_league_conferences}

`fox_nhl_league_conferences(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl conference / group directory.

Wraps `nhl/league/conferences`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.nhl import fox_nhl_league_conferences
df = fox_nhl_league_conferences()
```

### fox_nhl_league_header {#fox_nhl_league_header}

`fox_nhl_league_header(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl league header (one row).

Wraps `nhl/league/header`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `template` | String | Fox layout template name for the header payload; always 'entity-header' in sampled data. |
| `title` | String | Transaction title/headline. |
| `entity_id` | String | Fox id of the league entity as a string: the trailing number of the league's Fox contentUri. |
| `content_uri` | String | Fox content URI of the league entity (e.g., 'hockey/nhl/league/1'); entity_id is its trailing number. |
| `content_type` | String | Fox entity type of the header payload; always 'league' for the league header. |
| `color` | String | Primary color hex. |
| `logo_url` | String | URL of the league logo image returned in the league header. |
| `image_alt_text` | String | Image alt text Fox ships with the header, the full league name (e.g., 'National Hockey League'). |
| `rank` | String | Rank of the streak. |
| `details` | String | Odds detail string (e.g. "DET -185"). |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_league_header
df = fox_nhl_league_header()
```

### fox_nhl_league_leaders {#fox_nhl_league_leaders}

`fox_nhl_league_leaders(category: 'str' = 'scoring', who: 'str' = 'player', page: 'int' = 0, *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

NHL statistical leaders (`stats-con`); who=player|team.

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
| `players` | String | Rank of the row's player on the board, as text; the player's name is in `v1`. |
| `v1` | String | Abbreviated player name (e.g., 'A. Ovechkin'), from the leader table's unlabeled second column. |
| `gp` | String |  |
| `entity_id` | String | Fox id of the row's linked player or team as a string: the trailing number of the row's entityLink contentUri. |
| `g` | String | Goals (skaters). |
| `a` | String | Assists (skaters). |
| `p` | String |  |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_league_leaders
df = fox_nhl_league_leaders("scoring")

# Which leaderboards the page holds

df["leaderboard"].unique(maintain_order=True).to_list()
```

### fox_nhl_league_odds {#fox_nhl_league_odds}

`fox_nhl_league_odds(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl league odds board (one row per team per game).

Wraps `nhl/league/odds`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.nhl import fox_nhl_league_odds
df = fox_nhl_league_odds()
```

### fox_nhl_league_player_news {#fox_nhl_league_player_news}

`fox_nhl_league_player_news(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl league-wide player news feed.

Wraps `nhl/league/playernews`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `title` | String | Transaction title/headline. |
| `subtitle` | String | Player's team abbreviation, jersey number and position formatted 'TEAM #NN - POS' (e.g., 'WPG #37 - G'). |
| `headline` | String | Article headline. |
| `description` | String | Full text description of the event. |
| `impact_title` | String | Heading label for the impact paragraph; always 'Impact' in sampled data. |
| `impact` | String | Free-text analysis paragraph Fox shows under the item's impact_title heading. |
| `date` | String | Game date (ISO 8601 datetime string). |
| `source` | String | News source. |
| `athlete_id` | String | ESPN athlete identifier (echoed from arg). |
| `content_uri` | String | Fox content URI of the player the item is about (e.g., 'hockey/nhl/athletes/4442'); athlete_id is its trailing number. |
| `web_url` | String | Site-relative foxsports.com path of the player's page (e.g., '/nhl/connor-hellebuyck-player'). |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_league_player_news
df = fox_nhl_league_player_news()
```

### fox_nhl_league_polls {#fox_nhl_league_polls}

`fox_nhl_league_polls(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl rankings / polls rendered as standings tables.

Wraps `nhl/league/polls`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.nhl import fox_nhl_league_polls
df = fox_nhl_league_polls()
```

### fox_nhl_league_schedule {#fox_nhl_league_schedule}

`fox_nhl_league_schedule(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl league schedule nav selections.

Wraps `nhl/league/schedule`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `selection_list` | String | Which Fox navigation list the row came from ('groupList', 'dailyList' or 'selectionList'); always 'dailyList' (one row per date) in sampled data. |
| `id` | String | Unique player identifier. |
| `title` | String | Transaction title/headline. |
| `date` | String | Game date (ISO 8601 datetime string). |
| `uri` | String | Absolute Bifrost API URL of that date's schedule segment payload (e.g., 'https://api.foxsports.com/bifrost/v1/nhl/league/schedule-segment/2026-20260919'). |
| `web_url` | String | Site-relative foxsports.com schedule page path for that date (e.g., '/nhl/schedule?date=2026-09-19'). |
| `selected` | String | Fox's default-selection flag, which Fox sets only on group-filter (groupList) items; this league's navigation payload has no groupList, so the column is null on every row. The current date or week is marked by the payload-level currentSelectionId, which the parser does not return. |
| `group_id` | String | Group id (echoed from arg). |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_league_schedule
df = fox_nhl_league_schedule()
```

### fox_nhl_league_scores {#fox_nhl_league_scores}

`fox_nhl_league_scores(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl league scores nav selections.

Wraps `nhl/league/scores`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `selection_list` | String | Which Fox navigation list the row came from ('groupList', 'dailyList' or 'selectionList'); always 'dailyList' (one row per date) in sampled data. |
| `id` | String | Unique player identifier. |
| `title` | String | Transaction title/headline. |
| `date` | String | Game date (ISO 8601 datetime string). |
| `uri` | String | Absolute Bifrost API URL of that date's scores segment payload (e.g., 'https://api.foxsports.com/bifrost/v1/nhl/league/scores-segment/20260919'). |
| `web_url` | String | Site-relative foxsports.com scores page path for that date (e.g., '/nhl/scores?date=2026-09-19'). |
| `selected` | String | Fox's default-selection flag, which Fox sets only on group-filter (groupList) items; this league's navigation payload has no groupList, so the column is null on every row. The current date or week is marked by the payload-level currentSelectionId, which the parser does not return. |
| `group_id` | String | Group id (echoed from arg). |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_league_scores
df = fox_nhl_league_scores()
```

### fox_nhl_league_standings {#fox_nhl_league_standings}

`fox_nhl_league_standings(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl league-wide standings tables.

Wraps `nhl/league/standings`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `section` | String | Title of the standings section the row's table sits in ('CONFERENCE', 'DIVISION', 'WILD CARD' or 'PRESEASON'); each team appears once per section. |
| `eastern_conference` | String | First-column cell of Fox's EASTERN CONFERENCE tables (CONFERENCE and PRESEASON sections), whose header text names this column; all null in the sampled preseason data, where Fox left that cell blank. |
| `v1` | String | Team nickname (e.g., 'Bruins'), from the standings table's unlabeled second column. |
| `w_l_otl` | String | Record as a 'W-L-OTL' string (wins-losses-overtime losses); '0-0-0' for every team in the sampled preseason data. |
| `pts` | String | Standings points (PTS column), as a string. |
| `gp` | String | Games played (GP column), as a string. |
| `row` | String | Regulation plus overtime wins (ROW column), a standings tiebreaker that excludes shootout wins, as a string. |
| `sow` | String | Shootout wins (SOW column), as a string; '0' for every team in the sampled preseason data. |
| `sol` | String | Shootout losses (SOL column), as a string; '0' for every team in the sampled preseason data. |
| `gf` | String | Goals for (GF column), as a string; '0' for every team in the sampled preseason data. |
| `ga` | String | Goals against (goalies). |
| `gd` | String | Goal differential (GD column), as a string; '0' for every team in the sampled preseason data. |
| `home` | String | Whether the player's team was home. |
| `away` | String | Away team shots in the period. |
| `l10` | String | The team's record over its last 10 games (L10 column), as a string. |
| `strk` | String | The team's current win or loss streak (STRK column), as a string. |
| `entity_id` | String | Fox id of the row's linked team as a string: the trailing number of the row's entityLink contentUri. |
| `western_conference` | String | First-column cell of Fox's WESTERN CONFERENCE tables (CONFERENCE and PRESEASON sections), whose header text names this column; all null in the sampled preseason data, where Fox left that cell blank. |
| `east_atlantic` | String | First-column cell of Fox's 'EAST, ATLANTIC' division tables (DIVISION and WILD CARD sections), whose header text names this column; all null in the sampled preseason data, where Fox left that cell blank. |
| `east_metropolitan` | String | First-column cell of Fox's 'EAST, METROPOLITAN' division tables (DIVISION and WILD CARD sections), whose header text names this column; all null in the sampled preseason data, where Fox left that cell blank. |
| `west_central` | String | First-column cell of Fox's 'WEST, CENTRAL' division tables (DIVISION and WILD CARD sections), whose header text names this column; all null in the sampled preseason data, where Fox left that cell blank. |
| `west_pacific` | String | First-column cell of Fox's 'WEST, PACIFIC' division tables (DIVISION and WILD CARD sections), whose header text names this column; all null in the sampled preseason data, where Fox left that cell blank. |
| `wild_card` | String | First-column cell of Fox's WILD CARD tables (one per conference in the WILD CARD section), whose header text names this column; all null in the sampled preseason data, where Fox left that cell blank. |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_league_standings
df = fox_nhl_league_standings()
```

### fox_nhl_league_stat_leaders {#fox_nhl_league_stat_leaders}

`fox_nhl_league_stat_leaders(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl league stats landing leaders.

Wraps `nhl/league/stats`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `category` | String | Stat leader category. |
| `stat` | String | Fox's title for the statistic the player leads, the longer counterpart to `stat_abbreviation`. |
| `stat_abbreviation` | String | Fox's short label for the leader's stat (e.g., 'G', 'GAA', 'TOI/G'). |
| `player` | String | Penalized player name. |
| `value` | String | Leader stat numeric value. |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_league_stat_leaders
df = fox_nhl_league_stat_leaders()
```

### fox_nhl_odds {#fox_nhl_odds}

`fox_nhl_odds(game_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

NHL game odds six-pack (spread / to-win / total per team).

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
| `game_id` | String | Fox Bifrost event id the odds belong to, echoed from the call as a string (e.g., '44398'). |
| `team` | String | Full team name as Fox shows it on the six-pack row (e.g., 'Boston Bruins'). |
| `puck_line` | String | Team's puck line (the hockey spread) as a signed string, almost always '+1.5' or '-1.5'. |
| `to_win` | String | Team's moneyline in American odds, as a signed string (e.g., '+140', '-166'). |
| `total` | String | Game total in goals with the side this row shows, 'O' (over) on the first team's row and 'U' (under) on the second's (e.g., 'O 6.5'). |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_odds
df = fox_nhl_odds("...")
```

### fox_nhl_pbp {#fox_nhl_pbp}

`fox_nhl_pbp(game_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

NHL play-by-play (one row per play; period-based).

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
| `period` | String | Period number. |
| `left_team` | String | Abbreviation of the team shown in the left column of the play-by-play for this period, repeated on every play in the period. Taken from the feed's period group. |
| `right_team` | String | Abbreviation of the team shown in the right column of the play-by-play for this period, repeated on every play in the period. Taken from the feed's period group. |
| `play_id` | String | ESPN play id (echoed from arg). |
| `clock` | String | Game clock time remaining (MM:SS). |
| `team` | String | Team name. |
| `left_score_change` | Boolean | True when the play changed the score of the team Fox shows on the left. |
| `right_score_change` | Boolean | True when the play changed the score of the team Fox shows on the right. |
| `left_score` | Int64 | Running score of the left team (left_team) after the play. Fox sends it with scoring plays, so most other rows are null. The left team is the away team. A 0-0 score is null. In a shootout only goals carry it, and it stays at the tied score. |
| `right_score` | Int64 | Running score of the right team (right_team) after the play. Fox sends it with scoring plays, so most other rows are null. The right team is the home team. A 0-0 score is null. In a shootout only goals carry it, and it stays at the tied score. |
| `play_text` | String | Free-text description of the play as written in the play-by-play feed. |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_pbp
df = fox_nhl_pbp("...")
```

### fox_nhl_scoreboard {#fox_nhl_scoreboard}

`fox_nhl_scoreboard(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl scoreboard nav selections (weeks / dates / groups).

Wraps `nhl/scoreboard/main`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `selection_list` | String | Which Fox navigation list the row came from ('groupList', 'dailyList' or 'selectionList'); always 'dailyList' (one row per date) in sampled data. |
| `id` | String | Unique player identifier. |
| `title` | String | Transaction title/headline. |
| `date` | String | Game date (ISO 8601 datetime string). |
| `uri` | String | Absolute Bifrost API URL of that date's scoreboard segment payload (e.g., 'https://api.foxsports.com/bifrost/v1/nhl/scoreboard/segment/20260919'). |
| `web_url` | String | Site-relative foxsports.com scoreboard page path for that date (e.g., '/scores/nhl?date=2026-09-19'). |
| `selected` | String | Fox's default-selection flag, which Fox sets only on group-filter (groupList) items; this league's navigation payload has no groupList, so the column is null on every row. The current date or week is marked by the payload-level currentSelectionId, which the parser does not return. |
| `group_id` | String | Group id (echoed from arg). |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_scoreboard
df = fox_nhl_scoreboard()
```

### fox_nhl_scorechip {#fox_nhl_scorechip}

`fox_nhl_scorechip(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl compact live score chip (raw dict -- live-only, uncaptured shape).

Wraps `nhl/scorechip/{chip_id}`.

**Returns**

The raw JSON `dict`.

**Example**

```python
from sportsdataverse.nhl import fox_nhl_scorechip
df = fox_nhl_scorechip("nfl12345")
```

### fox_nhl_scores_segment {#fox_nhl_scores_segment}

`fox_nhl_scores_segment(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl one row per game in a scoreboard segment.

Wraps `nhl/league/scores-segment/{segment_id}`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.nhl import fox_nhl_scores_segment
df = fox_nhl_scores_segment("...")
```

### fox_nhl_standings {#fox_nhl_standings}

`fox_nhl_standings(team_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

NHL standings for a team's conference/division.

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
| `section` | String | Title of the Fox standings section the row came from, copied from the section's title field. |
| `eastern_conference` | String | Rank cell from the first column of the Eastern Conference table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `v1` | String | Team name cell from the table's second column; the feed gives that column no header, so it is named by its position. |
| `w_l_otl` | String | Team record as a text string of wins, regulation losses and overtime losses. |
| `pts` | String | Standings points earned by the team, as text. |
| `gp` | String | Games played by the team, as text. |
| `row` | String | Regulation plus overtime wins (ROW), a standings tiebreaker, as text. |
| `sow` | String | Shootout wins, as text. |
| `sol` | String | Shootout losses, as text. |
| `gf` | String | Goals scored by the team (goals for), as text. |
| `ga` | String | Goals against (goalies). |
| `gd` | String | Goal differential (goals for minus goals against), as text. |
| `home` | String | Whether the player's team was home. |
| `away` | String | Away team shots in the period. |
| `l10` | String | Team record over its last 10 games, as a text string. |
| `strk` | String | Team's current win or loss streak, as text. |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `western_conference` | String | Rank cell from the first column of the Western Conference table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `east_atlantic` | String | Rank cell from the first column of the East Atlantic table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `east_metropolitan` | String | Rank cell from the first column of the East Metropolitan table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `west_central` | String | Rank cell from the first column of the West Central table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `west_pacific` | String | Rank cell from the first column of the West Pacific table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |
| `wild_card` | String | Rank cell from the first column of the Wild Card table: the team's place in that table, as text (e.g., "1"). The column is named after that table's first header, so it is null on rows from other tables. |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_standings
df = fox_nhl_standings("...")
```

### fox_nhl_team_gamelog {#fox_nhl_team_gamelog}

`fox_nhl_team_gamelog(team_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

NHL team game log (long: one row per game-stat).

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
| `season_type` | String | Season type code (echoed from arg). |
| `category` | String | Stat leader category. |
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date. |
| `opponent` | String | Opponent cell of the game row as displayed in the Fox game-log table (the second column, after the date), kept as display text. |
| `stat` | String | Stat name from the game-log table's column header, lowercased with non-word characters replaced by underscores; a header repeated within one table gets a numeric suffix such as "_2". |
| `value` | String | Leader stat numeric value. |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_team_gamelog
df = fox_nhl_team_gamelog("...")
```

### fox_nhl_team_header {#fox_nhl_team_header}

`fox_nhl_team_header(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl team header (one row).

Wraps `nhl/team/{team_id}/header`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

**Example**

```python
from sportsdataverse.nhl import fox_nhl_team_header
df = fox_nhl_team_header("...")
```

### fox_nhl_team_roster {#fox_nhl_team_roster}

`fox_nhl_team_roster(team_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

NHL team roster (one row per player).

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
| `position_group` | String | Position group name (e.g. Centers). |
| `player` | String | Penalized player name. |
| `pos` | String | Player's listed position, given as an abbreviation. |
| `age` | String | Player age. |
| `ht` | String | Hits (skaters). |
| `wt` | String | Player's listed weight in pounds, stored as text with a `lbs` suffix. |
| `college` | String | Name of the college or university listed for the player. |
| `athlete_id` | String | ESPN athlete identifier (echoed from arg). |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_team_roster
df = fox_nhl_team_roster("...")
```

### fox_nhl_team_stats {#fox_nhl_team_stats}

`fox_nhl_team_stats(team_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

NHL team stat leaders by category.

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
| `category` | String | Stat leader category. |
| `stat` | String | Display title of the leader stat within its category section, taken from the Fox leader entry's title. |
| `stat_abbreviation` | String | Short abbreviation of the leader stat as Fox labels it (the leader entry's statAbbreviation), e.g. a column-header code for the stat. |
| `player` | String | Penalized player name. |
| `value` | String | Leader stat numeric value. |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_team_stats
df = fox_nhl_team_stats("...")
```

### fox_nhl_teamnav {#fox_nhl_teamnav}

`fox_nhl_teamnav(*args: 'Any', **kwargs: 'Any') -> 'Any'`

Fox Sports nhl team directory (one row per team).

Wraps `nhl/league/teamnav`.

**Returns**

A polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `group` | String |  |
| `fox_id` | String | Fox Sports team id as a string (e.g., '14'), the trailing number of content_uri. |
| `abbreviation` | String | Team abbreviation. |
| `name` | String | Team mascot name. |
| `content_uri` | String | Fox content URI of the team (e.g., 'hockey/nhl/teams/14'); fox_id is its trailing number. |
| `content_type` | String | Fox entity type of the nav item; always 'team' in sampled data. |
| `web_url` | String | Site-relative foxsports.com path of the team page (e.g., '/nhl/detroit-red-wings-team'). |
| `color` | String | Primary color hex. |
| `logo_url` | String | URL of the team's logo image as listed in the Fox Sports team navigation. |

**Example**

```python
from sportsdataverse.nhl import fox_nhl_teamnav
df = fox_nhl_teamnav()
```
