---
title: "MLB — additional Python functions — ESPN: mlb"
sidebar_label: "ESPN: mlb"
sidebar_position: 1
description: "MLB — additional Python functions — ESPN: mlb — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — ESPN: mlb

### espn_mlb_athletes_index {#espn_mlb_athletes_index}

`espn_mlb_athletes_index(season: 'int | None' = None, limit: 'int' = 5000, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

List the athletes ESPN keeps for one MLB season.

The baseballr table of the same name (`baseballr::espn_mlb_athletes_index`), over ESPN's Core
v2 route. baseballr's `active` argument is left out: ESPN refuses it for baseball.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `limit` | `int` | `5000` | Stop after this many athletes. ESPN lists every athlete it knows (37,730 for 2025), so the default is not all of them. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per athlete, in ESPN's order. ESPN sends links here, so `athlete_id`, `link` and `ref_url` are filled and the descriptive columns are null unless ESPN includes them. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id of the player. |
| `full_name` | String | Full name of the player; null unless ESPN sends the player's record in the index. |
| `jersey` | String | Jersey number, as text; null unless ESPN sends the player's record in the index. |
| `position` | String | Position abbreviation; null unless ESPN sends the player's record in the index. |
| `team_id` | Int64 | ESPN team id of the player's team; null unless ESPN sends the player's record in the index. |
| `headshot` | String | URL of the player's photo; null unless ESPN sends the player's record in the index. |
| `status` | String | Type of the player's status, e.g. active; null unless ESPN sends the player's record in the index. |
| `link` | String | URL of the player's ESPN page when ESPN sends one, otherwise the API link in ref_url. |
| `ref_url` | String | ESPN API link to the player. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_athletes_index
athletes = espn_mlb_athletes_index(season=2025, limit=100)
print(athletes.shape)

# Pipeline next step (one line)

athletes.select("athlete_id", "ref_url")
```

### espn_mlb_betting {#espn_mlb_betting}

`espn_mlb_betting(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'dict[str, Any]'`

Pull the sportsbook lines, spread records and matchup predictor ESPN shows for one MLB game.

The baseballr table of the same name (`baseballr::espn_mlb_betting`), from one `summary`
request. What ESPN keeps varies by season: `pickcenter` is empty for most 2024 and 2025 games,
and `predictor` for nearly every MLB game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_schedule` or `espn_mlb_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return pandas frames instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

baseballr's list names as keys. `"pickcenter"` is one row per sportsbook line (which columns a game has depends on the book); `"againstTheSpread"` one row per team, with `logos` and `records` as one JSON text per entry; `"predictor"` one row with each side's projected chance to win and lose (baseballr keeps the away side only). A part ESPN has nothing for is a zero-row frame with its documented columns.

`pickcenter`:

| col_name | type | description |
|---|---|---|
| `details` | String | The line in short, e.g. STL -193: the favorite and its money line. |
| `over_under` | Float64 | Total runs line. |
| `spread` | Float64 | Run line from the home team's side: -1.5 when the home team gives a run and a half. |
| `over_odds` | Float64 | American odds on the over. |
| `under_odds` | Float64 | American odds on the under. |
| `show_team_logos` | Boolean | ESPN page flag: show the team logos beside the line. |
| `provider_id` | Int64 | ESPN's id of the sportsbook or line source. |
| `provider_name` | String | Name of the sportsbook or line source, e.g. consensus or DraftKings. |
| `provider_priority` | Int32 | ESPN's display order among the sources. |
| `provider_logos` | List | The source's logos, one JSON text each with the URL and what it is for. |
| `away_team_odds_win_percentage` | Float64 | ESPN's chance that the away team wins, 0 to 100. |
| `away_team_odds_favorite` | Boolean | True when the away team is the favorite. |
| `away_team_odds_underdog` | Boolean | True when the away team is the underdog. |
| `away_team_odds_money_line` | Int32 | American money line on the away team. |
| `away_team_odds_spread_odds` | Float64 | American odds on the away team's run line. |
| `away_team_odds_team_id` | Int64 | ESPN team id of the away team. |
| `away_team_odds_average_score` | Float64 | Average runs of the away team, as the line source gives it. |
| `away_team_odds_favorite_at_open` | Boolean | True when the away team opened as the favorite. |
| `away_team_odds_team_ref` | String | ESPN Core v2 URL of the away team's season page. |
| `away_team_odds_spread_record_wins` | Int32 | Run lines the away team has covered this season. |
| `away_team_odds_spread_record_losses` | Int32 | Run lines the away team has failed to cover this season. |
| `away_team_odds_spread_record_pushes` | Int32 | Run line pushes of the away team this season. |
| `away_team_odds_spread_record_summary` | String | The away team's run line record this season, e.g. 67-54. |
| `away_team_odds_spread_record_as_favorite_wins` | Int32 | Run lines the away team has covered this season as the favorite. |
| `away_team_odds_spread_record_as_favorite_losses` | Int32 | Run lines the away team has failed to cover this season as the favorite. |
| `away_team_odds_spread_record_as_favorite_pushes` | Int32 | Run line pushes of the away team this season as the favorite. |
| `away_team_odds_spread_record_as_favorite_summary` | String | The away team's run line record this season as the favorite, e.g. 67-54. |
| `away_team_odds_spread_record_as_underdog_wins` | Int32 | Run lines the away team has covered this season as the underdog. |
| `away_team_odds_spread_record_as_underdog_losses` | Int32 | Run lines the away team has failed to cover this season as the underdog. |
| `away_team_odds_spread_record_as_underdog_pushes` | Int32 | Run line pushes of the away team this season as the underdog. |
| `away_team_odds_spread_record_as_underdog_summary` | String | The away team's run line record this season as the underdog, e.g. 67-54. |
| `home_team_odds_win_percentage` | Float64 | ESPN's chance that the home team wins, 0 to 100. |
| `home_team_odds_favorite` | Boolean | True when the home team is the favorite. |
| `home_team_odds_underdog` | Boolean | True when the home team is the underdog. |
| `home_team_odds_money_line` | Int32 | American money line on the home team. |
| `home_team_odds_spread_odds` | Float64 | American odds on the home team's run line. |
| `home_team_odds_team_id` | Int64 | ESPN team id of the home team. |
| `home_team_odds_average_score` | Float64 | Average runs of the home team, as the line source gives it. |
| `home_team_odds_favorite_at_open` | Boolean | True when the home team opened as the favorite. |
| `home_team_odds_team_ref` | String | ESPN Core v2 URL of the home team's season page. |
| `home_team_odds_spread_record_wins` | Int32 | Run lines the home team has covered this season. |
| `home_team_odds_spread_record_losses` | Int32 | Run lines the home team has failed to cover this season. |
| `home_team_odds_spread_record_pushes` | Int32 | Run line pushes of the home team this season. |
| `home_team_odds_spread_record_summary` | String | The home team's run line record this season, e.g. 67-54. |
| `home_team_odds_spread_record_as_favorite_wins` | Int32 | Run lines the home team has covered this season as the favorite. |
| `home_team_odds_spread_record_as_favorite_losses` | Int32 | Run lines the home team has failed to cover this season as the favorite. |
| `home_team_odds_spread_record_as_favorite_pushes` | Int32 | Run line pushes of the home team this season as the favorite. |
| `home_team_odds_spread_record_as_favorite_summary` | String | The home team's run line record this season as the favorite, e.g. 67-54. |
| `home_team_odds_spread_record_as_underdog_wins` | Int32 | Run lines the home team has covered this season as the underdog. |
| `home_team_odds_spread_record_as_underdog_losses` | Int32 | Run lines the home team has failed to cover this season as the underdog. |
| `home_team_odds_spread_record_as_underdog_pushes` | Int32 | Run line pushes of the home team this season as the underdog. |
| `home_team_odds_spread_record_as_underdog_summary` | String | The home team's run line record this season as the underdog, e.g. 67-54. |
| `moneyline_display_name` | String | ESPN's name for the money line block (Moneyline). |
| `moneyline_short_display_name` | String | ESPN's short name for the money line block (ML). |
| `moneyline_home_close_odds` | String | Closing American money line on the home team, as text. |
| `moneyline_home_open_odds` | String | Opening American money line on the home team, as text. |
| `moneyline_away_close_odds` | String | Closing American money line on the away team, as text. |
| `moneyline_away_open_odds` | String | Opening American money line on the away team, as text. |
| `point_spread_display_name` | String | ESPN's name for the run line block (Runline). |
| `point_spread_short_display_name` | String | ESPN's short name for the run line block (RL). |
| `point_spread_home_close_line` | String | Closing run line of the home team, as text, e.g. -1.5. |
| `point_spread_home_close_odds` | String | Closing American odds on the home team's run line, as text. |
| `point_spread_home_open_line` | String | Opening run line of the home team, as text, e.g. -1.5. |
| `point_spread_home_open_odds` | String | Opening American odds on the home team's run line, as text. |
| `point_spread_away_close_line` | String | Closing run line of the away team, as text, e.g. -1.5. |
| `point_spread_away_close_odds` | String | Closing American odds on the away team's run line, as text. |
| `point_spread_away_open_line` | String | Opening run line of the away team, as text, e.g. -1.5. |
| `point_spread_away_open_odds` | String | Opening American odds on the away team's run line, as text. |
| `total_display_name` | String | ESPN's name for the total block (Total Runs). |
| `total_short_display_name` | String | ESPN's short name for the total block (Total). |
| `total_over_close_line` | String | Closing total on the over, as text, e.g. o8. |
| `total_over_close_odds` | String | Closing American odds on the over, as text. |
| `total_over_open_line` | String | Opening total on the over, as text, e.g. o8. |
| `total_over_open_odds` | String | Opening American odds on the over, as text. |
| `total_under_close_line` | String | Closing total on the under, as text, e.g. u8. |
| `total_under_close_odds` | String | Closing American odds on the under, as text. |
| `total_under_open_line` | String | Opening total on the under, as text, e.g. u8. |
| `total_under_open_odds` | String | Opening American odds on the under, as text. |
| `link_text` | String | Text of ESPN's link to more odds. |
| `link_language` | String | Language of the odds link, e.g. en-US. |
| `link_rel` | List | ESPN's tags on the odds link. |
| `link_href` | String | URL of the odds link. |
| `link_is_external` | Boolean | True when the odds link leaves ESPN. |
| `link_is_premium` | Boolean | True when the odds link needs an ESPN subscription. |
| `header_text` | String | Heading of ESPN's odds panel. |
| `header_logo_dark` | String | URL of the panel's logo for dark backgrounds. |
| `header_logo_light` | String | URL of the panel's logo for light backgrounds. |
| `header_logo_exclusives_logo_dark` | String | URL of the panel's exclusives logo for dark backgrounds. |
| `header_logo_exclusives_logo_light` | String | URL of the panel's exclusives logo for light backgrounds. |
| `footer_disclaimer` | String | Responsible gambling notice under ESPN's odds panel. |
| `game_id` | Int64 | ESPN game (event) id. |

`againstTheSpread`:

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN team id of the team, as ESPN names the field. |
| `uid` | String | ESPN's universal id of the team, e.g. s:1~l:10~t:24. |
| `display_name` | String | Full name of the team. |
| `abbreviation` | String | Abbreviation of the team. |
| `logo` | String | URL of the team's logo. |
| `logos` | List | The team's logos, one JSON text each with the URL, size and what it is for. |
| `records` | List | The team's records against the run line, one JSON text each; empty for every captured MLB game. |
| `game_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team, the same value as id. |

`predictor`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `home_team_id` | Int64 | ESPN team id of the home team. |
| `away_team_id` | Int64 | ESPN team id of the away team. |
| `away_team_game_projection` | Float64 | ESPN's projected chance that the away team wins, 0 to 100. |
| `away_team_chance_loss` | Float64 | ESPN's projected chance that the away team loses, 0 to 100; null when ESPN does not send it. |
| `home_team_game_projection` | Float64 | ESPN's projected chance that the home team wins, 0 to 100. |
| `home_team_chance_loss` | Float64 | ESPN's projected chance that the home team loses, 0 to 100; null when ESPN does not send it. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_betting
betting = espn_mlb_betting(game_id=401472391)
print({part: frame.shape for part, frame in betting.items()})

# Pipeline next step (one line)

betting["pickcenter"].select("provider_name", "details", "over_under")
```

### espn_mlb_calendar {#espn_mlb_calendar}

`espn_mlb_calendar(season: 'int | None' = None, ondays: 'bool | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

espn_mlb_calendar - look up the MLB game-day calendar for a season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` | `None` | Season year (e.g. 2024). |
| `ondays` | `bool` | `None` | When True, returns the date-only list ESPN exposes; when False, returns a one-row-per-date frame with `eventDate` plus parsed year/month/day. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. |

**Returns**

Polars dataframe of valid game dates.

| col_name | type | description |
|---|---|---|
| `event_date` | String | Event date-time in ISO 8601 (e.g. '2017-07-11T00:00:00Z'). |
| `year` | Int64 | Season (4-digit year). |
| `month` | Int64 | Month of the game day, as an integer (1-12). |
| `day` | Int64 | Day of the month of the game day, as an integer. |
| `season` | Int64 | Season year. |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_calendar
cal = espn_mlb_calendar(season=2024)
print(cal.shape)
cal.head()
```

### espn_mlb_coaches {#espn_mlb_coaches}

`espn_mlb_coaches(season: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull the managers ESPN lists for one MLB season.

The baseballr table of the same name (`baseballr::espn_mlb_coaches`), over ESPN's Core v2
route. One request for the list and one for each coach.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per manager: names, years of `experience` and `team_id`. A coach whose own record fails keeps the id alone, with a warning. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `coach_id` | Int64 | ESPN's id of the manager, the coach id its coach routes take. |
| `first_name` | String | First name of the manager. |
| `last_name` | String | Last name of the manager. |
| `full_name` | String | First and last name of the manager. |
| `experience` | Int64 | Years of experience ESPN gives the manager. |
| `team_id` | Int64 | ESPN team id of the manager's team. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_coaches
coaches = espn_mlb_coaches(season=2025)
print(coaches.shape)

# Pipeline next step (one line)

coaches.sort("experience", descending=True).select("full_name", "experience")
```

### espn_mlb_draft_status {#espn_mlb_draft_status}

`espn_mlb_draft_status(season: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull the state of one season's MLB draft: the current round and whether it is over.

The baseballr table of the same name (`baseballr::espn_mlb_draft_status`), over ESPN's Core v2
route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row. `type_state` is `"pre"`, `"in"` or `"post"`. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `season` | Int64 | Draft year asked for. |
| `round` | Int64 | Round the draft is in. |
| `type_id` | Int64 | ESPN's id of the draft's status. |
| `type_name` | String | ESPN's name of the status, e.g. SCHEDULED. |
| `type_state` | String | Whether the draft is ahead (pre), under way (in) or over (post). |
| `description` | String | The status in words, e.g. Scheduled. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_draft_status
status = espn_mlb_draft_status(season=2025)
print(status.shape)

# Pipeline next step (one line)

status.select("round", "type_state", "description")
```

### espn_mlb_freeagents {#espn_mlb_freeagents}

`espn_mlb_freeagents(season: 'int | None' = None, limit: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one MLB season's free agents: old team, new team and contract.

The baseballr table of the same name (`baseballr::espn_mlb_freeagents`), over ESPN's Core v2
route. One request for the list and one for each free agent.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `limit` | `int \| None` | `None` | Stop after this many free agents (ESPN takes one request for each). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per free agent. `prior_team_id` and `signed_team_id` are null where ESPN names no team; `contract_value` is ESPN's `salary`, 0 when it does not know it. ESPN gives no name, position or signing date here, so `athlete_name`, `position` and `signed_date` are null: join on `athlete_id`. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Free agency year asked for. |
| `athlete_id` | Int64 | ESPN athlete id of the player. |
| `athlete_name` | String | Always null: ESPN sends no name here. Join on athlete_id. |
| `position` | String | Always null: ESPN sends no position here. |
| `prior_team_id` | Int64 | ESPN team id of the team the player left; null when ESPN names none. |
| `status` | String | Name of ESPN's free agent type for the player. |
| `signed_team_id` | Int64 | ESPN team id of the team that signed the player; null when ESPN names none. |
| `signed_date` | String | Always null: ESPN sends no signing date here. |
| `contract_value` | Float64 | Salary ESPN gives for the new contract, in dollars; 0 when ESPN does not know it. |
| `contract_term_years` | Int64 | Years remaining on the contract, as ESPN gives them. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_freeagents
agents = espn_mlb_freeagents(season=2008, limit=20)
print(agents.shape)

# Pipeline next step (one line)

agents.group_by("status").len()
```

### espn_mlb_futures {#espn_mlb_futures}

`espn_mlb_futures(season: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull the season's MLB futures odds: one row per market, sportsbook and team.

The baseballr table of the same name (`baseballr::espn_mlb_futures`), over ESPN's Core v2
route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

`odds_value` is text as the book prints it (`"+450"`); `market_name` and `provider_name` say what and whose. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (four-digit year) asked for. |
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `market_id` | Int64 | ESPN's id of the futures market. |
| `market_name` | String | Name of the market, e.g. MLB - World Series - Winner. |
| `market_type` | String | ESPN's type of the market, e.g. winLeague. |
| `market_display` | String | Display name of the market, e.g. World Series Winner. |
| `provider_id` | Int64 | ESPN's id of the sportsbook. |
| `provider_name` | String | Name of the sportsbook, e.g. ESPN BET. |
| `team_id` | Int64 | ESPN team id the price is for. |
| `odds_value` | String | American odds as the book prints them, as text, e.g. +800. |
| `team_ref` | String | ESPN API link to the team. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
import polars as pl
from sportsdataverse.mlb import espn_mlb_futures
odds = espn_mlb_futures(season=2026)
print(odds.shape)

# Pipeline next step (one line)

odds.filter(pl.col("market_id") == odds["market_id"][0]).select("team_id", "odds_value")
```

### espn_mlb_game_all {#espn_mlb_game_all}

`espn_mlb_game_all(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'dict[str, Any]'`

Pull one MLB game's play-by-play, team box and player box from one ESPN request.

The baseballr table of the same name (`baseballr::espn_mlb_game_all`): a single `summary`
fetch, returned as the three frames `espn_mlb_pbp`, `espn_mlb_team_box` and
`espn_mlb_player_box` return one request each.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_schedule` or `espn_mlb_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return pandas frames instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

baseballr's list names as keys: `"Plays"` (the play-by-play), `"Team"` (the team box) and `"Player"` (the player box). A part ESPN has no data for is a zero-row frame with its documented columns (baseballr gives `NULL`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_all
game = espn_mlb_game_all(game_id=401569534)
print(game["Plays"].shape, game["Team"].shape, game["Player"].shape)

# Pipeline next step (one line)

game["Team"].select("team_abbreviation", "batting_hits", "team_score")
```

### espn_mlb_game_info {#espn_mlb_game_info}

`espn_mlb_game_info(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one MLB game's venue, attendance, duration and umpires.

The baseballr table of the same name (`baseballr::espn_mlb_game_info`), plus the left and
right field umpires of a postseason game, which baseballr leaves out.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_schedule` or `espn_mlb_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row: `game_id`, the venue's id, name, city and state, `attendance`, `game_duration` (`"3:42"`, hours and minutes) and one column per umpire, null for a position ESPN does not list. `game_id` and `venue_id` are `Int64`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `venue_id` | Int64 | ESPN venue id of the ballpark. |
| `venue_name` | String | Full name of the ballpark, e.g. Wrigley Field. |
| `venue_city` | String | City of the ballpark. |
| `venue_state` | String | State or province of the ballpark. |
| `attendance` | Int32 | Announced attendance; null when ESPN has none. |
| `game_duration` | String | Length of the game as hours:minutes text, e.g. 2:30. |
| `home_plate_umpire` | String | Name of the home plate umpire, as ESPN lists the game's officials; null when it lists none. |
| `first_base_umpire` | String | Name of the first base umpire, as ESPN lists the game's officials; null when it lists none. |
| `second_base_umpire` | String | Name of the second base umpire, as ESPN lists the game's officials; null when it lists none. |
| `third_base_umpire` | String | Name of the third base umpire, as ESPN lists the game's officials; null when it lists none. |
| `left_field_umpire` | String | Name of the left field umpire; only postseason and other six-umpire games have one. |
| `right_field_umpire` | String | Name of the right field umpire; only postseason and other six-umpire games have one. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_info
info = espn_mlb_game_info(game_id=401701044)
print(info.shape)

# Pipeline next step (one line)

info.select("venue_name", "attendance", "home_plate_umpire")
```

### espn_mlb_game_player_box {#espn_mlb_game_player_box}

`espn_mlb_game_player_box(event_id: 'int | str', team_id: 'int | str', athlete_id: 'int | str', stat_type: 'int' = 0, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull every stat ESPN keeps for one player in one MLB game, one row per stat.

The baseballr table of the same name (`baseballr::espn_mlb_game_player_box`), over ESPN's Core v2
route. `espn_mlb_player_box` has every player of the game in one request, with fewer stats.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `athlete_id` | `int \| str` |  | ESPN athlete id, from `espn_mlb_player_box`. |
| `stat_type` | `int` | `0` | ESPN statistics split; 0 is the game. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per stat, grouped by `category_name` (`"batting"`, `"pitching"`, `"fielding"`), the number in `value` and ESPN's text in `display_value`. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `athlete_id` | Int64 | ESPN athlete id of the player. |
| `stat_type` | Int32 | Statistics split asked for (stat_type); 0 is the game's own line. |
| `category_name` | String | Key of the stat's group: batting, pitching or fielding. |
| `category_display` | String | Display name of the stat's group, e.g. Batting. |
| `stat_name` | String | ESPN's key of the stat, e.g. hitByPitch. |
| `stat_abbrev` | String | Abbreviation of the stat, e.g. HBP. |
| `stat_display` | String | Display name of the stat, e.g. Hit By Pitch. |
| `value` | Float64 | The player's value of the stat in the game. |
| `display_value` | String | The same value as ESPN displays it, as text. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the player and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_player_box
box = espn_mlb_game_player_box(event_id=401701044, team_id=10, athlete_id=33192)
print(box.shape)

# Pipeline next step (one line)

box.filter(pl.col("category_name") == "batting").select("stat_display", "display_value")
```

### espn_mlb_game_probables {#espn_mlb_game_probables}

`espn_mlb_game_probables(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one MLB game's probable starting pitchers.

The baseballr table of the same name (`baseballr::espn_mlb_game_probables`), from the
`summary` header.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_schedule` or `espn_mlb_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per probable pitcher (two for most games): the game and season, the team and `home_away`, and the pitcher's `athlete_id`, names, jersey, position, throwing hand and headshot. Every id is `Int64`. A zero-row frame with the documented columns when ESPN names none.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `season` | Int32 | Season (four-digit year) of the game, from the summary header. |
| `season_type` | Int32 | ESPN season type of the game: 1 preseason, 2 regular season, 3 postseason. |
| `team_id` | Int64 | ESPN team id of the pitcher's team. |
| `team_abbreviation` | String | Abbreviation of the pitcher's team, e.g. CHC. |
| `team_display_name` | String | Full name of the pitcher's team, e.g. Chicago Cubs. |
| `home_away` | String | Side the pitcher's team plays on: home or away. |
| `athlete_id` | Int64 | ESPN athlete id of the probable starting pitcher. |
| `athlete_full_name` | String | Full name of the probable starting pitcher. |
| `athlete_display_name` | String | Display name of the probable starting pitcher. |
| `athlete_short_name` | String | Short name of the probable starting pitcher, e.g. S. Imanaga. |
| `jersey` | String | Jersey number of the pitcher, as text. |
| `position` | String | Listed position abbreviation of the pitcher: SP or RP. |
| `throws` | String | Throwing hand of the pitcher: L or R. |
| `headshot_href` | String | URL of the pitcher's ESPN headshot. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_probables
probables = espn_mlb_game_probables(game_id=401569534)
print(probables.shape)

# Pipeline next step (one line)

probables.select("team_abbreviation", "athlete_display_name", "throws")
```

### espn_mlb_game_rosters {#espn_mlb_game_rosters}

`espn_mlb_game_rosters(game_id: 'int', raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | _pd.DataFrame | dict[str, object]'`

espn_mlb_game_rosters - pull the active game rosters for both teams.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | ESPN game id. |
| `raw` | `bool` | `False` | When True, returns `{"competitors": [...], "rows": [...]}`: the competitor items and one dict per roster entry with the documented columns, read from the entry only (no athlete fetch; `athlete_id` is the entry's `playerId`, else the id in its athlete `$ref`; it and `game_position_id` are ints). |
| `return_as_pandas` | `bool` | `False` | When True, returns a pandas dataframe; otherwise polars. |

**Returns**

One row per (game × team × athlete) with columns `game_id, team_id, home_away, athlete_id, athlete_full_name, athlete_jersey, athlete_position_id, athlete_position_abbreviation, athlete_position_name, game_position_id, athlete_starter`; zero rows with those columns when ESPN lists no competitor roster entry.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id the roster belongs to. |
| `team_id` | Int64 | ESPN team id of the competitor whose roster the row comes from. |
| `home_away` | String | Whether the row's team is the home or the away side of the game ("home" / "away"). |
| `athlete_id` | Int64 | ESPN athlete id, from the roster entry's playerId (else the id in its athlete $ref). |
| `athlete_full_name` | String | The athlete's full name, from their ESPN athlete record (the roster entry carries only a short name). |
| `athlete_jersey` | String | The athlete's jersey number as text, from their ESPN athlete record. |
| `athlete_position_id` | Int64 | ESPN position id of the athlete's listed position on their athlete record, i.e. their season position, not necessarily where they played in this game (see game_position_id). |
| `athlete_position_abbreviation` | String | Abbreviation of the athlete's listed (season) position on their athlete record, e.g. RF or SS. |
| `athlete_position_name` | String | Name of the athlete's listed (season) position on their athlete record, e.g. Right Field. |
| `game_position_id` | Int64 | ESPN position id the player entered this game at, from the roster entry's own position $ref (e.g. 8 for a center fielder; 11 is a pinch hitter and 12 a pinch runner). It is the entry position only, not any later move in the game; differs from athlete_position_id when they played out of their listed position. |
| `athlete_starter` | Boolean | Whether the athlete started this game, from the roster entry. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Competitor or roster identities conflict, repeat or lack a team or side. |
| `AssetFetchError` | A competitors, roster or athlete fetch failed (not a 404). |
| `NoDataError` | The competitors resource answered 404, or roster entries exist but no athlete record could be read (every athlete `$ref` 404'd, or no entry carries one). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_rosters
ros = espn_mlb_game_rosters(game_id=401569461)
print(ros.shape)
ros.group_by("home_away").len()
```

### espn_mlb_game_team_records {#espn_mlb_game_team_records}

`espn_mlb_game_team_records(event_id: 'int | str', team_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull the win-loss records ESPN attaches to one team in one MLB game.

The baseballr table of the same name (`baseballr::espn_mlb_game_team_records`), over ESPN's Core v2
route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per record (overall, home, road where ESPN keeps them): its names, the `summary` (`"8-6"`) and the win percentage in `value`. In a postseason game the records are the postseason's. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `record_id` | Int64 | ESPN's id of the record entry. |
| `name` | String | ESPN's name of the record, e.g. overall, Home or Road. |
| `abbreviation` | String | Abbreviation ESPN gives the record, when it has one. |
| `display_name` | String | Display name of the record, e.g. Record Year To Date. |
| `short_display_name` | String | Short display name of the record, e.g. YTD, HOME or AWAY. |
| `type` | String | Split the record covers: total, home or road. |
| `summary` | String | Win-loss record, e.g. 8-6. |
| `value` | Float64 | Winning percentage of the record, 0 to 1. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the team and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_team_records
records = espn_mlb_game_team_records(event_id=401701044, team_id=10)
print(records.shape)

# Pipeline next step (one line)

records.select("name", "summary", "value")
```

### espn_mlb_game_team_roster_entry {#espn_mlb_game_team_roster_entry}

`espn_mlb_game_team_roster_entry(event_id: 'int | str', team_id: 'int | str', athlete_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one player's roster entry for one MLB game: starter, active, period entered.

The baseballr table of the same name (`baseballr::espn_mlb_game_team_roster_entry`), over ESPN's
Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `athlete_id` | `int \| str` |  | ESPN athlete id, from `espn_mlb_player_box`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row: `active`, `starter`, `period` (the inning the player entered), `did_not_play` with its `reason`, `ejected`, `for_player_id` (the player replaced, 0 for a starter), the jersey and name, and ESPN's athlete and position links. A field ESPN does not send is null. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `athlete_id` | Int64 | ESPN athlete id asked for. |
| `player_id` | Int64 | ESPN id of the player on the roster entry (playerId). |
| `period` | Int32 | Inning ESPN lists for the entry (1 for a starter). |
| `active` | Boolean | True when ESPN lists the player as active for the game. |
| `starter` | Boolean | True when the player started the game. |
| `did_not_play` | Boolean | True when ESPN marks the player as not having played; null when it does not say. |
| `reason` | String | Reason ESPN gives for a player who did not play. |
| `ejected` | Boolean | True when the player was ejected; null when ESPN does not say. |
| `for_player_id` | Int64 | ESPN athlete id of the player this one replaced; 0 for a starter. |
| `jersey` | String | Jersey number on the roster entry, as text; often null. |
| `display_name` | String | Display name on the roster entry (a surname, e.g. Judge). |
| `athlete_ref` | String | ESPN Core v2 URL of the player's season page. |
| `position_ref` | String | ESPN Core v2 URL of the position the player held. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the player and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_team_roster_entry
entry = espn_mlb_game_team_roster_entry(event_id=401701044, team_id=10, athlete_id=33192)
print(entry.shape)

# Pipeline next step (one line)

entry.select("display_name", "starter", "period")
```

### espn_mlb_game_team_score {#espn_mlb_game_team_score}

`espn_mlb_game_team_score(event_id: 'int | str', team_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one team's score in one MLB game.

The baseballr table of the same name (`baseballr::espn_mlb_game_team_score`), over ESPN's Core v2
route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row: the score in `value` and `display_value`, `winner`, and the `source_id` and `source_description` of the feed ESPN took it from. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `value` | Float64 | Runs the team scored in the game. |
| `display_value` | String | The team's runs as ESPN displays them, as text. |
| `winner` | Boolean | True when the team won the game. |
| `source_id` | Int64 | ESPN's id of the source the score came from. |
| `source_description` | String | Name of the source the score came from, e.g. feed. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the team and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_team_score
score = espn_mlb_game_team_score(event_id=401701044, team_id=10)
print(score.shape)

# Pipeline next step (one line)

score.select("team_id", "value", "winner")
```

### espn_mlb_pbp {#espn_mlb_pbp}

`espn_mlb_pbp(game_id: 'int', raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

espn_mlb_pbp - pull one MLB game's play-by-play from ESPN's `summary` endpoint.

The baseballr table of the same name (`baseballr::espn_mlb_pbp`): one row per pitch and play
event, with every play field ESPN sends flattened to a column, the home and away teams and the

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | ESPN game id (the "event id"), from `espn_mlb_schedule`. |
| `raw` | `bool` | `False` | Return the full summary payload (a dict) instead of the play-by-play frame. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per play event, in ESPN's order. The columns are ESPN's play fields, flattened and snake-cased the way baseballr names them (`pitch_type_text`, `pitch_coordinate_x`, `period_number`, `on_first_athlete_id` ...); `type` lists the play's participants' roles in order (`pitcher`, `batter`, `onFirst` ...) and `athlete_id_1` - `athlete_id_5` are the first five of them (the pitcher is first; on a pitch with no batter listed the second is a runner); then the `home_team_*` and `away_team_*` columns and `game_id`, `season`, `season_type`, `game_date`, `game_date_time`. A zero-row frame with the documented columns when ESPN has no plays for the game. With `raw=True`, the summary payload's dict (top-level keys such as `header`, `boxscore`, `plays`, `winprobability`, `pickcenter`).

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN play id: unique within the game, it orders the plays and joins alternative_play. |
| `sequence_number` | String | ESPN's sequence number of the play event in the game, as text. |
| `text` | String | ESPN's description of the play event, e.g. Strike 1 Looking or Goldschmidt singled to left. |
| `away_score` | Int32 | Away team's runs after the play event. |
| `home_score` | Int32 | Home team's runs after the play event. |
| `scoring_play` | Boolean | True when a run scored on the play event. |
| `score_value` | Int32 | Runs that scored on the play event. |
| `wallclock` | String | UTC time ESPN logged the play event, ISO 8601 text. |
| `at_bat_id` | Int64 | ESPN id of the plate appearance the play event belongs to; every pitch of one at-bat shares it. |
| `summary_type` | String | ESPN's one-letter play summary code: P a pitch, A the start of an at-bat, I the start of an inning, S / N / C a play result; null on the end-of-at-bat and end-of-inning markers. |
| `outs` | Int32 | ESPN's outs value on the play event, as sent. Not a reliable running count, as it can fall within a half-inning. |
| `type` | List | Roles of the play's participants in ESPN's order (pitcher first, then batter, onFirst, onSecond, onThird); athlete_id_1 - athlete_id_5 are the first five of them. |
| `bat_order` | Int32 | Batting-order spot of the batter at the plate, 1-9. |
| `at_bat_pitch_number` | Int32 | Pitch number within the at-bat. |
| `pitch_velocity` | Int32 | Pitch speed in miles per hour (MLB only). |
| `alternative_play` | String | ESPN play id of the related play event ESPN pairs with this one (the play result behind a pitch, or the reverse). |
| `trajectory` | String | Batted-ball trajectory code on a ball in play (G ground ball, L line drive, F fly ball, P pop-up). |
| `type_id` | Int64 | ESPN's id of the play-event type. |
| `type_text` | String | Play-event type as text, e.g. Strike Looking, Single, Start Inning. |
| `type_type` | String | Play-event type slug, e.g. strike-looking, single, start-inning, play-result. |
| `type_alternative_text` | String | ESPN's alternative text for the play-event type. |
| `type_abbreviation` | String | Play-event type abbreviation. |
| `period_type` | String | Half of the inning: Top or Bottom. |
| `period_number` | Int32 | The inning (10 and up in extra innings). |
| `period_display_value` | String | Half-inning label, e.g. Top 1st or Bottom 12th. |
| `team_id` | Int64 | ESPN team id of the team at bat. |
| `pitch_count_balls` | Int32 | Balls in the count when the pitch was thrown. |
| `pitch_count_strikes` | Int32 | Strikes in the count when the pitch was thrown. |
| `result_count_balls` | Int32 | Balls in the count after the pitch. |
| `result_count_strikes` | Int32 | Strikes in the count after the pitch. |
| `bats_type` | String | Side the batter hit from: LEFT or RIGHT. |
| `bats_abbreviation` | String | Abbreviation of the side the batter hit from: L or R. |
| `bats_display_value` | String | Side the batter hit from, as displayed: Left or Right. |
| `pitch_coordinate_x` | Int32 | Horizontal position of the pitch in ESPN's strike-zone grid. |
| `pitch_coordinate_y` | Int32 | Vertical position of the pitch in ESPN's strike-zone grid. |
| `pitch_type_id` | Int64 | ESPN's id of the pitch type (MLB only). |
| `pitch_type_text` | String | Pitch type, e.g. Four-seam FB, Slider (MLB only). |
| `pitch_type_abbreviation` | String | Pitch type abbreviation, e.g. FF, SL (MLB only). |
| `alternative_type_id` | Int64 | ESPN's id of the event type of the alternative_play event. |
| `alternative_type_text` | String | Event type of the alternative_play event, as text. |
| `alternative_type_abbreviation` | String | Event-type abbreviation of the alternative_play event. |
| `alternative_type_alternative_text` | String | ESPN's alternative text for the alternative_play event's type. |
| `alternative_type_type` | String | Event-type slug of the alternative_play event, e.g. ball, strike-swinging. |
| `hit_coordinate_x` | Int32 | Horizontal position of the batted ball in ESPN's field grid. |
| `hit_coordinate_y` | Int32 | Vertical position of the batted ball in ESPN's field grid. |
| `on_first_athlete_id` | Int64 | ESPN athlete id of the runner on first base. |
| `on_second_athlete_id` | Int64 | ESPN athlete id of the runner on second base. |
| `on_third_athlete_id` | Int64 | ESPN athlete id of the runner on third base. |
| `play_id` | Int64 | The play's ESPN id again (id), as baseballr carries it beside the participant ids. |
| `athlete_id_1` | Int64 | ESPN athlete id of the play's first participant: the pitcher. |
| `athlete_id_2` | Int64 | ESPN athlete id of the play's second participant: the batter, or a runner on a play with no batter listed. |
| `athlete_id_3` | Int64 | ESPN athlete id of the play's third participant, usually the first base runner listed (see type). |
| `athlete_id_4` | Int64 | ESPN athlete id of the play's fourth participant, usually the second base runner listed (see type). |
| `athlete_id_5` | Int64 | ESPN athlete id of the play's fifth participant, usually the third base runner listed (see type). |
| `home_team_id` | Int64 | ESPN team id of the home team. |
| `home_team_mascot` | String | Nickname of the home team, e.g. Cubs. |
| `home_team_name` | String | City or school of the home team, e.g. Chicago. |
| `home_team_abbrev` | String | Abbreviation of the home team, e.g. CHC. |
| `home_team_logo` | String | URL of the home team's logo. |
| `home_team_logo_dark` | String | URL of the home team's logo for dark backgrounds. |
| `home_team_full_name` | String | Full name of the home team, e.g. Chicago Cubs. |
| `home_team_color` | String | Primary color of the home team, hex without the leading #. |
| `home_team_alternate_color` | String | Alternate color of the home team, hex without the leading #. |
| `home_team_score` | Int32 | Runs of the home team in the game header, final once the game is over. |
| `home_team_winner` | Boolean | True when the home team won the game. |
| `home_team_record` | String | Overall win-loss record of the home team, as the summary header gives it (e.g. 34-37). |
| `away_team_id` | Int64 | ESPN team id of the away team. |
| `away_team_mascot` | String | Nickname of the away team, e.g. Cubs. |
| `away_team_name` | String | City or school of the away team, e.g. Chicago. |
| `away_team_abbrev` | String | Abbreviation of the away team, e.g. CHC. |
| `away_team_logo` | String | URL of the away team's logo. |
| `away_team_logo_dark` | String | URL of the away team's logo for dark backgrounds. |
| `away_team_full_name` | String | Full name of the away team, e.g. Chicago Cubs. |
| `away_team_color` | String | Primary color of the away team, hex without the leading #. |
| `away_team_alternate_color` | String | Alternate color of the away team, hex without the leading #. |
| `away_team_score` | Int32 | Runs of the away team in the game header, final once the game is over. |
| `away_team_winner` | Boolean | True when the away team won the game. |
| `away_team_record` | String | Overall win-loss record of the away team, as the summary header gives it (e.g. 34-37). |
| `game_id` | Int64 | ESPN game (event) id. |
| `season` | Int32 | Season (four-digit year) of the game, from the summary header. |
| `season_type` | Int32 | ESPN season type of the game: 1 preseason, 2 regular season, 3 postseason (MLB); ESPN files the college postseason under other types (the 2024 Men's College World Series final is 6). |
| `game_date` | Date | US/Eastern calendar date of the scheduled first pitch. |
| `game_date_time` | Datetime | Scheduled first pitch, US/Eastern. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_pbp
pbp = espn_mlb_pbp(game_id=401569534)
print(pbp.shape)

# The raw payload (what this function returned before it parsed the plays)

game = espn_mlb_pbp(game_id=401569534, raw=True)
sorted(game.keys())

# Pipeline next step (one line)

import polars as pl
pbp.filter(pl.col("type_type") == "play-result").select("period_display_value", "text")
```

### espn_mlb_player_box {#espn_mlb_player_box}

`espn_mlb_player_box(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one MLB game's player box score from ESPN's `summary` endpoint.

The baseballr table of the same name (`baseballr::espn_mlb_player_box`): one row per athlete
and side, batters then pitchers for the first team listed, then the second team. One request.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_schedule` or `espn_mlb_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

The game header, `stat_group` (`batting` or `pitching`), the team and athlete identity, `starter`, `bat_order` and `active`, then ESPN's box-score columns as text: `h_ab`, `ab`, `r`, `h`, `rbi`, `hr`, `bb`, `k`, `number_p`, `avg`, `obp`, `slg` for batters and `ip`, `er`, `pc_st`, `era`, `pc` for pitchers (a pitcher's `h` / `r` / `bb` / `k` / `hr` are the ones he allowed). A two-way player has one row per side. A zero-row frame with the documented columns when ESPN lists no athletes for the game.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `season` | Int32 | Season (four-digit year) of the game, from the summary header. |
| `season_type` | Int32 | ESPN season type of the game: 1 preseason, 2 regular season, 3 postseason (MLB); ESPN files the college postseason under other types (the 2024 Men's College World Series final is 6). |
| `game_date` | Date | US/Eastern calendar date of the scheduled first pitch. |
| `game_date_time` | Datetime | Scheduled first pitch, US/Eastern. |
| `stat_group` | String | Which side of the box score the row reports: batting or pitching. A two-way player has one row for each. |
| `team_id` | Int64 | ESPN team id of the athlete's team. |
| `team_name` | String | Team nickname, e.g. Cardinals. |
| `team_abbreviation` | String | Team abbreviation, e.g. STL. |
| `team_display_name` | String | Full team name, e.g. St. Louis Cardinals. |
| `athlete_id` | Int64 | ESPN athlete id of the player the row reports. |
| `athlete_display_name` | String | Athlete's full name. |
| `athlete_short_name` | String | Athlete's short name, e.g. N. Arenado. |
| `athlete_position_name` | String | Position the athlete played in the game, e.g. Third Base or Pitcher. |
| `athlete_position_abbreviation` | String | Abbreviation of the position the athlete played, e.g. 3B or P. |
| `starter` | Boolean | True when the athlete started the game (on the batting side, was in the starting lineup). |
| `bat_order` | Int32 | Spot in the batting order, 1-9; a substitute takes the spot of the player they replaced. Null on pitching rows. |
| `active` | Boolean | ESPN's active flag for the athlete's box-score entry. |
| `h_ab` | String | Batting: hits and at-bats as text, e.g. 2-4. |
| `ab` | String | Batting: at-bats. |
| `r` | String | Runs: scored by the batter on a batting row, allowed by the pitcher on a pitching row. |
| `h` | String | Hits: by the batter on a batting row, allowed by the pitcher on a pitching row. |
| `rbi` | String | Batting: runs batted in. |
| `hr` | String | Home runs: hit by the batter on a batting row, allowed by the pitcher on a pitching row. |
| `bb` | String | Walks: drawn by the batter on a batting row, issued by the pitcher on a pitching row. |
| `k` | String | Strikeouts: by the batter on a batting row, by the pitcher on a pitching row. |
| `number_p` | String | Batting: pitches the batter saw (ESPN's #P). |
| `avg` | String | Batting: the batter's season batting average through the game, ESPN's display text (e.g. .286). |
| `obp` | String | Batting: the batter's season on-base percentage through the game. |
| `slg` | String | Batting: the batter's season slugging percentage through the game. |
| `ip` | String | Pitching: innings pitched, in ESPN's thirds notation (6.1 = six and one third). |
| `er` | String | Pitching: earned runs allowed. |
| `pc_st` | String | Pitching: pitches and strikes thrown, e.g. 95-58. |
| `era` | String | Pitching: the pitcher's season ERA through the game. |
| `pc` | String | Pitching: pitches thrown. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_player_box
player_box = espn_mlb_player_box(game_id=401569534)
print(player_box.shape)

# Pipeline next step (one line)

import polars as pl
player_box.filter(pl.col("stat_group") == "pitching").select("athlete_display_name", "ip", "k")
```

### espn_mlb_player_contract {#espn_mlb_player_contract}

`espn_mlb_player_contract(athlete_id: 'int | str', season: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one MLB player's contract for one season.

The baseballr table of the same name (`baseballr::espn_mlb_player_contract`), over ESPN's Core
v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `athlete_id` | `int \| str` |  | ESPN athlete id, from `espn_mlb_player_box`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row. For baseball ESPN fills `salary`, `bonus` and `signed_through` and leaves most other columns null. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id of the player. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `bird_status` | Int64 | NBA Bird rights code. A basketball rule: null for baseball players. |
| `salary` | Float64 | Salary for the season, in dollars. |
| `salary_remaining` | Float64 | Salary still owed, in dollars; null where ESPN sends none. |
| `years_remaining` | Int64 | Years left on the contract; null where ESPN sends none. |
| `incoming_trade_value` | Float64 | Salary counted for the team that receives the player in a trade, in dollars. A basketball rule: null for baseball players. |
| `outgoing_trade_value` | Float64 | Salary counted for the team that trades the player away, in dollars. A basketball rule: null for baseball players. |
| `option_type` | Int64 | ESPN's code for a contract option; null where ESPN sends none. |
| `minimum_salary_exception` | Boolean | True when signed with the minimum salary exception. A basketball rule: null for baseball players. |
| `trade_restriction` | Boolean | True when a trade restriction applies; null where ESPN sends none. |
| `unsigned_foreign_pick` | Boolean | True for an unsigned foreign draft pick. A basketball rule: null for baseball players. |
| `active` | Boolean | True when ESPN marks the contract active; null where ESPN sends no flag. |
| `base_year_compensation_active` | Boolean | True when base year compensation applies. A basketball rule: null for baseball players. |
| `poison_pill_provision_active` | Boolean | True when the poison pill provision applies. A basketball rule: null for baseball players. |
| `trade_kicker_active` | Boolean | True when a trade bonus applies. A basketball rule: null for baseball players. |
| `trade_kicker_percentage` | Float64 | Trade bonus as a percentage of salary. A basketball rule: null for baseball players. |
| `trade_kicker_value` | Float64 | Trade bonus in dollars. A basketball rule: null for baseball players. |
| `trade_kicker_trade_value` | Float64 | Trade value of the trade bonus, in dollars. A basketball rule: null for baseball players. |
| `season_ref` | String | ESPN API link to the season. |
| `team_ref` | String | ESPN API link to the team that holds the contract. |
| `team_id` | Int64 | ESPN team id of the team that holds the contract; null where ESPN names none. |
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `bonus` | Float64 | Bonus ESPN gives with the contract, in dollars. |
| `signed_through` | Int64 | Last season the contract covers, as ESPN gives it. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_player_contract
contract = espn_mlb_player_contract(athlete_id=33192, season=2017)
print(contract.shape)

# Pipeline next step (one line)

contract.select("athlete_id", "season", "salary")
```

### espn_mlb_player_eventlog_v2 {#espn_mlb_player_eventlog_v2}

`espn_mlb_player_eventlog_v2(athlete_id: 'int | str', season: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

List the games of one MLB player's team in one season and whether they played.

The baseballr table of the same name (`baseballr::espn_mlb_player_eventlog_v2`), over ESPN's
Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `athlete_id` | `int \| str` |  | ESPN athlete id, from `espn_mlb_player_box`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per game: `event_id`, the `team_id` the player was with and `played`. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `athlete_id` | Int64 | ESPN athlete id of the player. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team the player was with for the game. |
| `played` | Boolean | True when the player appeared in the game. |
| `event_ref` | String | ESPN API link to the game. |
| `competition_ref` | String | ESPN API link to the game's competition. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
import polars as pl
from sportsdataverse.mlb import espn_mlb_player_eventlog_v2
log = espn_mlb_player_eventlog_v2(athlete_id=33192, season=2025)
print(log.shape)

# Pipeline next step (one line)

log.filter(pl.col("played"))["event_id"].to_list()
```
