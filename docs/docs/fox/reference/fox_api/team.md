---
title: "Fox Sports — Fox Sports API (api.foxsports.com) — Team"
sidebar_label: "Team"
sidebar_position: 3
description: "Fox Sports — Fox Sports API (api.foxsports.com) — Team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Fox Sports — Fox Sports API (api.foxsports.com) — Team

**See also** (this API family):

- [Fox Sports](https://www.foxsports.com/) — the public site this API renders
- [sdv-swagger Fox Sports OpenAPI](https://github.com/sportsdataverse/sdv-swagger) — the endpoint spec these wrappers were cleaned from

## fox_api_team_gamelog

GET /bifrost/v1/{sport}/team/{team_id}/gamelog -- Fox Sports API team gamelog.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/team/{team_id}/gamelog`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/team/25/gamelog?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/team/25/gamelog?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `team_id` | `team_id` |  | `Y` |  | Numeric Fox team id, e.g. ``25``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_team_gamelog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `emphasized` | Boolean | Fox's display hint: true when the table column is shown with emphasis. |
| `index` | Int64 | Zero-based position of the column header within the game log table, starting at 0. |
| `priority` | Int64 | Fox's display hint: order of importance of the table column, 1 first. |
| `sortable` | String | Sort setting for the game log column, either `desc` for descending or `none` for no sorting. |
| `template` | String | Fox Sports cell template type for the game log column, such as cell-number, cell-text or cell-entity. |
| `text` | String | Header label shown for the game log column, such as YDS or REGULAR SEASON. |
| `weight` | Float64 | Fox's display hint: relative width of the table column. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_team_gamelog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_team_gamelog-example}

```python
fox_api_team_gamelog(sport='nfl', team_id='25')
```

## fox_api_team_header

GET /bifrost/v1/{sport}/team/{team_id}/header -- Fox Sports API team header.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/team/{team_id}/header`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/team/25/header?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/team/25/header?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `team_id` | `team_id` |  | `Y` |  | Numeric Fox team id, e.g. ``25``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_team_header-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `template` | String | Name of the Fox Sports template for the header, such as `entity-header`. |
| `title` | String | Full team name in capital letters, shown as the header title, such as ATLANTA FALCONS. |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `content_uri` | String | Fox Sports content path for the team, made up of sport, league, `teams` and the Fox Sports team id, such as football/nfl/teams/25. |
| `content_type` | String | Type of Fox Sports entity that the header's content path points to, such as team. |
| `color` | String | Color for the team header, stored as a comma-separated string of four numbers, such as 1, 240, 31, 65. |
| `logo_url` | String | URL of the team's logo image, hosted by Fox Sports. |
| `image_alt_text` | String | Alternative text for the team's logo image, giving the full team name, such as Atlanta Falcons. |
| `rank` | String |  |
| `details` | String | Header summary text giving the team's win-loss record and its place in the division, such as 2-2 · 2ND IN NFC SOUTH. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_team_header-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_team_header-example}

```python
fox_api_team_header(sport='nfl', team_id='25')
```

## fox_api_team_roster

GET /bifrost/v1/{sport}/team/{team_id}/roster -- Fox Sports API team roster.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/team/{team_id}/roster`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/team/25/roster?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/team/25/roster?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `team_id` | `team_id` |  | `Y` |  | Numeric Fox team id, e.g. ``25``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_team_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `position_group` | String | Roster section the athlete is listed under, as the payload labels it (e.g., "Pitchers", "offense", "OFFENSE"). |
| `player` | String | Athlete full name, including any suffix such as Jr. or II. |
| `pos` | String | Abbreviation of the athlete's playing position, such as `WR`. |
| `age` | String | Athlete age in years. |
| `ht` | String | Athlete height as text in feet and inches, with foot and inch marks. |
| `wt` | String | Athlete weight in pounds, stored as text with the unit, such as `190 lbs`. |
| `college` | String | College listed for the athlete, such as `Ohio State`. |
| `athlete_id` | String | ESPN numeric identifier for the athlete. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_team_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_team_roster-example}

```python
fox_api_team_roster(sport='nfl', team_id='25')
```

## fox_api_team_standings

GET /bifrost/v1/{sport}/team/{team_id}/standings -- Fox Sports API team standings.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/team/{team_id}/standings`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/team/25/standings?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/team/25/standings?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `team_id` | `team_id` |  | `Y` |  | Numeric Fox team id, e.g. ``25``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_team_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `section` | String | Standings view the row belongs to: `DIVISION`, `CONFERENCE` or `PRESEASON`. |
| `nfc_south` | String | Team's place in the NFC South standings, from 1 (first) to 4; null on rows outside that division's table. |
| `v1` | String | Team nickname, such as Panthers. |
| `w_l_t` | String | Team's win-loss-tie record, written with wins first, such as 2-2. |
| `pct` | String | Team's winning percentage as a decimal string on a 0 to 1 scale, such as .750. |
| `pf` | String | Total points the team has scored (points for). |
| `pa` | String | Total points the team has allowed (points against). |
| `home` | String | Team's win-loss record in home games, written with wins first, such as 2-0. |
| `away` | String | Team's win-loss record in away games, written with wins first, such as 1-2. |
| `conf` | String | Team's win-loss record against opponents in its own conference, written with wins first, such as 2-1. |
| `div` | String | Team's win-loss record against opponents in its own division, written with wins first, such as 1-0. |
| `strk` | String | Team's current streak, given as W for wins or L for losses followed by the number of games, such as W2. |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `nfc_east` | String | Team's place in the NFC East standings, from 1 (first) to 4; null on rows outside that division's table. |
| `nfc_north` | String | Team's place in the NFC North standings, from 1 (first) to 4; null on rows outside that division's table. |
| `nfc_west` | String | Team's place in the NFC West standings, from 1 (first) to 4; null on rows outside that division's table. |
| `afc_east` | String | Team's place in the AFC East standings, from 1 (first) to 4; null on rows outside that division's table. |
| `afc_north` | String | Team's place in the AFC North standings, from 1 (first) to 4; null on rows outside that division's table. |
| `afc_south` | String | Team's place in the AFC South standings, from 1 (first) to 4; null on rows outside that division's table. |
| `afc_west` | String | Team's place in the AFC West standings, from 1 (first) to 4; null on rows outside that division's table. |
| `national_football_conference` | String | Team's place in the National Football Conference standings, where 1 is first; null on rows outside that conference's table. |
| `american_football_conference` | String | Team's position in the American Football Conference standings, where 1 is first place; null on rows that belong to other standings tables. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_team_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_team_standings-example}

```python
fox_api_team_standings(sport='nfl', team_id='25')
```

## fox_api_team_stats

GET /bifrost/v1/{sport}/team/{team_id}/stats -- Fox Sports API team stats.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/team/{team_id}/stats`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/team/25/stats?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/team/25/stats?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `team_id` | `team_id` |  | `Y` |  | Numeric Fox team id, e.g. ``25``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_team_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `condensed_uri` | String | Fox Sports API URL for the team's condensed player stats in the category the leader's statistic belongs to, such as passing or rushing. |
| `image_alt_text` | String | Alternative text for the leader's image, given as the player's full name. |
| `image_type` | String | Kind of image supplied for the leader, such as `image-headshot` for a player headshot. |
| `image_url` | String | URL of the headshot image for the player leading the team in the statistic. |
| `name` | String | Full name of the player who leads the team in the statistic. |
| `selection_id` | String | Fox Sports key for the statistic the player leads, such as `p_yds` for passing yards. |
| `short_name` | String | Player's name shortened to first initial and last name, such as `M. Penix Jr.`. |
| `stat_abbreviation` | String | Abbreviated label for the statistic the player leads, such as `PYDS` for passing yards. |
| `stat_value` | String | Player's team-leading figure for the statistic named in `title`, stored as text and in that statistic's own unit. |
| `template` | String | Fox Sports display template name for the leader entry, such as `leader-image`. |
| `title` | String | Full display name of the statistic the player leads, such as `Passing Yards`. |
| `web_url` | String | Relative Fox Sports website path to the team's stats page, filtered to the statistic's category and season and sorted by that statistic. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_team_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_team_stats-example}

```python
fox_api_team_stats(sport='nfl', team_id='25')
```
