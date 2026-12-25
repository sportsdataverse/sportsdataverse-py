---
title: NFL — NFL.com team trends (api.nfl.com/ngs-trends; runtime only, anonymous token)
sidebar_label: NFL.com team trends (api.nfl.com/ngs-trends; runtime only, anonymous token)
description: "NFL — NFL.com team trends (api.nfl.com/ngs-trends; runtime only, anonymous token) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 15
toc_max_heading_level: 2
---
# NFL — NFL.com team trends (api.nfl.com/ngs-trends; runtime only, anonymous token)

`sportsdataverse.nfl` — 13 endpoints.

> **Note:** Runtime only: each call sends one GET to the feed behind the team trends pages of NFL.com, which is undocumented. sdv-py publishes no data from it and ships no bulk tooling. The anonymous NFL.com token is fetched for you; pass `headers` from `nfl_headers_gen()` to reuse one.

> **Note:** Expected points, success and explosive rates are Next Gen Stats' own, not those of `load_nfl_pbp`. A defense's are what it allowed, so lower is better.

> **Note:** `season` is the year it starts in. The trends begin in 2018; omitted, the season is the one in progress, and `nfl_ngs_trends_weekly_epa` then lists the weeks still to come with no result.

> **Note:** `team_id` is NFL.com's four-digit id, kept as text because of its leading zero. Join on it, not on the abbreviation: the feed writes both `LA` and `LAR`, and both `ARI` and `AZ`. `team_smart_id` is the id `nfl_teams_history` uses.

> **Note:** `nfl_ngs_trends_team_season`, `nfl_ngs_trends_team_tendencies` and `nfl_ngs_trends_similar_teams` read the same answer: with `return_parsed=False` one call gives all of it, including each tendency's results on the plays without it.

**See also** (this API family):

- [NFL.com team trends](https://www.nfl.com/stats/ngs/trends) — the pages these routes feed

## nfl_ngs_trends_league_tendencies

How often the league used each formation, coverage and play type, one row per tendency and season since 2018.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/league/averages/history`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/league/averages/history?season=2025](https://api.nfl.com/ngs-trends/trends/league/averages/history?season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, from 2018; omitted, the season in progress. |

### Returns {#nfl_ngs_trends_league_tendencies-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `metric` | String | Tendency, by the feed's name for it, such as motion or blitzRate. |
| `season` | Int64 | Season, named by the year it starts in. |
| `frequency` | Float64 | League-wide share of the eligible plays it was used on, from 0 to 1. |
| `avg_seconds_between_plays` | Float64 | Average seconds between plays; only for tempo. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_league_tendencies-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_league_tendencies-example}

```python
nfl_ngs_trends_league_tendencies(season=2025)
```

## nfl_ngs_trends_league_changes

How far each league-wide tendency has moved over one, three and five years, and since 2018.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/league/averages/history`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/league/averages/history?season=2025](https://api.nfl.com/ngs-trends/trends/league/averages/history?season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, from 2018; omitted, the season in progress. |

### Returns {#nfl_ngs_trends_league_changes-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it starts in. |
| `through_week` | Int64 | Latest week the numbers reach, the one in progress included; playoff weeks run on from 19. |
| `metric` | String | Tendency, by the feed's name for it, such as motion or blitzRate. |
| `one_year_change` | Float64 | Change in the league-wide share since the season before, in percentage points. |
| `three_year_change` | Float64 | Change since the three-year start season, in percentage points. |
| `five_year_change` | Float64 | Change since the five-year start season, in percentage points. |
| `since_first_season_change` | Float64 | Change since the first season of the data, in percentage points. |
| `one_year_start_season` | Int64 | Season the one-year change is measured from. |
| `three_year_start_season` | Int64 | Season the three-year change is measured from. |
| `five_year_start_season` | Int64 | Season the five-year change is measured from. |
| `first_season` | Int64 | First season of the data. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_league_changes-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_league_changes-example}

```python
nfl_ngs_trends_league_changes(season=2025)
```

## nfl_ngs_trends_metric_teams

Every team ranked on one tendency for a season, with its results when it uses it.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/team/scatter/season`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/team/scatter/season?metric=motion&season=2025](https://api.nfl.com/ngs-trends/trends/team/scatter/season?metric=motion&season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `metric` | `metric` |  | `Y` |  | Tendency to rank teams by, e.g. ``motion`` or ``blitzRate``; the ``metric`` column of ``nfl_ngs_trends_league_tendencies`` lists them (``tempo`` has no ranking here). |
| `season` | `season` |  |  | `Y` | Season, from 2018; omitted, the season in progress. |

### Returns {#nfl_ngs_trends_metric_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it starts in. |
| `through_week` | Int64 | Latest week the numbers reach, the one in progress included; playoff weeks run on from 19. |
| `metric` | String | Tendency, by the feed's name for it, such as motion or blitzRate. |
| `unit` | String | Side of the ball: offense or defense. |
| `team_id` | String | Four-digit NFL.com id of the team, kept as text for its leading zero. |
| `team_smart_id` | String | NFL.com UUID of the team, the one nfl_teams_history uses. |
| `team` | String | Abbreviation of the team. |
| `conference_seed` | Int64 | Seed in the conference, from 1 to 16. |
| `play_count` | Int64 | Plays on which it was used. |
| `eligible_play_count` | Int64 | Plays on which it could have been used. |
| `frequency` | Float64 | How often it is used, as a share of the eligible plays from 0 to 1. |
| `rank` | Int64 | Rank among the 32 teams, 1 for the one that uses it the most. |
| `percentile` | Int64 | Percentile among the 32 teams; higher means it is used more. |
| `avg_epa` | Float64 | Average Next Gen Stats expected points added per play when it is used. |
| `success_rate` | Float64 | Share of those plays that were a success, from 0 to 1. |
| `explosive_rate` | Float64 | Share of those plays that were explosive, from 0 to 1. |
| `league_frequency` | Float64 | Average share across the league, from 0 to 1. |
| `league_avg_epa` | Float64 | League average of expected points added per play when it is used. |
| `league_success_rate` | Float64 | League success rate on those plays, from 0 to 1. |
| `league_explosive_rate` | Float64 | League explosive-play rate on those plays, from 0 to 1. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_metric_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_metric_teams-example}

```python
nfl_ngs_trends_metric_teams(metric='motion', season=2025)
```

## nfl_ngs_trends_team_metric_history

One team on one tendency, a row per season since 2018.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/team/scatter/history`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/team/scatter/history?metric=motion&teamId=0610](https://api.nfl.com/ngs-trends/trends/team/scatter/history?metric=motion&teamId=0610)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `metric` | `metric` |  | `Y` |  | Tendency to rank teams by, e.g. ``motion`` or ``blitzRate``; the ``metric`` column of ``nfl_ngs_trends_league_tendencies`` lists them (``tempo`` has no ranking here). |
| `teamId` | `team_id` |  | `Y` |  | Four-digit team id, e.g. ``0610`` for Buffalo (``610`` works too): the ``team_id`` column of ``nfl_ngs_trends_playoff_odds``. |

### Returns {#nfl_ngs_trends_team_metric_history-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it starts in. |
| `through_week` | Int64 | Latest week the numbers reach, the one in progress included; playoff weeks run on from 19. |
| `metric` | String | Tendency, by the feed's name for it, such as motion or blitzRate. |
| `unit` | String | Side of the ball: offense or defense. |
| `team_id` | String | Four-digit NFL.com id of the team, kept as text for its leading zero. |
| `team_smart_id` | String | NFL.com UUID of the team, the one nfl_teams_history uses. |
| `team` | String | Abbreviation of the team. |
| `conference_seed` | Int64 | Seed in the conference, from 1 to 16. |
| `play_count` | Int64 | Plays on which it was used. |
| `eligible_play_count` | Int64 | Plays on which it could have been used. |
| `frequency` | Float64 | How often it is used, as a share of the eligible plays from 0 to 1. |
| `rank` | Int64 | Rank among the 32 teams, 1 for the one that uses it the most. |
| `percentile` | Int64 | Percentile among the 32 teams; higher means it is used more. |
| `avg_epa` | Float64 | Average Next Gen Stats expected points added per play when it is used. |
| `success_rate` | Float64 | Share of those plays that were a success, from 0 to 1. |
| `explosive_rate` | Float64 | Share of those plays that were explosive, from 0 to 1. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_team_metric_history-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_team_metric_history-example}

```python
nfl_ngs_trends_team_metric_history(metric='motion', team_id='0610')
```

## nfl_ngs_trends_weekly_epa

Expected points by team and week, passing and rushing apart, with the season ranks after each week.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/teams/performance/week`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/teams/performance/week?season=2025](https://api.nfl.com/ngs-trends/trends/teams/performance/week?season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, from 2018; omitted, the season in progress. |
| `conference` | `conference` |  |  | `Y` | ``AFC`` or ``NFC``; omitted, both. |

### Returns {#nfl_ngs_trends_weekly_epa-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it starts in. |
| `week` | Int64 | Week of the season; playoff weeks run on from 19. |
| `team_id` | String | Four-digit NFL.com id of the team, kept as text for its leading zero. |
| `team_smart_id` | String | NFL.com UUID of the team, the one nfl_teams_history uses. |
| `team` | String | Abbreviation of the team. |
| `conference` | String | Conference of the team: AFC or NFC. |
| `division` | String | Division of the team, abbreviated, such as ACE for AFC East or NCW for NFC West. |
| `bye_week` | Boolean | Whether the team had the week off; the game columns are then empty. |
| `game_id` | Int64 | NFL.com numeric id of the game: its date, then a two-digit number. |
| `game_date` | Date | Date of the game, in US Eastern time. |
| `game_state` | String | State of the game, such as PRE or POST. |
| `home_away` | String | Whether the team was HOME or AWAY. |
| `opponent_id` | String | Four-digit NFL.com id of the opponent, kept as text. |
| `opponent_smart_id` | String | NFL.com UUID of the opponent. |
| `opponent` | String | Abbreviation of the opponent. |
| `result` | String | WIN, LOSS or TIE, from the team's side. |
| `team_points` | Int64 | Points the team scored. |
| `opponent_points` | Int64 | Points the opponent scored. |
| `offense_epa` | Float64 | Next Gen Stats expected points added by the offense in total. |
| `offense_pass_epa` | Float64 | Next Gen Stats expected points added by the offense on passing plays. |
| `offense_rush_epa` | Float64 | Next Gen Stats expected points added by the offense on rushing plays. |
| `defense_epa` | Float64 | Next Gen Stats expected points the defense allowed in total; lower is better. |
| `defense_pass_epa` | Float64 | Next Gen Stats expected points the defense allowed on passing plays; lower is better. |
| `defense_rush_epa` | Float64 | Next Gen Stats expected points the defense allowed on rushing plays; lower is better. |
| `net_epa` | Float64 | Offense expected points less those the defense allowed. |
| `season_point_differential` | Int64 | Points scored less points allowed, season to date. |
| `season_point_differential_rank` | Int64 | Rank of the point differential to date, 1 the best. |
| `season_offense_epa` | Float64 | Expected points added by the offense, season to date. |
| `season_offense_epa_rank` | Int64 | Rank of the offense's expected points to date, 1 the best. |
| `season_defense_epa` | Float64 | Expected points the defense allowed, season to date; lower is better. |
| `season_defense_epa_rank` | Int64 | Rank of the defense's expected points allowed to date, 1 the best. |
| `season_net_epa` | Float64 | Net expected points, season to date. |
| `season_net_epa_rank` | Int64 | Rank of the net expected points to date, 1 the best. |
| `season_net_epa_rank_change` | Int64 | Places gained or lost in that rank since the week before; positive is up. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_weekly_epa-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_weekly_epa-example}

```python
nfl_ngs_trends_weekly_epa(season=2025)
```

## nfl_ngs_trends_playoff_odds

Playoff, division, first-seed and first-pick odds for every team, with its seeds and averages.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/playoff/season`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/playoff/season?season=2025](https://api.nfl.com/ngs-trends/trends/playoff/season?season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, from 2019; omitted, the season in progress. NFL.com has no odds for 2018 or 2020. |
| `conference` | `conference` |  |  | `Y` | ``AFC`` or ``NFC``; omitted, both. |

### Returns {#nfl_ngs_trends_playoff_odds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it starts in. |
| `through_week` | Int64 | Latest week the numbers reach, the one in progress included; playoff weeks run on from 19. |
| `team_id` | String | Four-digit NFL.com id of the team, kept as text for its leading zero. |
| `team_smart_id` | String | NFL.com UUID of the team, the one nfl_teams_history uses. |
| `team` | String | Abbreviation of the team. |
| `conference` | String | Conference of the team: AFC or NFC. |
| `division` | String | Division of the team, abbreviated, such as ACE for AFC East or NCW for NFC West. |
| `conference_seed` | Int64 | Seed in the conference, from 1 to 16. |
| `division_seed` | Int64 | Place in the division, from 1 to 4. |
| `record` | String | Record in the season, such as 12-5. |
| `projected_wins` | Float64 | Wins projected for the regular season. |
| `playoff_probability` | Float64 | Chance of making the playoffs, from 0 to 1. |
| `playoff_leverage` | Float64 | How far the playoff chance swings on the game, as the feed rates it. |
| `division_win_probability` | Float64 | Chance of winning the division, from 0 to 1. |
| `first_seed_probability` | Float64 | Chance of the conference's first seed, from 0 to 1. |
| `first_pick_probability` | Float64 | Chance of the first pick in the draft, from 0 to 1. |
| `game_id` | Int64 | NFL.com numeric id of the team's current or last game. |
| `game_date` | Date | Date of the game, in US Eastern time. |
| `game_state` | String | State of the game, such as PRE or POST. |
| `home_away` | String | Whether the team was HOME or AWAY. |
| `opponent_id` | String | Four-digit NFL.com id of the opponent, kept as text. |
| `opponent_smart_id` | String | NFL.com UUID of the opponent. |
| `opponent` | String | Abbreviation of the opponent. |
| `result` | String | WIN, LOSS or TIE in that game; empty until it is played. |
| `team_points` | Int64 | Points the team scored. |
| `opponent_points` | Int64 | Points the opponent scored. |
| `points_per_game` | Float64 | Points scored per game. |
| `points_per_game_rank` | Int64 | Rank of points scored per game, 1 the most. |
| `yards_per_game` | Float64 | Yards gained per game. |
| `yards_per_game_rank` | Int64 | Rank of yards gained per game, 1 the most. |
| `avg_offense_epa` | Float64 | Next Gen Stats expected points added per offensive play. |
| `avg_offense_epa_rank` | Int64 | Rank of the offense's expected points per play, 1 the best. |
| `opponent_points_per_game` | Float64 | Points allowed per game. |
| `opponent_points_per_game_rank` | Int64 | Rank of points allowed per game, 1 the fewest. |
| `opponent_yards_per_game` | Float64 | Yards allowed per game. |
| `opponent_yards_per_game_rank` | Int64 | Rank of yards allowed per game, 1 the fewest. |
| `avg_defense_epa` | Float64 | Next Gen Stats expected points allowed per defensive play; lower is better. |
| `avg_defense_epa_rank` | Int64 | Rank of the defense's expected points allowed per play, 1 the best. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_playoff_odds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_playoff_odds-example}

```python
nfl_ngs_trends_playoff_odds(season=2025)
```

## nfl_ngs_trends_team_season

One team's season: points, yards and expected points on both sides of the ball, with ranks.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/team/summary/season`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/team/summary/season?teamId=0610&season=2025](https://api.nfl.com/ngs-trends/trends/team/summary/season?teamId=0610&season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  | `Y` |  | Four-digit team id, e.g. ``0610`` for Buffalo (``610`` works too): the ``team_id`` column of ``nfl_ngs_trends_playoff_odds``. |
| `season` | `season` |  |  | `Y` | Season, from 2018; omitted, the season in progress. |

### Returns {#nfl_ngs_trends_team_season-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it starts in. |
| `through_week` | Int64 | Latest week the numbers reach, the one in progress included; playoff weeks run on from 19. |
| `team_id` | String | Four-digit NFL.com id of the team, kept as text for its leading zero. |
| `team_smart_id` | String | NFL.com UUID of the team, the one nfl_teams_history uses. |
| `team` | String | Abbreviation of the team. |
| `games_played` | Int64 | Games played, playoffs included. |
| `projected_wins` | Float64 | Wins projected for the regular season. |
| `playoff_probability` | Float64 | Chance of making the playoffs, from 0 to 1. |
| `playoff_leverage` | Float64 | How far the playoff chance swings on the game, as the feed rates it. |
| `division_win_probability` | Float64 | Chance of winning the division, from 0 to 1. |
| `first_seed_probability` | Float64 | Chance of the conference's first seed, from 0 to 1. |
| `first_pick_probability` | Float64 | Chance of the first pick in the draft, from 0 to 1. |
| `offensive_plays` | Int64 | Offensive plays run. |
| `called_passing_plays` | Int64 | Passing plays called. |
| `called_rushing_plays` | Int64 | Rushing plays called. |
| `points` | Int64 | Points scored in total. |
| `points_per_game` | Float64 | Points scored per game. |
| `points_per_game_rank` | Int64 | Rank of points scored per game, 1 the most. |
| `points_per_game_percentile` | Int64 | Percentile of points scored per game. |
| `yards` | Int64 | Yards gained in total. |
| `yards_per_game` | Float64 | Yards gained per game. |
| `yards_per_game_rank` | Int64 | Rank of yards gained per game, 1 the most. |
| `yards_per_game_percentile` | Int64 | Percentile of yards gained per game. |
| `offense_epa` | Float64 | Next Gen Stats expected points added by the offense in total. |
| `avg_offense_epa` | Float64 | Next Gen Stats expected points added per offensive play. |
| `avg_offense_epa_rank` | Int64 | Rank of the offense's expected points per play, 1 the best. |
| `avg_offense_epa_percentile` | Int64 | Percentile of the offense's expected points per play. |
| `avg_offense_pass_epa` | Float64 | Next Gen Stats expected points added per passing play. |
| `avg_offense_rush_epa` | Float64 | Next Gen Stats expected points added per rushing play. |
| `defensive_plays` | Int64 | Plays the defense faced. |
| `opponent_called_passing_plays` | Int64 | Passing plays opponents called. |
| `opponent_called_rushing_plays` | Int64 | Rushing plays opponents called. |
| `points_allowed` | Int64 | Points allowed in total. |
| `opponent_points_per_game` | Float64 | Points allowed per game. |
| `opponent_points_per_game_rank` | Int64 | Rank of points allowed per game, 1 the fewest. |
| `opponent_points_per_game_percentile` | Int64 | Percentile of points allowed per game; higher is better. |
| `yards_allowed` | Int64 | Yards allowed in total. |
| `opponent_yards_per_game` | Float64 | Yards allowed per game. |
| `opponent_yards_per_game_rank` | Int64 | Rank of yards allowed per game, 1 the fewest. |
| `opponent_yards_per_game_percentile` | Int64 | Percentile of yards allowed per game; higher is better. |
| `defense_epa` | Float64 | Next Gen Stats expected points the defense allowed in total; lower is better. |
| `avg_defense_epa` | Float64 | Next Gen Stats expected points allowed per defensive play; lower is better. |
| `avg_defense_epa_rank` | Int64 | Rank of the defense's expected points allowed per play, 1 the best. |
| `avg_defense_epa_percentile` | Int64 | Percentile of the defense's expected points per play; higher is better. |
| `avg_defense_pass_epa` | Float64 | Expected points allowed per opposing passing play; lower is better. |
| `avg_defense_rush_epa` | Float64 | Expected points allowed per opposing rushing play; lower is better. |
| `point_differential` | Int64 | Points scored less points allowed. |
| `point_differential_rank` | Int64 | Rank of the point differential, 1 the best. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_team_season-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_team_season-example}

```python
nfl_ngs_trends_team_season(season=2025, team_id='0610')
```

## nfl_ngs_trends_team_tendencies

Every tendency of one team's offense and defense, with its rank and results.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/team/summary/season`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/team/summary/season?teamId=0610&season=2025](https://api.nfl.com/ngs-trends/trends/team/summary/season?teamId=0610&season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  | `Y` |  | Four-digit team id, e.g. ``0610`` for Buffalo (``610`` works too): the ``team_id`` column of ``nfl_ngs_trends_playoff_odds``. |
| `season` | `season` |  |  | `Y` | Season, from 2018; omitted, the season in progress. |

### Returns {#nfl_ngs_trends_team_tendencies-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it starts in. |
| `through_week` | Int64 | Latest week the numbers reach, the one in progress included; playoff weeks run on from 19. |
| `team_id` | String | Four-digit NFL.com id of the team, kept as text for its leading zero. |
| `team_smart_id` | String | NFL.com UUID of the team, the one nfl_teams_history uses. |
| `team` | String | Abbreviation of the team. |
| `unit` | String | Side of the ball: offense or defense. |
| `metric` | String | Tendency, by the feed's name for it, such as motion or blitzRate. |
| `identity_rank` | Int64 | 1 to 3 for the three tendencies NFL.com says define the unit; empty for the rest. |
| `play_count` | Int64 | Plays on which it was used. |
| `eligible_play_count` | Int64 | Plays on which it could have been used. |
| `frequency` | Float64 | How often it is used, as a share of the eligible plays from 0 to 1. |
| `rank` | Int64 | Rank among the 32 teams, 1 for the one that uses it the most. |
| `percentile` | Int64 | Percentile among the 32 teams; higher means it is used more. |
| `avg_epa` | Float64 | Average expected points added per play when it is used; for a defense, allowed. |
| `success_rate` | Float64 | Share of those plays that were a success, from 0 to 1; for a defense, allowed. |
| `explosive_rate` | Float64 | Share of those plays that were explosive, from 0 to 1; for a defense, allowed. |
| `avg_seconds_between_plays` | Float64 | Average seconds between plays; only for tempo, which has no results. |
| `league_frequency` | Float64 | Average share across the league, from 0 to 1. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_team_tendencies-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_team_tendencies-example}

```python
nfl_ngs_trends_team_tendencies(season=2025, team_id='0610')
```

## nfl_ngs_trends_similar_teams

The three offenses and three defenses closest to one team's.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/team/summary/season`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/team/summary/season?teamId=0610&season=2025](https://api.nfl.com/ngs-trends/trends/team/summary/season?teamId=0610&season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  | `Y` |  | Four-digit team id, e.g. ``0610`` for Buffalo (``610`` works too): the ``team_id`` column of ``nfl_ngs_trends_playoff_odds``. |
| `season` | `season` |  |  | `Y` | Season, from 2018; omitted, the season in progress. |

### Returns {#nfl_ngs_trends_similar_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it starts in. |
| `through_week` | Int64 | Latest week the numbers reach, the one in progress included; playoff weeks run on from 19. |
| `team_id` | String | Four-digit NFL.com id of the team, kept as text for its leading zero. |
| `team_smart_id` | String | NFL.com UUID of the team, the one nfl_teams_history uses. |
| `team` | String | Abbreviation of the team. |
| `unit` | String | Side of the ball: offense or defense. |
| `similar_season` | Int64 | Season of the similar unit. |
| `similar_team_id` | String | Four-digit NFL.com id of the similar team, kept as text. |
| `similar_team_smart_id` | String | NFL.com UUID of the similar team. |
| `similar_team` | String | Abbreviation of the similar team. |
| `similarity_score` | Float64 | How alike the two units' tendencies are; higher is closer. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_similar_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_similar_teams-example}

```python
nfl_ngs_trends_similar_teams(season=2025, team_id='0610')
```

## nfl_ngs_trends_team_games

One team's season by week: result, expected points and success rates for and against.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/team/summary/week`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/team/summary/week?teamId=0610&season=2025](https://api.nfl.com/ngs-trends/trends/team/summary/week?teamId=0610&season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  | `Y` |  | Four-digit team id, e.g. ``0610`` for Buffalo (``610`` works too): the ``team_id`` column of ``nfl_ngs_trends_playoff_odds``. |
| `season` | `season` |  |  | `Y` | Season, from 2018; omitted, the season in progress. |

### Returns {#nfl_ngs_trends_team_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it starts in. |
| `week` | Int64 | Week of the season; playoff weeks run on from 19. |
| `team_id` | String | Four-digit NFL.com id of the team, kept as text for its leading zero. |
| `team_smart_id` | String | NFL.com UUID of the team, the one nfl_teams_history uses. |
| `team` | String | Abbreviation of the team. |
| `bye_week` | Boolean | Whether the team had the week off; the game columns are then empty. |
| `game_id` | Int64 | NFL.com numeric id of the game: its date, then a two-digit number. |
| `game_date` | Date | Date of the game, in US Eastern time. |
| `game_state` | String | State of the game, such as PRE or POST. |
| `home_away` | String | Whether the team was HOME or AWAY. |
| `opponent_id` | String | Four-digit NFL.com id of the opponent, kept as text. |
| `opponent_smart_id` | String | NFL.com UUID of the opponent. |
| `opponent` | String | Abbreviation of the opponent. |
| `result` | String | WIN, LOSS or TIE, from the team's side. |
| `team_points` | Int64 | Points the team scored. |
| `opponent_points` | Int64 | Points the opponent scored. |
| `offensive_plays` | Int64 | Offensive plays the team ran. |
| `offense_epa` | Float64 | Next Gen Stats expected points added by the offense in total. |
| `offense_pass_epa` | Float64 | Next Gen Stats expected points added by the offense on passing plays. |
| `offense_rush_epa` | Float64 | Next Gen Stats expected points added by the offense on rushing plays. |
| `defense_epa` | Float64 | Next Gen Stats expected points the defense allowed in total; lower is better. |
| `defense_pass_epa` | Float64 | Next Gen Stats expected points the defense allowed on passing plays; lower is better. |
| `defense_rush_epa` | Float64 | Next Gen Stats expected points the defense allowed on rushing plays; lower is better. |
| `net_epa` | Float64 | Offense expected points less those the defense allowed. |
| `success_rate` | Float64 | Share of the team's plays that were a success, from 0 to 1. |
| `pass_success_rate` | Float64 | Share of its passing plays that were a success, from 0 to 1. |
| `rush_success_rate` | Float64 | Share of its rushing plays that were a success, from 0 to 1. |
| `explosive_rate` | Float64 | Share of its plays that were explosive, from 0 to 1. |
| `explosive_plays` | Int64 | Explosive plays the team made. |
| `opponent_success_rate` | Float64 | Share of the opponent's plays that were a success, from 0 to 1. |
| `opponent_pass_success_rate` | Float64 | Share of the opponent's passing plays that were a success, from 0 to 1. |
| `opponent_rush_success_rate` | Float64 | Share of the opponent's rushing plays that were a success, from 0 to 1. |
| `opponent_explosive_rate` | Float64 | Share of the opponent's plays that were explosive, from 0 to 1. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_team_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_team_games-example}

```python
nfl_ngs_trends_team_games(season=2025, team_id='0610')
```

## nfl_ngs_trends_team_timeline

Dated notes on one team since 2022: signings, trades, and coaching and scheme changes.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/team/timeline/history`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/team/timeline/history?teamId=0610](https://api.nfl.com/ngs-trends/trends/team/timeline/history?teamId=0610)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  | `Y` |  | Four-digit team id, e.g. ``0610`` for Buffalo (``610`` works too): the ``team_id`` column of ``nfl_ngs_trends_playoff_odds``. |

### Returns {#nfl_ngs_trends_team_timeline-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it starts in. |
| `team_id` | String | Four-digit NFL.com id of the team, kept as text for its leading zero. |
| `team_smart_id` | String | NFL.com UUID of the team, the one nfl_teams_history uses. |
| `team` | String | Abbreviation of the team. |
| `unit` | String | Side of the ball the note is about: offense or defense. |
| `date` | Date | Date of the change. |
| `text` | String | The note, as NFL.com wrote it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_team_timeline-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_team_timeline-example}

```python
nfl_ngs_trends_team_timeline(team_id='0610')
```

## nfl_ngs_trends_coaches

Head coaches, coordinators and play callers of the season in progress.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/coaches`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/coaches?teamId=1400](https://api.nfl.com/ngs-trends/trends/coaches?teamId=1400)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  |  | `Y` | Four-digit team id, e.g. ``0610`` for Buffalo; omitted, every team. |

### Returns {#nfl_ngs_trends_coaches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Four-digit NFL.com id of the team, kept as text for its leading zero. |
| `team_smart_id` | String | NFL.com UUID of the team, the one nfl_teams_history uses. |
| `team` | String | Abbreviation of the team; the coaches route writes AZ for Arizona. |
| `coach_id` | String | NFL.com UUID of the coach. |
| `coach` | String | Full name of the coach. |
| `role` | String | Job title, as the team gives it. |
| `head_coach` | Boolean | Whether the coach is the head coach. |
| `offensive_coordinator` | Boolean | Whether the coach is the offensive coordinator. |
| `defensive_coordinator` | Boolean | Whether the coach is the defensive coordinator. |
| `offense_play_caller` | Boolean | Whether the coach calls the offensive plays. |
| `defense_play_caller` | Boolean | Whether the coach calls the defensive plays. |
| `experience` | Int64 | Years of coaching experience, where given. |
| `college` | String | College of the coach, where given. |
| `slug` | String | Name of the coach as written in NFL.com addresses. |
| `headshot` | String | Address of the coach's picture. |
| `published_at` | Datetime | When the profile was published, in UTC. |
| `updated_at` | Datetime | When the profile was last changed, in UTC. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_coaches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_coaches-example}

```python
nfl_ngs_trends_coaches(team_id='1400')
```

## nfl_ngs_trends_insights

The newest written insights of a season, at most four.

**Endpoint URL:** `GET https://api.nfl.com/ngs-trends/trends/insights`

**Valid URL:** [https://api.nfl.com/ngs-trends/trends/insights?season=2023](https://api.nfl.com/ngs-trends/trends/insights?season=2023)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, from 2018; omitted, the season in progress. |
| `teamId` | `team_id` |  |  | `Y` | Four-digit team id, e.g. ``0610`` for Buffalo; omitted, the newest for the league. |

### Returns {#nfl_ngs_trends_insights-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `insight_id` | String | Id of the insight. |
| `season` | Int64 | Season, named by the year it starts in. |
| `season_type` | String | Part of the season: PRE, REG or POST. |
| `week` | Int64 | Week of the season; playoff weeks run on from 19. |
| `date` | Date | Date of the insight. |
| `game_id` | Int64 | NFL.com numeric id of the game it is about. |
| `nfl_id` | Int64 | NFL.com numeric id of the player it is about, if any. |
| `player` | String | Name of the player it is about. |
| `gsis_id` | String | GSIS id of the player, the one nflverse data uses. |
| `position` | String | Position of the player. |
| `jersey_number` | Int64 | Jersey number of the player. |
| `team_id` | String | Four-digit NFL.com id of the player's team, or of the team it is about. |
| `team` | String | Abbreviation of that team. |
| `second_nfl_id` | Int64 | NFL.com numeric id of the second player, if any. |
| `second_player` | String | Name of the second player. |
| `second_gsis_id` | String | GSIS id of the second player. |
| `second_position` | String | Position of the second player. |
| `second_jersey_number` | Int64 | Jersey number of the second player. |
| `second_team_id` | String | Four-digit NFL.com id of the other team. |
| `second_team` | String | Abbreviation of the other team. |
| `title` | String | The insight in a sentence. |
| `note_1` | String | First supporting note. |
| `note_2` | String | Second supporting note, if any. |
| `note_3` | String | Third supporting note, if any. |
| `tags` | List | Labels NFL.com files it under. |
| `image_url` | String | Address of the chart or picture shown with it, if any. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nfl_ngs_trends_insights-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. NFL.com has no such season or team. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `metric` or `conference`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nfl_ngs_trends_insights-example}

```python
nfl_ngs_trends_insights(season=2023)
```
