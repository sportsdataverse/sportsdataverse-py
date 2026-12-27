---
title: Volleyball — League One Volleyball page data (lovb.com; runtime only, no key)
sidebar_label: League One Volleyball page data (lovb.com; runtime only, no key)
description: "Volleyball — League One Volleyball page data (lovb.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 11
toc_max_heading_level: 2
---
# Volleyball — League One Volleyball page data (lovb.com; runtime only, no key)

`sportsdataverse.volleyball` — 8 endpoints.

> **Note:** Data from the pages of League One Volleyball's own site (https://www.lovb.com). No key. The league's terms bar robots, so keep to the pages you need. sdv-py publishes no data from it: each call reads the site when you run it, one request at a time.

> **Note:** Clubs and players are named by the site's short texts, such as lovb-austin-volleyball and reagan-rutherford. A percentage is a share between 0 and 1.

> **Note:** The club statistics, player statistics and player totals of a season are three readings of one page: ask for the raw answer once with `return_parsed=False` and parse it three times.

**See also** (this API family):

- [mlv_schedule](https://py.sportsdataverse.org/docs/volleyball/) — the other US indoor league, Major League Volleyball
- [LOVB](https://www.lovb.com) — the league

## lovb_schedule

League One Volleyball matches with clubs, start, venue and the score of each set.

**Endpoint URL:** `GET https://www.lovb.com/{season}/schedule`

**Valid URL:** [https://www.lovb.com/2027/schedule](https://www.lovb.com/2027/schedule)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season, by the year it ends in (2027 is 2026-27), 2025 on. |

### Returns {#lovb_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, by the year it ends in. |
| `match` | String | Text id of the match, as lovb_player_match_stats() takes it. |
| `match_id` | Int64 | LOVB id of the match. |
| `start_time` | Datetime | Start of the match, UTC. |
| `week` | Int64 | Week of the season. |
| `match_type` | String | Part of the season: regular or postseason. |
| `label` | String | Kind of match as the site tags it, such as Head-to-head or LOVB Playoffs. |
| `event` | String | Special event at the match, or a note on it; null where there is none. |
| `is_over` | Boolean | Whether the match has been played. |
| `home_team` | String | Text id of the home club. |
| `home_name` | String | Short name of the home club. |
| `home_sets` | Int64 | Sets the home club won, a golden set included. |
| `away_team` | String | Text id of the visiting club. |
| `away_name` | String | Short name of the visiting club. |
| `away_sets` | Int64 | Sets the visiting club won, a golden set included. |
| `home_set_1` | Int64 | Points of the home club in set 1; null where it was not played. |
| `away_set_1` | Int64 | Points of the visiting club in set 1; null where it was not played. |
| `home_set_2` | Int64 | Points of the home club in set 2; null where it was not played. |
| `away_set_2` | Int64 | Points of the visiting club in set 2; null where it was not played. |
| `home_set_3` | Int64 | Points of the home club in set 3; null where it was not played. |
| `away_set_3` | Int64 | Points of the visiting club in set 3; null where it was not played. |
| `home_set_4` | Int64 | Points of the home club in set 4; null where it was not played. |
| `away_set_4` | Int64 | Points of the visiting club in set 4; null where it was not played. |
| `home_set_5` | Int64 | Points of the home club in set 5; null where it was not played. |
| `away_set_5` | Int64 | Points of the visiting club in set 5; null where it was not played. |
| `home_golden_set` | Int64 | Points of the home club in the golden set, played when a playoff pairing is level after two matches. |
| `away_golden_set` | Int64 | Points of the visiting club in the golden set, played when a playoff pairing is level after two matches. |
| `venue` | String | Arena of the match. |
| `city` | String | City of the match. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lovb_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#lovb_schedule-example}

```python
lovb_schedule(season=2027)
```

## lovb_standings

League One Volleyball standings: record, sets and points. Since 2027 the Eastern and the Western Conference have a table each. The matches of the LOVB Classic are not in it.

**Endpoint URL:** `GET https://www.lovb.com/{season}/standings`

**Valid URL:** [https://www.lovb.com/2027/standings](https://www.lovb.com/2027/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season, by the year it ends in (2027 is 2026-27), 2025 on. |

### Returns {#lovb_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, by the year it ends in. |
| `table` | Int64 | Table the club is in: since 2027, 1 is the Eastern and 2 the Western Conference; before, there is one table. |
| `place` | Int64 | Place in the table. |
| `team_id` | Int64 | LOVB id of the club. |
| `team` | String | Text id of the club. |
| `team_name` | String | Short name of the club. |
| `matches_played` | Int64 | Matches the club has played. |
| `wins` | Int64 | Matches the club has won. |
| `losses` | Int64 | Matches the club has lost. |
| `sets_won` | Int64 | Sets the club has won. |
| `sets_lost` | Int64 | Sets the club has lost. |
| `points_won` | Int64 | Rally points the club has won. |
| `points_lost` | Int64 | Rally points the club has lost. |
| `wins_in_3` | Int64 | Matches won in three sets. |
| `wins_in_4` | Int64 | Matches won in four sets. |
| `wins_in_5` | Int64 | Matches won in five sets. |
| `losses_in_3` | Int64 | Matches lost in three sets. |
| `losses_in_4` | Int64 | Matches lost in four sets. |
| `losses_in_5` | Int64 | Matches lost in five sets. |
| `home_wins` | Int64 | Matches won at home. |
| `home_losses` | Int64 | Matches lost at home. |
| `away_wins` | Int64 | Matches won away. |
| `away_losses` | Int64 | Matches lost away. |
| `neutral_wins` | Int64 | Matches won at a neutral site. |
| `neutral_losses` | Int64 | Matches lost at a neutral site. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lovb_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#lovb_standings-example}

```python
lovb_standings(season=2027)
```

## lovb_team_stats

Club statistics of a League One Volleyball season with league ranks: totals, averages per set, and the best match in each.

**Endpoint URL:** `GET https://www.lovb.com/{season}/league-statistics`

**Valid URL:** [https://www.lovb.com/2027/league-statistics](https://www.lovb.com/2027/league-statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season, by the year it ends in (2027 is 2026-27), 2025 on. |

### Returns {#lovb_team_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, by the year it ends in. |
| `team_id` | Int64 | LOVB id of the club. |
| `team` | String | Text id of the club. |
| `team_name` | String | Short name of the club. |
| `scope` | String | What the numbers cover: season-totals, average-per-set, or season-highs, one row for the best match in each statistic. |
| `opponent` | String | Text id of the other club in a season-highs row. |
| `match_time` | Datetime | Start of the match of a season-highs row, UTC. |
| `points` | Float64 | Points scored: kills, aces and blocks. |
| `points_rank` | Int64 | Rank in the league by points; null where the site gives none. |
| `point_scoring_percentage` | Float64 | Share of the rallies on its own serve that the club won. |
| `point_scoring_percentage_rank` | Int64 | Rank in the league by point_scoring_percentage; null where the site gives none. |
| `side_out_percentage` | Float64 | Share of the rallies on the other club's serve that the club won. |
| `side_out_percentage_rank` | Int64 | Rank in the league by side_out_percentage; null where the site gives none. |
| `kills` | Float64 | Attacks that scored. |
| `kills_rank` | Int64 | Rank in the league by kills; null where the site gives none. |
| `kill_percentage` | Float64 | Kills as a share of attack attempts. |
| `kill_percentage_rank` | Int64 | Rank in the league by kill_percentage; null where the site gives none. |
| `attack_efficiency` | Float64 | Kills less attack errors and blocked attacks, per attempt. |
| `attack_efficiency_rank` | Int64 | Rank in the league by attack_efficiency; null where the site gives none. |
| `transition_efficiency` | Float64 | Attack efficiency in transition, after a dig rather than after a reception. |
| `transition_efficiency_rank` | Int64 | Rank in the league by transition_efficiency; null where the site gives none. |
| `attack_errors` | Float64 | Attacks out or in the net. |
| `attack_errors_rank` | Int64 | Rank in the league by attack_errors; null where the site gives none. |
| `assists` | Float64 | Sets that led to a kill. |
| `assists_rank` | Int64 | Rank in the league by assists; null where the site gives none. |
| `aces` | Float64 | Serves that scored. |
| `aces_rank` | Int64 | Rank in the league by aces; null where the site gives none. |
| `opponent_in_system_percentage` | Float64 | Share of the serves in play that let the other club run its full offense; lower is better. |
| `opponent_in_system_percentage_rank` | Int64 | Rank in the league by opponent_in_system_percentage; null where the site gives none. |
| `good_pass_percentage` | Float64 | Share of the receptions the site counts as good passes. |
| `good_pass_percentage_rank` | Int64 | Rank in the league by good_pass_percentage; null where the site gives none. |
| `pass_efficiency` | Float64 | Efficiency of the reception, as the site works it out. |
| `pass_efficiency_rank` | Int64 | Rank in the league by pass_efficiency; null where the site gives none. |
| `blocks` | Float64 | Blocks that scored. |
| `blocks_rank` | Int64 | Rank in the league by blocks; null where the site gives none. |
| `block_percentage` | Float64 | Share of block attempts that scored. |
| `block_percentage_rank` | Int64 | Rank in the league by block_percentage; null where the site gives none. |
| `good_touch_percentage` | Float64 | Share of block attempts with a useful touch. |
| `good_touch_percentage_rank` | Int64 | Rank in the league by good_touch_percentage; null where the site gives none. |
| `digs` | Float64 | Attacks dug up. |
| `digs_rank` | Int64 | Rank in the league by digs; null where the site gives none. |
| `dig_percentage` | Float64 | Digs as a share of dig attempts. |
| `dig_percentage_rank` | Int64 | Rank in the league by dig_percentage; null where the site gives none. |
| `dig_to_attack_percentage` | Float64 | Share of dig attempts that led to an attack. |
| `dig_to_attack_percentage_rank` | Int64 | Rank in the league by dig_to_attack_percentage; null where the site gives none. |
| `dig_to_kill_percentage` | Float64 | Share of dig attempts that led to a kill. |
| `dig_to_kill_percentage_rank` | Int64 | Rank in the league by dig_to_kill_percentage; null where the site gives none. |
| `opponent_points` | Float64 | Points the other club scored. |
| `opponent_kills` | Float64 | Kills of the other club. |
| `opponent_kill_percentage` | Float64 | Kill percentage of the other club. |
| `opponent_attack_efficiency` | Float64 | Attack efficiency of the other club. |
| `opponent_blocks` | Float64 | Blocks of the other club. |
| `opponent_aces` | Float64 | Aces of the other club. |
| `opponent_digs` | Float64 | Digs of the other club. |
| `opponent_assists` | Float64 | Assists of the other club. |
| `opponent_good_pass_percentage` | Float64 | Share of the other club's receptions the site counts as good passes. |
| `opponent_pass_efficiency` | Float64 | Efficiency of the other club's reception. |
| `opponent_good_touch_percentage` | Float64 | Share of the other club's block attempts with a useful touch. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lovb_team_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#lovb_team_stats-example}

```python
lovb_team_stats(season=2027)
```

## lovb_player_stats

Player statistics of a League One Volleyball season with league ranks: totals and averages per set.

**Endpoint URL:** `GET https://www.lovb.com/{season}/league-statistics`

**Valid URL:** [https://www.lovb.com/2027/league-statistics](https://www.lovb.com/2027/league-statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season, by the year it ends in (2027 is 2026-27), 2025 on. |

### Returns {#lovb_player_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, by the year it ends in. |
| `player_id` | Int64 | LOVB id of the player. |
| `player` | String | Text id of the player. |
| `player_name` | String | Name of the player. |
| `position` | String | Position of the player. |
| `team` | String | Text id of the club. |
| `team_name` | String | Short name of the club. |
| `scope` | String | What the numbers cover: season-totals or average-per-set. |
| `points` | Float64 | Points scored: kills, aces and blocks. |
| `points_rank` | Int64 | Rank in the league by points; null where the site gives none. |
| `kills` | Float64 | Attacks that scored. |
| `kills_rank` | Int64 | Rank in the league by kills; null where the site gives none. |
| `kill_percentage` | Float64 | Kills as a share of attack attempts. |
| `kill_percentage_rank` | Int64 | Rank in the league by kill_percentage; null where the site gives none. |
| `assists` | Float64 | Sets that led to a kill. |
| `assists_rank` | Int64 | Rank in the league by assists; null where the site gives none. |
| `setting_kill_percentage` | Float64 | Assists as a share of set attempts. |
| `setting_kill_percentage_rank` | Int64 | Rank in the league by setting_kill_percentage; null where the site gives none. |
| `setting_efficiency` | Float64 | setting_net per set attempt. |
| `setting_efficiency_rank` | Int64 | Rank in the league by setting_efficiency; null where the site gives none. |
| `aces` | Float64 | Serves that scored. |
| `aces_rank` | Int64 | Rank in the league by aces; null where the site gives none. |
| `opponent_in_system_percentage` | Float64 | Share of the serves in play that let the other club run its full offense; lower is better. |
| `opponent_in_system_percentage_rank` | Int64 | Rank in the league by opponent_in_system_percentage; null where the site gives none. |
| `good_pass_percentage` | Float64 | Share of the receptions the site counts as good passes. |
| `good_pass_percentage_rank` | Int64 | Rank in the league by good_pass_percentage; null where the site gives none. |
| `pass_efficiency` | Float64 | Efficiency of the reception, as the site works it out. |
| `pass_efficiency_rank` | Int64 | Rank in the league by pass_efficiency; null where the site gives none. |
| `blocks` | Float64 | Blocks that scored. |
| `blocks_rank` | Int64 | Rank in the league by blocks; null where the site gives none. |
| `block_percentage` | Float64 | Share of block attempts that scored. |
| `block_percentage_rank` | Int64 | Rank in the league by block_percentage; null where the site gives none. |
| `good_touch_percentage` | Float64 | Share of block attempts with a useful touch. |
| `good_touch_percentage_rank` | Int64 | Rank in the league by good_touch_percentage; null where the site gives none. |
| `digs` | Float64 | Attacks dug up. |
| `digs_rank` | Int64 | Rank in the league by digs; null where the site gives none. |
| `dig_percentage` | Float64 | Digs as a share of dig attempts. |
| `dig_percentage_rank` | Int64 | Rank in the league by dig_percentage; null where the site gives none. |
| `dig_to_attack_percentage` | Float64 | Share of dig attempts that led to an attack. |
| `dig_to_attack_percentage_rank` | Int64 | Rank in the league by dig_to_attack_percentage; null where the site gives none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lovb_player_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#lovb_player_stats-example}

```python
lovb_player_stats(season=2027)
```

## lovb_player_totals

Player counts of a League One Volleyball season: attempts, errors and successes of each skill, regular season and postseason apart.

**Endpoint URL:** `GET https://www.lovb.com/{season}/league-statistics`

**Valid URL:** [https://www.lovb.com/2027/league-statistics](https://www.lovb.com/2027/league-statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season, by the year it ends in (2027 is 2026-27), 2025 on. |

### Returns {#lovb_player_totals-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, by the year it ends in. |
| `stage` | String | Part of the season: regular or postseason. |
| `player_id` | Int64 | LOVB id of the player. |
| `player` | String | Text id of the player. |
| `player_name` | String | Name of the player. |
| `position` | String | Position of the player. |
| `team` | String | Text id of the club. |
| `sets_played` | Int64 | Sets the player played in. |
| `points` | Int64 | Points scored: kills, aces and blocks. |
| `kills` | Int64 | Attacks that scored. |
| `attack_errors` | Int64 | Attacks out or in the net. |
| `attacks_blocked` | Int64 | Attacks the other club blocked for a point. |
| `attack_attempts` | Int64 | Attacks tried in all. |
| `assists` | Int64 | Sets that led to a kill. |
| `setting_net` | Int64 | What the player's sets came to, the top half of setting_efficiency; below zero when they led to more errors than kills. |
| `set_attempts` | Int64 | Sets to an attacker. |
| `aces` | Int64 | Serves that scored. |
| `service_errors` | Int64 | Serves that were errors. |
| `serves_in_play_returned` | Int64 | Serves the other club passed well enough to run its full offense. |
| `serve_attempts` | Int64 | Serves hit by the player. |
| `good_receptions` | Int64 | Receptions that let the club run its full offense. |
| `reception_errors` | Int64 | Receptions that were errors. |
| `reception_attempts` | Int64 | Serves the player received. |
| `digs` | Int64 | Attacks dug up. |
| `dig_attempts` | Int64 | Attacks the player tried to dig up. |
| `digs_to_attack` | Int64 | Digs the club turned into an attack. |
| `blocks` | Int64 | Blocks that scored. |
| `good_block_touches` | Int64 | Block attempts with a useful touch. |
| `block_attempts` | Int64 | Blocks the player tried. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lovb_player_totals-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#lovb_player_totals-example}

```python
lovb_player_totals(season=2027)
```

## lovb_player_match_stats

The box score of a League One Volleyball match, player by player.

**Endpoint URL:** `GET https://www.lovb.com/{season}/schedule/{match}`

**Valid URL:** [https://www.lovb.com/2027/schedule/261216-neb-atx](https://www.lovb.com/2027/schedule/261216-neb-atx)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season, by the year it ends in (2027 is 2026-27), 2025 on. |
| `match` | `match` |  | `Y` |  | Match, from ``lovb_schedule()``, such as 261216-neb-atx. |

### Returns {#lovb_player_match_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, by the year it ends in. |
| `match` | String | Text id of the match, as lovb_player_match_stats() takes it. |
| `match_id` | Int64 | LOVB id of the match. |
| `part` | String | Part of the match: match, or golden set. |
| `player_id` | Int64 | LOVB id of the player. |
| `player` | String | Text id of the player. |
| `team` | String | Text id of the club. |
| `opponent` | String | Text id of the other club. |
| `sets_started` | Int64 | Sets the player started. |
| `sets_played` | Int64 | Sets the player played in. |
| `points` | Int64 | Points scored: kills, aces and blocks. |
| `kills` | Int64 | Attacks that scored. |
| `attack_errors` | Int64 | Attacks out or in the net. |
| `attacks_blocked` | Int64 | Attacks the other club blocked for a point. |
| `attack_attempts` | Int64 | Attacks tried in all. |
| `assists` | Int64 | Sets that led to a kill. |
| `setting_net` | Int64 | What the player's sets came to, the top half of setting_efficiency; below zero when they led to more errors than kills. |
| `set_attempts` | Int64 | Sets to an attacker. |
| `aces` | Int64 | Serves that scored. |
| `service_errors` | Int64 | Serves that were errors. |
| `serves_in_play_returned` | Int64 | Serves the other club passed well enough to run its full offense. |
| `serve_attempts` | Int64 | Serves hit by the player. |
| `good_receptions` | Int64 | Receptions that let the club run its full offense. |
| `reception_errors` | Int64 | Receptions that were errors. |
| `reception_attempts` | Int64 | Serves the player received. |
| `digs` | Int64 | Attacks dug up. |
| `dig_attempts` | Int64 | Attacks the player tried to dig up. |
| `digs_to_attack` | Int64 | Digs the club turned into an attack. |
| `blocks` | Int64 | Blocks that scored. |
| `good_block_touches` | Int64 | Block attempts with a useful touch. |
| `block_attempts` | Int64 | Blocks the player tried. |
| `kill_percentage` | Float64 | Kills as a share of attack attempts. |
| `attack_efficiency` | Float64 | Kills less attack errors and blocked attacks, per attempt. |
| `setting_efficiency` | Float64 | setting_net per set attempt. |
| `opponent_in_system_percentage` | Float64 | Share of the serves in play that let the other club run its full offense; lower is better. |
| `in_system_reception_percentage` | Float64 | good_receptions as a share of reception attempts. |
| `dig_percentage` | Float64 | Digs as a share of dig attempts. |
| `good_block_touch_percentage` | Float64 | good_block_touches as a share of block attempts. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lovb_player_match_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#lovb_player_match_stats-example}

```python
lovb_player_match_stats(match='261216-neb-atx', season=2027)
```

## lovb_team_match_stats

Both clubs' statistics in a League One Volleyball match, with their season so far to compare.

**Endpoint URL:** `GET https://www.lovb.com/{season}/schedule/{match}`

**Valid URL:** [https://www.lovb.com/2027/schedule/261216-neb-atx](https://www.lovb.com/2027/schedule/261216-neb-atx)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season, by the year it ends in (2027 is 2026-27), 2025 on. |
| `match` | `match` |  | `Y` |  | Match, from ``lovb_schedule()``, such as 261216-neb-atx. |

### Returns {#lovb_team_match_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, by the year it ends in. |
| `match` | String | Text id of the match, as lovb_player_match_stats() takes it. |
| `match_id` | Int64 | LOVB id of the match. |
| `team_id` | Int64 | LOVB id of the club. |
| `team` | String | Text id of the club. |
| `team_name` | String | Short name of the club. |
| `scope` | String | What the numbers cover: this match (match-totals-main-match or its average per set), a golden set, or the season so far. |
| `points` | Float64 | Points scored: kills, aces and blocks. |
| `points_rank` | Int64 | Rank in the league by points; null where the site gives none. |
| `point_scoring_percentage` | Float64 | Share of the rallies on its own serve that the club won. |
| `point_scoring_percentage_rank` | Int64 | Rank in the league by point_scoring_percentage; null where the site gives none. |
| `side_out_percentage` | Float64 | Share of the rallies on the other club's serve that the club won. |
| `side_out_percentage_rank` | Int64 | Rank in the league by side_out_percentage; null where the site gives none. |
| `kills` | Float64 | Attacks that scored. |
| `kills_rank` | Int64 | Rank in the league by kills; null where the site gives none. |
| `kill_percentage` | Float64 | Kills as a share of attack attempts. |
| `kill_percentage_rank` | Int64 | Rank in the league by kill_percentage; null where the site gives none. |
| `attack_efficiency` | Float64 | Kills less attack errors and blocked attacks, per attempt. |
| `attack_efficiency_rank` | Int64 | Rank in the league by attack_efficiency; null where the site gives none. |
| `transition_efficiency` | Float64 | Attack efficiency in transition, after a dig rather than after a reception. |
| `transition_efficiency_rank` | Int64 | Rank in the league by transition_efficiency; null where the site gives none. |
| `attack_errors` | Float64 | Attacks out or in the net. |
| `attack_errors_rank` | Int64 | Rank in the league by attack_errors; null where the site gives none. |
| `assists` | Float64 | Sets that led to a kill. |
| `assists_rank` | Int64 | Rank in the league by assists; null where the site gives none. |
| `aces` | Float64 | Serves that scored. |
| `aces_rank` | Int64 | Rank in the league by aces; null where the site gives none. |
| `opponent_in_system_percentage` | Float64 | Share of the serves in play that let the other club run its full offense; lower is better. |
| `opponent_in_system_percentage_rank` | Int64 | Rank in the league by opponent_in_system_percentage; null where the site gives none. |
| `good_pass_percentage` | Float64 | Share of the receptions the site counts as good passes. |
| `good_pass_percentage_rank` | Int64 | Rank in the league by good_pass_percentage; null where the site gives none. |
| `pass_efficiency` | Float64 | Efficiency of the reception, as the site works it out. |
| `pass_efficiency_rank` | Int64 | Rank in the league by pass_efficiency; null where the site gives none. |
| `blocks` | Float64 | Blocks that scored. |
| `blocks_rank` | Int64 | Rank in the league by blocks; null where the site gives none. |
| `block_percentage` | Float64 | Share of block attempts that scored. |
| `block_percentage_rank` | Int64 | Rank in the league by block_percentage; null where the site gives none. |
| `good_touch_percentage` | Float64 | Share of block attempts with a useful touch. |
| `good_touch_percentage_rank` | Int64 | Rank in the league by good_touch_percentage; null where the site gives none. |
| `digs` | Float64 | Attacks dug up. |
| `digs_rank` | Int64 | Rank in the league by digs; null where the site gives none. |
| `dig_percentage` | Float64 | Digs as a share of dig attempts. |
| `dig_percentage_rank` | Int64 | Rank in the league by dig_percentage; null where the site gives none. |
| `dig_to_attack_percentage` | Float64 | Share of dig attempts that led to an attack. |
| `dig_to_attack_percentage_rank` | Int64 | Rank in the league by dig_to_attack_percentage; null where the site gives none. |
| `dig_to_kill_percentage` | Float64 | Share of dig attempts that led to a kill. |
| `dig_to_kill_percentage_rank` | Int64 | Rank in the league by dig_to_kill_percentage; null where the site gives none. |
| `opponent_points` | Float64 | Points the other club scored. |
| `opponent_kills` | Float64 | Kills of the other club. |
| `opponent_kill_percentage` | Float64 | Kill percentage of the other club. |
| `opponent_attack_efficiency` | Float64 | Attack efficiency of the other club. |
| `opponent_blocks` | Float64 | Blocks of the other club. |
| `opponent_aces` | Float64 | Aces of the other club. |
| `opponent_digs` | Float64 | Digs of the other club. |
| `opponent_assists` | Float64 | Assists of the other club. |
| `opponent_good_pass_percentage` | Float64 | Share of the other club's receptions the site counts as good passes. |
| `opponent_pass_efficiency` | Float64 | Efficiency of the other club's reception. |
| `opponent_good_touch_percentage` | Float64 | Share of the other club's block attempts with a useful touch. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lovb_team_match_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#lovb_team_match_stats-example}

```python
lovb_team_match_stats(match='261216-neb-atx', season=2027)
```

## lovb_roster

A League One Volleyball club's current players and coaches.

**Endpoint URL:** `GET https://www.lovb.com/teams/{team}/roster`

**Valid URL:** [https://www.lovb.com/teams/lovb-austin-volleyball/roster](https://www.lovb.com/teams/lovb-austin-volleyball/roster)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team` | `team` |  | `Y` |  | Club, from ``lovb_schedule()`` or ``lovb_standings()``, such as lovb-austin-volleyball. |

### Returns {#lovb_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team` | String | Text id of the club. |
| `person_id` | Int64 | LOVB id of the player or coach. |
| `person` | String | Name of the player or coach. |
| `role` | String | Whether the person is a player or a coach. |
| `position` | String | Position of the player. |
| `jersey_number` | Int64 | Jersey number of the player. |
| `height_inches` | Int64 | Height of the player in inches. |
| `college` | String | College or earlier club of the player. |
| `title` | String | Job of the coach; null for a player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lovb_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#lovb_roster-example}

```python
lovb_roster(team='lovb-austin-volleyball')
```
