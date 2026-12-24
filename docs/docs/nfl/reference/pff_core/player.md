---
title: "NFL — PFF Premium Stats -- LEGACY (premium.pff.com, cookie auth; use the PFF Developer API) — Player"
sidebar_label: "Player"
sidebar_position: 10
description: "NFL — PFF Premium Stats -- LEGACY (premium.pff.com, cookie auth; use the PFF Developer API) — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL — PFF Premium Stats -- LEGACY (premium.pff.com, cookie auth; use the PFF Developer API) — Player

## pff_player_passing_summary

LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /passing/summary (per-week + totals for one player)

**Endpoint URL:** `GET https://premium.pff.com/api/v1/player/passing/summary`

**Valid URL:** [https://premium.pff.com/api/v1/player/passing/summary](https://premium.pff.com/api/v1/player/passing/summary)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | League slug (nfl/ncaa/aaf/ufl); pre-bound by the per-league shim modules. |
| `season` | `season` |  |  | `Y` | Season (starting year). |
| `week` | `week` |  |  | `Y` | Week or week-group key (e.g. 'REG', a week number, or a range). |
| `player_id` | `player_id` |  |  | `Y` | PFF player id (snake_case on the wire; matches the /players id). |
| `career` | `career` |  |  | `Y` | Career-rollup flag ("true"/"false"); player-detail views only. |

### Returns {#pff_player_passing_summary-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `grades_offense` | Float64 | PFF overall offense grade (0-100). |
| `twp_rate` | Float64 | Turnover-worthy-play rate. |
| `game_id` | Int64 | PFF game id of the game (integer join key). |
| `btt_rate` | Float64 | Big-time-throw rate. |
| `spikes` | Int64 | Clock-stopping spike plays. |
| `dropbacks` | Int64 | Total quarterback dropbacks. |
| `all_attempts` | Int64 | All pass attempts on the player's passing snaps; attempts counts a subset of these. |
| `thrown_aways` | Int64 | Passes intentionally thrown away. |
| `week` | Int64 | Week number of the game, as PFF numbers weeks. |
| `status` | String | "S" when the player started the game; PFF owns the value set. |
| `all_dropbacks` | Int64 | All dropbacks, equal to passing_snaps; dropbacks counts a subset of these. |
| `grades_pass` | Float64 | PFF passing grade (0-100). |
| `ttt_total_time` | Float64 | Time to throw summed over the passer's dropbacks, in seconds (avg_time_to_throw = ttt_total_time / dropbacks). |
| `hit_as_threw` | Int64 | Plays where the quarterback was hit as they threw. |
| `first_downs` | Int64 | Passing first downs. |
| `jersey_number` | String | Jersey number the player wore in the game (string; zero-padded, e.g. "09"). |
| `sack_percent` | Float64 | Sack rate (sacks per dropback). |
| `bats` | Int64 | Passes batted at the line. |
| `away_team_name` | String | Abbreviation of the away team (e.g. "LV"). |
| `sacks` | Int64 | Times the passer was sacked. |
| `completions` | Int64 | Completed passes by the passer. |
| `yards` | Int64 | Total passing yards gained. |
| `player_franchise_id` | Int64 | PFF franchise id of the team the player played for in the game. |
| `accuracy_percent` | Float64 | Charted accuracy percentage. |
| `scrambles` | Int64 | Scramble plays. |
| `interceptions` | Int64 | Interceptions thrown. |
| `positive_epa_plays` | Int64 | Plays with positive expected points added (positive_epa_percent = positive_epa_plays / plays_with_epa x 100). |
| `drop_rate` | Float64 | Receiver drop rate on the quarterback's throws. |
| `grades_run` | Float64 | PFF rushing grade (0-100). |
| `qb_rating` | Float64 | NFL passer rating. |
| `completion_percent` | Float64 | Completion percentage. |
| `plays_with_epa` | Int64 | Plays with an expected-points-added value, the denominator of positive_epa_percent. |
| `penalties` | Int64 | Penalties charged. |
| `attempts` | Int64 | Pass attempts thrown by the passer. |
| `declined_penalties` | Int64 | Declined penalties. |
| `passing_snaps` | Int64 | Number of passing snaps played. |
| `pressure_to_sack_rate` | Float64 | Percentage of pressured dropbacks that ended in a sack. |
| `ypa` | Float64 | Yards gained per pass attempt. |
| `drops` | Int64 | Passes dropped by the passer's receivers. |
| `position` | String | PFF position code the player was charted at in the game (e.g. QB, HB, WR, T, LB, K). |
| `grades_hands_fumble` | Float64 | PFF hands (fumble) grade for the player, reflecting ball security (0-100). |
| `avg_time_to_throw` | Float64 | Average time to throw per dropback, in seconds from snap to release (ttt_total_time / dropbacks). |
| `away_franchise_id` | Int64 | PFF franchise id of the away team. |
| `big_time_throws` | Int64 | Number of big-time throws, per PFF's highest-value, highest-difficulty throw designation. |
| `positive_epa_percent` | Float64 | Percentage of dropbacks with positive expected points added. |
| `home_franchise_id` | Int64 | PFF franchise id of the home team. |
| `home_team_name` | String | Abbreviation of the home team (e.g. "NE"). |
| `avg_depth_of_target` | Float64 | Average depth of target in air yards. |
| `turnover_worthy_plays` | Int64 | Number of turnover-worthy plays, plays PFF charts as deserving of a turnover. |
| `epa` | Float64 | Expected points added per play on the passer's dropbacks, as computed by PFF (an average such as 0.14, not a total). |
| `aimed_passes` | Int64 | Aimed passes: attempts excluding throwaways, spikes, batted passes and throws made while hit (the accuracy_percent denominator). |
| `player_id` | Int64 | PFF player id (integer join key) of the player the report is about. |
| `touchdowns` | Int64 | Number of passing touchdowns thrown. |
| `def_gen_pressures` | Int64 | Number of defense-generated pressures on the player's dropbacks, as charted by PFF. |
| `game_away_franchise_id` | Int64 | Repeats away_franchise_id from the row's nested game object: PFF franchise id of the away team. |
| `game_away_team_name` | String | Repeats away_team_name from the row's nested game object: Abbreviation of the away team (e.g. "LV"). |
| `game_game_id` | Int64 | Repeats game_id from the row's nested game object: PFF game id of the game (integer join key). |
| `game_home_franchise_id` | Int64 | Repeats home_franchise_id from the row's nested game object: PFF franchise id of the home team. |
| `game_home_team_name` | String | Repeats home_team_name from the row's nested game object: Abbreviation of the home team (e.g. "NE"). |
| `game_player_franchise_id` | Int64 | Repeats player_franchise_id from the row's nested game object: PFF franchise id of the team the player played for in the game. |
| `game_position` | String | Repeats position from the row's nested game object: PFF position code the player was charted at in the game (e.g. QB, HB, WR, T, LB, K). |
| `game_status` | String | Repeats status from the row's nested game object: "S" when the player started the game; PFF owns the value set. |
| `game_week` | Int64 | Repeats week from the row's nested game object: Week number of the game, as PFF numbers weeks. |
| `league_id` | Int64 | PFF league id (1 = NFL, 2 = NCAA), filled from the report's subject. |
| `season` | Int64 | Season (starting year) of the report, filled from the report's subject. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#pff_player_passing_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#pff_player_passing_summary-example}

```python
pff_player_passing_summary()
```

## pff_player_rushing_summary

LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /rushing/summary (per-week + totals for one player)

**Endpoint URL:** `GET https://premium.pff.com/api/v1/player/rushing/summary`

**Valid URL:** [https://premium.pff.com/api/v1/player/rushing/summary](https://premium.pff.com/api/v1/player/rushing/summary)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | League slug (nfl/ncaa/aaf/ufl); pre-bound by the per-league shim modules. |
| `season` | `season` |  |  | `Y` | Season (starting year). |
| `week` | `week` |  |  | `Y` | Week or week-group key (e.g. 'REG', a week number, or a range). |
| `player_id` | `player_id` |  |  | `Y` | PFF player id (snake_case on the wire; matches the /players id). |
| `career` | `career` |  |  | `Y` | Career-rollup flag ("true"/"false"); player-detail views only. |

### Returns {#pff_player_rushing_summary-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` (parser: `parse_pff_player_detail`); pass `return_as_pandas=True` for a `pandas.DataFrame`.
**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#pff_player_rushing_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#pff_player_rushing_summary-example}

```python
pff_player_rushing_summary()
```

## pff_player_receiving_summary

LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /receiving/summary (per-week + totals for one player)

**Endpoint URL:** `GET https://premium.pff.com/api/v1/player/receiving/summary`

**Valid URL:** [https://premium.pff.com/api/v1/player/receiving/summary](https://premium.pff.com/api/v1/player/receiving/summary)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | League slug (nfl/ncaa/aaf/ufl); pre-bound by the per-league shim modules. |
| `season` | `season` |  |  | `Y` | Season (starting year). |
| `week` | `week` |  |  | `Y` | Week or week-group key (e.g. 'REG', a week number, or a range). |
| `player_id` | `player_id` |  |  | `Y` | PFF player id (snake_case on the wire; matches the /players id). |
| `career` | `career` |  |  | `Y` | Career-rollup flag ("true"/"false"); player-detail views only. |

### Returns {#pff_player_receiving_summary-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` (parser: `parse_pff_player_detail`); pass `return_as_pandas=True` for a `pandas.DataFrame`.
**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#pff_player_receiving_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#pff_player_receiving_summary-example}

```python
pff_player_receiving_summary()
```

## pff_player_defense_summary

LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /defense/summary (per-week + totals for one player)

**Endpoint URL:** `GET https://premium.pff.com/api/v1/player/defense/summary`

**Valid URL:** [https://premium.pff.com/api/v1/player/defense/summary](https://premium.pff.com/api/v1/player/defense/summary)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | League slug (nfl/ncaa/aaf/ufl); pre-bound by the per-league shim modules. |
| `season` | `season` |  |  | `Y` | Season (starting year). |
| `week` | `week` |  |  | `Y` | Week or week-group key (e.g. 'REG', a week number, or a range). |
| `player_id` | `player_id` |  |  | `Y` | PFF player id (snake_case on the wire; matches the /players id). |
| `career` | `career` |  |  | `Y` | Career-rollup flag ("true"/"false"); player-detail views only. |

### Returns {#pff_player_defense_summary-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` (parser: `parse_pff_player_detail`); pass `return_as_pandas=True` for a `pandas.DataFrame`.
**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#pff_player_defense_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#pff_player_defense_summary-example}

```python
pff_player_defense_summary()
```

## pff_player_offense_summary

LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /offense/summary (per-week + totals for one player)

**Endpoint URL:** `GET https://premium.pff.com/api/v1/player/offense/summary`

**Valid URL:** [https://premium.pff.com/api/v1/player/offense/summary](https://premium.pff.com/api/v1/player/offense/summary)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | League slug (nfl/ncaa/aaf/ufl); pre-bound by the per-league shim modules. |
| `season` | `season` |  |  | `Y` | Season (starting year). |
| `week` | `week` |  |  | `Y` | Week or week-group key (e.g. 'REG', a week number, or a range). |
| `player_id` | `player_id` |  |  | `Y` | PFF player id (snake_case on the wire; matches the /players id). |
| `career` | `career` |  |  | `Y` | Career-rollup flag ("true"/"false"); player-detail views only. |

### Returns {#pff_player_offense_summary-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` (parser: `parse_pff_player_detail`); pass `return_as_pandas=True` for a `pandas.DataFrame`.
**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#pff_player_offense_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#pff_player_offense_summary-example}

```python
pff_player_offense_summary()
```

## pff_player_snaps_summary

LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /snaps/summary (per-week + totals for one player)

**Endpoint URL:** `GET https://premium.pff.com/api/v1/player/snaps/summary`

**Valid URL:** [https://premium.pff.com/api/v1/player/snaps/summary](https://premium.pff.com/api/v1/player/snaps/summary)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | League slug (nfl/ncaa/aaf/ufl); pre-bound by the per-league shim modules. |
| `season` | `season` |  |  | `Y` | Season (starting year). |
| `week` | `week` |  |  | `Y` | Week or week-group key (e.g. 'REG', a week number, or a range). |
| `player_id` | `player_id` |  |  | `Y` | PFF player id (snake_case on the wire; matches the /players id). |
| `career` | `career` |  |  | `Y` | Career-rollup flag ("true"/"false"); player-detail views only. |

### Returns {#pff_player_snaps_summary-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` (parser: `parse_pff_player_detail`); pass `return_as_pandas=True` for a `pandas.DataFrame`.
**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#pff_player_snaps_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#pff_player_snaps_summary-example}

```python
pff_player_snaps_summary()
```

## pff_player_offense_blocking

LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /offense/blocking (per-week + totals for one player)

**Endpoint URL:** `GET https://premium.pff.com/api/v1/player/offense/blocking`

**Valid URL:** [https://premium.pff.com/api/v1/player/offense/blocking](https://premium.pff.com/api/v1/player/offense/blocking)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | League slug (nfl/ncaa/aaf/ufl); pre-bound by the per-league shim modules. |
| `season` | `season` |  |  | `Y` | Season (starting year). |
| `week` | `week` |  |  | `Y` | Week or week-group key (e.g. 'REG', a week number, or a range). |
| `player_id` | `player_id` |  |  | `Y` | PFF player id (snake_case on the wire; matches the /players id). |
| `career` | `career` |  |  | `Y` | Career-rollup flag ("true"/"false"); player-detail views only. |

### Returns {#pff_player_offense_blocking-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` (parser: `parse_pff_player_detail`); pass `return_as_pandas=True` for a `pandas.DataFrame`.
**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#pff_player_offense_blocking-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#pff_player_offense_blocking-example}

```python
pff_player_offense_blocking()
```

## pff_players

LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player search (name=) or lookup (id=)

**Endpoint URL:** `GET https://premium.pff.com/api/v1/players`

**Valid URL:** [https://premium.pff.com/api/v1/players](https://premium.pff.com/api/v1/players)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | League slug (nfl/ncaa/aaf/ufl); pre-bound by the per-league shim modules. |
| `name` | `name` |  |  | `Y` | Player-name search prefix. |
| `id` | `id` |  |  | `Y` | Entity id (player lookup). |

### Returns {#pff_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `college` | String | College the player attended, as the source lists it. |
| `current_class` | String | Player's current college class designation (e.g., Freshman, Senior), per PFF. |
| `current_eligible_year` | Float64 | Year the player is or was first draft-eligible, per PFF. |
| `dob` | String | Player's date of birth (YYYY-MM-DD). |
| `draft` | String | Draft-selection details for the player (year, round, pick, and franchise) as returned by the source API, JSON-stringified. |
| `first_name` | String | Player's first name as the source lists it. |
| `height` | Float64 | Player's height as the source encodes it (PFF uses feet and inches without a separator, 602 = 6'02"; others use inches or centimeters). |
| `id` | Float64 | PFF numeric player id, the key of the player-scoped endpoints. |
| `jersey_number` | String | Jersey number as a string. |
| `last_name` | String | Player's last name as the source lists it. |
| `position` | String | Position abbreviation as the source lists it (e.g. QB, WR). |
| `speed` | Float64 | 40-yard-dash time in seconds as recorded by PFF. |
| `team` | String | Current team of the player as the source ships it (a nested team object, stringified, or a team code). |
| `weight` | Float64 | Player's weight as the source lists it (pounds for US sources). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#pff_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#pff_players-example}

```python
pff_players()
```

## pff_player_seasons

LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Seasons a player has data for

**Endpoint URL:** `GET https://premium.pff.com/api/v1/player/seasons`

**Valid URL:** [https://premium.pff.com/api/v1/player/seasons](https://premium.pff.com/api/v1/player/seasons)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | League slug (nfl/ncaa/aaf/ufl); pre-bound by the per-league shim modules. |
| `player_id` | `player_id` |  |  | `Y` | PFF player id (snake_case on the wire; matches the /players id). |

### Returns {#pff_player_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `value` | Int64 | A season (starting year) PFF has data for the player in, newest first. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#pff_player_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#pff_player_seasons-example}

```python
pff_player_seasons()
```

## pff_player_position_pivot

LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Positional-pivot export (JSON; UI also uses this for CSV download)

**Endpoint URL:** `GET https://premium.pff.com/api/v1/player/position/pivot`

**Valid URL:** [https://premium.pff.com/api/v1/player/position/pivot](https://premium.pff.com/api/v1/player/position/pivot)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | League slug (nfl/ncaa/aaf/ufl); pre-bound by the per-league shim modules. |
| `season` | `season` |  |  | `Y` | Season (starting year). |
| `week` | `week` |  |  | `Y` | Week or week-group key (e.g. 'REG', a week number, or a range). |
| `player_id` | `player_id` |  |  | `Y` | PFF player id (snake_case on the wire; matches the /players id). |

### Returns {#pff_player_position_pivot-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group` | String | Display position group (e.g. "QB", "WR"); one row per group. |
| `group_order` | Int64 | Sort order of the group on PFF's page (0 = first). |
| `positions` | String | JSON-encoded list of the group's alignments, each with its per-week snap counts by snap type (PFF has no group rollup row: group totals are summed from these weeks). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#pff_player_position_pivot-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#pff_player_position_pivot-example}

```python
pff_player_position_pivot()
```
