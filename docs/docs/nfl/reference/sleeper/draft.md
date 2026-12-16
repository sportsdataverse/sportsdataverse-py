---
title: "NFL — Sleeper fantasy API v1 (api.sleeper.app) — Draft"
sidebar_label: "Draft"
sidebar_position: 1
description: "NFL — Sleeper fantasy API v1 (api.sleeper.app) — Draft — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL — Sleeper fantasy API v1 (api.sleeper.app) — Draft

**See also** (this API family):

- [Sleeper API docs](https://docs.sleeper.com/) — official route reference (keyless, read-only, ~1000 req/min; fetch /players/nfl at most once a day)

## sleeper_draft

A draft.

**Endpoint URL:** `GET https://api.sleeper.app/v1/draft/{draft_id}`

**Valid URL:** [https://api.sleeper.app/v1/draft/257270643320426496](https://api.sleeper.app/v1/draft/257270643320426496)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `draft_id` | `draft_id` |  | `Y` |  | draft_id path parameter. |

### Returns {#sleeper_draft-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `created` | Int64 | Time the draft was created, as Unix epoch milliseconds. |
| `creators` | String | JSON-encoded list of Sleeper user ids (as strings) of the users who created the draft. |
| `draft_id` | String | Sleeper draft id, as a string. |
| `draft_order` | String | JSON-encoded object mapping each Sleeper user id to that user's draft slot number. |
| `last_message_id` | String | Sleeper id of the most recent chat message in the draft, as a string. |
| `last_message_time` | Int64 | Time of the most recent chat message in the draft, as Unix epoch milliseconds. |
| `last_picked` | Int64 | Time the most recent pick was made, as Unix epoch milliseconds. |
| `league_id` | String | Sleeper league id the draft belongs to, as a string. |
| `season` | String | 4 digit number indicating to which season(s) the specified timeframe belongs to. |
| `season_type` | String | REG or POST indicating if the timeframe belongs to regular or post season. |
| `slot_to_roster_id` | String | JSON-encoded object mapping each draft slot number to the league roster id that picks from it. |
| `sport` | String | Sport code of the draft (e.g., "nfl"). |
| `start_time` | Int64 | Kickoff time in eastern time zone. |
| `status` | String | Draft status (e.g. 'pre_draft', 'drafting', 'complete'). |
| `type` | String | Draft type (e.g. 'snake', 'linear', 'auction'). |
| `metadata_description` | String | Free-text description of the draft; may be an empty string. |
| `metadata_name` | String | Display name of the draft. |
| `metadata_scoring_type` | String | Scoring format of the league the draft feeds (e.g., "ppr"). |
| `settings_pick_timer` | Int64 | Time allowed per pick, in seconds. |
| `settings_rounds` | Int64 | Number of rounds in the draft. |
| `settings_slots_bn` | Int64 | Number of bench roster slots per team. |
| `settings_slots_def` | Int64 | Number of team defense (DEF) starting slots per team. |
| `settings_slots_flex` | Int64 | Number of flex starting slots per team. |
| `settings_slots_k` | Int64 | Number of kicker (K) starting slots per team. |
| `settings_slots_qb` | Int64 | Number of quarterback (QB) starting slots per team. |
| `settings_slots_rb` | Int64 | Number of running back (RB) starting slots per team. |
| `settings_slots_te` | Int64 | Number of tight end (TE) starting slots per team. |
| `settings_slots_wr` | Int64 | Number of wide receiver (WR) starting slots per team. |
| `settings_teams` | Int64 | Number of teams participating in the draft. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_draft-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_draft-example}

```python
sleeper_draft(draft_id='257270643320426496')
```

## sleeper_draft_picks

Picks of a draft.

**Endpoint URL:** `GET https://api.sleeper.app/v1/draft/{draft_id}/picks`

**Valid URL:** [https://api.sleeper.app/v1/draft/257270643320426496/picks](https://api.sleeper.app/v1/draft/257270643320426496/picks)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `draft_id` | `draft_id` |  | `Y` |  | draft_id path parameter. |

### Returns {#sleeper_draft_picks-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `draft_id` | String | Sleeper draft id the pick belongs to, as a string. |
| `draft_slot` | Int64 | 1-based draft slot of the team that made the pick, its position in the draft order; the draft's slot_to_roster_id maps each slot to a roster. |
| `is_keeper` | String | Flag marking whether the pick was a keeper rather than a fresh draft selection; null when not set. |
| `pick_no` | Int64 | Overall pick number across the whole draft, 1-based (1 = first pick). |
| `picked_by` | String | Sleeper user id of the account that made the pick, as a string. |
| `player_id` | String | Sleeper player id of the drafted player, as a string. |
| `reactions` | String |  |
| `roster_id` | String | League roster id of the team that owns the pick, a small integer slot number within the league. |
| `round` | Int64 | Draft round the pick was made in (1 = first round). |
| `metadata_first_name` | String | First name of the drafted player at the time of the pick (e.g., "David"). |
| `metadata_injury_status` | String | Injury designation of the drafted player as recorded with the pick (e.g., "Out" or "Probable"); an empty string when the player had none. |
| `metadata_last_name` | String | Last name of the drafted player at the time of the pick (e.g., "Johnson"). |
| `metadata_news_updated` | String | Time the player's news was last updated, as a Unix epoch timestamp in milliseconds stored as a string (e.g., "1513007102037"). |
| `metadata_number` | String | Jersey number of the drafted player, as a string (e.g., "31"). |
| `metadata_player_id` | String | Sleeper player id carried in the pick's metadata block, as a string; it matches player_id. |
| `metadata_position` | String | Position abbreviation of the drafted player (e.g., "RB"). |
| `metadata_sport` | String | Sport code of the draft the pick belongs to (e.g., "nfl"). |
| `metadata_status` | String | Roster status of the drafted player when the pick was recorded (e.g., "Injured Reserve"). |
| `metadata_team` | String | Abbreviation of the drafted player's team at the time of the pick (e.g., "ARI"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_draft_picks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_draft_picks-example}

```python
sleeper_draft_picks(draft_id='257270643320426496')
```

## sleeper_drafts

Drafts of a league.

**Endpoint URL:** `GET https://api.sleeper.app/v1/league/{league_id}/drafts`

**Valid URL:** [https://api.sleeper.app/v1/league/289646328504385536/drafts](https://api.sleeper.app/v1/league/289646328504385536/drafts)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | league_id path parameter. |

### Returns {#sleeper_drafts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `created` | Int64 | Time the draft was created, as Unix epoch milliseconds. |
| `creators` | String | JSON-encoded list of Sleeper user ids (as strings) of the users who created the draft. |
| `draft_id` | String | Sleeper draft id, as a string. |
| `draft_order` | String | JSON-encoded object mapping Sleeper user id to that user's draft slot number. |
| `last_message_id` | String | Sleeper id of the most recent message posted in the draft's chat, as a string. |
| `last_message_time` | Int64 | Time of the most recent message in the draft's chat, as Unix epoch milliseconds. |
| `last_picked` | Int64 | Time the most recent pick was made in the draft, as Unix epoch milliseconds. |
| `league_id` | String | Sleeper league id the draft belongs to, as a string. |
| `season` | String | 4 digit number indicating to which season(s) the specified timeframe belongs to. |
| `season_type` | String | REG or POST indicating if the timeframe belongs to regular or post season. |
| `sport` | String | Sport code of the draft (e.g., "nfl"). |
| `start_time` | Int64 | Kickoff time in eastern time zone. |
| `status` | String | Draft status (e.g. 'pre_draft', 'drafting', 'complete'). |
| `type` | String | Draft type (e.g. 'snake', 'linear', 'auction'). |
| `metadata_description` | String | User-entered description of the draft; often an empty string. |
| `metadata_name` | String | Display name of the draft (e.g., "Sleeper Friends League"). |
| `metadata_scoring_type` | String | Scoring format label of the draft (e.g., "ppr"). |
| `settings_cpu_autopick` | Int64 |  |
| `settings_pick_timer` | Int64 | Time allowed per pick, in seconds (e.g., 120). |
| `settings_player_type` | Int64 |  |
| `settings_rounds` | Int64 | Number of rounds in the draft (e.g., 15). |
| `settings_slots_bn` | Int64 | Number of bench roster slots each team drafts for. |
| `settings_slots_def` | Int64 | Number of team defense (DEF) roster slots each team drafts for. |
| `settings_slots_flex` | Int64 | Number of flex roster slots each team drafts for. |
| `settings_slots_qb` | Int64 | Number of quarterback (QB) roster slots each team drafts for. |
| `settings_slots_rb` | Int64 | Number of running back (RB) roster slots each team drafts for. |
| `settings_slots_te` | Int64 | Number of tight end (TE) roster slots each team drafts for. |
| `settings_slots_wr` | Int64 | Number of wide receiver (WR) roster slots each team drafts for. |
| `settings_teams` | Int64 | Number of teams participating in the draft (e.g., 12). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_drafts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_drafts-example}

```python
sleeper_drafts(league_id='289646328504385536')
```
