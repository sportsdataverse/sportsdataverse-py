---
title: MMA — UFC event statistics files (the ones ufc.com polls; runtime only, no key)
sidebar_label: UFC event statistics files (the ones ufc.com polls; runtime only, no key)
description: "MMA — UFC event statistics files (the ones ufc.com polls; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# MMA — UFC event statistics files (the ones ufc.com polls; runtime only, no key)

`sportsdataverse.mma` — 4 endpoints.

> **Note:** Runtime only: each call sends one GET to the statistics files ufc.com's event pages poll. They are undocumented and the UFC's terms do not allow bulk collection, so sdv-py publishes no data from them and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** Event, bout and fighter ids are the UFC's own, not ESPN's. An event page names its id (`1300`); `ufc_event` gives the `fight_id` of each bout.

**See also** (this API family):

- [UFC events](https://www.ufc.com/events) — the event pages these files feed
- [espn_mma_scoreboard](https://py.sportsdataverse.org/docs/mma/) — ESPN's MMA cards and results

## ufc_event

A UFC card: one row per bout with both corners, the referee, the method and the time it ended.

**Endpoint URL:** `GET https://d29dxerjsp82wz.cloudfront.net/api/v3/event/live/{event_id}.json`

**Valid URL:** [https://d29dxerjsp82wz.cloudfront.net/api/v3/event/live/1300.json](https://d29dxerjsp82wz.cloudfront.net/api/v3/event/live/1300.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | UFC event id. |

### Returns {#ufc_event-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | UFC id of the event, the key of the event functions. |
| `event_name` | String | Name of the card. |
| `event_start` | Datetime | Start of the event, UTC. |
| `venue` | String | Arena the card is held in. |
| `city` | String | City the card is held in. |
| `country` | String | Country the card is held in. |
| `fight_id` | Int64 | UFC bout id, the key of ufc_fight_stats. |
| `bout_order` | Int64 | Place on the card; 1 is the main event. |
| `card_segment` | String | Part of the card: Main, Prelims1 or Prelims2. |
| `segment_start` | Datetime | Start of that part of the card, UTC. |
| `broadcaster` | String | Broadcaster of that part of the card. |
| `status` | String | State of the bout, such as Final or Upcoming. |
| `weight_class` | String | Weight class of the bout. |
| `weight_limits` | String | Weight range of the class in pounds. |
| `possible_rounds` | Int64 | Rounds the bout is scheduled for. |
| `red_fighter_id` | Int64 | UFC fighter id of the red corner. |
| `red_mma_id` | Int64 | Second id of the red corner in the feed. |
| `red_name` | String | Fighter in the red corner. |
| `red_outcome` | String | Result for the red corner. |
| `blue_fighter_id` | Int64 | UFC fighter id of the blue corner. |
| `blue_mma_id` | Int64 | Second id of the blue corner in the feed. |
| `blue_name` | String | Fighter in the blue corner. |
| `blue_outcome` | String | Result for the blue corner. |
| `method` | String | How the bout ended, such as KO/TKO, Submission or Decision - Split. |
| `ending_round` | Int64 | Round the bout ended in. |
| `ending_time` | String | Time in the round when the bout ended, M:SS. |
| `ending_strike` | String | Strike that ended the bout. |
| `ending_target` | String | Where the ending strike landed. |
| `ending_position` | String | Position the ending came from. |
| `ending_submission` | String | Submission that ended the bout. |
| `ending_notes` | String | Extra note on the ending, such as Corner Stoppage. |
| `fight_of_the_night` | Boolean | True when the bout won the Fight of the Night bonus. |
| `referee_id` | Int64 | UFC id of the referee. |
| `referee_name` | String | Referee's full name. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ufc_event-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or bout. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ufc_event-example}

```python
ufc_event(event_id=1300)
```

## ufc_fighters

The fighters of a UFC card: one row per fighter per bout with record, measurements, outcome and bonuses.

**Endpoint URL:** `GET https://d29dxerjsp82wz.cloudfront.net/api/v3/event/live/{event_id}.json`

**Valid URL:** [https://d29dxerjsp82wz.cloudfront.net/api/v3/event/live/1300.json](https://d29dxerjsp82wz.cloudfront.net/api/v3/event/live/1300.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | UFC event id. |

### Returns {#ufc_fighters-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | UFC id of the event, the key of the event functions. |
| `fight_id` | Int64 | UFC bout id, the key of ufc_fight_stats. |
| `fighter_id` | Int64 | UFC id of the fighter. |
| `mma_id` | Int64 | Second fighter id the UFC's feed carries. |
| `fighter_name` | String | Fighter's full name. |
| `nickname` | String | Fighter's nickname. |
| `corner` | String | Red or Blue corner. |
| `outcome` | String | Win, Loss, Draw or No Contest. |
| `wins` | Int64 | Career wins listed for the fighter. |
| `losses` | Int64 | Career losses listed for the fighter. |
| `draws` | Int64 | Career draws listed for the fighter. |
| `no_contests` | Int64 | Career no contests listed for the fighter. |
| `birth_date` | Date | Fighter's date of birth. |
| `age` | Int64 | Fighter's age when the file was read, not on fight night. |
| `stance` | String | Orthodox, Southpaw or Switch. |
| `height` | Float64 | Height in inches. |
| `reach` | Float64 | Reach in inches. |
| `weight` | Float64 | Weight listed for the fighter in pounds. |
| `weigh_in` | Float64 | Weight at the official weigh-in in pounds. |
| `born_city` | String | City the fighter was born in. |
| `born_country` | String | Country the fighter was born in. |
| `fighting_out_of_city` | String | City the fighter represents. |
| `fighting_out_of_country` | String | Country the fighter represents. |
| `knockout_of_the_night` | Boolean | True when the fighter won a Knockout of the Night bonus. |
| `submission_of_the_night` | Boolean | True when the fighter won a Submission of the Night bonus. |
| `performance_of_the_night` | Boolean | True when the fighter won a Performance of the Night bonus. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ufc_fighters-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or bout. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ufc_fighters-example}

```python
ufc_fighters(event_id=1300)
```

## ufc_scorecards

The judges' scorecards of a UFC card: one row per judge per fighter.

**Endpoint URL:** `GET https://d29dxerjsp82wz.cloudfront.net/api/v3/event/live/{event_id}.json`

**Valid URL:** [https://d29dxerjsp82wz.cloudfront.net/api/v3/event/live/1300.json](https://d29dxerjsp82wz.cloudfront.net/api/v3/event/live/1300.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | UFC event id. |

### Returns {#ufc_scorecards-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | UFC id of the event, the key of the event functions. |
| `fight_id` | Int64 | UFC bout id, the key of ufc_fight_stats. |
| `judge_id` | Int64 | UFC id of the judge. |
| `judge_name` | String | Judge's full name. |
| `fighter_id` | Int64 | UFC id of the fighter. |
| `score` | Int64 | Judge's total for the fighter over the bout. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ufc_scorecards-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or bout. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ufc_scorecards-example}

```python
ufc_scorecards(event_id=1300)
```

## ufc_fight_stats

One bout's statistics by round and in total: strikes by target and position, takedowns, knockdowns and control time.

**Endpoint URL:** `GET https://d29dxerjsp82wz.cloudfront.net/api/v3/fight/live/{fight_id}.json`

**Valid URL:** [https://d29dxerjsp82wz.cloudfront.net/api/v3/fight/live/12617.json](https://d29dxerjsp82wz.cloudfront.net/api/v3/fight/live/12617.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `fight_id` | `fight_id` |  | `Y` |  | UFC fight id, from ``ufc_event``. |

### Returns {#ufc_fight_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | UFC id of the event, the key of the event functions. |
| `fight_id` | Int64 | UFC bout id, the key of ufc_fight_stats. |
| `fighter_id` | Int64 | UFC id of the fighter. |
| `fighter_name` | String | Fighter's full name. |
| `corner` | String | Red or Blue corner. |
| `round` | Int64 | Round number; null on the row with the whole bout. |
| `knockdowns` | Int64 | Knockdowns scored by the fighter. |
| `total_strikes_attempted` | Int64 | All strikes attempted, significant or not. |
| `total_strikes_landed` | Int64 | All strikes landed, significant or not. |
| `total_head_strikes_attempted` | Int64 | All strikes to the head attempted. |
| `total_head_strikes_landed` | Int64 | All strikes to the head landed. |
| `total_body_strikes_attempted` | Int64 | All strikes to the body attempted. |
| `total_body_strikes_landed` | Int64 | All strikes to the body landed. |
| `total_leg_strikes_attempted` | Int64 | All strikes to the leg attempted. |
| `total_leg_strikes_landed` | Int64 | All strikes to the leg landed. |
| `total_clinch_strikes_attempted` | Int64 | All strikes attempted in the clinch. |
| `total_clinch_strikes_landed` | Int64 | All strikes landed in the clinch. |
| `total_ground_strikes_attempted` | Int64 | All strikes attempted on the ground. |
| `total_ground_strikes_landed` | Int64 | All strikes landed on the ground. |
| `sig_strikes_attempted` | Int64 | Significant strikes attempted. |
| `sig_strikes_landed` | Int64 | Significant strikes landed. |
| `sig_head_strikes_attempted` | Int64 | Significant strikes to the head attempted. |
| `sig_head_strikes_landed` | Int64 | Significant strikes to the head landed. |
| `sig_body_strikes_attempted` | Int64 | Significant strikes to the body attempted. |
| `sig_body_strikes_landed` | Int64 | Significant strikes to the body landed. |
| `sig_leg_strikes_attempted` | Int64 | Significant strikes to the leg attempted. |
| `sig_leg_strikes_landed` | Int64 | Significant strikes to the leg landed. |
| `sig_distance_strikes_attempted` | Int64 | Significant strikes attempted at distance. |
| `sig_distance_strikes_landed` | Int64 | Significant strikes landed at distance. |
| `sig_clinch_strikes_attempted` | Int64 | Significant strikes attempted in the clinch. |
| `sig_clinch_strikes_landed` | Int64 | Significant strikes landed in the clinch. |
| `sig_ground_strikes_attempted` | Int64 | Significant strikes attempted on the ground. |
| `sig_ground_strikes_landed` | Int64 | Significant strikes landed on the ground. |
| `sig_distance_head_strikes_attempted` | Int64 | Significant strikes to the head attempted at distance. |
| `sig_distance_head_strikes_landed` | Int64 | Significant strikes to the head landed at distance. |
| `sig_distance_body_strikes_attempted` | Int64 | Significant strikes to the body attempted at distance. |
| `sig_distance_body_strikes_landed` | Int64 | Significant strikes to the body landed at distance. |
| `sig_distance_leg_strikes_attempted` | Int64 | Significant strikes to the leg attempted at distance. |
| `sig_distance_leg_strikes_landed` | Int64 | Significant strikes to the leg landed at distance. |
| `sig_clinch_head_strikes_attempted` | Int64 | Significant strikes to the head attempted in the clinch. |
| `sig_clinch_head_strikes_landed` | Int64 | Significant strikes to the head landed in the clinch. |
| `sig_clinch_body_strikes_attempted` | Int64 | Significant strikes to the body attempted in the clinch. |
| `sig_clinch_body_strikes_landed` | Int64 | Significant strikes to the body landed in the clinch. |
| `sig_clinch_leg_strikes_attempted` | Int64 | Significant strikes to the leg attempted in the clinch. |
| `sig_clinch_leg_strikes_landed` | Int64 | Significant strikes to the leg landed in the clinch. |
| `sig_ground_head_strikes_attempted` | Int64 | Significant strikes to the head attempted on the ground. |
| `sig_ground_head_strikes_landed` | Int64 | Significant strikes to the head landed on the ground. |
| `sig_ground_body_strikes_attempted` | Int64 | Significant strikes to the body attempted on the ground. |
| `sig_ground_body_strikes_landed` | Int64 | Significant strikes to the body landed on the ground. |
| `sig_ground_leg_strikes_attempted` | Int64 | Significant strikes to the leg attempted on the ground. |
| `sig_ground_leg_strikes_landed` | Int64 | Significant strikes to the leg landed on the ground. |
| `takedowns_attempted` | Int64 | Takedowns the fighter tried. |
| `takedowns_landed` | Int64 | Takedowns the fighter completed. |
| `reversals` | Int64 | Reversals by the fighter. |
| `submissions_attempted` | Int64 | Submissions the fighter tried. |
| `neutral_seconds` | Int64 | Seconds in which neither fighter had control. |
| `standing_seconds` | Int64 | Seconds the bout was standing. |
| `distance_seconds` | Int64 | Seconds the bout was at distance. |
| `clinch_seconds` | Int64 | Seconds the bout was in the clinch. |
| `ground_seconds` | Int64 | Seconds the bout was on the ground. |
| `control_seconds` | Int64 | Seconds the fighter had control. |
| `clinch_control_seconds` | Int64 | Seconds of control in the clinch. |
| `ground_control_seconds` | Int64 | Seconds of control on the ground. |
| `misc_ground_control_seconds` | Int64 | Seconds of ground control in no named position. |
| `guard_control_seconds` | Int64 | Seconds of control from inside the guard. |
| `half_guard_control_seconds` | Int64 | Seconds of control from half guard. |
| `side_control_seconds` | Int64 | Seconds of control from side control. |
| `mount_control_seconds` | Int64 | Seconds of control from mount. |
| `back_control_seconds` | Int64 | Seconds of control from the back. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ufc_fight_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or bout. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ufc_fight_stats-example}

```python
ufc_fight_stats(fight_id=12617)
```
