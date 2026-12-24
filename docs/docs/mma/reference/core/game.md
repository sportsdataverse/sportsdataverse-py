---
title: "MMA — ESPN core API (v2) — Game: competition–officials"
sidebar_label: "Game: competition–officials"
sidebar_position: 1
description: "MMA — ESPN core API (v2) — Game: competition–officials — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MMA — ESPN core API (v2) — Game: competition–officials

## espn_mma_game_competition

Event competition.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |

### Returns {#espn_mma_game_competition-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | ESPN event id of the card. |
| `bout_id` | Int64 | ESPN competition id of the bout; the wrappers' cid argument. |
| `bout_date` | String | Scheduled start of the bout as ESPN sends it (ISO 8601, UTC). |
| `match_number` | Int64 | Place on the card counted from the top: 1 is the main event. |
| `card_segment` | String | Part of the card (e.g. "Main Card", "Prelims"). |
| `description` | String | Scheduled format (e.g. "5 Rnd (5-5-5-5-5)"). |
| `weight_class_id` | Int64 | ESPN id of the weight class. |
| `weight_class` | String | Weight class (e.g. "Heavyweight"). |
| `scheduled_rounds` | Int64 | Rounds the bout is scheduled for. |
| `round_seconds` | Int64 | Length of a round in seconds. |
| `fighter_1_id` | Int64 | ESPN athlete id of the first fighter ESPN lists. |
| `fighter_2_id` | Int64 | ESPN athlete id of the second fighter ESPN lists. |
| `winner` | Int64 | Fighter who won: 1 for the fighter_1 columns, 2 for fighter_2. Null before a result, and for a draw or a no contest. |
| `venue_id` | Int64 | ESPN numeric identifier of the venue (e.g., 5777). |
| `venue` | String | Full name of the arena the bout is held in. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_competition-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_competition-example}

```python
espn_mma_game_competition(league='ufc', event_id='600061400', cid='401913646')
```

## espn_mma_game_teams

Event competitors.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}/competitors`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/competitors](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/competitors)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |

### Returns {#espn_mma_game_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event competitor resource for this team in the event's competition. |
| `id` | Int64 | ESPN team identifier for the competitor, the same id used in the team resource (e.g., 15). |
| `uid` | String | ESPN universal identifier for the competitor team, composed of sport, league and team ids (e.g., "s:40~l:46~t:15"). |
| `type` | String | Kind of competitor entity, e.g. "team". |
| `order` | Int64 | Zero-based display order of the competitor within the event; the home team is typically 0 and the away team 1. |
| `winner` | Boolean | Whether this competitor won the event (true for the winner, false for the loser). |
| `athlete_$ref` | String | URL of the ESPN Core API fighter. |
| `linescores_$ref` | String | URL of the ESPN Core API resource with this competitor's per-period line scores for the event. |
| `statistics_$ref` | String | URL of the ESPN Core API resource with this competitor's team statistics for the event. |
| `record_$ref` | String | URL of the ESPN Core API resource with this competitor's win-loss record in the event. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_teams-example}

```python
espn_mma_game_teams(league='ufc', event_id='600061400', cid='401913646')
```

## espn_mma_game_team

Event competitor.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}/competitors/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/competitors/4049391](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/competitors/4049391)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `team_id` | `team_id` |  | `Y` |  | Fighter id, the same number as ``athlete_id``. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |

### Returns {#espn_mma_game_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this event competitor (one team's entry in the game), which the row was loaded from. |
| `id` | Int64 | ESPN identifier of the competitor, which is the team's ID within the event. |
| `uid` | String | ESPN universal identifier string for the competitor, composed of sport, league, event and competitor segments. |
| `type` | String | Kind of competitor entity, e.g. "team" for team sports. |
| `order` | Int64 | Display order of the competitor within the event's competitors list, starting at 0. |
| `winner` | Boolean | True if this competitor won the event, false otherwise. |
| `athlete_$ref` | String | URL of the ESPN Core API fighter. |
| `linescores_$ref` | String | URL of the ESPN Core API resource with this competitor's per-period linescores (points scored in each period) for the event. |
| `statistics_$ref` | String | URL of the ESPN Core API resource with this competitor's team statistics for the event. |
| `record_$ref` | String | URL of the ESPN Core API resource with this competitor's win-loss record entries. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_team-example}

```python
espn_mma_game_team(league='ufc', event_id='600061400', team_id='4049391', cid='401913646')
```

## espn_mma_game_team_linescores

Event competitor linescores.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}/competitors/{team_id}/linescores`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/competitors/4049391/linescores](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/competitors/4049391/linescores)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `team_id` | `team_id` |  | `Y` |  | Fighter id, the same number as ``athlete_id``. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |

### Returns {#espn_mma_game_team_linescores-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `judge` | Int64 | Judge's number, 1 to 3. |
| `official_id` | Int64 | ESPN id of the judge. |
| `score` | Int64 | The judge's total for the fighter. |
| `total` | Int64 | The three judges' totals for the fighter added up. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_team_linescores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_team_linescores-example}

```python
espn_mma_game_team_linescores(league='ufc', event_id='600061400', team_id='4049391', cid='401913646')
```

## espn_mma_game_team_statistics

Event competitor statistics.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}/competitors/{team_id}/statistics`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/competitors/4049391/statistics](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/competitors/4049391/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `team_id` | `team_id` |  | `Y` |  | Fighter id, the same number as ``athlete_id``. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |

### Returns {#espn_mma_game_team_statistics-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `split_name` | String | Name of the stat split (Core v2 answers one, "All Splits"). |
| `category_name` | String | ESPN stat category of the row (e.g., "defensive", "general", "offensive"). |
| `stat_name` | String | ESPN stat key in camelCase (e.g., "blocks", "defensiveRebounds"). |
| `stat_abbreviation` | String | Short label of the stat (e.g., "BLK"). |
| `stat_value` | Float64 | Numeric value of the team's stat in this game. |
| `stat_display_value` | String | The value as ESPN displays it (a string, e.g., "7"). |
| `stat_description` | String | ESPN's one-sentence definition of the stat. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_team_statistics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_team_statistics-example}

```python
espn_mma_game_team_statistics(league='ufc', event_id='600061400', team_id='4049391', cid='401913646')
```

## espn_mma_game_odds

Event odds.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}/odds`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/odds](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/odds)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |

### Returns {#espn_mma_game_odds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API odds resource for this event from a single betting provider. |
| `details` | String | Short text summary of the current point spread, giving the favored team's abbreviation and the line (e.g., "MIL -12"). |
| `over_under` | Float64 | Rounds total the over and under prices refer to (e.g. 3.5). |
| `spread` | Float64 | Point spread on the judges' scores, as ESPN sends it. |
| `over_odds` | Float64 | American odds price on the over side of the game total (e.g., -111). |
| `under_odds` | Float64 | American odds price on the under side of the game total (e.g., -111). |
| `links` | String | JSON-encoded list of the provider's betting links. |
| `moneyline_winner` | Boolean | Whether the moneyline bet is flagged as a winner in the provider's grading; false when the bet lost or has not been settled. |
| `spread_winner` | Boolean | Whether the point-spread bet is flagged as a winner in the provider's grading; false when the bet lost or has not been settled. |
| `provider_$ref` | String | URL of the ESPN Core API provider resource for the sportsbook that supplied these odds. |
| `provider_id` | Int64 | ESPN identifier of the odds provider (e.g., 50). |
| `provider_name` | String | Name of the sportsbook supplying the odds (e.g., "BetfairSportsbook"). |
| `provider_priority` | Int64 | Display priority rank of the odds provider; lower numbers are preferred (e.g., 0). |
| `away_athlete_odds_favorite` | Boolean | True when the away fighter is the favorite. |
| `away_athlete_odds_underdog` | Boolean | True when the away fighter is the underdog. |
| `away_athlete_odds_money_line` | Int64 | American moneyline of the away fighter. |
| `away_athlete_odds_spread_odds` | Float64 | American price of the away fighter's spread. |
| `away_athlete_odds_open_favorite` | Boolean | True when the away fighter opened as the favorite. |
| `away_athlete_odds_open_point_spread_alternate_display_value` | String | Opening point spread of the away fighter, on the judges' scores. |
| `away_athlete_odds_open_point_spread_american` | String | Opening point spread of the away fighter, on the judges' scores. |
| `away_athlete_odds_open_spread_value` | Float64 | Opening spread price of the away fighter: decimal odds as a number. |
| `away_athlete_odds_open_spread_display_value` | String | Opening spread price of the away fighter: price as ESPN shows it. |
| `away_athlete_odds_open_spread_alternate_display_value` | String | Opening spread price of the away fighter: price as American odds. |
| `away_athlete_odds_open_spread_decimal` | Float64 | Opening spread price of the away fighter: price as decimal odds. |
| `away_athlete_odds_open_spread_fraction` | String | Opening spread price of the away fighter: price as fractional odds. |
| `away_athlete_odds_open_spread_american` | String | Opening spread price of the away fighter: price as American odds. |
| `away_athlete_odds_open_money_line_value` | Float64 | Opening moneyline of the away fighter: decimal odds as a number. |
| `away_athlete_odds_open_money_line_display_value` | String | Opening moneyline of the away fighter: price as ESPN shows it. |
| `away_athlete_odds_open_money_line_alternate_display_value` | String | Opening moneyline of the away fighter: price as American odds. |
| `away_athlete_odds_open_money_line_decimal` | Float64 | Opening moneyline of the away fighter: price as decimal odds. |
| `away_athlete_odds_open_money_line_fraction` | String | Opening moneyline of the away fighter: price as fractional odds. |
| `away_athlete_odds_open_money_line_american` | String | Opening moneyline of the away fighter: price as American odds. |
| `away_athlete_odds_open_victory_method_ko_tko_dq_value` | Float64 | Opening price on the away fighter winning by a knockout, technical knockout or disqualification: decimal odds as a number. |
| `away_athlete_odds_open_victory_method_ko_tko_dq_display_value` | String | Opening price on the away fighter winning by a knockout, technical knockout or disqualification: price as ESPN shows it. |
| `away_athlete_odds_open_victory_method_ko_tko_dq_alternate_display_value` | String | Opening price on the away fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `away_athlete_odds_open_victory_method_ko_tko_dq_decimal` | Float64 | Opening price on the away fighter winning by a knockout, technical knockout or disqualification: price as decimal odds. |
| `away_athlete_odds_open_victory_method_ko_tko_dq_fraction` | String | Opening price on the away fighter winning by a knockout, technical knockout or disqualification: price as fractional odds. |
| `away_athlete_odds_open_victory_method_ko_tko_dq_american` | String | Opening price on the away fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `away_athlete_odds_open_victory_method_submission_value` | Float64 | Opening price on the away fighter winning by submission: decimal odds as a number. |
| `away_athlete_odds_open_victory_method_submission_display_value` | String | Opening price on the away fighter winning by submission: price as ESPN shows it. |
| `away_athlete_odds_open_victory_method_submission_alternate_display_value` | String | Opening price on the away fighter winning by submission: price as American odds. |
| `away_athlete_odds_open_victory_method_submission_decimal` | Float64 | Opening price on the away fighter winning by submission: price as decimal odds. |
| `away_athlete_odds_open_victory_method_submission_fraction` | String | Opening price on the away fighter winning by submission: price as fractional odds. |
| `away_athlete_odds_open_victory_method_submission_american` | String | Opening price on the away fighter winning by submission: price as American odds. |
| `away_athlete_odds_open_victory_method_points_value` | Float64 | Opening price on the away fighter winning by decision: decimal odds as a number. |
| `away_athlete_odds_open_victory_method_points_display_value` | String | Opening price on the away fighter winning by decision: price as ESPN shows it. |
| `away_athlete_odds_open_victory_method_points_alternate_display_value` | String | Opening price on the away fighter winning by decision: price as American odds. |
| `away_athlete_odds_open_victory_method_points_decimal` | Float64 | Opening price on the away fighter winning by decision: price as decimal odds. |
| `away_athlete_odds_open_victory_method_points_fraction` | String | Opening price on the away fighter winning by decision: price as fractional odds. |
| `away_athlete_odds_open_victory_method_points_american` | String | Opening price on the away fighter winning by decision: price as American odds. |
| `away_athlete_odds_close_point_spread_alternate_display_value` | String | Closing point spread of the away fighter, on the judges' scores. |
| `away_athlete_odds_close_point_spread_american` | String | Closing point spread of the away fighter, on the judges' scores. |
| `away_athlete_odds_close_spread_value` | Float64 | Closing spread price of the away fighter: decimal odds as a number. |
| `away_athlete_odds_close_spread_display_value` | String | Closing spread price of the away fighter: price as ESPN shows it. |
| `away_athlete_odds_close_spread_alternate_display_value` | String | Closing spread price of the away fighter: price as American odds. |
| `away_athlete_odds_close_spread_decimal` | Float64 | Closing spread price of the away fighter: price as decimal odds. |
| `away_athlete_odds_close_spread_fraction` | String | Closing spread price of the away fighter: price as fractional odds. |
| `away_athlete_odds_close_spread_american` | String | Closing spread price of the away fighter: price as American odds. |
| `away_athlete_odds_close_money_line_value` | Float64 | Closing moneyline of the away fighter: decimal odds as a number. |
| `away_athlete_odds_close_money_line_display_value` | String | Closing moneyline of the away fighter: price as ESPN shows it. |
| `away_athlete_odds_close_money_line_alternate_display_value` | String | Closing moneyline of the away fighter: price as American odds. |
| `away_athlete_odds_close_money_line_decimal` | Float64 | Closing moneyline of the away fighter: price as decimal odds. |
| `away_athlete_odds_close_money_line_fraction` | String | Closing moneyline of the away fighter: price as fractional odds. |
| `away_athlete_odds_close_money_line_american` | String | Closing moneyline of the away fighter: price as American odds. |
| `away_athlete_odds_close_victory_method_ko_tko_dq_value` | Float64 | Closing price on the away fighter winning by a knockout, technical knockout or disqualification: decimal odds as a number. |
| `away_athlete_odds_close_victory_method_ko_tko_dq_display_value` | String | Closing price on the away fighter winning by a knockout, technical knockout or disqualification: price as ESPN shows it. |
| `away_athlete_odds_close_victory_method_ko_tko_dq_alternate_display_value` | String | Closing price on the away fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `away_athlete_odds_close_victory_method_ko_tko_dq_decimal` | Float64 | Closing price on the away fighter winning by a knockout, technical knockout or disqualification: price as decimal odds. |
| `away_athlete_odds_close_victory_method_ko_tko_dq_fraction` | String | Closing price on the away fighter winning by a knockout, technical knockout or disqualification: price as fractional odds. |
| `away_athlete_odds_close_victory_method_ko_tko_dq_american` | String | Closing price on the away fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `away_athlete_odds_close_victory_method_submission_value` | Float64 | Closing price on the away fighter winning by submission: decimal odds as a number. |
| `away_athlete_odds_close_victory_method_submission_display_value` | String | Closing price on the away fighter winning by submission: price as ESPN shows it. |
| `away_athlete_odds_close_victory_method_submission_alternate_display_value` | String | Closing price on the away fighter winning by submission: price as American odds. |
| `away_athlete_odds_close_victory_method_submission_decimal` | Float64 | Closing price on the away fighter winning by submission: price as decimal odds. |
| `away_athlete_odds_close_victory_method_submission_fraction` | String | Closing price on the away fighter winning by submission: price as fractional odds. |
| `away_athlete_odds_close_victory_method_submission_american` | String | Closing price on the away fighter winning by submission: price as American odds. |
| `away_athlete_odds_close_victory_method_points_value` | Float64 | Closing price on the away fighter winning by decision: decimal odds as a number. |
| `away_athlete_odds_close_victory_method_points_display_value` | String | Closing price on the away fighter winning by decision: price as ESPN shows it. |
| `away_athlete_odds_close_victory_method_points_alternate_display_value` | String | Closing price on the away fighter winning by decision: price as American odds. |
| `away_athlete_odds_close_victory_method_points_decimal` | Float64 | Closing price on the away fighter winning by decision: price as decimal odds. |
| `away_athlete_odds_close_victory_method_points_fraction` | String | Closing price on the away fighter winning by decision: price as fractional odds. |
| `away_athlete_odds_close_victory_method_points_american` | String | Closing price on the away fighter winning by decision: price as American odds. |
| `away_athlete_odds_current_point_spread_alternate_display_value` | String | Current point spread of the away fighter, on the judges' scores. |
| `away_athlete_odds_current_point_spread_american` | String | Current point spread of the away fighter, on the judges' scores. |
| `away_athlete_odds_current_spread_value` | Float64 | Current spread price of the away fighter: decimal odds as a number. |
| `away_athlete_odds_current_spread_display_value` | String | Current spread price of the away fighter: price as ESPN shows it. |
| `away_athlete_odds_current_spread_alternate_display_value` | String | Current spread price of the away fighter: price as American odds. |
| `away_athlete_odds_current_spread_decimal` | Float64 | Current spread price of the away fighter: price as decimal odds. |
| `away_athlete_odds_current_spread_fraction` | String | Current spread price of the away fighter: price as fractional odds. |
| `away_athlete_odds_current_spread_american` | String | Current spread price of the away fighter: price as American odds. |
| `away_athlete_odds_current_money_line_value` | Float64 | Current moneyline of the away fighter: decimal odds as a number. |
| `away_athlete_odds_current_money_line_display_value` | String | Current moneyline of the away fighter: price as ESPN shows it. |
| `away_athlete_odds_current_money_line_alternate_display_value` | String | Current moneyline of the away fighter: price as American odds. |
| `away_athlete_odds_current_money_line_decimal` | Float64 | Current moneyline of the away fighter: price as decimal odds. |
| `away_athlete_odds_current_money_line_fraction` | String | Current moneyline of the away fighter: price as fractional odds. |
| `away_athlete_odds_current_money_line_american` | String | Current moneyline of the away fighter: price as American odds. |
| `away_athlete_odds_current_victory_method_ko_tko_dq_value` | Float64 | Current price on the away fighter winning by a knockout, technical knockout or disqualification: decimal odds as a number. |
| `away_athlete_odds_current_victory_method_ko_tko_dq_display_value` | String | Current price on the away fighter winning by a knockout, technical knockout or disqualification: price as ESPN shows it. |
| `away_athlete_odds_current_victory_method_ko_tko_dq_alternate_display_value` | String | Current price on the away fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `away_athlete_odds_current_victory_method_ko_tko_dq_decimal` | Float64 | Current price on the away fighter winning by a knockout, technical knockout or disqualification: price as decimal odds. |
| `away_athlete_odds_current_victory_method_ko_tko_dq_fraction` | String | Current price on the away fighter winning by a knockout, technical knockout or disqualification: price as fractional odds. |
| `away_athlete_odds_current_victory_method_ko_tko_dq_american` | String | Current price on the away fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `away_athlete_odds_current_victory_method_submission_value` | Float64 | Current price on the away fighter winning by submission: decimal odds as a number. |
| `away_athlete_odds_current_victory_method_submission_display_value` | String | Current price on the away fighter winning by submission: price as ESPN shows it. |
| `away_athlete_odds_current_victory_method_submission_alternate_display_value` | String | Current price on the away fighter winning by submission: price as American odds. |
| `away_athlete_odds_current_victory_method_submission_decimal` | Float64 | Current price on the away fighter winning by submission: price as decimal odds. |
| `away_athlete_odds_current_victory_method_submission_fraction` | String | Current price on the away fighter winning by submission: price as fractional odds. |
| `away_athlete_odds_current_victory_method_submission_american` | String | Current price on the away fighter winning by submission: price as American odds. |
| `away_athlete_odds_current_victory_method_points_value` | Float64 | Current price on the away fighter winning by decision: decimal odds as a number. |
| `away_athlete_odds_current_victory_method_points_display_value` | String | Current price on the away fighter winning by decision: price as ESPN shows it. |
| `away_athlete_odds_current_victory_method_points_alternate_display_value` | String | Current price on the away fighter winning by decision: price as American odds. |
| `away_athlete_odds_current_victory_method_points_decimal` | Float64 | Current price on the away fighter winning by decision: price as decimal odds. |
| `away_athlete_odds_current_victory_method_points_fraction` | String | Current price on the away fighter winning by decision: price as fractional odds. |
| `away_athlete_odds_current_victory_method_points_american` | String | Current price on the away fighter winning by decision: price as American odds. |
| `away_athlete_odds_athlete_$ref` | String | URL of the ESPN Core API away fighter; ESPN's home and away here only tell the two fighters apart. |
| `home_athlete_odds_favorite` | Boolean | True when the home fighter is the favorite. |
| `home_athlete_odds_underdog` | Boolean | True when the home fighter is the underdog. |
| `home_athlete_odds_money_line` | Int64 | American moneyline of the home fighter. |
| `home_athlete_odds_spread_odds` | Float64 | American price of the home fighter's spread. |
| `home_athlete_odds_open_favorite` | Boolean | True when the home fighter opened as the favorite. |
| `home_athlete_odds_open_point_spread_alternate_display_value` | String | Opening point spread of the home fighter, on the judges' scores. |
| `home_athlete_odds_open_point_spread_american` | String | Opening point spread of the home fighter, on the judges' scores. |
| `home_athlete_odds_open_spread_value` | Float64 | Opening spread price of the home fighter: decimal odds as a number. |
| `home_athlete_odds_open_spread_display_value` | String | Opening spread price of the home fighter: price as ESPN shows it. |
| `home_athlete_odds_open_spread_alternate_display_value` | String | Opening spread price of the home fighter: price as American odds. |
| `home_athlete_odds_open_spread_decimal` | Float64 | Opening spread price of the home fighter: price as decimal odds. |
| `home_athlete_odds_open_spread_fraction` | String | Opening spread price of the home fighter: price as fractional odds. |
| `home_athlete_odds_open_spread_american` | String | Opening spread price of the home fighter: price as American odds. |
| `home_athlete_odds_open_money_line_value` | Float64 | Opening moneyline of the home fighter: decimal odds as a number. |
| `home_athlete_odds_open_money_line_display_value` | String | Opening moneyline of the home fighter: price as ESPN shows it. |
| `home_athlete_odds_open_money_line_alternate_display_value` | String | Opening moneyline of the home fighter: price as American odds. |
| `home_athlete_odds_open_money_line_decimal` | Float64 | Opening moneyline of the home fighter: price as decimal odds. |
| `home_athlete_odds_open_money_line_fraction` | String | Opening moneyline of the home fighter: price as fractional odds. |
| `home_athlete_odds_open_money_line_american` | String | Opening moneyline of the home fighter: price as American odds. |
| `home_athlete_odds_open_victory_method_ko_tko_dq_value` | Float64 | Opening price on the home fighter winning by a knockout, technical knockout or disqualification: decimal odds as a number. |
| `home_athlete_odds_open_victory_method_ko_tko_dq_display_value` | String | Opening price on the home fighter winning by a knockout, technical knockout or disqualification: price as ESPN shows it. |
| `home_athlete_odds_open_victory_method_ko_tko_dq_alternate_display_value` | String | Opening price on the home fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `home_athlete_odds_open_victory_method_ko_tko_dq_decimal` | Float64 | Opening price on the home fighter winning by a knockout, technical knockout or disqualification: price as decimal odds. |
| `home_athlete_odds_open_victory_method_ko_tko_dq_fraction` | String | Opening price on the home fighter winning by a knockout, technical knockout or disqualification: price as fractional odds. |
| `home_athlete_odds_open_victory_method_ko_tko_dq_american` | String | Opening price on the home fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `home_athlete_odds_open_victory_method_submission_value` | Float64 | Opening price on the home fighter winning by submission: decimal odds as a number. |
| `home_athlete_odds_open_victory_method_submission_display_value` | String | Opening price on the home fighter winning by submission: price as ESPN shows it. |
| `home_athlete_odds_open_victory_method_submission_alternate_display_value` | String | Opening price on the home fighter winning by submission: price as American odds. |
| `home_athlete_odds_open_victory_method_submission_decimal` | Float64 | Opening price on the home fighter winning by submission: price as decimal odds. |
| `home_athlete_odds_open_victory_method_submission_fraction` | String | Opening price on the home fighter winning by submission: price as fractional odds. |
| `home_athlete_odds_open_victory_method_submission_american` | String | Opening price on the home fighter winning by submission: price as American odds. |
| `home_athlete_odds_open_victory_method_points_value` | Float64 | Opening price on the home fighter winning by decision: decimal odds as a number. |
| `home_athlete_odds_open_victory_method_points_display_value` | String | Opening price on the home fighter winning by decision: price as ESPN shows it. |
| `home_athlete_odds_open_victory_method_points_alternate_display_value` | String | Opening price on the home fighter winning by decision: price as American odds. |
| `home_athlete_odds_open_victory_method_points_decimal` | Float64 | Opening price on the home fighter winning by decision: price as decimal odds. |
| `home_athlete_odds_open_victory_method_points_fraction` | String | Opening price on the home fighter winning by decision: price as fractional odds. |
| `home_athlete_odds_open_victory_method_points_american` | String | Opening price on the home fighter winning by decision: price as American odds. |
| `home_athlete_odds_close_point_spread_alternate_display_value` | String | Closing point spread of the home fighter, on the judges' scores. |
| `home_athlete_odds_close_point_spread_american` | String | Closing point spread of the home fighter, on the judges' scores. |
| `home_athlete_odds_close_spread_value` | Float64 | Closing spread price of the home fighter: decimal odds as a number. |
| `home_athlete_odds_close_spread_display_value` | String | Closing spread price of the home fighter: price as ESPN shows it. |
| `home_athlete_odds_close_spread_alternate_display_value` | String | Closing spread price of the home fighter: price as American odds. |
| `home_athlete_odds_close_spread_decimal` | Float64 | Closing spread price of the home fighter: price as decimal odds. |
| `home_athlete_odds_close_spread_fraction` | String | Closing spread price of the home fighter: price as fractional odds. |
| `home_athlete_odds_close_spread_american` | String | Closing spread price of the home fighter: price as American odds. |
| `home_athlete_odds_close_money_line_value` | Float64 | Closing moneyline of the home fighter: decimal odds as a number. |
| `home_athlete_odds_close_money_line_display_value` | String | Closing moneyline of the home fighter: price as ESPN shows it. |
| `home_athlete_odds_close_money_line_alternate_display_value` | String | Closing moneyline of the home fighter: price as American odds. |
| `home_athlete_odds_close_money_line_decimal` | Float64 | Closing moneyline of the home fighter: price as decimal odds. |
| `home_athlete_odds_close_money_line_fraction` | String | Closing moneyline of the home fighter: price as fractional odds. |
| `home_athlete_odds_close_money_line_american` | String | Closing moneyline of the home fighter: price as American odds. |
| `home_athlete_odds_close_victory_method_ko_tko_dq_value` | Float64 | Closing price on the home fighter winning by a knockout, technical knockout or disqualification: decimal odds as a number. |
| `home_athlete_odds_close_victory_method_ko_tko_dq_display_value` | String | Closing price on the home fighter winning by a knockout, technical knockout or disqualification: price as ESPN shows it. |
| `home_athlete_odds_close_victory_method_ko_tko_dq_alternate_display_value` | String | Closing price on the home fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `home_athlete_odds_close_victory_method_ko_tko_dq_decimal` | Float64 | Closing price on the home fighter winning by a knockout, technical knockout or disqualification: price as decimal odds. |
| `home_athlete_odds_close_victory_method_ko_tko_dq_fraction` | String | Closing price on the home fighter winning by a knockout, technical knockout or disqualification: price as fractional odds. |
| `home_athlete_odds_close_victory_method_ko_tko_dq_american` | String | Closing price on the home fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `home_athlete_odds_close_victory_method_submission_value` | Float64 | Closing price on the home fighter winning by submission: decimal odds as a number. |
| `home_athlete_odds_close_victory_method_submission_display_value` | String | Closing price on the home fighter winning by submission: price as ESPN shows it. |
| `home_athlete_odds_close_victory_method_submission_alternate_display_value` | String | Closing price on the home fighter winning by submission: price as American odds. |
| `home_athlete_odds_close_victory_method_submission_decimal` | Float64 | Closing price on the home fighter winning by submission: price as decimal odds. |
| `home_athlete_odds_close_victory_method_submission_fraction` | String | Closing price on the home fighter winning by submission: price as fractional odds. |
| `home_athlete_odds_close_victory_method_submission_american` | String | Closing price on the home fighter winning by submission: price as American odds. |
| `home_athlete_odds_close_victory_method_points_value` | Float64 | Closing price on the home fighter winning by decision: decimal odds as a number. |
| `home_athlete_odds_close_victory_method_points_display_value` | String | Closing price on the home fighter winning by decision: price as ESPN shows it. |
| `home_athlete_odds_close_victory_method_points_alternate_display_value` | String | Closing price on the home fighter winning by decision: price as American odds. |
| `home_athlete_odds_close_victory_method_points_decimal` | Float64 | Closing price on the home fighter winning by decision: price as decimal odds. |
| `home_athlete_odds_close_victory_method_points_fraction` | String | Closing price on the home fighter winning by decision: price as fractional odds. |
| `home_athlete_odds_close_victory_method_points_american` | String | Closing price on the home fighter winning by decision: price as American odds. |
| `home_athlete_odds_current_point_spread_alternate_display_value` | String | Current point spread of the home fighter, on the judges' scores. |
| `home_athlete_odds_current_point_spread_american` | String | Current point spread of the home fighter, on the judges' scores. |
| `home_athlete_odds_current_spread_value` | Float64 | Current spread price of the home fighter: decimal odds as a number. |
| `home_athlete_odds_current_spread_display_value` | String | Current spread price of the home fighter: price as ESPN shows it. |
| `home_athlete_odds_current_spread_alternate_display_value` | String | Current spread price of the home fighter: price as American odds. |
| `home_athlete_odds_current_spread_decimal` | Float64 | Current spread price of the home fighter: price as decimal odds. |
| `home_athlete_odds_current_spread_fraction` | String | Current spread price of the home fighter: price as fractional odds. |
| `home_athlete_odds_current_spread_american` | String | Current spread price of the home fighter: price as American odds. |
| `home_athlete_odds_current_money_line_value` | Float64 | Current moneyline of the home fighter: decimal odds as a number. |
| `home_athlete_odds_current_money_line_display_value` | String | Current moneyline of the home fighter: price as ESPN shows it. |
| `home_athlete_odds_current_money_line_alternate_display_value` | String | Current moneyline of the home fighter: price as American odds. |
| `home_athlete_odds_current_money_line_decimal` | Float64 | Current moneyline of the home fighter: price as decimal odds. |
| `home_athlete_odds_current_money_line_fraction` | String | Current moneyline of the home fighter: price as fractional odds. |
| `home_athlete_odds_current_money_line_american` | String | Current moneyline of the home fighter: price as American odds. |
| `home_athlete_odds_current_victory_method_ko_tko_dq_value` | Float64 | Current price on the home fighter winning by a knockout, technical knockout or disqualification: decimal odds as a number. |
| `home_athlete_odds_current_victory_method_ko_tko_dq_display_value` | String | Current price on the home fighter winning by a knockout, technical knockout or disqualification: price as ESPN shows it. |
| `home_athlete_odds_current_victory_method_ko_tko_dq_alternate_display_value` | String | Current price on the home fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `home_athlete_odds_current_victory_method_ko_tko_dq_decimal` | Float64 | Current price on the home fighter winning by a knockout, technical knockout or disqualification: price as decimal odds. |
| `home_athlete_odds_current_victory_method_ko_tko_dq_fraction` | String | Current price on the home fighter winning by a knockout, technical knockout or disqualification: price as fractional odds. |
| `home_athlete_odds_current_victory_method_ko_tko_dq_american` | String | Current price on the home fighter winning by a knockout, technical knockout or disqualification: price as American odds. |
| `home_athlete_odds_current_victory_method_submission_value` | Float64 | Current price on the home fighter winning by submission: decimal odds as a number. |
| `home_athlete_odds_current_victory_method_submission_display_value` | String | Current price on the home fighter winning by submission: price as ESPN shows it. |
| `home_athlete_odds_current_victory_method_submission_alternate_display_value` | String | Current price on the home fighter winning by submission: price as American odds. |
| `home_athlete_odds_current_victory_method_submission_decimal` | Float64 | Current price on the home fighter winning by submission: price as decimal odds. |
| `home_athlete_odds_current_victory_method_submission_fraction` | String | Current price on the home fighter winning by submission: price as fractional odds. |
| `home_athlete_odds_current_victory_method_submission_american` | String | Current price on the home fighter winning by submission: price as American odds. |
| `home_athlete_odds_current_victory_method_points_value` | Float64 | Current price on the home fighter winning by decision: decimal odds as a number. |
| `home_athlete_odds_current_victory_method_points_display_value` | String | Current price on the home fighter winning by decision: price as ESPN shows it. |
| `home_athlete_odds_current_victory_method_points_alternate_display_value` | String | Current price on the home fighter winning by decision: price as American odds. |
| `home_athlete_odds_current_victory_method_points_decimal` | Float64 | Current price on the home fighter winning by decision: price as decimal odds. |
| `home_athlete_odds_current_victory_method_points_fraction` | String | Current price on the home fighter winning by decision: price as fractional odds. |
| `home_athlete_odds_current_victory_method_points_american` | String | Current price on the home fighter winning by decision: price as American odds. |
| `home_athlete_odds_athlete_$ref` | String | URL of the ESPN Core API home fighter; ESPN's home and away here only tell the two fighters apart. |
| `open_over_value` | Float64 | Opening price on the over bet as a numeric decimal-odds value (e.g., 1.83). |
| `open_over_display_value` | String | Opening price on the over bet in fractional-odds display form (e.g., "5/6"). |
| `open_over_alternate_display_value` | String | Opening price on the over bet in American-odds display form (e.g., "-120"). |
| `open_over_decimal` | Float64 | Opening price on the over bet as decimal odds (e.g., 1.83). |
| `open_over_fraction` | String | Opening price on the over bet as fractional odds (e.g., "5/6"). |
| `open_over_american` | String | Opening price on the over bet as an American-odds string (e.g., "-120"). |
| `open_under_value` | Float64 | Opening price on the under bet as a numeric decimal-odds value (e.g., 1.83). |
| `open_under_display_value` | String | Opening price on the under bet in fractional-odds display form (e.g., "5/6"). |
| `open_under_alternate_display_value` | String | Opening price on the under bet in American-odds display form (e.g., "-120"). |
| `open_under_decimal` | Float64 | Opening price on the under bet as decimal odds (e.g., 1.83). |
| `open_under_fraction` | String | Opening price on the under bet as fractional odds (e.g., "5/6"). |
| `open_under_american` | String | Opening price on the under bet as an American-odds string (e.g., "-120"). |
| `open_total_alternate_display_value` | String | Opening game total points line in display form (e.g., "229"). |
| `open_total_american` | String | Opening game total points line as a string (e.g., "229"). |
| `close_over_value` | Float64 | Closing price on the over bet as a numeric decimal-odds value (e.g., 1.9). |
| `close_over_display_value` | String | Closing price on the over bet in fractional-odds display form (e.g., "100/111"). |
| `close_over_alternate_display_value` | String | Closing price on the over bet in American-odds display form (e.g., "-111"). |
| `close_over_decimal` | Float64 | Closing price on the over bet as decimal odds (e.g., 1.9). |
| `close_over_fraction` | String | Closing price on the over bet as fractional odds (e.g., "100/111"). |
| `close_over_american` | String | Closing price on the over bet as an American-odds string (e.g., "-111"). |
| `close_under_value` | Float64 | Closing price on the under bet as a numeric decimal-odds value (e.g., 1.9). |
| `close_under_display_value` | String | Closing price on the under bet in fractional-odds display form (e.g., "100/111"). |
| `close_under_alternate_display_value` | String | Closing price on the under bet in American-odds display form (e.g., "-111"). |
| `close_under_decimal` | Float64 | Closing price on the under bet as decimal odds (e.g., 1.9). |
| `close_under_fraction` | String | Closing price on the under bet as fractional odds (e.g., "100/111"). |
| `close_under_american` | String | Closing price on the under bet as an American-odds string (e.g., "-111"). |
| `close_total_alternate_display_value` | String | Closing game total points line in display form (e.g., "227"). |
| `close_total_american` | String | Closing game total points line as a string (e.g., "227"). |
| `current_over_value` | Float64 | Current price on the over bet as a numeric decimal-odds value (e.g., 1.9). |
| `current_over_display_value` | String | Current price on the over bet in fractional-odds display form (e.g., "100/111"). |
| `current_over_alternate_display_value` | String | Current price on the over bet in American-odds display form (e.g., "-111"). |
| `current_over_decimal` | Float64 | Current price on the over bet as decimal odds (e.g., 1.9). |
| `current_over_fraction` | String | Current price on the over bet as fractional odds (e.g., "100/111"). |
| `current_over_american` | String | Current price on the over bet as an American-odds string (e.g., "-111"). |
| `current_under_value` | Float64 | Current price on the under bet as a numeric decimal-odds value (e.g., 1.9). |
| `current_under_display_value` | String | Current price on the under bet in fractional-odds display form (e.g., "100/111"). |
| `current_under_alternate_display_value` | String | Current price on the under bet in American-odds display form (e.g., "-111"). |
| `current_under_decimal` | Float64 | Current price on the under bet as decimal odds (e.g., 1.9). |
| `current_under_fraction` | String | Current price on the under bet as fractional odds (e.g., "100/111"). |
| `current_under_american` | String | Current price on the under bet as an American-odds string (e.g., "-111"). |
| `current_total_alternate_display_value` | String | Current game total points line in display form (e.g., "227"). |
| `current_total_american` | String | Current game total points line as a string (e.g., "227"). |
| `prop_bets_$ref` | String | URL of the ESPN Core API prop-bets resource for this event and provider. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_odds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_odds-example}

```python
espn_mma_game_odds(league='ufc', event_id='600061400', cid='401913646')
```

## espn_mma_game_plays

Event plays.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}/plays`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/plays?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/plays?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_mma_game_plays-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this individual play within the event's plays collection. |
| `id` | Int64 | ESPN identifier for the play, built from the event id plus a play sequence suffix. |
| `sequence_number` | String | Sequence number ordering the plays within the event, stored as text (e.g., "4"). |
| `type_id` | Int64 | ESPN identifier of the play type (e.g., 615 for a jump ball). |
| `type_text` | String | Name of the play type (e.g., "Jumpball"). |
| `away_score` | Int64 | Away team's score immediately after this play. |
| `home_score` | Int64 | Home team's score immediately after this play. |
| `period_number` | Int64 | Number of the period in which the play occurred (e.g., 1 for the first quarter). |
| `clock_value` | Float64 | Game clock remaining in the period when the play occurred, in seconds (e.g., 720.0). |
| `clock_display_value` | String | Game clock remaining in the period when the play occurred, as a minutes:seconds string (e.g., "12:00"). |
| `scoring_play` | Boolean | Whether the play resulted in points being scored. |
| `wallclock` | String | UTC wall-clock timestamp of when the play occurred, in ISO 8601 form (e.g., "2023-11-09T01:10:45Z"). |
| `team_id` | Int64 | ESPN id of the team making the play, read from the play's team link. |
| `athlete_id` | Int64 | ESPN id of the first player ESPN lists on the play. The order is ESPN's and differs by sport and play type. First come the passer, rusher or kicker (football), the shooter or the player coming in (basketball), the shooter or faceoff winner (hockey), the pitcher (baseball), the scorer, fouler or player coming on (soccer). |
| `athlete2_id` | Int64 | ESPN id of the second player ESPN lists on the play, if any. For example the receiver or tackler (football), the player who assisted, blocked or went out (basketball), the goalkeeper on a save (hockey), the batter (baseball), the player who assisted, was fouled or went off (soccer). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_plays-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_plays-example}

```python
espn_mma_game_plays(league='ufc', event_id='600061400', cid='401913646')
```

## espn_mma_game_play

Event play.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}/plays/{play_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/plays/26827](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/plays/26827)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `play_id` | `play_id` |  | `Y` |  | Play id, from the bout's plays. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |

### Returns {#espn_mma_game_play-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this play within its event. |
| `id` | Int64 | Unique ESPN identifier for the play, built from the event id plus a play suffix (e.g., 4015847934). |
| `sequence_number` | String | Ordering number of the play within the game, stored as text; sorts plays chronologically. |
| `away_score` | Int64 | Away team's score immediately after this play. |
| `home_score` | Int64 | Home team's score immediately after this play. |
| `scoring_play` | Boolean | Whether the play resulted in points being scored. |
| `wallclock` | String | UTC timestamp of when the play happened in real time (e.g., "2023-11-09T01:10:45Z"). |
| `type_id` | Int64 | ESPN identifier for the play type (e.g., 615 for a jump ball). |
| `type_text` | String | Name of the play type (e.g., "Jumpball"). |
| `period_number` | Int64 | Number of the period (quarter, half or period, by sport) in which the play occurred; overtime periods continue the count. |
| `clock_value` | Float64 | Game clock remaining in the period when the play occurred, in seconds (e.g., 720.0). |
| `clock_display_value` | String | Game clock remaining in the period when the play occurred, as displayed (e.g., "12:00"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_play-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_play-example}

```python
espn_mma_game_play(league='ufc', event_id='600061400', play_id='26827', cid='401913646')
```

## espn_mma_game_status

Event status.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}/status`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/status](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/status)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |

### Returns {#espn_mma_game_status-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event status resource for this event (the status of one game). |
| `clock` | Float64 | Seconds remaining on the game clock in the current period, as a number (e.g., 0.0 when a period has ended). |
| `display_clock` | String | Game clock formatted for display (e.g., "0.0"). |
| `period` | Int64 | Number of the period the game is in or ended in (e.g., 4 for the fourth quarter). |
| `featured` | Boolean | ESPN's flag for a featured bout. |
| `type_id` | Int64 | ESPN numeric identifier of the status type (e.g., 3 for a final game). |
| `type_name` | String | ESPN constant name of the status type (e.g., "STATUS_FINAL"). |
| `type_state` | String | Coarse game state: "pre" for not started, "in" for in progress, "post" for finished (e.g., "post"). |
| `type_completed` | Boolean | Whether the game has finished (true once the status is final). |
| `type_description` | String | Short description of the event status (e.g., "Final"). |
| `type_detail` | String | Detailed status text shown for the event (e.g., "Final"). |
| `type_short_detail` | String | Abbreviated status text for compact display (e.g., "Final"). |
| `result_id` | Int64 | ESPN id of the result type. |
| `result_name` | String | Result type (e.g. "decision---unanimous", "kotko"). |
| `result_display_name` | String | Result type as ESPN shows it (e.g. "Decision - Unanimous"). |
| `result_short_display_name` | String | Short result type (e.g. "U Dec"). |
| `result_description` | String | Finishing technique (e.g. "Punches"). |
| `result_display_description` | String | Finishing technique as ESPN shows it. |
| `result_target_id` | Int64 | ESPN id of the target of the finish. |
| `result_target_name` | String | Target of the finish (e.g. "head"). |
| `result_target_description` | String | Target in words. |
| `result_target_display_description` | String | Target as ESPN shows it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_status-example}

```python
espn_mma_game_status(league='ufc', event_id='600061400', cid='401913646')
```

## espn_mma_game_officials

Event officials.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}/officials`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/officials](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/officials)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |

### Returns {#espn_mma_game_officials-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this official's assignment to the event (the event-official record). |
| `id` | Int64 | ESPN numeric identifier for the game official. |
| `first_name` | String | Official's given name (e.g., "Rodney"). |
| `last_name` | String | Official's family name (e.g., "Mott"). |
| `order` | Int64 | Position of the official in the event's officiating crew listing, starting at 1. |
| `position_name` | String | Name of the official's role in the game (e.g., "Referee"). |
| `position_display_name` | String | Display label for the official's role in the game (e.g., "Referee"). |
| `position_id` | Int64 | ESPN numeric identifier for the official's role (e.g., 40 for Referee). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_officials-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_officials-example}

```python
espn_mma_game_officials(league='ufc', event_id='600061400', cid='401913646')
```
