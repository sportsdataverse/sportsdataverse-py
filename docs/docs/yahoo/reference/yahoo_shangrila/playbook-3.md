---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: team–tennis"
sidebar_label: "Playbook: team–tennis"
sidebar_position: 5
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: team–tennis — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Playbook: team–tennis

**See also** (this API family):

- [cfbfastR](https://cfbfastR.sportsdataverse.org) — R sister package for college football
- [Yahoo Sports](https://sports.yahoo.com) — data origin (unofficial, undocumented endpoints)

## yahoo_playbook_team_social_share

Yahoo shangrila persisted query `playbookTeamSocialShare` -> one row per `teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeamSocialShare`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeamSocialShare](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTeamSocialShare)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |

### Returns {#yahoo_playbook_team_social_share-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `primary_color` | String | Team's main color, as a hex code without the `#`. |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_name` | String | Sport, such as `Football`. |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_team_social_share-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_team_social_share-example}

```python
yahoo_playbook_team_social_share()
```

## yahoo_playbook_tennis_match

One tennis match: players, seeds, set scores, round, venue and surface -> one row. Yahoo sends no point-by-point and no match statistics

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTennisMatch`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTennisMatch?gameId=ten.g.15753055](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playbookTennisMatch?gameId=ten.g.15753055)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | Yahoo match id (e.g. ``ten.g.15753055``), the ``match_id`` column of the match rows. |

### Returns {#yahoo_playbook_tennis_match-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | Yahoo id of the tennis match, such as `ten.g.15746094`. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `status` | String | Status, such as `PREGAME` or `FINAL`. |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `side1_players` | String | JSON-encoded list of the players on the first side listed: one in singles, two in doubles. |
| `side1_seed` | Int64 | Tournament seed of the first side listed. |
| `side2_players` | String | JSON-encoded list of the players on the second side listed: one in singles, two in doubles. |
| `side2_seed` | Int64 | Tournament seed of the second side listed. |
| `winner_ids` | String | JSON-encoded list of the Yahoo player ids of the winning side. |
| `current_set` | String | Set of the tennis match in progress; null once the match is final. |
| `set_scores` | String | JSON-encoded list of the match's sets, each with its number, both sides' games and any tie-break scores. |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `sport_name` | String | Sport, such as `Football`. |
| `tennis_round_round_number` | Int64 | Number of the tournament round, 1 for the first. |
| `tennis_round_display_name` | String | Name of the tournament round, such as `Semifinals`. |
| `tennis_round_display_short_name` | String | Short name of the tournament round, such as `SF`. |
| `tournament_events` | String | JSON-encoded list of the tournament's events, such as men's singles and women's doubles. |
| `tournament_season` | Int64 | Season the tournament belongs to. |
| `tournament_previous_champions` | String | JSON-encoded list of the tournament's previous champions; empty when Yahoo has none. |
| `tournament_display_name` | String | Name of the tournament. |
| `tournament_purse_amount` | Int64 | Prize money of the tournament, such as 115000. |
| `tournament_purse_currency_symbol` | String | Currency symbol of the tournament's prize money, such as `$`. |
| `tournament_surface` | String | Court surface of the tournament, such as `Clay`. |
| `tournament_venue_country` | String | Country of the tournament's venue. |
| `tournament_venue_cover_type` | String | Whether the tournament's venue is covered; null when Yahoo does not send it. |
| `tournament_venue_city` | String | City of the tournament's venue. |
| `tournament_venue_state` | String | State of the tournament's venue; null outside the countries Yahoo gives one for. |
| `tournament_venue_display_name` | String | Name of the tournament's venue. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `league_name` | String | Name of the tour, such as `Women's Tennis Association`. |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_short_name` | String | Short name of the tour, such as `WTA`. |
| `league_sport_name` | String | Sport the league plays, such as `Baseball`. |
| `league_alias` | String | JSON-encoded Yahoo alias object for the league, carrying its site URL and path. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playbook_tennis_match-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playbook_tennis_match-example}

```python
yahoo_playbook_tennis_match(game_id='ten.g.15753055')
```
