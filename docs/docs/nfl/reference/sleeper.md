---
title: NFL — Sleeper fantasy API v1 (api.sleeper.app)
sidebar_label: Sleeper fantasy API v1 (api.sleeper.app)
description: "NFL — Sleeper fantasy API v1 (api.sleeper.app) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 14
toc_max_heading_level: 2
---
# NFL — Sleeper fantasy API v1 (api.sleeper.app)

`sportsdataverse.nfl` — 15 endpoints.

**See also** (this API family):

- [Sleeper API docs](https://docs.sleeper.com/) — official route reference (keyless, read-only, ~1000 req/min; fetch /players/nfl at most once a day)

## Draft

| Function | Summary |
|---|---|
| [sleeper_draft](sleeper/draft.md#sleeper_draft) | A draft. |
| [sleeper_draft_picks](sleeper/draft.md#sleeper_draft_picks) | Picks of a draft. |
| [sleeper_drafts](sleeper/draft.md#sleeper_drafts) | Drafts of a league. |

## Other

| Function | Summary |
|---|---|
| [sleeper_league](sleeper/other.md#sleeper_league) | A league. |
| [sleeper_matchups](sleeper/other.md#sleeper_matchups) | Matchups for a week. |
| [sleeper_players](sleeper/other.md#sleeper_players) | All NFL players (large; fetch at most once per day). Most players have no gsis_id here; to join nflverse data use the sleeper_id of load_nfl_ff_playerids(). |
| [sleeper_rosters](sleeper/other.md#sleeper_rosters) | Rosters in a league. |
| [sleeper_state](sleeper/other.md#sleeper_state) | Current NFL week and season state. |
| [sleeper_traded_picks](sleeper/other.md#sleeper_traded_picks) | Traded draft picks. |
| [sleeper_transactions](sleeper/other.md#sleeper_transactions) | Transactions for a week. |
| [sleeper_trending_adds](sleeper/other.md#sleeper_trending_adds) | Trending adds (lookback_hours, limit). |
| [sleeper_user](sleeper/other.md#sleeper_user) | Look up a user by username or id. |
| [sleeper_user_leagues](sleeper/other.md#sleeper_user_leagues) | Leagues a user is in for a season. |
| [sleeper_users](sleeper/other.md#sleeper_users) | Users in a league. |
| [sleeper_winners_bracket](sleeper/other.md#sleeper_winners_bracket) | Playoff bracket. |
