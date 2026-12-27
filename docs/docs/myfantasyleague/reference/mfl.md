---
title: MyFantasyLeague — MyFantasyLeague developer API (api.myfantasyleague.com; public leagues, no key)
sidebar_label: MyFantasyLeague developer API (api.myfantasyleague.com; public leagues, no key)
description: "MyFantasyLeague — MyFantasyLeague developer API (api.myfantasyleague.com; public leagues, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# MyFantasyLeague — MyFantasyLeague developer API (api.myfantasyleague.com; public leagues, no key)

`sportsdataverse.providers.myfantasyleague` — 33 endpoints.

> **Note:** Data from MyFantasyLeague's developer API (https://api.myfantasyleague.com). It is free to use in almost any way, but not to harvest league or user data: read the leagues you were asked about, not every league.

> **Note:** Public leagues only: no login is sent, and a private league is an `AssetFetchError`. Owners' names are not returned.

> **Note:** Player and franchise ids are text with leading zeros (0531, 0001). `mfl_players(details=1)` maps a player to ESPN, CBS, Rotowire, Sportradar and Fleaflicker ids.

> **Note:** Calls from one process are spaced a second apart, and an HTTP 429 is raised at once, as the site asks. Keep what you fetch: the player list changes once a day at most.

**See also** (this API family):

- [MyFantasyLeague developer program](https://api.myfantasyleague.com/2026/api_info?STATE=details) — the API reference and its rules

## Player

| Function | Summary |
|---|---|
| [mfl_player_scores](mfl/player.md#mfl_player_scores) | Players' fantasy points in a week or the season so far, under the league's rules. |
| [mfl_player_roster_status](mfl/player.md#mfl_player_roster_status) | Where a player is in a league: franchise, and starting, benched, injured reserve or taxi squad. |
| [mfl_players](mfl/player.md#mfl_players) | MyFantasyLeague's players. Changes once a day at most, so fetch the whole list once and keep it. |
| [mfl_player_ranks](mfl/player.md#mfl_player_ranks) | FantasySharks' player rankings, this week's and last week's. |

## Other

| Function | Summary |
|---|---|
| [mfl_league](mfl/other.md#mfl_league) | A fantasy league and its settings: size, weeks, rosters, starting lineup and waivers. |
| [mfl_franchises](mfl/other.md#mfl_franchises) | A league's franchises, with division, waiver order and blind bid money left. |
| [mfl_rules](mfl/other.md#mfl_rules) | A league's scoring rules by position. `mfl_all_rules()` explains each event. |
| [mfl_all_rules](mfl/other.md#mfl_all_rules) | Every scoring rule the site has, with what it counts. |
| [mfl_rosters](mfl/other.md#mfl_rosters) | Every franchise's players, with status and, in a salary league, salary and contract. |
| [mfl_free_agents](mfl/other.md#mfl_free_agents) | The players no franchise of a league has. |
| [mfl_schedule](mfl/other.md#mfl_schedule) | The fantasy schedule, one row per franchise per game, with scores and results. |
| [mfl_standings](mfl/other.md#mfl_standings) | The standings of a league. A column the league does not show is null. |
| [mfl_weekly_results](mfl/other.md#mfl_weekly_results) | A week's games: score, best possible score, and the ids of starters and bench. |
| [mfl_weekly_players](mfl/other.md#mfl_weekly_players) | The points of every rostered player in a week, and whether the player started. |
| [mfl_live_scoring](mfl/other.md#mfl_live_scoring) | A week's scores as they stand, with players and seconds left. |
| [mfl_projected_scores](mfl/other.md#mfl_projected_scores) | Players' projected fantasy points for a week, from FantasySharks' projections under the league's rules. |
| [mfl_draft_results](mfl/other.md#mfl_draft_results) | A league's draft: round, pick, franchise, player and time. An auction league has none. |
| [mfl_future_draft_picks](mfl/other.md#mfl_future_draft_picks) | The picks each franchise holds in coming drafts, and whose they were. |
| [mfl_transactions](mfl/other.md#mfl_transactions) | A league's moves: free agents, waivers and blind bids, trades, injured reserve and taxi squad. |
| [mfl_trade_bait](mfl/other.md#mfl_trade_bait) | What each franchise offers for trade, and what it wants. |
| [mfl_playoff_brackets](mfl/other.md#mfl_playoff_brackets) | A league's playoff brackets. |
| [mfl_playoff_bracket](mfl/other.md#mfl_playoff_bracket) | The games of one playoff bracket. |
| [mfl_points_allowed](mfl/other.md#mfl_points_allowed) | Fantasy points each NFL team has allowed by position, under the league's rules. |
| [mfl_adp](mfl/other.md#mfl_adp) | Average draft position across the site's drafts. |
| [mfl_aav](mfl/other.md#mfl_aav) | Average auction value across the site's auctions, on a scale of 1,000 dollars a league. |
| [mfl_top_adds](mfl/other.md#mfl_top_adds) | The players added in most leagues this week. |
| [mfl_top_drops](mfl/other.md#mfl_top_drops) | The players dropped in most leagues this week. |
| [mfl_top_starters](mfl/other.md#mfl_top_starters) | The players started in most leagues this week. |
| [mfl_top_trades](mfl/other.md#mfl_top_trades) | The players traded in most leagues this week. |
| [mfl_top_owns](mfl/other.md#mfl_top_owns) | The players on a roster in most leagues. |
| [mfl_injuries](mfl/other.md#mfl_injuries) | The NFL injury report: status, injury and expected return. |
| [mfl_nfl_schedule](mfl/other.md#mfl_nfl_schedule) | The NFL schedule with kickoff, scores and point spreads. |
| [mfl_nfl_bye_weeks](mfl/other.md#mfl_nfl_bye_weeks) | Each NFL team's bye week. |
