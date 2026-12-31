---
title: P. LEAGUE+ — P. LEAGUE+ site (pleagueofficial.com, Taiwan)
sidebar_label: P. LEAGUE+ site (pleagueofficial.com, Taiwan)
description: "P. LEAGUE+ — P. LEAGUE+ site (pleagueofficial.com, Taiwan) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# P. LEAGUE+ — P. LEAGUE+ site (pleagueofficial.com, Taiwan)

`sportsdataverse.basketball.plg` — 12 endpoints.

> **Note:** Unofficial use of a public source: these wrappers read pleagueofficial.com (P. LEAGUE+, Taiwan's men's league), keyless, behind Cloudflare (the runtime needs curl_cffi: pip install curl_cffi). Release flag: the data release needs owner sign-off. The site's /user-policy (members' terms, section 11) reserves all content on the site to the service and its rights holders and forbids use, copying, adaptation or distribution without authorization (it says nothing about automated access); robots.txt holds only Cloudflare content-signal comment lines with no Allow, Disallow or Crawl-delay rule. Use for reference only; payloads are not redistributed as release assets. The runtime waits at least 1 s before every request, retries included.

> **Note:** Coverage: schedules, standings and player tables from 2020-21 (season=2021); box scores for every finished game from 2020-21; play-by-play (with shot x / y) from 2022-23 (gid 191 on). 2020-21 and 2021-22 pages embed an empty game uuid, so they have no play-by-play and no Preciser data. A game is keyed by gid: ONE global integer sequence over every stage and season. Only finished games are served (status 已完賽): an unplayed game, or a box or play-by-play that does not match its game page (the routes echo no id, so the runtime checks scores, quarters and points), raises AssetFetchError.

> **Note:** Seasons are END years (2025 = the slug '2024-25'). Translation: 客隊 / 主隊 = away / home, 已完賽 = finished, 熱身賽 / 例行賽 / 季後賽 / 總冠軍賽 = pre-season / regular season / playoffs / finals, 主裁判 = referee, 第一檢查員 / 第二檢查員 = first / second umpire, 洋將 = import, 本土 = local, 勝 / 敗 = win / loss. Names stay as printed. Ids: team_id (1-8) is stable across renames; box player_id stays the same between seasons for nearly all players; the box random_id is unreliable before 2022-23 (join on player_id, and box to Preciser shots on person_id). The date of birth is dropped from the player frame; officials appear by name only.

**See also** (this API family):

- [P. LEAGUE+](https://pleagueofficial.com) — the league site whose pages and PHP routes these wrappers read
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)
- [wehoop](https://wehoop.sportsdataverse.org) — SportsDataverse women's basketball (R)

## Box

| Function | Summary |
|---|---|
| [pleague_box_players](pleague/box.md#pleague_box_players) | Player box score of one finished game: minutes, points, shooting splits, rebounds, assists, plus/minus, and the ratings from 2022-23; did-not-play rows … |
| [pleague_box_teams](pleague/box.md#pleague_box_teams) | Team totals of one finished game: the box score's total row, home then away. |

## Player

| Function | Summary |
|---|---|
| [pleague_player](pleague/player.md#pleague_player) | One player's profile: names, club, jersey, position, height, weight and birthplace. |
| [pleague_players](pleague/player.md#pleague_players) | Every player registered since 2020-21: names, last club, jersey, position, height, weight and first season. |
| [pleague_player_seasons](pleague/player.md#pleague_player_seasons) | One player's season totals and per-game averages, league and East Asia Super League, with a career row. |

## Other

| Function | Summary |
|---|---|
| [pleague_schedule](pleague/other.md#pleague_schedule) | Schedule and results of one season and stage (pre-season, regular season, playoffs or finals): one row per game, away team first. |
| [pleague_game](pleague/other.md#pleague_game) | Header of one finished game: date, venue, both clubs with their score and the Preciser game uuid. |
| [pleague_periods](pleague/other.md#pleague_periods) | Points each team scored in each quarter and overtime of one finished game. |
| [pleague_officials](pleague/other.md#pleague_officials) | The referee and the two umpires printed under the header of one finished game (names only). |
| [pleague_pbp](pleague/other.md#pleague_pbp) | Play-by-play of one finished game (2022-23 on) in game order, with shot x / y and the clip references. |
| [pleague_standings](pleague/other.md#pleague_standings) | Regular-season standings of one season: record, scoring averages, home / away and recent form. |
| [pleague_stat_player](pleague/other.md#pleague_stat_player) | Player season averages and totals of one season and stage: shooting, rebounds, assists and fouls. |
