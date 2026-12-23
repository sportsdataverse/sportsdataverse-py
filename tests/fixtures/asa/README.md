<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [ASA fixtures](#asa-fixtures)
  - [Live parser captures (2026-12-23)](#live-parser-captures-2026-12-23)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# ASA fixtures

Real, trimmed responses from the American Soccer Analysis public API
(`https://app.americansocceranalysis.com/api/v1/mls/...`), captured 2026-07-18
(`players_xpass.json` on 2026-10-06) and copied byte-for-byte from
the maintainers' captures.

| File | Route |
|---|---|
| `teams.json` | `/mls/teams` |
| `players.json` | `/mls/players` |
| `games.json` | `/mls/games` |
| `players_xgoals.json` | `/mls/players/xgoals` |
| `players_xpass.json` | `/mls/players/xpass?season_name=2024` (captured 2026-10-06) |
| `players_salaries.json` | `/mls/players/salaries` |
| `players_goals-added.json` | `/mls/players/goals-added` |
| `teams_goals-added.json` | `/mls/teams/goals-added` |

Each body is the real top-level JSON array trimmed to three rows. Regenerate by
re-copying from the reference repo; do not hand-edit.

## Live parser captures (2026-12-23)

One real response per endpoint, saved on 2026-12-23 (UTC) from the call in the table with `return_parsed=False`.
Arrays are cut to their first entries; every value kept is as the call returned it. One value is masked: the referee's `birth_date` reads
`YYYY-MM-DD`.
Each parses to the same columns and types as the full response. Do not hand-edit.

| File | Call |
|---|---|
| `games_xgoals.json` | `asa_games_xgoals(league_slug='mls')` |
| `goalkeepers_goals_added.json` | `asa_goalkeepers_goals_added(league_slug='mls')` |
| `goalkeepers_xgoals.json` | `asa_goalkeepers_xgoals(league_slug='mls')` |
| `managers.json` | `asa_managers(league_slug='mls')` |
| `referees.json` | `asa_referees(league_slug='mls')` |
| `stadia.json` | `asa_stadia(league_slug='mls')` |
| `teams_xgoals.json` | `asa_teams_xgoals(league_slug='mls')` |
| `teams_xpass.json` | `asa_teams_xpass(league_slug='mls')` |
