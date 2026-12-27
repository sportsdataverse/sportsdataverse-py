<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [tpbl fixtures](#tpbl-fixtures)
  - [`captures/`](#captures)
  - [`full/`](#full)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# tpbl fixtures

Source: `https://api.tpbl.basketball/api` (the Laravel JSON API behind tpbl.basketball), keyless, no headers.

## `captures/`

Copies of the maintainers' committed capture samples (captured live 2026-10-12, chrome TLS, requests >= 1 s apart). Every array is cut to 3 rows and every
number-keyed object (quarters, roster ids) to 3 keys, so these are per-route shape fixtures, not dtype sources. The
`@key` suffix names the variant (`games__game_id@6` = game 6, `seasons__season_id__games@3` = season id 3,
`...@655_4` = division 655 / team 4, `...@2_4_r1` = division 2 / team 4 / `rounds[]=1`). The capture's `presence/` records
and its README are not copied. Players' `birthday` was replaced by `<redacted>` on copy. The runtime
keeps a player's birth date and redacts any other one and all contact fields in every raw body.

## `full/`

FULL, untruncated bodies, fetched live 2026-10-13 through `tpbl_runtime._get` (so each passed the runtime's own scope
checks) and stored unwrapped: the dtypes of the returns schemas come from these.

| File | Route | Notes |
|---|---|---|
| `seasons.json` | `/seasons` | all 3 seasons |
| `season_games_2027.json` | `/seasons/3/games` | 133 games of 2026-27: 7 preseason games played, the rest `NOT_STARTED` (scores and attendance absent) |
| `game_6.json` | `/games/6` | 2024-25 preseason, Hsinchu Lioneers 111-108 Taipei Mars, 4 quarters, 3 referees |
| `game_stats_6.json` | `/games/6/stats` | the same game's box score: 17 + 16 player lines, 4 quarters (456 KB, over the ~300 KB guide: one game is already the smallest unit) |
| `game_broadcasts_6.json` | `/games/6/broadcasts` | the same game's 630 plays and 211 shots with their places; fetched 2026-12-26, each player's record cut down to ids, name and number (the runtime also keeps the birth date), and fields that no parser reads (translations, logos, creation times) left out to keep the file small |
| `roster_2_4.json` | `/divisions/2/teams/4/players` | 13 registered players of Hsinchu, 2024-25 regular season |
| `standings_2.json` | `/divisions/2/games/standings` | 7 teams with head-to-head records |
| `team_shots_2_4_r1.json` | `/divisions/2/teams/4/shooting-spots?rounds[]=1` | 777 first-quarter shots |
| `player_games_75_div2.json` | `/players/75/games/stats?division_id=2` | the FIRST 20 of the player's 33 game rows (the whole body is 380 KB) |

`../spec_paths.json` is the 12 routes of `tpbl.openapi.yaml`, written by `tools/codegen/gen_tpbl.py` so the tests do not
read the maintainers' private reference checkout.
