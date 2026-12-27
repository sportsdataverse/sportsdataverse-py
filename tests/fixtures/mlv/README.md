# Major League Volleyball fixtures

Captured 2026-12-27 from the API behind the league's own site, `https://mlvb.com`.
No key is involved. The terms bar robots, so these are small samples and nothing is refreshed on a schedule.

Each file is the answer one `mlv_*` function gets for the arguments below, with the request stamped under `_request`. Long
lists are cut to their first members, and keys no parser reads (pictures, links, texts) are left out. Birth dates, ages and
weights are taken out before anything is saved.

| File | Route | Arguments |
|---|---|---|
| `seasons.json` | `/api/schedules` | none |
| `teams.json` | `/api/teams` | none |
| `schedule.json` | `/api/schedule-events` | `season_id=36` |
| `standings.json` | `/api/standings` | `schedule_id=74` |
| `rosters.json` | `/api/rosters` | `season_id=36` |
| `roster.json` | `/api/rosters/{roster_id}/player-rosters` | `roster_id=278` |
| `player_stats.json` | `/api/volley-station/player-stats` | `season_id=36, team_id=5` |
| `team_stats.json` | `/api/volley-station/team-stats` | `season_id=36` |
| `team_match_stats.json` | `/api/volley-station/team-stats/by/match` | `season_id=36, team_id=5` |
| `player_match_stats.json` | `/api/volley-station/match-stats-sheet` | `match_id=514` |

`cases/` holds rows of the schedule route that the samples above do not show:

| File | Arguments | Rows |
|---|---|---|
| `cases/schedule_2025.json` | `season_id=3` | matches listed with the visitor first, clubs named with their playoff seed |
| `cases/schedule_2026_playoffs.json` | `season_id=36` | the all-star match at a neutral site, and the playoffs with seeds in the names |
| `cases/schedule_2027.json` | `season_id=102` | clubs the site leaves without a name, each with a match that names it, and start times to be announced |
