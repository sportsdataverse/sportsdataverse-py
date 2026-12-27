# Major League Volleyball fixtures

Captured 2026-12-27 from the API behind the league's own site, `https://mlvb.com`.
No key is involved. The terms bar robots, so these are small samples and nothing is refreshed on a schedule.

Each file is the answer one `mlv_*` function gets for the arguments below, with the request stamped under `_request`. Long
lists are cut to their first members, and keys no parser reads (pictures, links, texts) are left out.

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
