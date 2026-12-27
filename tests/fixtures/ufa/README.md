# Ultimate Frisbee Association fixtures

Captured 2026-12-26 from `https://www.backend.ufastats.com/api/v1`, the league's documented stats API
(https://docs.ufastats.com). No key is involved.

Each file is the answer one `ufa_*` function gets for the arguments below, with the request stamped under `_request`.
Long lists are cut to their first members: 60 events of each side of the 2026 championship game.

| File | Route | Arguments |
|---|---|---|
| `teams.json` | `/api/v1/teams` | `season=2026` |
| `players.json` | `/api/v1/players` | `season=2026, team_id=spiders` |
| `games.json` | `/api/v1/games` | `date=2026-08` |
| `game_events.json` | `/api/v1/gameEvents` | `game_id=2026-08-28-MIN-OAK` |
| `player_game_stats.json` | `/api/v1/playerGameStats` | `game_id=2026-08-28-MIN-OAK` |
| `player_stats.json` | `/api/v1/playerStats` | `player_id=bjagt` |
