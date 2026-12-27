# Fleaflicker fixtures

Captured 2026-12-26 from `https://www.fleaflicker.com/api`, the documented API. The leagues are public. No key is
involved.

Each file is the answer one `fleaflicker_*` function gets for the arguments below, with the request stamped under `_request`.
Long lists are cut to their first members. Names of teams, leagues and divisions are replaced by their id, and owners,
logos, player news and parts no column reads (statistics, ranks, colors) are removed. Nothing else is changed.

| File | Route | Arguments |
|---|---|---|
| `standings.json` | `/api/FetchLeagueStandings` | `league_id=206154` |
| `category_standings.json` | `/api/FetchLeagueStandings` | `league_id=21579, season=2019, sport=MLB` |
| `rules.json` | `/api/FetchLeagueRules` | `league_id=206154` |
| `roster_positions.json` | `/api/FetchLeagueRules` | `league_id=206154` |
| `scoreboard.json` | `/api/FetchLeagueScoreboard` | `league_id=206154, period=5` |
| `boxscore.json` | `/api/FetchLeagueBoxscore` | `game_id=47213790, league_id=206154` |
| `rosters.json` | `/api/FetchLeagueRosters` | `league_id=206154` |
| `roster.json` | `/api/FetchRoster` | `league_id=206154, team_id=1373501` |
| `team_picks.json` | `/api/FetchTeamPicks` | `league_id=206154, team_id=1373501` |
| `draft_board.json` | `/api/FetchLeagueDraftBoard` | `league_id=12100, season=2026, sport=NHL` |
| `transactions.json` | `/api/FetchLeagueTransactions` | `league_id=206154` |
| `trades.json` | `/api/FetchTrades` | `league_id=206154` |
| `players.json` | `/api/FetchPlayerListing` | `league_id=206154, name=Allen` |
| `scoreboard_nhl.json` | `/api/FetchLeagueScoreboard` | `league_id=12100, sport=NHL` |
