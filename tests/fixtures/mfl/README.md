# MyFantasyLeague fixtures

Captured 2026-12-26 from `https://api.myfantasyleague.com`, the documented developer API. The leagues (54040 and 37920,
season 2020) are public ones that another package's documentation uses. No key or login is involved.

Each file is the answer one `mfl_*` function gets for the arguments below, with the request stamped under `_request`.
Long lists are cut to their first members. Names of leagues, franchises and divisions are replaced by their id, text a
member wrote by `(omitted)`, and logos, addresses and owners are removed. Nothing else is changed.

| File | Route | Arguments |
|---|---|---|
| `league.json` | `/{season}/export` | `league_id=54040, season=2020` |
| `franchises.json` | `/{season}/export` | `league_id=54040, season=2020` |
| `rules.json` | `/{season}/export` | `league_id=54040, season=2020` |
| `all_rules.json` | `/{season}/export` | `season=2026` |
| `rosters.json` | `/{season}/export` | `league_id=54040, season=2020, week=3` |
| `free_agents.json` | `/{season}/export` | `league_id=54040, position=TE, season=2020` |
| `schedule.json` | `/{season}/export` | `league_id=54040, season=2020, week=3` |
| `standings.json` | `/{season}/export` | `league_id=54040, season=2020` |
| `weekly_results.json` | `/{season}/export` | `league_id=54040, season=2020, week=3` |
| `weekly_players.json` | `/{season}/export` | `league_id=54040, season=2020, week=3` |
| `live_scoring.json` | `/{season}/export` | `league_id=54040, season=2020, week=3` |
| `player_scores.json` | `/{season}/export` | `league_id=54040, limit=5, season=2020, week=3` |
| `projected_scores.json` | `/{season}/export` | `league_id=54040, limit=5, season=2020, week=3` |
| `draft_results.json` | `/{season}/export` | `league_id=54040, season=2020` |
| `future_draft_picks.json` | `/{season}/export` | `league_id=54040, season=2020` |
| `transactions.json` | `/{season}/export` | `league_id=54040, season=2020, week=3` |
| `trade_bait.json` | `/{season}/export` | `league_id=54040, season=2020` |
| `player_roster_status.json` | `/{season}/export` | `league_id=54040, player_id=13189,12620, season=2020, week=3` |
| `playoff_brackets.json` | `/{season}/export` | `league_id=54040, season=2020` |
| `playoff_bracket.json` | `/{season}/export` | `bracket_id=1, league_id=37920, season=2020` |
| `points_allowed.json` | `/{season}/export` | `league_id=54040, season=2020` |
| `players.json` | `/{season}/export` | `player_id=13189,0531,14836, season=2026` |
| `adp.json` | `/{season}/export` | `period=AUG15, season=2026` |
| `aav.json` | `/{season}/export` | `period=AUG15, season=2026` |
| `top_adds.json` | `/{season}/export` | `limit=5, season=2026` |
| `top_drops.json` | `/{season}/export` | `limit=5, season=2026` |
| `top_starters.json` | `/{season}/export` | `limit=5, season=2026` |
| `top_trades.json` | `/{season}/export` | `limit=5, season=2026` |
| `top_owns.json` | `/{season}/export` | `limit=5, season=2026` |
| `player_ranks.json` | `/{season}/export` | `position=TE, season=2026` |
| `injuries.json` | `/{season}/export` | `season=2026, week=10` |
| `nfl_schedule.json` | `/{season}/export` | `season=2026, week=3` |
| `nfl_bye_weeks.json` | `/{season}/export` | `season=2026` |
| `weekly_results_two_games.json` | `/2020/export` | `league_id=37920, season=2020, week=1` |
| `weekly_results_week14.json` | `/2020/export` | `league_id=54040, season=2020, week=14` |
| `weekly_results_week16.json` | `/2020/export` | `league_id=54040, season=2020, week=16` |
| `live_scoring_week16.json` | `/2020/export` | `league_id=54040, season=2020, week=16` |
| `transactions_auction.json` | `/2020/export` | `league_id=37920, season=2020` |
| `standings_other_columns.json` | `/2020/export` | `league_id=37920, season=2020` |
