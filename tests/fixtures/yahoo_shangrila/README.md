# Yahoo shangrila fixtures (`graphite.sports.yahoo.com`)

Older Yahoo captures are in `../yahoo/`.

## Live parser captures (2026-12-23)

One real response per endpoint, saved on 2026-12-23 (UTC) from the call in the table with `return_parsed=False`.
Arrays are cut to their first entries; every value kept is as the call returned it.
Each parses to the same columns and types as the full response. Do not hand-edit.

| File | Call |
|---|---|
| `betting_disclaimer.json` | `yahoo_betting_disclaimer()` |
| `gametime_team.json` | `yahoo_gametime_team(team_id='nfl.t.21')` |
| `league_conferences.json` | `yahoo_league_conferences(league='ncaaf')` |
| `league_info.json` | `yahoo_league_info(league='nfl')` |
| `league_team_ids.json` | `yahoo_league_team_ids(league='nfl')` |
| `nascar_drivers.json` | `yahoo_nascar_drivers()` |
| `oly_medal_count.json` | `yahoo_oly_medal_count(season='2024')` |
| `oly_seasons.json` | `yahoo_oly_seasons(seasons='2024')` |
| `playbook_game_odds_poll.json` | `yahoo_playbook_game_odds_poll(game_id='nfl.g.20261224021')` |
| `player_game_log.json` | `yahoo_player_game_log(player_id='mlb.p.10215', count='10', seasons='2025')` |
| `player_props.json` | `yahoo_player_props(player_id='nfl.p.26686')` |
| `player_season_stats.json` | `yahoo_player_season_stats(player_id='nfl.p.26686', seasons='2025')` |
| `polymarket_game.json` | `yahoo_polymarket_game()` |
| `tennis_matches_by_date.json` | `yahoo_tennis_matches_by_date(tournament_id='65', season='2026', date='2026-07-01')` |
| `tennis_tournament.json` | `yahoo_tennis_tournament(tournament_id='65', season='2026')` |
