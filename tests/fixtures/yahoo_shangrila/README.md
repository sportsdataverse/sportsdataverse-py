# Yahoo shangrila fixtures (`graphite.sports.yahoo.com`)

Older Yahoo captures are in `../yahoo/`.

## Live parser captures (2026-12-23 and 2026-12-26)

One real response per endpoint, saved from the call in the table with `return_parsed=False`: on 2026-12-26 for the rows
marked so, on 2026-12-23 (UTC) for the rest.
Rows are cut to the few that between them hold every column and type the full response has, and arrays inside a row to
their first entries; every value kept is as the call returned it.
Each parses to the same columns and types as the full response. Do not hand-edit.

`tools/codegen/gen_yahoo.py` builds each query's returns table from its file here, so a new or replaced file means
re-running it. `playbook_league_odds_ncaaf.json` is a second league for the parser test, not for a table.
`common_pills` and `consensus_rankings_php` have no file: Yahoo no longer serves either query.

| File | Call |
|---|---|
| `alias.json` | `yahoo_alias()` |
| `article_list_card_players.json` | `yahoo_article_list_card_players(player_ids='mlb.p.10215')` |
| `article_list_card_teams.json` | `yahoo_article_list_card_teams(team_ids='nfl.t.21')` |
| `basic_players.json` | `yahoo_basic_players(players='mlb.p.10215')` |
| `betting_disclaimer.json` | `yahoo_betting_disclaimer()` |
| `combat_event_fights.json` | `yahoo_combat_event_fights()` |
| `combat_schedule.json` | `yahoo_combat_schedule()` |
| `draft.json` | `yahoo_draft()` |
| `draft_prospects.json` | `yahoo_draft_prospects()` |
| `driver_results.json` | `yahoo_driver_results(player_id='motorsports.p.12', season='2026')` |
| `driver_splits.json` | `yahoo_driver_splits(player_id='motorsports.p.12')` |
| `featured_game_ids.json` | `yahoo_featured_game_ids()` |
| `game_prop_bets.json` | `yahoo_game_prop_bets(game_id='nfl.g.20261224021')` |
| `game_stats_leaders.json` | `yahoo_game_stats_leaders()` |
| `gametime_game.json` | `yahoo_gametime_game(game_id='nfl.g.20261224021')` |
| `gametime_team.json` | `yahoo_gametime_team(team_id='nfl.t.21')` |
| `golf_tournament_seasons.json` | `yahoo_golf_tournament_seasons(event_group_id='golf.e.792')` |
| `golf_tournaments.json` | `yahoo_golf_tournaments()` |
| `golf_tournaments_basic.json` | `yahoo_golf_tournaments_basic()` |
| `league_conferences.json` | `yahoo_league_conferences(league='ncaaf')` |
| `league_filters_data.json` | `yahoo_league_filters_data(league='nfl', season='2025')` |
| `league_future_odds.json` | `yahoo_league_future_odds()` |
| `league_game_ids.json` | `yahoo_league_game_ids(league='nfl', count='20')` (2026-12-26) |
| `league_game_ids_by_date.json` | `yahoo_league_game_ids_by_date(leagues='nfl', dates='2026-12-24')` (2026-12-26) |
| `league_games_by_round.json` | `yahoo_league_games_by_round(league='ncaab', season='2025')` |
| `league_info.json` | `yahoo_league_info(league='nfl')` |
| `league_injuries.json` | `yahoo_league_injuries(league_id='nfl')` (2026-12-26) |
| `league_names.json` | `yahoo_league_names(leagues='nfl')` |
| `league_prop_odds.json` | `yahoo_league_prop_odds()` |
| `league_standings.json` | `yahoo_league_standings(league='nfl', season='2025', season_phase='REGULAR_SEASON')` |
| `league_stats_by_team.json` | `yahoo_league_stats_by_team(leagues='nfl', count='32', season='2025')` |
| `league_stats_individual.json` | `yahoo_league_stats_individual(leagues='nfl', count='25', season='2025', qualified='false')` |
| `league_stats_overview.json` | `yahoo_league_stats_overview(leagues='nfl', count='5', season_phase='REGULAR_SEASON', params={'qualified': 'false'})` |
| `league_stats_weekly.json` | `yahoo_league_stats_weekly(leagues='nfl', count='10', week='1', season='2025', season_phase='REGULAR_SEASON')` |
| `league_team_ids.json` | `yahoo_league_team_ids(league='nfl')` |
| `leagues_season_states.json` | `yahoo_leagues_season_states()` |
| `module_game.json` | `yahoo_module_game()` |
| `motorsport_standings.json` | `yahoo_motorsport_standings()` |
| `nascar_drivers.json` | `yahoo_nascar_drivers()` |
| `nav_dropdown_tray.json` | `yahoo_nav_dropdown_tray()` |
| `oly_medal_count.json` | `yahoo_oly_medal_count(season='2024')` |
| `oly_seasons.json` | `yahoo_oly_seasons(seasons='2024')` |
| `pick_distribution.json` | `yahoo_pick_distribution()` |
| `playbook_boxscore.json` | `yahoo_playbook_boxscore(game_id='nfl.g.20261224021', is_football='true')` (2026-12-26) |
| `playbook_boxscore_poll.json` | `yahoo_playbook_boxscore_poll()` |
| `playbook_boxscore_social_share.json` | `yahoo_playbook_boxscore_social_share()` |
| `playbook_combat_match.json` | `yahoo_playbook_combat_match(game_id='combat.g.13587134')` |
| `playbook_game.json` | `yahoo_playbook_game()` |
| `playbook_game_odds_poll.json` | `yahoo_playbook_game_odds_poll(game_id='nfl.g.20261224021')` |
| `playbook_golf_tournament.json` | `yahoo_playbook_golf_tournament(game_id='golf.e.792', season='2027', count='10')` |
| `playbook_league_odds.json` | `yahoo_playbook_league_odds(league='nfl')` (2026-12-26) |
| `playbook_league_odds_ncaaf.json` | `yahoo_playbook_league_odds(league='ncaaf')` (2026-12-26) |
| `playbook_player.json` | `yahoo_playbook_player(player_id='mlb.p.10215')` |
| `playbook_player_social_share.json` | `yahoo_playbook_player_social_share()` |
| `playbook_race.json` | `yahoo_playbook_race()` |
| `playbook_team.json` | `yahoo_playbook_team(team_id='nfl.t.21')` |
| `playbook_team_basic.json` | `yahoo_playbook_team_basic(team_id='nfl.t.21')` |
| `playbook_team_social_share.json` | `yahoo_playbook_team_social_share()` |
| `playbook_tennis_match.json` | `yahoo_playbook_tennis_match()` |
| `player_basic.json` | `yahoo_player_basic(league='mlb', player_id='mlb.p.10215')` |
| `player_career_stats.json` | `yahoo_player_career_stats(player_id='mlb.p.10215')` |
| `player_game_log.json` | `yahoo_player_game_log(player_id='mlb.p.10215', count='10', seasons='2025')` |
| `player_props.json` | `yahoo_player_props(player_id='nfl.p.26686')` |
| `player_search.json` | `yahoo_player_search(league='nfl', name='Kelce')` |
| `player_season_stats.json` | `yahoo_player_season_stats(player_id='nfl.p.26686', seasons='2025')` |
| `playoff_bracket.json` | `yahoo_playoff_bracket(league='nfl', season='2025')` |
| `playoff_series_game.json` | `yahoo_playoff_series_game()` |
| `polymarket_game.json` | `yahoo_polymarket_game()` |
| `racing_schedule.json` | `yahoo_racing_schedule(league='nascar', season='2026')` |
| `scoreboard_game.json` | `yahoo_scoreboard_game(game_id='nfl.g.20261224021')` (2026-12-26) |
| `season_stats_football_defense_ncaaf.json` | `yahoo_season_stats_football_defense_ncaaf(season='2025', league='ncaaf', league_structure='ncaaf.struct.div.1', count='25', sort_stat_id='SACKS')` |
| `season_stats_football_kicking_ncaaf.json` | `yahoo_season_stats_football_kicking_ncaaf(season='2025', league='ncaaf', league_structure='ncaaf.struct.div.1', count='25', sort_stat_id='FIELD_GOALS_MADE')` |
| `season_stats_football_passing_ncaaf.json` | `yahoo_season_stats_football_passing_ncaaf(season=2025, league='ncaaf', league_structure='ncaaf.struct.div.1', count=25, sort_stat_id='PASSING_YARDS')` (2026-12-26) |
| `season_stats_football_punting_ncaaf.json` | `yahoo_season_stats_football_punting_ncaaf(season='2025', league='ncaaf', league_structure='ncaaf.struct.div.1', count='25', sort_stat_id='PUNTS')` |
| `season_stats_football_receiving_ncaaf.json` | `yahoo_season_stats_football_receiving_ncaaf(season='2025', league='ncaaf', league_structure='ncaaf.struct.div.1', count='25', sort_stat_id='RECEIVING_YARDS')` |
| `season_stats_football_returns_ncaaf.json` | `yahoo_season_stats_football_returns_ncaaf(season='2025', league='ncaaf', league_structure='ncaaf.struct.div.1', count='25', sort_stat_id='KICKOFF_RETURN_YARDS')` |
| `season_stats_football_rushing_ncaaf.json` | `yahoo_season_stats_football_rushing_ncaaf(season='2025', league='ncaaf', league_structure='ncaaf.struct.div.1', count='25', sort_stat_id='RUSHING_YARDS')` |
| `season_team_stats_football_defense.json` | `yahoo_season_team_stats_football_defense(season='2025', league='nfl', count='32', sort_stat_id='TOTAL_TACKLES')` |
| `season_team_stats_football_kicking.json` | `yahoo_season_team_stats_football_kicking(season='2025', league='nfl', count='32', sort_stat_id='FIELD_GOALS_MADE')` |
| `season_team_stats_football_kickoffs.json` | `yahoo_season_team_stats_football_kickoffs(season='2025', league='nfl', count='32', sort_stat_id='KICKOFFS')` |
| `season_team_stats_football_offense.json` | `yahoo_season_team_stats_football_offense(season='2025', league='nfl', count='32', sort_stat_id='PASSING_YARDS')` |
| `season_team_stats_football_passing.json` | `yahoo_season_team_stats_football_passing(season='2025', league='nfl', count='32', sort_stat_id='PASSING_YARDS')` |
| `season_team_stats_football_passing_defense.json` | `yahoo_season_team_stats_football_passing_defense(season='2025', league='nfl', count='32', sort_stat_id='PASSING_YARDS_ALLOWED')` |
| `season_team_stats_football_punting.json` | `yahoo_season_team_stats_football_punting(season=2025, league='ncaaf', league_structure='ncaaf.struct.div.1', count=25, sort_stat_id='PUNTS')` (2026-12-26) |
| `season_team_stats_football_receiving.json` | `yahoo_season_team_stats_football_receiving(season='2025', league='nfl', count='32', sort_stat_id='RECEIVING_YARDS')` |
| `season_team_stats_football_receiving_defense.json` | `yahoo_season_team_stats_football_receiving_defense(season='2025', league='nfl', count='32', sort_stat_id='RECEIVING_YARDS_ALLOWED')` |
| `season_team_stats_football_returns.json` | `yahoo_season_team_stats_football_returns(season='2025', league='nfl', count='32', sort_stat_id='KICKOFF_RETURN_YARDS')` |
| `season_team_stats_football_rushing.json` | `yahoo_season_team_stats_football_rushing(season='2025', league='nfl', count='32', sort_stat_id='RUSHING_YARDS')` |
| `season_team_stats_football_rushing_defense.json` | `yahoo_season_team_stats_football_rushing_defense(season='2025', league='nfl', count='32', sort_stat_id='RUSHING_YARDS_ALLOWED')` |
| `team_injuries.json` | `yahoo_team_injuries(team_id='nfl.t.21')` |
| `team_playoff_series.json` | `yahoo_team_playoff_series(team_id='nba.t.28', season='2025')` |
| `team_roster.json` | `yahoo_team_roster(team_id='nfl.t.21')` (2026-12-26) |
| `team_schedule_by_season.json` | `yahoo_team_schedule_by_season(season='2025', team_id='nfl.t.21')` |
| `team_search.json` | `yahoo_team_search(name='Eagles')` |
| `team_stats_leaders_v2.json` | `yahoo_team_stats_leaders_v2(league='nfl', team_id='nfl.t.21', count='5', season='2025')` |
| `team_transactions.json` | `yahoo_team_transactions(team_id='nfl.t.21')` (2026-12-26) |
| `teams_basic.json` | `yahoo_teams_basic(team_ids='nfl.t.21')` |
| `tennis_matches_by_date.json` | `yahoo_tennis_matches_by_date(tournament_id='65', season='2026', date='2026-07-01')` |
| `tennis_tournament.json` | `yahoo_tennis_tournament(tournament_id='65', season='2026')` |
| `tennis_tournaments.json` | `yahoo_tennis_tournaments(season='2026')` |
| `tennis_tournaments_by_date.json` | `yahoo_tennis_tournaments_by_date(season='2026', date='2026-07-01')` |
| `trending_event_ids.json` | `yahoo_trending_event_ids(count='10')` |
| `trending_game_ids.json` | `yahoo_trending_game_ids(count='10', league='nfl')` |
