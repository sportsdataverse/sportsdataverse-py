- **Soccer `commentary`:** `team_name` and `athlete_name` follow the row's text. They named the fouler on a free kick
  won, often the wrong side on a corner, and were empty or mostly empty before 2012. On an own goal the team is the
  side that gains it. (#1891)
- **Soccer `commentary`:** new columns `event_slug`, `team_id`, `athlete2_id` and `athlete2_name`. `athlete_id`, always
  null before, is filled when ESPN's play or lineups settle who the player is. (#1891)
- **Soccer `key_events` and `lineups`:** `key_events` gains `athlete2_id` and `athlete2_name` (the assist, or the player
  going off). `lineups` gains 15 player box score columns. (#1891)
- **PLL:** `pll_play_by_play` no longer returns rows the league's log repeats: every 2021 goal and one 2024 game's
  faceoffs. 2021 two-point goals are labeled `2_PT`, not `1_PT`. (#1891)
- **ESPN plays:** every `espn_<league>_game_plays` gains `team_id`, `athlete_id` and `athlete2_id` after its other
  columns. The two players are in ESPN's order, which differs by sport: shooter then assister in basketball, pitcher
  then batter in baseball. (#1891)
- **ESPN plays:** a warning says when ESPN has more pages than were returned, and the new `page` argument fetches them.
  Australian football has about 1,600 plays a game, and only the first 1,000 came back. (#1891)
