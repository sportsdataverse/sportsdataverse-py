- **Soccer:** the `commentary` section now reads each row from its text. `team_name` and `athlete_name` follow the row,
  where they used to name the fouler on a free kick won and often the wrong side on a corner, and were empty or
  mostly empty before 2012. `athlete_id`, always null before, is filled when ESPN's play or lineups settle who the player is;
  otherwise the name stands with a null id. A row in wording we do not know still takes its event and players from
  ESPN's play. On an own goal the team is the side that gains it. New columns: `event_slug`, `team_id`, `athlete2_id`,
  `athlete2_name`. `key_events` gains `athlete2_id` and `athlete2_name` (the assist, or the player going off), and
  `lineups` gains 15 player box score columns.
- **PLL:** `pll_play_by_play` no longer returns rows the league log repeats (every goal of 2021), and marks the
  two-point shots of 2021 as `2_PT`.
- **ESPN plays:** every `espn_<league>_game_plays` gains `team_id`, `athlete_id` and `athlete2_id` after its
  other columns, a `page` argument, and a `UserWarning` when ESPN sent one page of several (an Australian football game has
  about 1,600 plays, a page 1,000). `athlete_id` and `athlete2_id` are the first two players ESPN lists on the play,
  and what they did differs by sport: passer and receiver in football, shooter and assister in basketball, pitcher and
  batter in baseball, fouler and fouled in soccer.
