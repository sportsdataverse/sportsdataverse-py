- **Soccer:** the `commentary` section now reads each row from its text. `team_name`, `athlete_id` and
  `athlete_name` follow the row, where they used to name the fouler on a free kick won and often the wrong side on a
  corner, and were empty in most seasons before 2013. A player ESPN gives no id for keeps the name with a null id;
  a row in wording we do not know still takes its event and players from ESPN's play. On an own goal `team_id` is the
  side that gains it. New columns: `event_slug`, `team_id`, `athlete2_id`,
  `athlete2_name`. `key_events` gains `athlete2_id` and `athlete2_name` (the assist, or the player going off), and
  `lineups` gains 15 player box score columns.
- **PLL:** `pll_play_by_play` no longer returns rows the league log repeats (every goal of 2021), and marks the
  two-point shots of 2021 as `2_PT`.
- **ESPN plays:** every `espn_<league>_game_plays` gains `team_id`, `athlete_id` and `athlete2_id` as its last
  columns, a `page` argument, and a `UserWarning` when ESPN sent one page of several (an Australian football game has
  about 1,600 plays, a page 1,000). `athlete_id` and `athlete2_id` are the first two players ESPN lists on the play,
  and what they did differs by sport: passer and receiver in football, shooter and assister in basketball, pitcher and
  batter in baseball, fouler and fouled in soccer.
