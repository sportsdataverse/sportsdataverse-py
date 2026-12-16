- **CFB predictions:** `cfb_predict_games` takes `load_cfb_schedule` as shipped (ESPN's integer ids are cast to the
  ratings' `team_id` dtype; it raised on every package schedule), and an unrated team's `home_win_prob` is null,
  not NaN. `cfb_resume` and `cfb_season_odds` read a float team id as `"401"`, not `"401.0"`. (#1676)
