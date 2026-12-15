- **Football usage box:** player and position-group rows gain `adot` (`air_yards` / `air_yards_targets`), and
  `rz_touch_share` / `rz_target_share` over `team_rz_touches` / `team_rz_targets`; `team_usage` gains `touches`,
  `rz_touches`, `so_touches`. `aggregate_usage_box` recomputes them from season sums, never a mean of games. (#1668)
- **CFB usage loaders:** `load_cfb_usage_players`, `_position_groups` and `_teams` list these columns, null until
  the usage tags are rebuilt from play-by-play; `box_reconcile` checks the new rates and shares, and its
  `touch_share` check now runs. (#1668)
- **NFL usage box:** `air_yards`, `air_yards_targets` and `adot` stay null: NFL play-by-play charts air yards on
  completions only, so a per-target aDOT there would be air yards per reception. (#1668)
