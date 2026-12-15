- **CFB:** the `load_cfb_usage_*` player loaders document and pin `player_id` as Int64, the dtype every
  season of their releases ships (it was documented as String). (#1674)
- **CFB:** `load_cfb_usage_tackles` and `load_cfb_usage_position_group_tackles` document the
  `scrimmage_tackle_points` / `team_scrimmage_tackle_points` columns their releases carry. (#1674)
- **CFB:** the usage position-group and tackle loaders start at 2014 and `load_cfb_usage_st_blocks` at
  2008, where their releases start; an earlier season raises `SeasonNotFoundError` (it said 2004). (#1674)
- **NFL:** the usage loaders' coverage notes match the releases (2005-07 are published; blocks start in
  2005), and `load_nfl_usage_players` / `load_nfl_usage_position_groups` document `rush_epa`,
  `target_epa`, `epa_per_rush` and `epa_per_target`. (#1674)
- **CFB:** `load_cfb_pbp` documents the seven columns the republished `espn_cfb_pbp` release added:
  `lateral_play`, `lateral_player_id`, `lateral_player_name`, `qb_epa`, `two_point_attempt`,
  `two_point_pass` and `two_point_rush`. (#1674)
- **CFB:** `load_cfb_pbp` returns the seven new columns in their documented dtypes on every season
  (`lateral_player_name` is an all-null column in the 2017-20 assets, so it came back as `Null`). (#1674)
- **NBA:** the multi-file release loaders (`load_nba_stats_hustle_*`, `_synergy`, `_matchups*`) return the
  documented column order: the hustle player `totals` files put `box_outs` after `box_out_player_rebs`. (#1674)
- **NBA:** `load_nba_stats_matchups` documents `matchup_time_sec` (in every `totals` file), the 2026-27
  totals file's Float64 counts, and the tag's playoff files the loader does not read. (#1674)
