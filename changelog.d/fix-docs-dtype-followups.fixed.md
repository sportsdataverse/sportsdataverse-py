- **CFB:** the `load_cfb_usage_*` player loaders document and pin `player_id` as Int64, the dtype every
  season of their releases ships (it was documented as String). (#1671)
- **CFB:** `load_cfb_usage_tackles` and `load_cfb_usage_position_group_tackles` document the
  `scrimmage_tackle_points` / `team_scrimmage_tackle_points` columns their releases carry. (#1671)
- **CFB:** the usage position-group and tackle loaders start at 2014 and `load_cfb_usage_st_blocks` at
  2008, where their releases start; an earlier season raises `SeasonNotFoundError` (it said 2004). (#1671)
- **NFL:** the usage loaders' coverage notes match the releases (2005-07 are published; blocks start in
  2005), and `load_nfl_usage_players` / `load_nfl_usage_position_groups` document `rush_epa`,
  `target_epa`, `epa_per_rush` and `epa_per_target`. (#1671)
- **CFB:** `load_cfb_pbp` documents the seven columns the republished `espn_cfb_pbp` release added:
  `lateral_play`, `lateral_player_id`, `lateral_player_name`, `qb_epa`, `two_point_attempt`,
  `two_point_pass` and `two_point_rush`. (#1671)
