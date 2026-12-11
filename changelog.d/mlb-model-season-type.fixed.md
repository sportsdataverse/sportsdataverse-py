- **MLB:** the Savant-built model tables count one season type, chosen by Savant's `game_type`; the whole-year pull
  mixed in spring training, exhibitions, the All-Star Game and the postseason (2025 expected stats: 214,511 PA
  rebuilt with the old code, against 183,387 regular-season PA). (#1621)
- **MLB:** `mlb_expected_stats`, `mlb_expected_home_runs`, `mlb_stuff_plus`, `mlb_command_plus`, `x_era`, `siera_like`,
  `mlb_pitch_era`, `mlb_fielding_oaa` and `mlb_catcher_framing` take `season_type="regular"` (default) or
  `"postseason"`, scored against the regular-season fit. `mlb_batter_projection` stays regular season only. (#1621)
- **MLB:** `filter_season_type()`, `season_type_game_types()`, `season_type_fit_frame()` and
  `MLB_SEASON_TYPE_GAME_TYPES` in `mlb_hitting_constants`; null, absent or thin `game_type` input warns. (#1621)
- **MLB:** `pitch_features` standardizes each pitcher on their regular-season pitches, or their postseason ones when
  they have none; spring training and exhibition pitches count only for a pitcher with neither. (#1621)
