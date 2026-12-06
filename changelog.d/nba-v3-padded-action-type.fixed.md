- **NBA pbp:** `enhanced_pbp_from_payload` and `nba_v3_to_v2_pbp` strip `actionType` / `subType`. Eleven 2000-01
  payloads pad `actionType` to 40 characters, so every action was `"other"` (code `"0"`) and `build_possessions` saw
  one possession per period. A `subType` of `" "` (2011-13, WNBA 2001 and 2026) now reads `""`. (#1550)
