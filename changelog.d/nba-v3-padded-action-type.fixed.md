- **NBA pbp:** `enhanced_pbp_from_payload` strips `actionType` / `subType`. Eleven 2000-01 payloads pad them to 40
  characters, so every action was `"other"` and `build_possessions` saw one possession per period. (#1550)
