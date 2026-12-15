- **CFB:** `espn_cfb_pbp`: `gameSpreadAvailable` / `overUnderAvailable` are never null, True only for a market line; an
  `odds_override` without `overUnderAvailable` (the stored-odds rebuild) left it null in every published season. EPA, WP
  and the 2.5 / 55.5 default inputs are unchanged; published data picks this up at the next CFB reprocess. (#1675)
