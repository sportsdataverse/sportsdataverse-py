- **CFB player WAR:** `cfb_player_war` rates FBS offensive players by the nflWAR method on ESPN play-by-play,
  with naive chained WPA. Air/YAC split models from 2026, one pass model for 2014-2025, QBs only for
  2004-2013; untargeted interceptions stay with the passer. (#1657)
- **CFB player WAR:** QBs are rated from the one pass model in every season, also in split seasons, where the
  split air model ranked starters below the low-leverage replacement QBs; receivers keep the air/YAC split. (#1657)
- **CFB player WAR:** replacement depth is set per season, as the fewest players covering the share of targets
  or rushes the NFL depths cover. (#1657)
- **CFB player WAR:** a touchdown's WPA is valued before its try, and the try goes to no player; so does a
  later play on which ESPN's lagging score catches up a touchdown. (#1657)
