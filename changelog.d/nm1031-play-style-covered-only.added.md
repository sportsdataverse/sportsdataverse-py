- **NBA play styles:** `nba_play_style_features()` and `nba_player_play_styles()` take `covered_only=True`. Since 2024-25
  the Synergy release leaves a traded player's later team out of several play types, which made those shares too low.
  With it, each share is taken over the teams that do list the type, and a coverage column says how much of the player's
  possessions the release accounts for. The default output is unchanged. (#2359)
