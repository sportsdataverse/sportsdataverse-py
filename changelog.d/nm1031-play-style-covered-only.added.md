- **NBA play styles:** `nba_play_style_features()` and `nba_player_play_styles()` take `covered_only=True`: each share
  is taken over the teams that list the play type, and a coverage column says how much is covered. Since 2024-25 the
  Synergy release leaves out a traded player's later team, which makes shares too low. The default is unchanged. (#2359)
