- **Validation:** the weekly `validation-cron` grades the published `espn_cfb_pbp` against ESPN's team and player
  box (`boxscore_parity`, `boxscore_parity_player`, per-season floors) and opens the drift issue when a season falls
  below its floor. `tools.validation.cli run` takes `--checks` to run named checks only. ACC-2026-0290 (#0)
