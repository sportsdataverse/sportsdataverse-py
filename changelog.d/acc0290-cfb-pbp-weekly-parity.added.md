- **Validation:** the weekly `validation-cron` grades `espn_cfb_pbp` against ESPN's team and player box
  (`boxscore_parity`, `boxscore_parity_player`) and opens the drift issue when one falls below its floor;
  `tools.validation.cli run` takes `--checks`. ACC-2026-0290 (#0)
