- **Validation:** the weekly `validation-cron` grades `espn_cfb_pbp` against ESPN's team and player box
  (`boxscore_parity`, `boxscore_parity_player`) and opens the drift issue below a floor or on a missing
  findings file; `tools.validation.cli run --checks` picks checks (unknown names exit 2). ACC-2026-0290 (#1676)
- **Validation:** `boxscore_parity` and `boxscore_parity_player` report a WARN, not a clean run, when a season
  falls short of its new `games` floor, a floored season or era measures nothing (null keys), or a required
  column is missing. (#1676)
