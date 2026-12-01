- **CFB:** EP, WP (spread and naive), FG, xPass, two-point and both CP boosters are retrained on 2004-2026
  finals reprocessed with the current processor, and the WP overtime correction is refit against them. (#1448)
- **CFB:** WP boosters now read the published `pos_team_receives_2H_kickoff` flag; the retrain learned the
  corrected flag, so the `1 - is_home` input shim (C-NF-2) is retired from the pipeline. (#1448)
