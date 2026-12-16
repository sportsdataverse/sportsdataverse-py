- **NBA:** `nba_draft_model` adds `proj_value_4y` + an 80% interval; `nba_rookie_projection` adds
  `_p10`/`_p90` columns. Level gate FAILED (bias -0.284/-0.350/-0.270 vs ±15%; rank, MAE, coverage pass);
  owner override 2026-12-15: "Ship the intervals anyway" and "Accept both". Read values as ranks. (#1676)
