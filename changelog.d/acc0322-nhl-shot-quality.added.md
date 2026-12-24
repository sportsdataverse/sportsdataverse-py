- **NHL:** `nhl_shot_quality` scores the chance a shot goes in, is on goal, leaves a rebound or is frozen. It reads a
  local `model_dir` until its models are released; `nhl_xg` and every table built on it are unchanged. (#1911)
- **NHL:** `nhl_shot_quality` also scores the shots that open a period or follow a delayed penalty, which `nhl_xg`
  leaves empty. (#1911)
