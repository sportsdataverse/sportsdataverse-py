- **CFB:** `cfb_predict_games(model="hierarchical")` refuses a game before the fit's season and slot (its result may be
  in the fit) or with a null slot, read from `games`' `season` / `week` / `season_type`; without them it warns. (#1379)
