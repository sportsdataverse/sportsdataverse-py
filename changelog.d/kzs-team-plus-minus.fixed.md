- **Slovenia (KZS):** `kzs_team_box_score()` gives `plus_minus` as a float in every game. It was an integer unless the
  game had a fraction, so two games could not be stacked. (#2098)
