- **MBB / WBB:** `mbb_adjustment_ledger` / `wbb_adjustment_ledger` (frame-level `adjustment_ledger`): per game and
  team, the game's term in the season AdjO / AdjD / AdjEM, its contribution (summing to the rating) and its
  leave-one-game-out influence on AdjEM. (#1676)
- **MBB / WBB:** the ledger is gated on the real 2024-25 seasons: contributions sum to 6e-13, and the influence equals
  independent reruns to 1e-10 on 100 sampled games plus every team's-only game (216 men's, 189 women's). (#1676)
