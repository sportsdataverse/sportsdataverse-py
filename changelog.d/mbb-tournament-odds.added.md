- **MBB/WBB season sim:** each simulated field now plays its NCAA tournament (First Four, then the 64-team
  S-curve bracket, neutral-site), adding `reach_s16_prob` .. `reach_final_prob` and `champion_prob` to the
  season projections; the tournament has its own generator, so the other columns keep their draws. (#1638)
