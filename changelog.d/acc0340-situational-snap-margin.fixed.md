- **CFB:** `create_situational_stats` splits leading/tied/trailing, leading/trailing pace and garbage time on the
  score at the snap (`pos_score_diff_start`), not after the play: 2,228 of 2025's 125,733 snaps change state. (#1676)
- **CFB docs:** team-summaries descriptions follow cfb-data's ACC-2026-0340 fixes: `_rank` ties take the best
  place (1, 2, 2, 4); `pts_per_drive` / `pts_per_opp` score a drive from its plays where ESPN's label misleads. (#1676)
