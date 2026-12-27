- **NBA, WNBA:** `espn_<lg>_pbp` gives a play ESPN labels a made free throw `score_value` 1 where ESPN sends 0:
  2013 to 2019, a tenth of NBA 2020 and a fifth of WNBA 2012. Summing the column missed those points. Published
  releases change only when they are next rebuilt. (#1925)
- **WNBA:** clear-path free throws (`Free_Throw_Clear_Path_1_of_2`) count in the rebuilt running score, so 57 more
  games from 2013 to 2018 add up to the final once their files are rebuilt. (#1925)
- **Docs:** the `load_nba_pbp`, `load_wnba_pbp`, `load_mbb_pbp` and `load_wbb_pbp` pages list the 100 or so columns
  the files gained (player roles, play flags, possession context, second chance, play order), and an empty result
  carries them. `shot_value` is in WNBA 2005 to 2010. (#1925)
- **Docs:** the basketball play-by-play pages say which seasons lack baskets or free throws, count too many
  possessions, or do not number free throws, and that the NCAA 2010 files need a rebuild. (#1925)
- **Docs:** the NBA Stats box score pages say they leave out preseason and All-Star games. (#1925)
