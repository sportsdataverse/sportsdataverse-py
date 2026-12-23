- **College basketball ratings** for the seasons ESPN's team box barely covers. Women's 2011-2016 and men's 2017 now add the
  Division I games found in the `ncaa_wbb_team_box` / `ncaa_mbb_team_box` releases, so a typical women's team is rated on 30
  games instead of 2 to 6 and Eastern Washington's 2016-17 men are rated at all. Women's 2009 and 2010 are rated from final
  scores: `adj_em`, its rank and z-score and `adj_em_blend` are filled, and `adj_o`, `adj_d`, `adj_tempo`, `raw_o`,
  `raw_d`, `adj_o_blend` and `adj_d_blend` are null. `mbb_adjustment_ledger()`, `mbb_box_bpm()` and
  `mbb_player_war()` read the same games.
