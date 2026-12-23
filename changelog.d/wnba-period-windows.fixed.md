- WNBA period box scores now ask stats.wnba.com for the right moment. The endpoint counts every quarter as 12 minutes, so
  the old windows returned an earlier lineup for the second quarter on and nothing for the first. `period_start_range()`
  (`sportsdataverse.scrape.stats.periods`) and live WNBA `quarter_box` lineups use the corrected windows. Published WNBA
  lineups were not affected: no stored answer had been used to start a period with the wrong five players.
