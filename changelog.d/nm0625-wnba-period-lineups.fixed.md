- **WNBA lineups:** from 2006 on, a game with no usable rotation starts each period with the five in the raw store's
  period-start box score (`boxscoretraditionalv3_period`), when it has one, instead of inferring them. (#2074)
- **NBA and WNBA lineups:** `players_on_court_from_quarter_boxscores()` ignores a period box score that the period's own
  plays contradict, and opens a first period that has none with the listed starters. (#2074)
- **WNBA player ids:** Chelsea Hopkins (three 2013 games) and Val Berezhynska (one 2008 play) no longer hold two lineup
  spots; their plays carried another id than the box score. (#2074)
