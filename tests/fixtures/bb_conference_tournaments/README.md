# Conference tournament games

119 real rows of the public ESPN schedule releases (`sportsdataverse/sportsdataverse-data`, tags
`espn_mens_college_basketball_schedules` and `espn_womens_college_basketball_schedules`, files
`{mbb,wbb}_schedule_{2019,2023,2027}.parquet`), downloaded 2026-12-22, 19 columns plus `league`, all as text.

- 2023, both leagues: every ACC, Big 12, American and SEC tournament game (92 rows). ESPN typed the ACC and Big 12
  games `STD` and the American's `CC`, and left the SEC's type empty.
- 2019, both leagues: every American tournament game (22 rows), whose notes read "AMERICAN ATHLETIC CONFERENCE -
  FINAL" without "tournament" or "championship".
- 2027, men: the four completed games of the Players Era events between two members of one conference (typed
  `TRNMNT`, November 2026). Women: Seton Hall v UConn on 2027-01-18 (the "Coretta Scott King Classic"), scheduled.
