- **VTB United League:** `vtb_infobasket_pbp` leaves out plays the scorer canceled, so points added up from plays match
  the final score, and gives coach and bench fouls their team. The docs now link the league's terms of use. (#2014)
- **ABA League:** requests wait 2 seconds per host, as robots.txt asks. `aba_shots`, `aba_score_flow` and
  `aba_score_difference` read a folder that ABA's robots.txt disallows; nothing else changed in them. (#2014)
