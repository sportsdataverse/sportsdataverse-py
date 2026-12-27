- **College football:** Correct the opening overtime possession, late-filed second-overtime scores,
  automatic timeouts and kick penalties. Keep recovery credit separate from penalties and repeated
  pass descriptions, and retain compound surnames on fumbles. (#2166)
- **College football:** Pass a complete NCAA game as `ncaa_plays` to `CFBPlayProcess` to fill missing
  tackles when the play and the defenders match uniquely. Existing ESPN credit stays in place. (#2166)
- **College football:** Keep optional ESPN media IDs and team participant fields nullable across seasons,
  and charge team timeouts when a recorded snap shows the automatic break has already passed. (#2166)
