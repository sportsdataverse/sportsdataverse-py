- **Current impact:** a player carried from an earlier season who has not played yet this season now reports
  the variance the filter gives him on return (season shock and drift added, covariance reset), so his
  `prior_weight` and SDs on a date no longer change with the later dates requested; ratings are unchanged. (#1650)
- **Current impact:** a season with no usable previous-season points variance now runs at
  `noise_var_fallback`, not an older season's variance; `tools/fit_current_impact.py` records the league in
  its output directory and refuses a directory written for another league. (#1650)
