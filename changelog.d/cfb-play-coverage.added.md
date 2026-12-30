- **College football coverage check:** `tools.validation.cfb_play_coverage` fails when a completed FBS game has no
  released plays and is not in `cfb_known_gaps.csv`, or when a listed gap has been filled. The list starts with 839
  games ESPN publishes without plays and 20 second-overtime series. (#2253)
