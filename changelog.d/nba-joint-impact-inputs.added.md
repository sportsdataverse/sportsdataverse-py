- **NBA:** `three_point_luck()` and `tracking_box_prior()`, two optional inputs of `joint_impact_season()` and
  `nba_joint_impact()`, with settings fitted for both together in `JOINT_IMPACT_OPTIONAL_PARAMS`. The first counts the
  points that came from threes going in more or less often than their shooters usually make them; the second corrects the
  defensive box prior with hustle and tracking stats. Both are off by default: no published file reads them, and ratings
  without them are unchanged.
