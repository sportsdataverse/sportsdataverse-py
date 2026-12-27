- **`load_mlb_park_outlines()`: the shape of the outfield wall at 21 MLB parks.** One row per half degree from foul line
  to foul line, in feet from home plate, with the seasons each outline holds for. Measured in USGS lidar, good to about
  3 ft; join it on `venue_id`, keeping seasons from `valid_from` to `valid_to`. (#2135)
