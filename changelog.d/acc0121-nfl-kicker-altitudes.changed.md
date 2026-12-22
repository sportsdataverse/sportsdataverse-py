- **`nfl_kicker_rating()` uses each stadium's real altitude**, from `load_espn_venues()`, instead of sea level
  everywhere but Denver and Glendale. The weather and altitude terms were refitted on the same 2010-2018 kicks.
  Ratings correlate 0.999 with the old ones; Denver kickers drop by 2 to 5 points. (#PRNUM)
