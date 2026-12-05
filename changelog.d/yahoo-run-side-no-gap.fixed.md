- **NFL:** the Yahoo adapter writes a run "to the left" as "left for N yards", not "left end": Yahoo gives a side,
  never a gap, so `run_gap` read a fabricated "end" on every side run. It is now null and `run_location` is kept.
  (#1529)
