- **NFL:** the Yahoo adapter writes a run "to the left" as "left for N yards", not "left end": Yahoo gives a side,
  never a gap, so `run_gap` read a fabricated "end" on every side run. It is now null, `run_location` is kept, and a
  run whose text names no side takes `subPlays[].direction`. (#1529)
