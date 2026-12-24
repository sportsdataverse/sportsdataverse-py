- **NBA / WNBA:** Shots filed at `(0, 0)` through 2009-10 (WNBA 2010) have no recorded location. Zones, curves,
  chain maps, play context, `is_paint` and `shot_cells` now keep only the dunks, layups and tip-ins among them at the
  rim. The rest (jumpers, hooks, threes) have no distance. (#1877)
- **NBA:** For shots filed at `(0, 0)` through 2009-10, `add_shot_make_prob` scores dunks, layups and tip-ins from 2 ft
  and leaves the rest null. `score_shot_xpoints`' location model follows, with the zone value for the rest. (#1896)
