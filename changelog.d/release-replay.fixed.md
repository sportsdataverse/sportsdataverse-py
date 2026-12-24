- **Basketball** Reject unsupported G League availability and box-log projections before fetching data.
  Preserve nullable NCAA IDs and resolve NBA teams from one ESPN directory. (#1898)
- **Hockey** Require the fitted NHL shot features, preserve missing-strength coverage, and include
  the PWHL season and game type when the league identifies them. (#1898)
- **Providers** Preserve missing On3 values and reject malformed records in sports and odds feeds.
  Live Fox plays now advance the down and distance when the offense keeps the ball. (#1898)
- **Code generation** Keep all 59 columns on sparse Liiga schedules. Check the generated Liiga
  and EuroLeague runtime modules against the captured schemas. (#1898)
- **Quality** Exercise the captured CFB muff and NCAA lineup exclusions. Report missed test selectors,
  skip-only mutation runs and scheduled validation findings. (#1898)
