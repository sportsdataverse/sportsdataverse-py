- **Statcast:** the percentile rankings, `avg_hr_distance` and `bolts` stay whole numbers when a cell is
  blank; they came out as decimals. (#1947)
- **KenPom:** the overtime and tournament columns of `kenpom_team()` are text for a team with no overtime
  or tournament game, so two teams' schedules stack. (#1947)
