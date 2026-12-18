- **CFB / NFL usage and tendencies:** new third-down curves behind `third_down_expected`. The NFL has one fitted on
  2002-2014 and one on 2015-2025; `load_third_down_curve("nfl", season)` picks it, the newest without a season. (#1681)
- **NFL:** 3rd and 1 is now expected to convert 69% of the time since 2015 and 66% before, not 63%. Most of the change
  is corrected play data. `tools/fit_third_down_curves.py` rebuilds the files; each names its data. (#1681)
- **CFB:** the curve is fitted on 2022-2025. It is 3.6 points too high on short third downs in 2004-2013, 1.4 in
  2014-2021, and 1.2 on long ones in 2026 so far, so compare teams within a season. (#1681)
