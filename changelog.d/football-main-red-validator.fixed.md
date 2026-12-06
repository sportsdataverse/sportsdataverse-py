- **Football:** `add_possession_flags` reads an input sent in another dtype (CBS's all-null Float64 `wallclock`) as
  the expected one and hands the caller's column back unchanged; the CBS processor raised `SchemaError`. (#1565)
- **Validation:** `validate_game` follows CFB's rusher and team rush boxes, which also count a run ESPN typed
  "Penalty" (#1556), and a run whose touchdown a foul nullified keeps its yards to the spot of the foul. (#1565)
