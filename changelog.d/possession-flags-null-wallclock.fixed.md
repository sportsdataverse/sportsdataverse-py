- **Football:** `add_possession_flags` reads an optional input that is present but all-null in another dtype (the CBS
  adapter's Float64 `wallclock`) as missing instead of raising `SchemaError`, so CBS-sourced CFB games process
  again. (#1565)
