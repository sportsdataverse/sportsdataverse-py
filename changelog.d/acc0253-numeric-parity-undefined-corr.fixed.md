- **Validation:** `numeric_parity` reports a column whose oracle correlation is undefined (constant or
  all-null) as a WARN finding; `nan < floor` is False, so such a column passed unchecked. (#1675)
