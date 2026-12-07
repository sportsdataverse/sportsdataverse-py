- **CFB:** the source dispatcher returns a game the processor won't model (no plays, or a final with too few or too
  many), with `plays_frame` None; it raised `AttributeError` reading a frame `CFBPlayProcess` never set. (#1607)
- **CFB:** a game whose ESPN header has no `week` processes, with `week` `None`; both pipelines raised
  `KeyError('week')`. A null `week` or `season` now gives an Int32 plays column, not dtype Null. (#1607)
- **Tools:** the nightly source-parity sweep records an unmodelled game as a row error instead of stopping. (#1607)
