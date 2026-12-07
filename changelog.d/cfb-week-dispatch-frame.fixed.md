- **CFB:** the source dispatcher returns a final the processor won't model, with `plays_frame` None; it raised
  `AttributeError` reading a frame `CFBPlayProcess` never set. (#1607)
- **CFB:** a game whose ESPN header has no `week` processes, with `week` `None` and the plays column still Int32
  (Fox games' was dtype Null); both pipelines raised `KeyError('week')`. (#1607)
