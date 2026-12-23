- **All sports:** a column of whole numbers stays an integer when some rows have no value: Int64 in polars, nullable
  `Int64` in pandas (`pd.NA`, not `NaN`). One missing value used to turn the whole column into decimals. It covers the
  JSON parsers, the HTML tables (KenPom, Her Hoop Stats, RealGM) and the schedule, roster and play-by-play readers.
  Columns the source sends as decimals are still floats. The release loaders, the Statcast types and the pandas output
  of the model and analytics functions are unchanged. (#PRNUM)
