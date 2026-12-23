- **All sports:** a column of whole numbers stays an integer when some rows have no value: Int64 in polars, nullable
  `Int64` in pandas (`pd.NA`, not `NaN`). One missing value used to turn the whole column into decimals. Columns the
  source sends as decimals are still floats, and the loaders are unchanged. (#PRNUM)
