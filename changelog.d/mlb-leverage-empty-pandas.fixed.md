- `leverage_index` given no plays returned a polars frame even with `return_as_pandas=True`, and carried an extra `n`
  column. It now returns an empty frame of the type asked for, with the same columns as any other result. (#2359)
