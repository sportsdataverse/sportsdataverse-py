- **CI:** a parser PR gets a data diff: `data-diff.yml` runs every parser on the committed fixtures at the base and head
  (`tools/pr_data_diff.py`) and posts one sticky comment of the frames that changed (columns, dtypes, rows, null rates,
  % of values changed, id dtypes) and of what was not compared; it never fails on a diff. (#1676)
