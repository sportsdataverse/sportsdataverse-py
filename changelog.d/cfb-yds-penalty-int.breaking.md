- **CFB / NFL:** the ESPN processed pbp's `yds_penalty` is `Int64`, like the other yardages; it was a numeric
  `String` (a regex extract never cast). NFL `PIPELINE_VERSION` is 9. Releases change at their next rebuild. (#1544)
