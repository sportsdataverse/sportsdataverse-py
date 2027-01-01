- **CI:** The docs site builds in about 14 minutes instead of 18 to over 30: the bundler no longer writes
  a 9 GB cache that nothing reads. The job's limit is 45 minutes. (#2394)
