- **Code generation:** the example request of `pgatour_tour_cups()` no longer holds the current year, which made the
  generated-files check fail on every pull request from January 1. A flat-API endpoint can now pin such a value with
  `example_body`. (#2377)
