- **ESPN parsers:** A payload with two keys that share one snake_case name, such as an MLB player's `debutYear` and
  `debut.year`, parses to one column with the first value present; it raised `AttributeError`. (#2122)
