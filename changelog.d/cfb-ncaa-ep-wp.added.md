- **CFB NCAA EP / WP:** `add_ep_wp` adds EP, EPA, WP and WPA (plus def/home/away WP) to the stats.ncaa.org
  `to_cfbfastr` frame with the bundled `ep_model` and `wp_naive`, settling a game only once it is over (`to_cfbfastr`'s
  new `game_completed`: untied, after a fourth-quarter "End of game" line or a 0:00 finish); parity gated. (#1656)
