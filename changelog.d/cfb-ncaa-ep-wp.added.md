- **CFB NCAA EP / WP:** `add_ep_wp` adds EP, EPA, WP and WPA (plus def/home/away WP) to the stats.ncaa.org
  `to_cfbfastr` frame with the bundled `ep_model` and `wp_naive`, settling a game's last play only once its page
  prints "End of game" (`to_cfbfastr`'s new `game_completed`); parity with the ESPN processor gated. (#1656)
