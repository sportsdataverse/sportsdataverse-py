- **Italy Serie A2 (`lnp`):** `lnp_schedule` can read an archived season with an empty round (seen in 2001-02) when
  the other rounds hold its games: every team needs one game for each listed round, and no game may appear twice.
  A warning names the rounds; `round` stays what the site says. (#2283)
- **Italy Serie A2 (`lnp`):** an archive page that is cut off is refused instead of read as far as it goes. (#2283)
