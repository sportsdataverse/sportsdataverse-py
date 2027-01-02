- **NCAA:** The stats.ncaa.org browser transports now also ask for a new exit IP at each launch when the proxy vendor
  takes the session id in the password (Evomi: `_session-<id>`), not only in the username (Decodo). (#2399)
- **NCAA:** A page whose body the browser dropped right after the Terms form was accepted is asked for again in the same
  browser; it ended the capture. (#2399)
