- **NCAA:** The stats.ncaa.org browser transports now also ask for a new exit IP at each launch when the proxy vendor
  takes the session id in the password (Evomi: `_session-<id>`), not only in the username (Decodo). (#2399)
- **NCAA:** A page whose body the browser had already dropped is asked for again on another proxy; it ended the capture.
  (#2399)
