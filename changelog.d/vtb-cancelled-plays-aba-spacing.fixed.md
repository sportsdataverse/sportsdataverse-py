- **VTB United League:** `vtb_infobasket_pbp` leaves out plays the scorer cancelled, so points added up from plays match
  the final score, and gives coach and bench fouls their team. The docs now link the league's terms of use. (#2014)
- **ABA League:** every request waits 2 seconds for its host, as both sites' robots.txt ask, retries and redirects
  included. (#2014)
- **International basketball:** the shared session uses the proxy in `SDV_PY_PROXY` when it is set, never logs its
  address or login, and names the destination in its tunnel request (needed before Python 3.12). (#2014)
- **International basketball:** an HTTP 403 is a refusal and is no longer retried by any reader. EuroLeague and EuroCup
  requests are 4 seconds apart, counted over both API hosts. (#2014)
