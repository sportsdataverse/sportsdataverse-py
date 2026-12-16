- **KenPom:** a logged-in account whose subscription has lapsed raises `AssetFetchError` naming the renewal, instead
  of every wrapper returning `{}` from KenPom's subscribers-only notice page (HTTP 200, no login form).
  (#1676)
