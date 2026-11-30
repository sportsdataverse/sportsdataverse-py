- **Yahoo / HockeyTech:** a 200 GraphQL `errors` envelope with no `data` and a 2xx JSON scalar raise `AssetFetchError`;
  both parsed to zero rows. A failed PWHL seasons fetch warns when the bundled table answers and re-raises otherwise,
  where it fell back silently and raised `ValueError` for a season the table lacks. (#1403)
- **HTTP layer:** an unencodable JSON body is an immediate `ValueError`, not 16 retries and an `AssetFetchError`;
  `_transport_errors` and the European hockey senders redact the error they chain, and honour an HTTP-date
  `Retry-After`; `no_espn_data` no longer decodes bodies over 4 KB to look for ESPN's `code: 404`. (#1403)
