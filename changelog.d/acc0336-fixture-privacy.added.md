- **Tests:** a guard fails when a file under `tests/` carries a Cloudflare-obfuscated e-mail (`data-cfemail`), a
  personal e-mail address (public role inboxes allowlisted) or KenPom's logged-in account bar, in any common escaping;
  11 personal club-staff addresses (143 occurrences in 40 SHL fixtures) are now `REDACTED@<domain>`. (#1676)
