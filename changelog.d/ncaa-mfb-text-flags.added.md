- **CFB:** `parse_cfb_ncaa_pbp` appends 17 play-text flags: `air_yards`, pass breakups, QB hurries, onside kicks,
  touchbacks, muffs and blocked kicks (with their players), declined / offsetting fouls, review and ruling. (#1581)
- **CFB:** also the timeout team, spikes, targeting and laterals; breakups, spikes and reviews are null on the older
  grammar. The hurrier column now reads the older "QB hurry by", so `to_cfbfastr` gets 2013-2023 hurries. (#1581)
