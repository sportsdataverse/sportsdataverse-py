<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [FIVB VIS fixtures](#fivb-vis-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# FIVB VIS fixtures

Captured 2026-12-22 from `https://www.fivb.org/vis2009/XmlRequest.asmx`, the FIVB's public web service. Each call
posts a `Request` form field. Each file is the answer one `fivb_*` wrapper gets for the arguments below, with the
request stamped under `_request`. Long lists are cut to a few members and nothing else is changed, so totals over a
cut list can fall short of the feed's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `volleyball_tournaments.json` | `/XmlRequest.asmx` | `season=2026` |
| `volleyball_matches.json` | `/XmlRequest.asmx` | `tournament_id=1670` |
| `beach_tournaments.json` | `/XmlRequest.asmx` | `season=2026` |
| `beach_matches.json` | `/XmlRequest.asmx` | `tournament_id=8938` |
