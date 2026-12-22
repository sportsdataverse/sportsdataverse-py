<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Boxerbook fixtures](#boxerbook-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Boxerbook fixtures

Captured 2026-12-22 from `https://boxerbook.com/v1`, the keyless public API. Data from Boxerbook
(<https://boxerbook.com>). Each file is the answer one `boxerbook_*` wrapper gets for the arguments below, with the
request stamped under `_request`. Long lists are cut to a few members and nothing else is changed, so totals over a
cut list can fall short of the feed's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `schedule.json` | `/schedule` | none |
| `results.json` | `/results` | none |
| `boxer_search.json` | `/boxers/search` | `query="canelo"` |
| `rankings.json` | `/rankings/{division}` | `division="hea"` |
