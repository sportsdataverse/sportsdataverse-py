<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [stats.ncaa.org descriptor fixtures](#statsncaaorg-descriptor-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# stats.ncaa.org descriptor fixtures

Play-by-play pages (`https://stats.ncaa.org/contests/{id}/play_by_play`), gzipped HTML, copied from the
`pages.play_by_play` field of the raw captures in `sportsdataverse/ncaa-mbb-hoops-raw` and
`sportsdataverse/ncaa-wbb-hoops-raw` (`{mbb,wbb}/raw/2027/{id}.json.gz`). Not re-scraped. They add the two
rows the qualifier fixtures (`../qualifiers/`) lack, for `tests/mbb/test_mbb_ncaa_descriptors.py`.

| League | Season | Contest id | Carries |
|---|---|---|---|
| MBB | 2026-27 | 6616256 | a head coach's challenge of a foul call (`headcoachchallenge foul rejected`), typed `Commits Foul` |
| WBB | 2026-27 | 6639989 | an intentional foul (`foul intentional 2freethrow;`) |
| MBB | 2026-27 | 6624354 | a block that ends in a held ball (`Team, jumpball blocktieup`, typed `Blocked Shot`) and assists credited to a name holding a comma (`- Curtis Williams Jr., assist`) |
