<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Plays ESPN files twice](#plays-espn-files-twice)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Plays ESPN files twice

61 ESPN college-football summaries for `tests/cfb/test_cfb_refiled_plays.py`, real captures from
`cfbfastR-cfb-raw` `f52206ed6f`, trimmed as `../README.md` describes (`boxscore`, `drives`, `gameInfo`,
`header`, `pickcenter`, `scoringPlays`; ESPN's values untouched). They sit here and not one folder up
because `test_cfb_whole_game_oracle.py` reads every capture there, and these feeds are out of order by
design. The test docstrings say what each game shows.

| game id | season | game | last period |
|---|---|---|---|
| 252452117 | 2005 | Indiana Hoosiers @ Central Michigan Chippewas | 4 |
| 252530142 | 2005 | New Mexico Lobos @ Missouri Tigers | 4 |
| 252812084 | 2005 | Akron Zips @ Buffalo Bulls | 4 |
| 260020057 | 2005 | Iowa Hawkeyes @ Florida Gators | 4 |
| 262430066 | 2006 | Toledo Rockets @ Iowa State Cyclones | 5 |
| 262862116 | 2006 | Pittsburgh Panthers @ UCF Knights | 4 |
| 263080052 | 2006 | Virginia Cavaliers @ Florida State Seminoles | 4 |
| 272792711 | 2007 | Akron Zips @ Western Michigan Broncos | 4 |
| 282432426 | 2008 | Towson Tigers @ Navy Midshipmen | 4 |
| 282502393 | 2008 | Maryland Terrapins @ Middle Tennessee Blue Raiders | 4 |
| 282642649 | 2008 | Fresno State Bulldogs @ Toledo Rockets | 5 |
| 282782116 | 2008 | SMU Mustangs @ UCF Knights | 4 |
| 282920096 | 2008 | Arkansas Razorbacks @ Kentucky Wildcats | 4 |
| 292550142 | 2009 | Bowling Green Falcons @ Missouri Tigers | 4 |
| 292552623 | 2009 | Tennessee-Martin Skyhawks @ Missouri State Bears | 4 |
| 292970030 | 2009 | Oregon State Beavers @ USC Trojans | 4 |
| 302750166 | 2010 | Boise State Broncos @ New Mexico State Aggies | 4 |
| 302890150 | 2010 | Miami Hurricanes @ Duke Blue Devils | 4 |
| 312600158 | 2011 | Washington Huskies @ Nebraska Cornhuskers | 4 |
| 312742426 | 2011 | Air Force Falcons @ Navy Midshipmen | 5 |
| 312812636 | 2011 | South Alabama Jaguars @ UT San Antonio Roadrunners | 5 |
| 322942309 | 2012 | Western Michigan Broncos @ Kent State Golden Flashes | 4 |
| 323150249 | 2012 | South Alabama Jaguars @ North Texas Mean Green | 4 |
| 332642247 | 2013 | Jacksonville State Gamecocks @ Georgia State Panthers | 5 |
| 332780202 | 2013 | Rice Owls @ Tulsa Golden Hurricane | 5 |
| 332780258 | 2013 | Ball State Cardinals @ Virginia Cavaliers | 4 |
| 332850349 | 2013 | Eastern Michigan Eagles @ Army Black Knights | 4 |
| 333200259 | 2013 | Maryland Terrapins @ Virginia Tech Hokies | 5 |
| 333270278 | 2013 | New Mexico Lobos @ Fresno State Bulldogs | 4 |
| 333320251 | 2013 | Texas Tech Red Raiders @ Texas Longhorns | 4 |
| 400548335 | 2014 | Vanderbilt Commodores @ Mississippi State Bulldogs | 4 |
| 400548337 | 2014 | Auburn Tigers @ Georgia Bulldogs | 4 |
| 400869703 | 2016 | Minnesota Golden Gophers @ Wisconsin Badgers | 4 |
| 400933894 | 2017 | Auburn Tigers @ Arkansas Razorbacks | 4 |
| 400944842 | 2017 | Louisiana Monroe Warhawks @ Louisiana Ragin' Cajuns | 6 |
| 401012356 | 2018 | LSU Tigers @ Texas A&M Aggies | 11 |
| 401013365 | 2018 | Liberty Flames @ Massachusetts Minutemen | 5 |
| 401112265 | 2019 | Boston College Eagles @ Rutgers Scarlet Knights | 4 |
| 401114336 | 2019 | New Mexico Lobos @ Notre Dame Fighting Irish | 4 |
| 401282183 | 2021 | Georgia Southern Eagles @ Florida Atlantic Owls | 4 |
| 401282184 | 2021 | SE Louisiana Lions @ Louisiana Tech Bulldogs | 4 |
| 401287938 | 2021 | Oklahoma Sooners @ Baylor Bears | 4 |
| 401309542 | 2021 | Wagner Seahawks @ Buffalo Bulls | 4 |
| 401309899 | 2021 | Arizona Wildcats @ Washington State Cougars | 4 |
| 401327913 | 2021 | Fordham Rams @ Nebraska Cornhuskers | 4 |
| 401387250 | 2021 | USC Trojans @ California Golden Bears | 4 |
| 401416598 | 2022 | Eastern Michigan Eagles @ Louisiana Ragin' Cajuns | 4 |
| 401551769 | 2023 | Ole Miss Rebels @ Penn State Nittany Lions | 4 |
| 401628416 | 2024 | Mississippi State Bulldogs @ Tennessee Volunteers | 4 |
| 401636866 | 2024 | UCF Knights @ TCU Horned Frogs | 4 |
| 401645342 | 2024 | UAB Blazers @ Army Black Knights | 4 |
| 401752679 | 2025 | Charleston Southern Buccaneers @ Vanderbilt Commodores | 4 |
| 401760376 | 2025 | UNLV Rebels @ Miami (OH) RedHawks | 4 |
| 401760395 | 2025 | Nevada Wolf Pack @ New Mexico Lobos | 4 |
| 401761632 | 2025 | Texas State Bobcats @ Marshall Thundering Herd | 6 |
| 401761667 | 2025 | South Alabama Jaguars @ Texas State Bobcats | 4 |
| 401762818 | 2025 | New Hampshire Wildcats @ Ball State Cardinals | 4 |
| 401777326 | 2025 | UNLV Rebels @ Boise State Broncos | 4 |
| 401856798 | 2026 | Bowling Green Falcons @ Iowa State Cyclones | 4 |
| 401862838 | 2026 | Temple Owls @ Memphis Tigers | 4 |
| 401934107 | 2026 | Weber State Wildcats @ South Dakota State Jackrabbits | 4 |
