from __future__ import annotations

# Sub-league packages — imported so ``sportsdataverse.providers.<leaf>`` is reachable
# as an attribute on this container module (0.0.65+).
from sportsdataverse.providers import cbs, champion_data, espn_content, espn_fantasy  # noqa: F401,E402
from sportsdataverse.providers import fox, ncaa_gql, thesportsdb, yahoo  # noqa: F401,E402
