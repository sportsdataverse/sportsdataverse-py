"""Odds feeds, prediction markets and cross-provider joins."""

from __future__ import annotations

from sportsdataverse.odds.the_odds_api import (
    toa_sports,
    toa_sports_odds,
    toa_sports_scores,
    toa_sports_events,
    toa_event_odds,
    toa_event_markets,
    toa_sports_participants,
    toa_sports_odds_history,
    toa_sports_events_history,
    toa_event_odds_history,
    toa_usage,
)
from sportsdataverse.odds.the_odds_api_parsers import (
    parse_toa_event_markets,
    parse_toa_event_odds,
    parse_toa_event_odds_history,
    parse_toa_events,
    parse_toa_events_history,
    parse_toa_odds,
    parse_toa_odds_history,
    parse_toa_participants,
    parse_toa_scores,
    parse_toa_sports,
)

# Flat-API families homed at ``sportsdataverse.odds`` (prediction markets).
from sportsdataverse.odds.kalshi import (
    kalshi_event,
    kalshi_events,
    kalshi_exchange_status,
    kalshi_market,
    kalshi_markets,
    kalshi_orderbook,
    kalshi_series,
    kalshi_series_list,
    kalshi_trades,
)
from sportsdataverse.odds.kalshi_parsers import parse_kalshi
from sportsdataverse.odds.polymarket import (
    polymarket_gamma_events,
    polymarket_gamma_market,
    polymarket_gamma_markets,
    polymarket_gamma_tags,
    polymarket_clob_book,
    polymarket_clob_markets,
    polymarket_clob_midpoint,
    polymarket_clob_price,
    polymarket_us_market_bbo,
    polymarket_us_market_book,
    polymarket_us_market_by_id,
    polymarket_us_market_by_slug,
    polymarket_us_market_settlement,
    polymarket_us_markets,
)
from sportsdataverse.odds.polymarket_parsers import parse_polymarket
from sportsdataverse.odds.market_join import (
    MARKET_ALIASES,
    MARKET_LEAGUES,
    MarketLeague,
    join_espn_kalshi,
    join_espn_polymarket,
    parse_kalshi_event_ticker,
)
from sportsdataverse.odds.kalshi_book import (
    kalshi_book_quotes,
    kalshi_fill_price,
)

# Historically the submodules were also exported through sportsdataverse.
from sportsdataverse.odds import (
    kalshi,
    kalshi_book,
    kalshi_parsers,
    kalshi_runtime,
    market_join,
    polymarket,
    polymarket_parsers,
    the_odds_api,
    the_odds_api_parsers,
)

__all__ = [
    "annotations",  # included in the original star imports
    "kalshi_runtime",
    "the_odds_api",
    *the_odds_api.__all__,
    "the_odds_api_parsers",
    *the_odds_api_parsers.__all__,
    "kalshi",
    *kalshi.__all__,
    "kalshi_parsers",
    *kalshi_parsers.__all__,
    "polymarket",
    *polymarket.__all__,
    "polymarket_parsers",
    *polymarket_parsers.__all__,
    "market_join",
    *market_join.__all__,
    "kalshi_book",
    *kalshi_book.__all__,
]
