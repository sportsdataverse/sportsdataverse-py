"""Per-period boxscore windows — league- and era-aware time math.

``boxscoretraditionalv3`` accepts a ``RangeType=2`` request window; asking for
the one-second window at a period's opening tick returns exactly the players on
court when that period began. Those captures let a downstream builder
reconstruct on-court lineups from period starts + substitutions instead of
inferring them from play-by-play alone.

**The window is league- AND season-specific**, which is why every function here
takes an explicit ``league_id`` (and refuses to default the season):

* NBA (``"00"``): four 12-minute quarters for the whole span the stores cover.
* WNBA (``"10"``): two 20-minute halves through 2005, four 10-minute quarters
  from 2006 (confirmed from captured play-by-play: every season 1997-2005 has a
  modal max period of 2 opening at ``PT20M00.00S``; 2006 onward is 4 periods at
  ``PT10M00.00S``). Regulation is 2400s in both eras, so a regulation-total
  check cannot catch a mix-up — the *period boundaries* differ by ten minutes,
  and a wrong window returns a well-formed boxscore for the wrong moment rather
  than an error.

Overtime is 5 minutes in both leagues and both eras.

**The range itself is always on the NBA's clock.** The endpoint reads
``StartRange`` as a quarter of 12 minutes plus the time left in it, for the
WNBA too: 6000 means "first quarter, 2:00 left", which a WNBA game reaches
after 8 minutes, not the second quarter's opening tip. Asking for the elapsed
WNBA time returned the lineup from the wrong moment for every period after the
first, and nothing for the first (12:00 left never happens there). So
:func:`period_elapsed_seconds` is real game time, and :func:`period_start_range`
converts it to the request's clock.

Game-id season decoding also differs: an NBA season spans two calendar years,
so the store's directory is the id's start year **plus one**; the WNBA plays
inside one calendar year.

A regression test pins the NBA math to
``sportsdataverse.nba.nba_lineups._period_start_range`` (the same function the
possession engine uses when it reads these payloads back), so the capture
window cannot drift from what the reader expects.
"""

#: ``RangeType=2`` selects an explicit Start/EndRange window (pbpstats convention).
QUARTER_BOX_RANGE_TYPE = "2"

#: One-second opening window, in tenths — same width sdv-py and pbpstats use.
WINDOW_WIDTH_TENTHS = 10

#: Guard against a malformed payload driving an unbounded fetch loop.
MAX_PERIODS = 12

#: Overtime is 5 minutes in both leagues and both eras.
OT_PERIOD_SECONDS = 300

#: The clock ``StartRange`` / ``EndRange`` run on, in every league: the NBA's.
RANGE_REGULATION_PERIODS = 4
RANGE_PERIOD_SECONDS = 720

#: First day (UTC) a stored WNBA period payload can carry the corrected windows (#1857). The raw
#: repo last captured with the old ones on 2026-12-23 (Finals Game 7).
WNBA_WINDOWS_CORRECTED = "2026-12-24"

#: ``league_id -> ((from_season, periods, seconds_per_period), ...)`` newest era
#: first. The first entry whose ``from_season`` the season reaches wins.
_REGULATION_ERAS: dict[str, tuple[tuple[int, int, int], ...]] = {
    "00": ((0, 4, 720),),
    "10": ((2006, 4, 600), (0, 2, 1200)),
}

#: Store directory year relative to a season's START year, per league: an NBA
#: season spans two calendar years and the whole store keys the END year
#: (1996-97 -> 1997); a WNBA season is one calendar year. Used for BOTH halves:
#: per-game dirs (from the game id's start year, :func:`season_of`) and
#: season-level dirs (from the API season, ``season_capture.capture_season``),
#: so the two can never key the same season differently again -- until
#: 2026-09-30 the season-level half was filed under the START year.
STORE_YEAR_OFFSET = {"00": 1, "10": 0}


def regulation_shape(season: int, league_id: str) -> tuple[int, int]:
    """``(periods, seconds_per_period)`` for ``season``'s regulation format."""
    for from_season, periods, secs in _REGULATION_ERAS[league_id]:
        if season >= from_season:
            return periods, secs
    raise ValueError(f"no regulation era covers season {season}")


def period_elapsed_seconds(period: int, season: int, league_id: str) -> int:
    """Game seconds elapsed when ``period`` (1-indexed) opens in ``season``.

    ``season`` is required rather than defaulted: the WNBA halves/quarters split
    makes a silent default wrong for a third of that league's history.
    """
    periods, per_period = regulation_shape(season, league_id)
    if period <= periods:
        return (period - 1) * per_period
    return periods * per_period + (period - periods - 1) * OT_PERIOD_SECONDS


def period_start_range(period: int, season: int, league_id: str) -> tuple[str, str]:
    """``(StartRange, EndRange)`` in tenths of a second at ``period``'s opening tick.

    The endpoint counts every regulation period as 12 minutes and matches the
    time LEFT on the clock (see the module docstring), so a 10-minute WNBA
    quarter opens 2 minutes into its slot: 1200, 8400, 15600, 22800, then
    overtime from 28800 as in the NBA.

    Two WNBA halves (through 2005) don't fit that clock. Period 1 is asked for
    at 0, which returns the starters. The second half has no window for its
    opening tick: the earliest is 12:00 left, eight minutes in, so don't seed a
    lineup from it. Overtime of that era is unverified.

    Args:
        period: 1-indexed period number.
        season: Season, as :func:`regulation_shape` takes it.
        league_id: ``"00"`` (NBA) or ``"10"`` (WNBA).

    Returns:
        ``(start_range, end_range)`` as decimal strings.

    Example:
        Quick start::

            from sportsdataverse.scrape.stats.periods import period_start_range
            print(period_start_range(2, 2026, "10"))  # ("8400", "8410")
    """
    periods, per_period = regulation_shape(season, league_id)
    length = per_period if period <= periods else OT_PERIOD_SECONDS
    if period <= RANGE_REGULATION_PERIODS:
        opening = (period - 1) * RANGE_PERIOD_SECONDS + max(0, RANGE_PERIOD_SECONDS - length)
    else:
        extra = period - RANGE_REGULATION_PERIODS - 1
        opening = RANGE_REGULATION_PERIODS * RANGE_PERIOD_SECONDS + extra * OT_PERIOD_SECONDS
    start = opening * 10
    return str(start), str(start + WINDOW_WIDTH_TENTHS)


def window_is_corrected(payload: dict, league_id: str) -> bool:
    """Whether a period payload was asked for with the windows :func:`period_start_range` gives now.

    Every WNBA capture before :data:`WNBA_WINDOWS_CORRECTED` asked for a window on the WNBA's own
    clock and lists the players of another moment. The payload echoes the game but not the
    window, so its ``meta.time`` is the only tell.

    Args:
        payload: One period's raw ``boxscoretraditionalv3`` payload.
        league_id: ``"00"`` (NBA, always True) or ``"10"`` (WNBA).

    Returns:
        ``False`` for a WNBA payload that is older than the correction, or has no time.

    Example:
        Quick start::

            from sportsdataverse.scrape.stats.periods import window_is_corrected
            print(window_is_corrected({"meta": {"time": "2026-07-23T04:00:00.0Z"}}, "10"))  # False
    """
    if league_id != "10":
        return True
    return str(((payload or {}).get("meta") or {}).get("time") or "") >= WNBA_WINDOWS_CORRECTED


def periods_in_game(pbp_payload: object) -> int:
    """Highest period number in a captured ``playbyplayv3`` payload (0 if unknown).

    Reading it off the stored play-by-play means overtime is discovered for
    free — a fixed regulation-period fetch would truncate every OT game, and
    probing for it would spend a request per game.
    """
    if not isinstance(pbp_payload, dict):
        return 0
    actions = (pbp_payload.get("game") or {}).get("actions") or []
    best = 0
    for action in actions:
        if isinstance(action, dict):
            try:
                best = max(best, int(action.get("period") or 0))
            except (TypeError, ValueError):
                continue
    return min(best, MAX_PERIODS)


def season_of(game_id: str, league_id: str) -> int:
    """Season directory year encoded in a 10-digit stats game id.

    Digits 3-4 are the season's two-digit start year (``>= 90`` is 19xx). NBA
    ``0020500469`` -> 2006 (season spans two years; the store keys the END
    year); WNBA ``1022600071`` -> 2026 (single calendar year).
    """
    gid = str(game_id).zfill(10)
    yy = int(gid[3:5])
    start = 1900 + yy if yy >= 90 else 2000 + yy
    return start + STORE_YEAR_OFFSET[league_id]
