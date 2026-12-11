"""LiveStats qualifiers and foul / turnover subtypes read from a stats.ncaa.org pbp ``event_description``.

Applied by :func:`~sportsdataverse.mbb.mbb_ncaa_game_pbp.parse_ncaa_bb_game_pbp` (MBB and WBB) after
bigballR's 35 columns. The flag names are the ones the NBA / WNBA CDN ``qualifiers`` adapter uses.
"""

from __future__ import annotations

from typing import Optional

import polars as pl

#: Qualifier flag -> its token in a V2 description. stats.ncaa.org ships no penalty / bonus token,
#: so ``in_penalty`` is null here; the builder then fills it from the team-foul count
#: (:func:`~sportsdataverse._basketball_possession_context.ncaa_possession_context`).
_QUALIFIER_TOKENS: "dict[str, Optional[str]]" = {
    "points_in_paint": "pointsinthepaint",
    "from_turnover": "fromturnover",
    "second_chance": "2ndchance",
    "fast_break": "fastbreak",
    "in_penalty": None,
}

#: The columns :func:`_add_qualifiers` appends, in order.
_QUALIFIER_SCHEMA: "dict[str, type[pl.DataType]]" = {
    **dict.fromkeys(_QUALIFIER_TOKENS, pl.Int8),
    "foul_subtype": pl.Utf8,
    "foul_descriptor": pl.Utf8,
    "turnover_subtype": pl.Utf8,
    "free_throws_awarded": pl.Int8,
}


def _add_qualifiers(df: pl.DataFrame) -> pl.DataFrame:
    """Append the qualifier flags, foul / turnover subtypes, foul descriptor and free throws awarded.

    A V2 (LiveStats) description reads ``Name, <lower-case tokens>``, e.g.
    ``Jo Doe, 2pt layup 2ndchance;pointsinthepaint;  made`` or
    ``Jo Doe, foul personal shooting;2freethrow;``. A V1 row (``DOE,JO made Layup``) carries no
    vendor tokens, so its flags stay null instead of a false 0.
    """
    desc = pl.col("event_description")
    livestats = desc.str.contains(r", [a-z0-9]")
    flags = [
        pl.when(livestats).then(desc.str.contains(tok, literal=True)).cast(pl.Int8).alias(col)
        if tok
        else pl.lit(None, dtype=pl.Int8).alias(col)
        for col, tok in _QUALIFIER_TOKENS.items()
    ]
    # the tokens after the foul type (shooting, looseball, oneandone, flagrant1, classa, ...), minus the
    # free-throw count (its own column) and the "Technical" the vendor glues onto coach / bench / admin
    # fouls ("foul benchTechnical classa;2freethrow;")
    descriptor = (
        desc.str.extract(r"(?:^|, )foul [a-z0-9]+(.*)$", 1)
        .str.replace_all(r"\b[123]freethrow\b|\bTechnical\b", "")
        .str.replace_all(r"[ ;]+", ";")
        .str.strip_chars(";")
        .str.to_lowercase()
    )
    return df.with_columns(
        *flags,
        desc.str.extract(r"(?:^|, )foul ([a-z0-9]+)", 1).alias("foul_subtype"),
        pl.when(descriptor != "").then(descriptor).alias("foul_descriptor"),
        desc.str.extract(r"(?:^|, )turnover ([a-z0-9]+)", 1).alias("turnover_subtype"),
        desc.str.extract(r"\b([123])freethrow", 1).cast(pl.Int8).alias("free_throws_awarded"),
    )
