"""Variation-matrix config system (prompt Phase 1, axes A-F).

Variants are GENERATED, not hand-written: :func:`enumerate_variants` emits
the axis cross-product pruned by the compatibility rules, and
:func:`variant_hash` gives each config the stable 12-hex id that keys its
leaderboard rows. Axis values are labels; the engines that interpret them
land per-axis (Elo shipped; ridge/FEI/state-space next).

Compatibility rules (enforced in the constructor, so an invalid variant
cannot exist):

- Axis B (response weighting) and Axis C (opponent adjustment) apply only
  to the EPA-family cores (A3 ridge_epa, A4 five_factor, A5 fei_possession);
  other cores carry the ``raw``/``none`` placeholders.
- ``market_only`` (A7) takes no preseason prior — it IS the market.
- ``glickman_stern`` (A6) carries its own dual-timescale AR, so ``carryover``
  is the AR itself; ``carryover_continuity`` and ``market_open_informed``
  compose on top of it as season-boundary state means (D3 talent/returning,
  D4 market-distilled) rather than replacing it.
- ``carryover_conference`` is an Elo season-start rule, so it needs
  ``elo_margin``: each team regresses toward last season's conference mean,
  a too-small or unlabeled conference falls back to the division mean, then
  to ``EloConfig.init`` (1500). It reads the ``conference`` / ``division``
  columns, so it is a college-football variant: the oracle must carry them
  (``cfb_market_oracle_from_lines(..., group_columns=True)``), and a sweep
  over :func:`enumerate_variants` on any other oracle must skip it.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field
from itertools import product

__all__ = ["AXES", "VariantConfig", "enumerate_variants", "variant_hash"]

# Axis label spaces (RESEARCH mapping in the plan file).
AXES: dict[str, tuple[str, ...]] = {
    # A — strength core
    "core": (
        "elo_margin",  # A1
        "elo_blended",  # A2 (margin + WEPA share)
        "ridge_epa",  # A3
        "five_factor",  # A4
        "fei_possession",  # A5
        "glickman_stern",  # A6
        "market_only",  # A7 control
    ),
    # B — EPA/response weighting (EPA-family cores only)
    "response": ("raw", "capped", "wepa", "garbage_filtered"),
    # C — opponent adjustment (EPA-family cores only)
    "opponent_adjust": ("ridge", "iterative", "none"),
    # D — preseason prior
    "prior": ("flat", "carryover", "carryover_continuity", "market_open_informed", "carryover_conference"),
    # E — rating -> WP mapping
    "wp_map": ("elo_logistic", "margin_normal", "isotonic", "monte_carlo"),
    # F — situational HFA treatment
    "hfa": ("fixed", "per_era", "team_specific"),
}

_EPA_CORES = frozenset({"ridge_epa", "five_factor", "fei_possession"})


class _IncompatibleVariant(ValueError):
    """A known but deliberately excluded combination of supported axes."""


@dataclass(frozen=True)
class VariantConfig:
    """One point in the variation matrix (validated on construction).

    Attributes:
        core: Axis A strength core.
        response: Axis B response weighting (EPA-family cores only).
        opponent_adjust: Axis C adjustment scheme (EPA-family cores only).
        prior: Axis D preseason prior.
        wp_map: Axis E rating->WP mapping.
        hfa: Axis F HFA treatment.
        params: Free-form tunables (k, z, alpha, sigma, cap, ...) — part of
            the hash, so a re-tuned variant is a NEW variant.

    Raises:
        ValueError: An axis value is not in ``AXES``, ``response`` or ``opponent_adjust`` is not the
            placeholder on a non-EPA core, ``market_only`` is given a prior other than ``flat``, or
            ``carryover_conference`` is given a core other than ``elo_margin``.

    Example:
        Quick start::

            from sportsdataverse.wexp import VariantConfig, variant_hash
            v = VariantConfig(core="ridge_epa", response="capped", opponent_adjust="ridge", prior="carryover",
                              wp_map="margin_normal", hfa="fixed", params=(("cap", 21.0), ("lam", 25.0)))
            variant_hash(v)
    """

    core: str
    response: str
    opponent_adjust: str
    prior: str
    wp_map: str
    hfa: str
    params: tuple[tuple[str, float], ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        for axis in ("core", "response", "opponent_adjust", "prior", "wp_map", "hfa"):
            value = getattr(self, axis)
            if value not in AXES[axis]:
                raise ValueError(f"unknown {axis} value {value!r}; one of {AXES[axis]}")
        if self.core not in _EPA_CORES:
            if self.response != "raw":
                raise _IncompatibleVariant(
                    f"response={self.response!r} only applies to EPA-family cores, not {self.core!r}"
                )
            if self.opponent_adjust != "none":
                raise _IncompatibleVariant(
                    f"opponent_adjust={self.opponent_adjust!r} only applies to EPA-family cores, not {self.core!r}"
                )
        if self.core == "market_only" and self.prior != "flat":
            raise _IncompatibleVariant("market_only takes no prior (prior must be 'flat')")
        if self.prior == "carryover_conference" and self.core != "elo_margin":
            raise _IncompatibleVariant(
                "prior='carryover_conference' is an Elo season-start rule (core must be 'elo_margin')"
            )


def variant_hash(config: VariantConfig) -> str:
    """Stable 12-hex identifier for a variant config.

    Field-order-insensitive (dataclass fields serialize in declaration
    order; ``params`` are sorted). Any change to any axis value or tunable
    produces a different hash — a re-tuned variant is a new leaderboard row.

    Args:
        config: The variant.

    Returns:
        First 12 hex chars of the SHA-256 of the canonical JSON form.

    Example:
        Quick start::

            from sportsdataverse.wexp.variants import VariantConfig, variant_hash
            variant_hash(VariantConfig(core="elo_margin", response="raw",
                                       opponent_adjust="none", prior="flat",
                                       wp_map="elo_logistic", hfa="fixed"))
    """
    payload = asdict(config)
    payload["params"] = sorted(payload["params"])
    canon = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canon.encode()).hexdigest()[:12]


def enumerate_variants() -> list[VariantConfig]:
    """Generate the pruned axis cross-product.

    EPA-family cores expand across all of B x C; other cores appear once
    per (D, E, F) cell with the placeholder B/C values. Invalid cells are
    skipped via the constructor's compatibility rules.

    Returns:
        The list of valid variants (deduplicated by construction).

    Example:
        Quick start::

            from sportsdataverse.wexp.variants import enumerate_variants
            variants = enumerate_variants()
            len(variants)
    """
    import logging

    excluded = 0
    out: list[VariantConfig] = []
    for core, response, adjust, prior, wp_map, hfa in product(*AXES.values()):
        try:
            out.append(
                VariantConfig(
                    core=core,
                    response=response,
                    opponent_adjust=adjust,
                    prior=prior,
                    wp_map=wp_map,
                    hfa=hfa,
                )
            )
        except _IncompatibleVariant:
            excluded += 1
    logging.getLogger(__name__).debug("Rating variants: %d accepted, %d incompatible", len(out), excluded)
    return out
