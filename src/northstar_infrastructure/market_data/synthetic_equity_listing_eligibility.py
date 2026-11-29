"""Synthetic recommendation-reference listing eligibility (EI4-D7; EI-7G G1, EI7-CF7-5).

``SyntheticListingEligibilitySource`` is the non-test implementation of the
Application port ``EquitySyntheticListingEligibilitySource``. It answers from
one immutable set of explicitly synthetic eligibility references supplied by
the caller -- each an Application ``EquitySyntheticListingEligibility``, so the
Application validates its versions, listing, date, criteria and order. It is
the eligibility counterpart of ``SyntheticListingApplicabilitySource``: it
states no listing fact of its own, embeds no universe, and infers nothing
from a symbol existing, from market data or from the current day.

It is a source for synthetic recommendation-reference eligibility only. It is
not an NSE listing approval service, not real-market tradeability and never
production authority (EI4-D7): every answer's ``is_production_authority`` is
False, every version begins ``synthetic-`` (Core), and every provenance must
be labelled ``synthetic-``.

Accepted session evidence bounds what it may hold. At construction, every
reference must fall on a date that the reviewed production NSE venue-day
reference (``NSEEquityVenueDayReferenceSource.production()``, the EI-1C-2
accepted session evidence) states as a NORMAL_SESSION with a common
continuous boundary. A reference on a closed, weekend, special, unsupported-
boundary or outside-coverage date (after 2026-10-19), or on an unsupported
venue, is refused; so are repeated, conflicting and mixed-universe
references. The session evidence is never injected, so a synthetic catalog
cannot widen it, and its coverage is never extended here.

Lookup, per the port:

- the held reference for exactly ``version``, ``listing`` and ``trading_date``
  is returned unchanged, with its ELIGIBLE, INELIGIBLE and UNKNOWN findings
  as stated -- an UNKNOWN is never turned into ELIGIBLE;
- anything else is None ("not held"), never a default and never eligible: the
  caller fails closed (LISTING_REFERENCE_UNAVAILABLE);
- it never raises EquitySyntheticReferenceUnavailableError, because it answers
  from memory and has no outage;
- an argument of the wrong type raises TypeError; nothing is coerced, trimmed
  or case-folded (Core owns the canonical spelling).

Nothing reads a clock, provider, broker, network, file or database, and
nothing is written.
"""

from __future__ import annotations

from datetime import date, datetime

from northstar_application.ports import (
    EquitySessionResolutionError,
    EquitySyntheticListingEligibility,
    EquitySyntheticListingEligibilitySource,
    EquityVenueDayClassification,
)
from northstar_core.domain.value_objects import ListingReference
from northstar_core.recommendations.equity import EquitySyntheticVersion

from northstar_infrastructure.market_data.nse_equity_research_window_reference import (
    NSEEquityVenueDayReferenceSource,
)

SYNTHETIC_ELIGIBILITY_PROVENANCE_PREFIX = "synthetic-"

_Key = tuple[EquitySyntheticVersion, ListingReference, date]


class InvalidSyntheticListingEligibilityError(ValueError):
    """Raised when synthetic eligibility references are malformed, contradictory or unsupported."""


def _is_plain_date(value: object) -> bool:
    return isinstance(value, date) and not isinstance(value, datetime)


def _held_on_accepted_session(
    venue: NSEEquityVenueDayReferenceSource, reference: EquitySyntheticListingEligibility
) -> None:
    listing, day = reference.listing, reference.trading_date
    try:
        answer = venue.venue_day(listing.exchange_code, day)
    except EquitySessionResolutionError as exc:
        raise InvalidSyntheticListingEligibilityError(
            f"{listing} on {day.isoformat()} is on a venue without accepted session evidence: {exc}"
        ) from exc
    if answer.classification is not EquityVenueDayClassification.NORMAL_SESSION:
        raise InvalidSyntheticListingEligibilityError(
            f"{listing} on {day.isoformat()} is not an accepted normal session "
            f"({answer.classification.value}): {answer.reason}"
        )


class SyntheticListingEligibilitySource(EquitySyntheticListingEligibilitySource):
    """Answers from caller-supplied synthetic eligibility references; anything unheld is None."""

    def __init__(self, references: tuple[EquitySyntheticListingEligibility, ...]) -> None:
        if not isinstance(references, tuple) or not all(
            isinstance(reference, EquitySyntheticListingEligibility) for reference in references
        ):
            raise InvalidSyntheticListingEligibilityError(
                "references must be a tuple of EquitySyntheticListingEligibility."
            )
        venue = NSEEquityVenueDayReferenceSource.production()
        held: dict[_Key, EquitySyntheticListingEligibility] = {}
        universes: dict[EquitySyntheticVersion, EquitySyntheticVersion] = {}
        for reference in references:
            subject = (
                f"{reference.version} for {reference.listing} on "
                f"{reference.trading_date.isoformat()}"
            )
            if not reference.provenance.startswith(SYNTHETIC_ELIGIBILITY_PROVENANCE_PREFIX):
                raise InvalidSyntheticListingEligibilityError(
                    f"{subject}: provenance must be labelled "
                    f"'{SYNTHETIC_ELIGIBILITY_PROVENANCE_PREFIX}'."
                )
            key = (reference.version, reference.listing, reference.trading_date)
            earlier = held.get(key)
            if earlier is not None:
                detail = "repeated" if earlier == reference else "stated with conflicting content"
                raise InvalidSyntheticListingEligibilityError(f"{subject} is {detail}.")
            universe = universes.setdefault(reference.version, reference.universe_version)
            if universe != reference.universe_version:
                raise InvalidSyntheticListingEligibilityError(
                    f"{subject} names universe {reference.universe_version}; the version "
                    f"already names {universe}."
                )
            _held_on_accepted_session(venue, reference)
            held[key] = reference
        self._held = held

    def eligibility(
        self, version: EquitySyntheticVersion, listing: ListingReference, trading_date: date
    ) -> EquitySyntheticListingEligibility | None:
        """Return the held reference for exactly these arguments, or None when none is held."""
        if not isinstance(version, EquitySyntheticVersion):
            raise TypeError("version must be an EquitySyntheticVersion.")
        if not isinstance(listing, ListingReference):
            raise TypeError("listing must be a ListingReference.")
        if not _is_plain_date(trading_date):
            raise TypeError("trading_date must be a plain date.")
        return self._held.get((version, listing, trading_date))
