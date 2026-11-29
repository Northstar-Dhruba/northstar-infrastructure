"""EI-7G G1 (EI7-CF7-5): the non-test synthetic listing-eligibility source.

``SyntheticListingEligibilitySource`` implements the Application port
``EquitySyntheticListingEligibilitySource`` from caller-supplied synthetic
references, bounded by the reviewed production NSE venue-day reference. These
tests prove the port contract directly (held, not held, wrong types), the
construction refusals (unsupported venue, closed, weekend, special,
unsupported-boundary and outside-coverage dates, unlabelled provenance,
repeated, conflicting and mixed-universe references), immutability,
determinism and import isolation, and that the real EI-4C generation use case
accepts it unchanged on the accepted EI-4E world.

Every reference here is SYNTHETIC TEST DATA, approved for nothing. The dates
are confirmed against the accepted venue-day reference, never assumed.
"""

from __future__ import annotations

import ast
import inspect
import os
import socket
import subprocess
import sys
from dataclasses import FrozenInstanceError
from datetime import date, datetime
from pathlib import Path

import pytest
from northstar_application.application_services import (
    EquityRecommendationCheck,
    EquityRecommendationCheckStatus,
    EquityRecommendationEligibilityReason,
    EquityRecommendationGenerationStatus,
    EquityRecommendationRecordingOutcome,
)
from northstar_application.ports import (
    EquitySyntheticEligibilityCriterion,
    EquitySyntheticEligibilityFinding,
    EquitySyntheticEligibilityVerdict,
    EquitySyntheticListingEligibility,
    EquitySyntheticListingEligibilitySource,
    EquityVenueDayClassification,
)
from northstar_core.domain.value_objects import ListingReference
from northstar_core.foundation.value_objects import ExchangeCode, Symbol
from northstar_core.recommendations.equity import EquitySyntheticVersion

from northstar_infrastructure import market_data
from northstar_infrastructure.market_data import (
    NSEEquityVenueDayReferenceSource,
    SyntheticListingEligibilitySource,
)
from northstar_infrastructure.market_data import (
    synthetic_equity_listing_eligibility as module,
)
from northstar_infrastructure.market_data.synthetic_equity_listing_eligibility import (
    SYNTHETIC_ELIGIBILITY_PROVENANCE_PREFIX,
    InvalidSyntheticListingEligibilityError,
)
from tests.equity_recommendation_acceptance_fixtures import (
    DAY as EI4E_DAY,
)
from tests.equity_recommendation_acceptance_fixtures import (
    DISPOSITIONS,
    Pipeline,
    establish_research,
    rows,
)
from tests.equity_recommendation_acceptance_fixtures import (
    INFY as EI4E_INFY,
)
from tests.equity_recommendation_acceptance_fixtures import (
    TCS as EI4E_TCS,
)
from tests.equity_recommendation_acceptance_fixtures import (
    v as ei4e_version,
)

_C = EquitySyntheticEligibilityCriterion
_V = EquitySyntheticEligibilityVerdict
_S = EquityRecommendationGenerationStatus
_R = EquityRecommendationEligibilityReason

NSE = ExchangeCode("NSE")
TCS = ListingReference(Symbol("TCS"), NSE)
MM = ListingReference(Symbol("M&M"), NSE)
INFY = ListingReference(Symbol("INFY"), NSE)
BSE_TCS = ListingReference(Symbol("TCS"), ExchangeCode("BSE"))

SESSION = date(2026, 8, 19)  # accepted NORMAL_SESSION (confirmed below)
OTHER_SESSION = date(2026, 8, 12)  # accepted NORMAL_SESSION (confirmed below)
HORIZON = date(2026, 10, 19)  # the last accepted date: NORMAL_SESSION (confirmed below)
NOT_ACCEPTED = {
    "after the coverage horizon": (date(2026, 10, 20), "OUTSIDE_COVERAGE"),
    "before the coverage": (date(2026, 4, 27), "OUTSIDE_COVERAGE"),
    "weekday trading holiday": (date(2026, 10, 2), "CLOSED"),
    "weekend": (date(2026, 8, 15), "CLOSED"),
    "special session": (date(2026, 11, 8), "SPECIAL_SESSION"),
    "unsupported common boundary": (
        date(2026, 8, 5),
        "NORMAL_SESSION_COMMON_BOUNDARY_UNSUPPORTED",
    ),
}

VERSION = EquitySyntheticVersion("synthetic-g1-eligibility/1")
OTHER_VERSION = EquitySyntheticVersion("synthetic-g1-eligibility/2")
UNIVERSE = EquitySyntheticVersion("synthetic-g1-universe/1")
PROVENANCE = "synthetic-g1-eligibility-test-fixture"


def reference(
    listing: ListingReference = TCS,
    trading_date: date = SESSION,
    *,
    version: EquitySyntheticVersion = VERSION,
    universe: EquitySyntheticVersion = UNIVERSE,
    verdicts: dict[EquitySyntheticEligibilityCriterion, EquitySyntheticEligibilityVerdict]
    | None = None,
    provenance: str = PROVENANCE,
) -> EquitySyntheticListingEligibility:
    """One labelled synthetic eligibility reference; ELIGIBLE unless ``verdicts`` says so."""
    stated = verdicts or {}
    return EquitySyntheticListingEligibility(
        version=version,
        universe_version=universe,
        listing=listing,
        trading_date=trading_date,
        findings=tuple(
            EquitySyntheticEligibilityFinding(
                criterion, stated.get(criterion, _V.ELIGIBLE), f"synthetic G1 test: {criterion}"
            )
            for criterion in _C
        ),
        provenance=provenance,
    )


@pytest.fixture(autouse=True)
def _refuse_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("The synthetic eligibility source must not open a connection.")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket, "create_connection", refuse)


# ---------------------------------------------------------------------------
# A. Port conformance and the accepted session dates used here
# ---------------------------------------------------------------------------


def test_g1_01_the_source_implements_exactly_the_application_port() -> None:
    assert issubclass(SyntheticListingEligibilitySource, EquitySyntheticListingEligibilitySource)
    assert SyntheticListingEligibilitySource.__abstractmethods__ == frozenset()
    port = inspect.signature(EquitySyntheticListingEligibilitySource.eligibility)
    ours = inspect.signature(SyntheticListingEligibilitySource.eligibility)
    assert list(ours.parameters) == list(port.parameters) == [
        "self", "version", "listing", "trading_date",
    ]  # fmt: skip
    public = {n for n in vars(SyntheticListingEligibilitySource) if not n.startswith("_")}
    assert public == {"eligibility"}  # no method beyond the port
    assert isinstance(
        SyntheticListingEligibilitySource(()), EquitySyntheticListingEligibilitySource
    )


def test_g1_02_the_dates_used_here_are_confirmed_by_the_accepted_venue_reference() -> None:
    venue = NSEEquityVenueDayReferenceSource.production()
    assert venue.is_production
    for day in (SESSION, OTHER_SESSION, HORIZON, EI4E_DAY):
        assert venue.venue_day(NSE, day).classification is (
            EquityVenueDayClassification.NORMAL_SESSION
        ), day
    for day, classification in NOT_ACCEPTED.values():
        assert venue.venue_day(NSE, day).classification.value == classification, day


# ---------------------------------------------------------------------------
# B-G. Positive behaviour
# ---------------------------------------------------------------------------


def test_g1_03_a_held_reference_is_returned_unchanged_for_exactly_its_key() -> None:
    held = reference()
    source = SyntheticListingEligibilitySource((held,))
    answer = source.eligibility(VERSION, TCS, SESSION)
    assert answer is held  # the caller's synthetic reference, not a re-derivation
    assert (answer.version, answer.listing, answer.trading_date) == (VERSION, TCS, SESSION)
    assert answer.with_verdict(_V.ELIGIBLE) == tuple(_C)
    assert answer.with_verdict(_V.UNKNOWN) == answer.with_verdict(_V.INELIGIBLE) == ()
    assert answer.is_production_authority is False


def test_g1_04_identity_and_provenance_are_preserved_exactly() -> None:
    held = reference(MM, OTHER_SESSION)
    answer = SyntheticListingEligibilitySource((held,)).eligibility(VERSION, MM, OTHER_SESSION)
    assert answer is not None
    assert (answer.listing.symbol.value, answer.listing.exchange_code.value) == ("M&M", "NSE")
    assert answer.document() == {
        "version": "synthetic-g1-eligibility/1",
        "universe_version": "synthetic-g1-universe/1",
        "listing": {"symbol": "M&M", "exchange_code": "NSE"},
        "trading_date": "2026-08-12",
        "findings": [
            {"criterion": c.value, "verdict": "ELIGIBLE", "basis": f"synthetic G1 test: {c}"}
            for c in _C
        ],
        "provenance": "synthetic-g1-eligibility-test-fixture",
    }
    # Contract-defined order: every criterion once, in declaration order.
    assert [f.criterion for f in answer.findings] == [
        _C.UNIVERSE_MEMBERSHIP, _C.LISTING_STATUS, _C.SERIES, _C.PRICE, _C.LIQUIDITY,
    ]  # fmt: skip


def test_g1_05_ineligible_and_unknown_findings_are_returned_as_stated() -> None:
    ineligible = reference(verdicts={_C.LIQUIDITY: _V.INELIGIBLE})
    unknown = reference(INFY, verdicts={_C.SERIES: _V.UNKNOWN, _C.PRICE: _V.INELIGIBLE})
    source = SyntheticListingEligibilitySource((ineligible, unknown))
    first = source.eligibility(VERSION, TCS, SESSION)
    second = source.eligibility(VERSION, INFY, SESSION)
    assert first is ineligible and first.with_verdict(_V.INELIGIBLE) == (_C.LIQUIDITY,)
    assert second is unknown
    assert second.with_verdict(_V.UNKNOWN) == (_C.SERIES,)  # never turned into ELIGIBLE
    assert second.with_verdict(_V.INELIGIBLE) == (_C.PRICE,)


def test_g1_06_several_listings_dates_and_versions_are_held_independently() -> None:
    held = (
        reference(),
        reference(MM, OTHER_SESSION),
        reference(TCS, HORIZON),
        reference(version=OTHER_VERSION, verdicts={_C.PRICE: _V.INELIGIBLE}),
    )
    source = SyntheticListingEligibilitySource(held)
    assert [source.eligibility(r.version, r.listing, r.trading_date) for r in held] == list(held)
    assert source.eligibility(VERSION, TCS, HORIZON) is held[2]  # the last accepted date


def test_g1_07_repeated_and_fresh_instance_answers_are_identical_and_immutable() -> None:
    held = (reference(), reference(MM, OTHER_SESSION))
    source = SyntheticListingEligibilitySource(held)
    first = source.eligibility(VERSION, TCS, SESSION)
    assert all(source.eligibility(VERSION, TCS, SESSION) is first for _ in range(3))
    fresh = SyntheticListingEligibilitySource(tuple(reference(*k) for k in (
        (TCS, SESSION), (MM, OTHER_SESSION),
    )))  # fmt: skip
    again = fresh.eligibility(VERSION, TCS, SESSION)
    assert again is not first and again == first and again.document() == first.document()
    with pytest.raises(FrozenInstanceError):
        first.provenance = "synthetic-altered"  # type: ignore[misc]
    with pytest.raises(FrozenInstanceError):
        first.findings[0].verdict = _V.INELIGIBLE  # type: ignore[misc]
    assert isinstance(first.findings, tuple)
    assert source.eligibility(VERSION, TCS, SESSION) == fresh.eligibility(VERSION, TCS, SESSION)


def test_g1_08_the_caller_cannot_alter_what_the_source_holds() -> None:
    supplied = [reference()]
    source = SyntheticListingEligibilitySource(tuple(supplied))
    supplied.clear()
    supplied.append(reference(verdicts={_C.PRICE: _V.INELIGIBLE}))
    answer = source.eligibility(VERSION, TCS, SESSION)
    assert answer is not None and answer.with_verdict(_V.INELIGIBLE) == ()


# ---------------------------------------------------------------------------
# L. Negative behaviour at lookup: anything not held is None, never eligible
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("version", "listing", "trading_date"),
    [
        (VERSION, INFY, SESSION),  # unknown listing
        (VERSION, TCS, OTHER_SESSION),  # an accepted session with no reference
        (VERSION, MM, SESSION),  # another listing on the held date
        (OTHER_VERSION, TCS, SESSION),  # another version: never substituted
        (VERSION, BSE_TCS, SESSION),  # another venue: no cross-venue answer
        (VERSION, TCS, date(2026, 10, 20)),  # after the accepted horizon
        (VERSION, TCS, date(2026, 10, 2)),  # a trading holiday
        (VERSION, TCS, date(2026, 8, 15)),  # a weekend
    ],
    ids=[
        "unknown listing", "unreferenced session", "other listing", "other version",
        "other venue", "beyond horizon", "holiday", "weekend",
    ],
)  # fmt: skip
def test_g1_09_anything_not_held_is_none(
    version: EquitySyntheticVersion, listing: ListingReference, trading_date: date
) -> None:
    source = SyntheticListingEligibilitySource((reference(),))
    assert source.eligibility(version, listing, trading_date) is None


def test_g1_10_an_empty_source_holds_nothing() -> None:
    assert SyntheticListingEligibilitySource(()).eligibility(VERSION, TCS, SESSION) is None


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (("synthetic-g1-eligibility/1", TCS, SESSION), "version"),
        ((VERSION, "TCS", SESSION), "listing"),
        ((VERSION, (Symbol("TCS"), NSE), SESSION), "listing"),
        ((VERSION, TCS, datetime(2026, 8, 19)), "trading_date"),
        ((VERSION, TCS, "2026-08-19"), "trading_date"),
    ],
    ids=["text version", "text listing", "tuple listing", "datetime", "text date"],
)
def test_g1_11_arguments_of_the_wrong_type_are_refused_not_coerced(
    arguments: tuple[object, object, object], message: str
) -> None:
    source = SyntheticListingEligibilitySource((reference(),))
    with pytest.raises(TypeError, match=message):
        source.eligibility(*arguments)  # type: ignore[arg-type]


def test_g1_12_canonical_identity_is_core_s_and_is_not_rewritten_here() -> None:
    """Core canonicalizes a Symbol; the source matches only the exact canonical listing."""
    source = SyntheticListingEligibilitySource((reference(MM, OTHER_SESSION),))
    assert source.eligibility(VERSION, ListingReference(Symbol("M&M"), NSE), OTHER_SESSION)
    assert source.eligibility(VERSION, ListingReference(Symbol("MM"), NSE), OTHER_SESSION) is None
    assert source.eligibility(VERSION, ListingReference(Symbol("M"), NSE), OTHER_SESSION) is None


# ---------------------------------------------------------------------------
# Construction refusals: what the source may hold
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("day", "classification"), NOT_ACCEPTED.values(), ids=NOT_ACCEPTED)
def test_g1_13_a_reference_outside_an_accepted_normal_session_is_refused(
    day: date, classification: str
) -> None:
    with pytest.raises(InvalidSyntheticListingEligibilityError, match=classification):
        SyntheticListingEligibilitySource((reference(TCS, day),))


def test_g1_14_a_reference_on_a_venue_without_accepted_evidence_is_refused() -> None:
    with pytest.raises(InvalidSyntheticListingEligibilityError, match="BSE") as raised:
        SyntheticListingEligibilitySource((reference(BSE_TCS),))
    assert raised.value.__cause__ is not None


def test_g1_15_one_unsupported_reference_refuses_the_whole_set() -> None:
    with pytest.raises(InvalidSyntheticListingEligibilityError):
        SyntheticListingEligibilitySource((reference(), reference(TCS, date(2026, 10, 20))))


@pytest.mark.parametrize(
    "provenance",
    ["ei4e-eligibility-fixture", "production listing master", "Synthetic-g1", " synthetic-g1"],
)
def test_g1_16_provenance_must_be_labelled_synthetic(provenance: str) -> None:
    assert SYNTHETIC_ELIGIBILITY_PROVENANCE_PREFIX == "synthetic-"
    with pytest.raises(InvalidSyntheticListingEligibilityError, match="provenance"):
        SyntheticListingEligibilitySource((reference(provenance=provenance),))


def test_g1_17_repeated_conflicting_and_mixed_universe_references_are_refused() -> None:
    with pytest.raises(InvalidSyntheticListingEligibilityError, match="repeated"):
        SyntheticListingEligibilitySource((reference(), reference()))
    with pytest.raises(InvalidSyntheticListingEligibilityError, match="conflicting"):
        SyntheticListingEligibilitySource(
            (reference(), reference(verdicts={_C.SERIES: _V.INELIGIBLE}))
        )
    with pytest.raises(InvalidSyntheticListingEligibilityError, match="universe"):
        SyntheticListingEligibilitySource(
            (reference(), reference(MM, universe=EquitySyntheticVersion("synthetic-other/1")))
        )
    # Different versions may name different universes.
    other_universe = EquitySyntheticVersion("synthetic-g1-universe/2")
    SyntheticListingEligibilitySource(
        (reference(), reference(version=OTHER_VERSION, universe=other_universe))
    )


@pytest.mark.parametrize(
    "references",
    [[], None, (object(),), ("TCS",), [reference()]],
    ids=["list", "none", "object", "text", "list of references"],
)
def test_g1_18_references_must_be_a_tuple_of_application_references(references: object) -> None:
    with pytest.raises(InvalidSyntheticListingEligibilityError, match="tuple"):
        SyntheticListingEligibilitySource(references)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# J, K. Architecture, import isolation and non-mutation
# ---------------------------------------------------------------------------

_ALLOWED_IMPORTS = {
    "__future__",
    "datetime",
    "northstar_application.ports",
    "northstar_core.domain.value_objects",
    "northstar_core.recommendations.equity",
    "northstar_infrastructure.market_data.nse_equity_research_window_reference",
}
_FORBIDDEN_NAMES = {
    "now", "today", "utcnow", "time", "sleep", "random", "uuid4", "open", "connect",
    "sqlite3", "socket", "urlopen", "environ", "getenv", "Path", "write_text", "mkdir",
}  # fmt: skip


def _tree() -> ast.Module:
    return ast.parse(Path(inspect.getfile(module)).read_text(encoding="utf-8"))


def test_g1_19_the_module_imports_only_production_ports_core_and_session_evidence() -> None:
    tree = _tree()
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            imported.add(node.module or "")
        elif isinstance(node, ast.Import):
            imported |= {alias.name for alias in node.names}
    assert imported == _ALLOWED_IMPORTS
    assert not [
        m for m in imported if m.startswith(("tests", "pytest", "unittest", "northstar_api"))
    ]
    assert not [m for m in imported if "persistence" in m or "application_services" in m]


def test_g1_20_the_module_reads_no_clock_file_network_environment_or_database() -> None:
    tree = _tree()
    used = {
        node.attr if isinstance(node, ast.Attribute) else node.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute | ast.Name)
    }
    assert not used & _FORBIDDEN_NAMES, used & _FORBIDDEN_NAMES
    assert not [n for n in ast.walk(tree) if isinstance(n, ast.Global | ast.Nonlocal)]


def test_g1_21_lookups_write_nothing_and_leave_the_accepted_catalog_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    catalog = market_data.PRODUCTION_NSE_EQUITY_SESSION_CATALOG
    before = (catalog.coverage_through, catalog.version, catalog.normal_sessions)
    source = SyntheticListingEligibilitySource((reference(), reference(MM, OTHER_SESSION)))
    for _ in range(3):
        source.eligibility(VERSION, TCS, SESSION)
        source.eligibility(VERSION, INFY, SESSION)
    assert list(tmp_path.iterdir()) == []
    assert (catalog.coverage_through, catalog.version, catalog.normal_sessions) == before
    assert catalog.coverage_through == HORIZON  # never extended here


def test_g1_22_the_package_export_is_importable_without_the_test_tree(tmp_path: Path) -> None:
    """An isolated interpreter (-I: no cwd, no PYTHONPATH) imports it from the installed package."""
    script = (
        "from northstar_infrastructure.market_data import SyntheticListingEligibilitySource as S\n"
        "import sys\n"
        "loaded = [m for m in sys.modules if m.split('.')[0] in ('tests', 'pytest')]\n"
        "assert not loaded, loaded\n"
        "print(S.__module__)\n"
    )
    environment = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    completed = subprocess.run(
        [sys.executable, "-I", "-c", script],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == (
        "northstar_infrastructure.market_data.synthetic_equity_listing_eligibility"
    )
    assert list(tmp_path.iterdir()) == []


# ---------------------------------------------------------------------------
# H. The real EI-4C generation use case accepts the source unchanged
# ---------------------------------------------------------------------------


def _ei4e_reference(
    listing: ListingReference = EI4E_TCS,
    verdicts: dict[EquitySyntheticEligibilityCriterion, EquitySyntheticEligibilityVerdict]
    | None = None,
    version: str = "eligibility/1",
) -> EquitySyntheticListingEligibility:
    return reference(
        listing,
        EI4E_DAY,
        version=ei4e_version(version),
        universe=ei4e_version("universe/g1"),
        verdicts=verdicts,
        provenance="synthetic-g1-ei4e-eligibility",
    )


@pytest.fixture
def pipeline(tmp_path: Path) -> Pipeline:
    pipeline = Pipeline(tmp_path / "g1.sqlite3")
    establish_research(pipeline)  # the accepted EI-4E world: a committed TCS CANDIDATE
    return pipeline


def test_g1_23_generation_proposes_with_the_real_source_and_the_record_verifies(
    pipeline: Pipeline,
) -> None:
    held = _ei4e_reference()
    pipeline.eligibility = SyntheticListingEligibilitySource((held,))  # type: ignore[assignment]
    audit = pipeline.generate()
    assert audit.status is _S.PROPOSED and audit.reasons == ()
    assert audit.inputs is not None and audit.inputs.listing_eligibility is held
    check = next(
        c for c in audit.checks if c.check is EquityRecommendationCheck.LISTING_ELIGIBILITY
    )
    assert check.status is EquityRecommendationCheckStatus.PASSED
    assert "not production authority" in check.detail
    result = pipeline.recorder().execute(audit)
    assert result.outcome is EquityRecommendationRecordingOutcome.COMMITTED
    assert audit.generation_key is not None
    verified = pipeline.verify_stored().execute(audit.generation_key)
    assert verified is not None and verified.evaluation_reproduced
    assert verified.source_integrity_verified and not verified.issuance_established
    (row,) = rows(pipeline.database, DISPOSITIONS)
    assert row["disposition_kind"] == "PROPOSED"


@pytest.mark.parametrize(
    ("held", "status", "reason"),
    [
        (
            lambda: (_ei4e_reference(verdicts={_C.LIQUIDITY: _V.INELIGIBLE}),),
            _S.NOT_ELIGIBLE,
            _R.LISTING_NOT_ELIGIBLE,
        ),
        (
            lambda: (_ei4e_reference(verdicts={_C.SERIES: _V.UNKNOWN}),),
            _S.DEPENDENCY_UNAVAILABLE,
            _R.LISTING_ELIGIBILITY_UNKNOWN,
        ),
        (lambda: (), _S.DEPENDENCY_UNAVAILABLE, _R.LISTING_REFERENCE_UNAVAILABLE),
        (
            lambda: (_ei4e_reference(EI4E_INFY),),
            _S.DEPENDENCY_UNAVAILABLE,
            _R.LISTING_REFERENCE_UNAVAILABLE,
        ),
        (
            lambda: (_ei4e_reference(version="eligibility/other"),),
            _S.DEPENDENCY_UNAVAILABLE,
            _R.LISTING_REFERENCE_UNAVAILABLE,
        ),
    ],
    ids=["ineligible", "unknown criterion", "nothing held", "other listing", "other version"],
)
def test_g1_24_generation_fails_closed_on_every_non_eligible_answer(
    pipeline: Pipeline, held: object, status: object, reason: object
) -> None:
    pipeline.eligibility = SyntheticListingEligibilitySource(held())  # type: ignore[assignment, operator]
    audit = pipeline.generate()
    assert audit.proposal is None
    assert (audit.status, audit.reasons) == (status, (reason,))
