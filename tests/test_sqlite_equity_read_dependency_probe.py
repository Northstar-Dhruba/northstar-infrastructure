"""EI-7E P2: the read-only SQLite dependency probe (EI7E-D02) on real SQLite.

Acceptance of the EI-7 Decision Register, section 15.3, and the design,
section 25.5, at the Infrastructure layer: ``SQLiteReadOnlyEquityReadDependencyProbe``
implements the Application port ``EquityReadDependencyProbe`` (EI-7E P1) through
the EI-7D strictly read-only transaction, checks that every table of
``EQUITY_READ_REQUIRED_TABLES`` exists as a physical table, and reports
READABLE, retryable unavailability or the SI-A permanent storage contract.

Every database is a disposable file in its own directory: a zero-row schema
built by the accepted schema initializers, a copy of the EI-7D fixture world
built through the accepted write chain (tests/equity_read_only_fixtures.py),
or a deliberately damaged or foreign file. Each test captures the file state
AFTER the fixture is prepared (and after any deliberate damage) and compares
it after the probe, so only the probe's own effect is measured. Tests marked
"injection" replace the real read-only connection by a proxy that reports a
chosen SQLite result code; every other test exercises real SQLite. Nothing
touches an operational database, the network or a clock.
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
import os
import socket
import sqlite3
import subprocess
import sys
import typing
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest
from northstar_application.ports import (
    EquityCandleEvidenceUnavailableError,
    EquityIntradayResearchTimelineUnavailableError,
    EquityReadDependencyProbe,
    EquityReadDependencyProbeOutcome,
    EquityReadDependencyProbeResult,
    EquityReadDependencyUnavailableError,
    EquityReadStorageIntegrityCondition,
    EquityReadStorageIntegrityError,
    EquityRecommendationGenerationStoreUnavailableError,
    EquityRecommendationIssuanceUnavailableError,
    EquityRecommendationLifecycleStoreUnavailableError,
)

from northstar_infrastructure import persistence
from northstar_infrastructure.persistence import (
    SQLiteReadOnlyEquityReadDependencyProbe,
    initialize_equity_candle_evidence_schema,
    initialize_equity_intraday_research_timeline_schema,
    initialize_equity_recommendation_generation_schema,
    initialize_equity_recommendation_issuance_schema,
    initialize_equity_recommendation_lifecycle_schema,
)
from northstar_infrastructure.persistence import (
    sqlite_equity_read_dependency_probe as probe_module,
)
from northstar_infrastructure.persistence import sqlite_equity_read_only as connection_module
from northstar_infrastructure.persistence.sqlite_equity_read_dependency_probe import (
    EQUITY_READ_REQUIRED_TABLES,
)
from tests.equity_lifecycle_monitoring_fixtures import copy_world
from tests.equity_read_only_fixtures import (
    base_world,
    convert_to_wal,
    crash_image,
    damage_page,
    file_state,
    readers,
    research_snapshot_ids,
    sidecars,
)
from tests.equity_recommendation_acceptance_fixtures import CONFIG, DAY, NSE, TCS, raw
from tests.equity_recommendation_lifecycle_fixtures import LifecycleWorld

_C = EquityReadStorageIntegrityCondition
_READABLE = EquityReadDependencyProbeResult(EquityReadDependencyProbeOutcome.READABLE)
_INFRA_ROOT = Path(__file__).resolve().parents[1]
_SRC = Path(persistence.__file__).resolve().parents[1]
_MODULE = Path(inspect.getfile(probe_module))
_SENSITIVE = (
    "C:/secret/northstar-equity.sqlite3",
    "SELECT name FROM sqlite_master WHERE type = 'table'",
    "connection-id 7f3a-91",
    "database disk image is malformed",
)
_REQUIRED = (
    "equity_recommendation_issuance_ledger",
    "equity_recommendation_issuances",
    "equity_recommendation_issuance_declarations",
    "equity_recommendation_generation_dispositions",
    "equity_recommendation_lifecycle_events",
    "equity_intraday_research_timelines",
    "equity_intraday_research_timeline_entries",
    "equity_candle_evidence_snapshots",
    "equity_candle_evidence_snapshot_entries",
    "equity_candle_journal",
)
_NOT_REQUIRED = (
    "equity_recommendation_generation_attempts",
    "equity_synthetic_policy_publications",
    "equity_synthetic_policy_definitions",
    "equity_synthetic_policy_sets",
)
_INITIALIZERS = (
    initialize_equity_candle_evidence_schema,
    initialize_equity_intraday_research_timeline_schema,
    initialize_equity_recommendation_generation_schema,
    initialize_equity_recommendation_issuance_schema,
    initialize_equity_recommendation_lifecycle_schema,
)


@pytest.fixture(autouse=True)
def _refuse_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("EI-7E P2 tests must not open network connections.")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket, "create_connection", refuse)


@pytest.fixture(scope="module")
def template(tmp_path_factory: pytest.TempPathFactory) -> LifecycleWorld:
    return base_world(tmp_path_factory.mktemp("ei7e-p2") / "template.sqlite3")


@pytest.fixture
def world(template: LifecycleWorld, tmp_path: Path) -> LifecycleWorld:
    """A disposable copy of the populated EI-7D world, alone in its own directory."""
    directory = tmp_path / "sealed"
    directory.mkdir()
    return copy_world(template, directory / "ei7d.sqlite3")


@pytest.fixture
def empty_schema(tmp_path: Path) -> Path:
    """TEST-ONLY: a zero-row Equity file built by the accepted schema initializers."""
    directory = tmp_path / "schema"
    directory.mkdir()
    database = directory / "equity.sqlite3"
    with closing(sqlite3.connect(database)) as connection:
        for initialize in _INITIALIZERS:
            initialize(connection)
        connection.commit()
    assert sidecars(database) == []
    return database


def _ddl(database: Path, *statements: str) -> None:
    """TEST-ONLY setup of a disposable file (never the probe): raw DDL, foreign keys off."""
    with closing(sqlite3.connect(database, isolation_level=None)) as connection:
        connection.execute("PRAGMA foreign_keys = OFF")
        for statement in statements:
            connection.execute(statement)
    assert sidecars(database) == []


def _drop(database: Path, *tables: str) -> None:
    _ddl(database, *(f'DROP TABLE "{table}"' for table in tables))


def _tables(database: Path) -> set[str]:
    uri = f"{database.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as connection:
        rows = connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        return {row[0] for row in rows}


def _probe(database: Path) -> EquityReadDependencyProbeResult:
    return SQLiteReadOnlyEquityReadDependencyProbe(database).probe()


def _public(error: BaseException) -> tuple[str, ...]:
    return (str(error), repr(error), *(str(a) for a in error.args))


def _unavailable(database: Path) -> EquityReadDependencyUnavailableError:
    """Probe, assert retryable unavailability, and return the error."""
    with pytest.raises(EquityReadDependencyUnavailableError) as raised:
        _probe(database)
    error = raised.value
    assert error.retryable is True
    assert not isinstance(error, EquityReadStorageIntegrityError)
    assert str(error) == str(EquityReadDependencyUnavailableError())  # the fixed text only
    return error


def _permanent(database: Path, condition: _C) -> EquityReadStorageIntegrityError:
    with pytest.raises(EquityReadStorageIntegrityError) as raised:
        _probe(database)
    error = raised.value
    assert error.condition is condition and error.retryable is False
    assert not isinstance(error, EquityReadDependencyUnavailableError)
    assert isinstance(error.__cause__, sqlite3.Error)  # the engine error, kept for diagnosis
    for text in _public(error):
        assert str(database) not in text and "SELECT" not in text and "sqlite_master" not in text
    return error


def _coded(code: int, message: str = " | ".join(_SENSITIVE)) -> sqlite3.DatabaseError:
    error = sqlite3.DatabaseError(message)
    error.sqlite_errorcode = code  # type: ignore[attr-defined]
    error.sqlite_errorname = "TEST"  # type: ignore[attr-defined]
    return error


class _Tracked:
    """TEST-ONLY: the real read-only connection, recording its close; optionally failing.

    With ``code`` set (injection), the first SELECT reports that SQLite result code.
    """

    def __init__(self, real: sqlite3.Connection, code: int | None) -> None:
        self._real, self._code, self.closed = real, code, False

    def execute(self, statement: str, *args: Any) -> Any:
        if self._code is not None and statement.lstrip().upper().startswith("SELECT"):
            raise _coded(self._code)
        return self._real.execute(statement, *args)

    @property
    def in_transaction(self) -> bool:
        return self._real.in_transaction

    def rollback(self) -> None:
        self._real.rollback()

    def close(self) -> None:
        self._real.close()
        self.closed = True


def _track(monkeypatch: pytest.MonkeyPatch, code: int | None = None) -> list[_Tracked]:
    real, opened = connection_module.connect_read_only, []

    def connect(database_path: Path) -> Any:
        opened.append(_Tracked(real(database_path), code))
        return opened[-1]

    monkeypatch.setattr(connection_module, "connect_read_only", connect)
    return opened


# ======================================================================
# 14.1 The adapter implements the P1 port
# ======================================================================


def test_c01_it_implements_the_p1_port_and_takes_a_path(tmp_path: Path) -> None:
    for path in (tmp_path / "a.sqlite3", str(tmp_path / "b.sqlite3")):
        probe = SQLiteReadOnlyEquityReadDependencyProbe(path)
        assert isinstance(probe, EquityReadDependencyProbe)
        assert vars(probe) == {"_database_path": Path(path)}
    for invalid in (None, 1, b"x.sqlite3"):
        with pytest.raises(TypeError):
            SQLiteReadOnlyEquityReadDependencyProbe(invalid)  # type: ignore[arg-type]


def test_c02_probe_takes_nothing_and_returns_the_p1_result() -> None:
    method = SQLiteReadOnlyEquityReadDependencyProbe.probe
    assert list(inspect.signature(method).parameters) == ["self"]
    assert typing.get_type_hints(method) == {"return": EquityReadDependencyProbeResult}


def test_c03_construction_opens_reads_and_creates_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*_args: object) -> None:
        raise AssertionError("construction must not connect")

    monkeypatch.setattr(connection_module, "connect_read_only", refuse)
    monkeypatch.setattr(sqlite3, "connect", refuse)
    SQLiteReadOnlyEquityReadDependencyProbe(tmp_path / "absent" / "equity.sqlite3")
    assert list(tmp_path.iterdir()) == []


def test_c04_the_adapter_is_exported_from_persistence() -> None:
    assert "SQLiteReadOnlyEquityReadDependencyProbe" in persistence.__all__
    assert persistence.SQLiteReadOnlyEquityReadDependencyProbe is (
        probe_module.SQLiteReadOnlyEquityReadDependencyProbe
    )


def test_c05_the_module_defines_no_second_p1_or_si_a_contract() -> None:
    defined = {
        name
        for name, obj in vars(probe_module).items()
        if isinstance(obj, type) and obj.__module__ == probe_module.__name__
    }
    assert defined == {"SQLiteReadOnlyEquityReadDependencyProbe", "_MissingEquityReadTablesError"}
    assert issubclass(probe_module._MissingEquityReadTablesError, LookupError)  # noqa: SLF001
    assert not issubclass(probe_module._MissingEquityReadTablesError, sqlite3.Error)  # noqa: SLF001


# ======================================================================
# 6. The required tables, derived from the reader SQL and proven by behaviour
# ======================================================================


def test_t01_the_required_set_is_exactly_the_ten_reader_tables() -> None:
    assert isinstance(EQUITY_READ_REQUIRED_TABLES, frozenset)
    assert set(_REQUIRED) == EQUITY_READ_REQUIRED_TABLES and len(_REQUIRED) == 10
    assert not EQUITY_READ_REQUIRED_TABLES & set(_NOT_REQUIRED)


def test_t02_every_required_name_is_a_table_of_the_accepted_schemas(empty_schema: Path) -> None:
    created = _tables(empty_schema)
    assert EQUITY_READ_REQUIRED_TABLES <= created
    assert created - EQUITY_READ_REQUIRED_TABLES <= {
        "equity_recommendation_generation_attempts",
        "sqlite_sequence",
    }


def _family_calls(world: LifecycleWorld) -> dict[str, Callable[[], Any]]:
    """One call of each reader method an approved Equity query makes (EI-7C)."""
    r = readers(world.database)
    issuance = r["issuances"].load_issuance(world.issuance_id)
    assert issuance is not None
    key = issuance.recommendation.generation_key
    snapshot_id = research_snapshot_ids(world.database)[1]
    return {
        "sessions": lambda: r["sessions"].recorded_session_issuances(NSE, DAY, limit=50),
        "session_issuance": lambda: r["issuances"].load_session_issuance(CONFIG.strategy, TCS, DAY),
        "lifecycle": lambda: r["lifecycles"].load_lifecycle(world.issuance_id),
        "disposition": lambda: r["generations"].load_disposition(key),
        "timeline": lambda: r["timelines"].load(CONFIG.strategy, TCS, DAY),
        "snapshot": lambda: r["snapshots"].get_snapshot(snapshot_id),
    }


_NEEDED_BY = {
    "equity_recommendation_issuance_ledger": (
        "sessions",
        EquityRecommendationIssuanceUnavailableError,
    ),
    "equity_recommendation_issuances": ("sessions", EquityRecommendationIssuanceUnavailableError),
    "equity_recommendation_issuance_declarations": (
        "sessions",
        EquityRecommendationIssuanceUnavailableError,
    ),
    "equity_recommendation_generation_dispositions": (
        "disposition",
        EquityRecommendationGenerationStoreUnavailableError,
    ),
    "equity_recommendation_lifecycle_events": (
        "lifecycle",
        EquityRecommendationLifecycleStoreUnavailableError,
    ),
    "equity_intraday_research_timelines": (
        "timeline",
        EquityIntradayResearchTimelineUnavailableError,
    ),
    "equity_intraday_research_timeline_entries": (
        "timeline",
        EquityIntradayResearchTimelineUnavailableError,
    ),
    "equity_candle_evidence_snapshots": ("snapshot", EquityCandleEvidenceUnavailableError),
    "equity_candle_evidence_snapshot_entries": ("snapshot", EquityCandleEvidenceUnavailableError),
    "equity_candle_journal": ("snapshot", EquityCandleEvidenceUnavailableError),
}


@pytest.mark.parametrize("table", _REQUIRED)
def test_t03_each_required_table_is_read_by_an_approved_query_and_its_absence_refuses(
    world: LifecycleWorld, table: str
) -> None:
    calls = _family_calls(world)
    _drop(world.database, table)
    family, unavailable = _NEEDED_BY[table]
    with pytest.raises(unavailable) as raised:  # the reader genuinely needs the table
        calls[family]()
    assert not isinstance(raised.value, EquityReadStorageIntegrityError)
    before = file_state(world.database)
    _unavailable(world.database)
    assert file_state(world.database) == before


def test_t04_the_excluded_tables_are_read_by_no_approved_query(world: LifecycleWorld) -> None:
    calls = _family_calls(world)
    excluded = [t for t in _NOT_REQUIRED if t in _tables(world.database)]
    assert "equity_recommendation_generation_attempts" in excluded
    _drop(world.database, *excluded)
    for family, call in calls.items():
        assert call() is not None, family
    assert _probe(world.database) == _READABLE


# ======================================================================
# 14.2 READABLE
# ======================================================================


def test_s01_a_zero_row_accepted_schema_is_readable_and_unchanged(empty_schema: Path) -> None:
    before = file_state(empty_schema)
    result = _probe(empty_schema)
    assert result == _READABLE and type(result) is EquityReadDependencyProbeResult
    assert result.status is EquityReadDependencyProbeOutcome.READABLE
    with pytest.raises(dataclasses.FrozenInstanceError):
        result.status = EquityReadDependencyProbeOutcome.READABLE  # type: ignore[misc]
    assert file_state(empty_schema) == before and sidecars(empty_schema) == []


def test_s02_the_populated_world_is_readable_repeatedly_and_by_a_new_instance(
    world: LifecycleWorld,
) -> None:
    before = file_state(world.database)
    probe = SQLiteReadOnlyEquityReadDependencyProbe(world.database)
    assert [probe.probe() for _ in range(3)] == [_READABLE] * 3
    assert SQLiteReadOnlyEquityReadDependencyProbe(str(world.database)).probe() == _READABLE
    assert file_state(world.database) == before and sidecars(world.database) == []


def test_s03_only_table_names_are_checked_never_columns_or_rows(tmp_path: Path) -> None:
    database = tmp_path / "names-only.sqlite3"
    _ddl(database, *(f'CREATE TABLE "{t}" (placeholder)' for t in _REQUIRED))
    before = file_state(database)
    assert _probe(database) == _READABLE  # the narrow probe; not a schema validator
    assert file_state(database) == before


def test_s04_the_connection_is_closed_after_success(
    empty_schema: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened = _track(monkeypatch)
    assert _probe(empty_schema) == _READABLE
    assert len(opened) == 1 and opened[0].closed


# ======================================================================
# 14.3 Missing required tables: retryable unavailability
# ======================================================================


@pytest.mark.parametrize("table", _REQUIRED)
def test_m01_any_one_missing_table_is_unavailable_and_named_only_privately(
    empty_schema: Path, table: str
) -> None:
    _drop(empty_schema, table)
    before = file_state(empty_schema)
    error = _unavailable(empty_schema)
    cause = error.__cause__
    assert type(cause).__name__ == "_MissingEquityReadTablesError" and table in str(cause)
    assert not any(table in text for text in _public(error))
    assert file_state(empty_schema) == before


def test_m02_no_equity_tables_or_only_unrelated_tables_are_unavailable(tmp_path: Path) -> None:
    bare = tmp_path / "bare.sqlite3"
    _ddl(bare, "CREATE TABLE futures_daily_bars (x)", "CREATE TABLE notes (y)")
    empty = tmp_path / "zero-bytes.sqlite3"
    empty.write_bytes(b"")
    for database in (bare, empty):
        before = file_state(database)
        _unavailable(database)
        assert file_state(database) == before


def test_m03_a_same_named_view_never_counts_as_the_table(empty_schema: Path) -> None:
    _drop(empty_schema, "equity_candle_journal")
    _ddl(empty_schema, 'CREATE VIEW "equity_candle_journal" AS SELECT 1 AS sequence')
    before = file_state(empty_schema)
    _unavailable(empty_schema)
    assert file_state(empty_schema) == before


@pytest.mark.parametrize(
    "name",
    ["equity_candle_journal_old", "equity_candle_journals", "EQUITY_CANDLE_JOURNAL"],
)
def test_m04_a_similarly_named_table_never_counts_as_exact(empty_schema: Path, name: str) -> None:
    _drop(empty_schema, "equity_candle_journal")
    _ddl(empty_schema, f'CREATE TABLE "{name}" (sequence)')
    _unavailable(empty_schema)


def test_m05_the_connection_is_closed_after_a_missing_table_refusal(
    empty_schema: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _drop(empty_schema, "equity_recommendation_issuances")
    opened = _track(monkeypatch)
    _unavailable(empty_schema)
    assert len(opened) == 1 and opened[0].closed


# ======================================================================
# 14.4 Missing or inaccessible storage
# ======================================================================


def test_u01_a_missing_file_or_directory_is_unavailable_and_nothing_is_created(
    tmp_path: Path,
) -> None:
    for database in (tmp_path / "missing.sqlite3", tmp_path / "absent" / "missing.sqlite3"):
        error = _unavailable(database)
        assert isinstance(error.__cause__, connection_module.ReadOnlyDatabaseRefusedError)
    assert list(tmp_path.iterdir()) == []


def test_u02_a_nul_path_and_a_directory_path_are_unavailable(tmp_path: Path) -> None:
    _unavailable(tmp_path / "bad\x00name.sqlite3")
    directory = tmp_path / "a-directory.sqlite3"
    directory.mkdir()
    _unavailable(directory)
    assert list(directory.iterdir()) == []


def test_u03_real_cantopen_is_unavailable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(connection_module, "_require_rollback_journal", lambda path: None)
    error = _unavailable(tmp_path / "missing.sqlite3")
    assert error.__cause__.sqlite_errorcode & 0xFF == sqlite3.SQLITE_CANTOPEN  # type: ignore[union-attr]
    assert list(tmp_path.iterdir()) == []


def test_u04_real_busy_is_unavailable_and_closed(
    world: LifecycleWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(connection_module, "READ_ONLY_BUSY_TIMEOUT_SECONDS", 0.05)
    opened = _track(monkeypatch)
    holder = raw(world.database)
    try:
        holder.execute("BEGIN EXCLUSIVE")
        error = _unavailable(world.database)
        assert error.__cause__.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY  # type: ignore[union-attr]
    finally:
        holder.execute("ROLLBACK")
        holder.close()
    assert all(c.closed for c in opened)
    assert _probe(world.database) == _READABLE  # the lock was the only cause


@pytest.mark.parametrize(
    "code",
    [
        sqlite3.SQLITE_LOCKED,
        sqlite3.SQLITE_LOCKED_SHAREDCACHE,
        sqlite3.SQLITE_BUSY,
        sqlite3.SQLITE_BUSY_SNAPSHOT,
        sqlite3.SQLITE_IOERR_READ,
        sqlite3.SQLITE_ERROR,
    ],
)
def test_u05_injected_availability_codes_are_unavailable_chained_and_closed(
    empty_schema: Path, monkeypatch: pytest.MonkeyPatch, code: int
) -> None:
    """Injection: SQLITE_LOCKED needs a shared cache to occur for real."""
    before = file_state(empty_schema)
    opened = _track(monkeypatch, code)
    error = _unavailable(empty_schema)
    assert error.__cause__.sqlite_errorcode == code  # type: ignore[union-attr]
    assert len(opened) == 1 and opened[0].closed
    assert file_state(empty_schema) == before


# ======================================================================
# 14.6 / 14.7 WAL refusal and the hot journal
# ======================================================================


def test_w01_a_wal_file_is_refused_before_open_and_nothing_is_created(
    world: LifecycleWorld,
) -> None:
    convert_to_wal(world.database)
    before = file_state(world.database)
    assert world.database.read_bytes()[18:20] == b"\x02\x02"
    error = _unavailable(world.database)
    assert isinstance(error.__cause__, connection_module.ReadOnlyDatabaseRefusedError)
    assert sidecars(world.database) == []  # no -wal or -shm created
    assert file_state(world.database) == before
    assert world.database.read_bytes()[18:20] == b"\x02\x02"  # journal mode untouched


def test_h01_a_hot_journal_is_unavailable_and_never_recovered(
    world: LifecycleWorld, tmp_path: Path
) -> None:
    directory = tmp_path / "crash"
    directory.mkdir()
    database = directory / "crash.sqlite3"
    journal = crash_image(world.database, database)
    before = file_state(database)
    error = _unavailable(database)
    assert error.__cause__.sqlite_errorcode == sqlite3.SQLITE_READONLY_ROLLBACK  # type: ignore[union-attr]
    assert journal.exists()
    assert file_state(database) == before  # database and journal bytes unchanged


# ======================================================================
# 14.8 / 14.9 Permanent storage integrity on real SQLite
# ======================================================================


def _damage_schema_page(database: Path) -> None:
    """TEST-ONLY: overwrite page 1 after the 100-byte header -- the sqlite_master root."""
    data = database.read_bytes()
    page_size = int.from_bytes(data[16:18], "big")
    database.write_bytes(data[:100] + b"\xa5" * (page_size - 100) + data[page_size:])


def test_k01_a_damaged_schema_catalog_is_real_sqlite_corrupt(empty_schema: Path) -> None:
    _damage_schema_page(empty_schema)
    before = file_state(empty_schema)
    error = _permanent(empty_schema, _C.CORRUPT)
    assert error.__cause__.sqlite_errorcode & 0xFF == sqlite3.SQLITE_CORRUPT  # type: ignore[union-attr]
    assert file_state(empty_schema) == before


def test_k02_a_foreign_file_and_a_lost_header_are_real_sqlite_notadb(tmp_path: Path) -> None:
    foreign = tmp_path / "foreign.sqlite3"
    foreign.write_bytes(b"this is a plain text file, not a database. " * 16)
    lost = tmp_path / "lost-header.sqlite3"
    _ddl(lost, *(f'CREATE TABLE "{t}" (placeholder)' for t in _REQUIRED))
    data = lost.read_bytes()
    lost.write_bytes(b"\xa5" * 4096 + data[4096:])
    for database in (foreign, lost):
        before = file_state(database)
        error = _permanent(database, _C.UNUSABLE)
        assert error.__cause__.sqlite_errorcode == sqlite3.SQLITE_NOTADB  # type: ignore[union-attr]
        assert file_state(database) == before


def test_k03_a_damaged_data_page_the_probe_never_reads_stays_undetected(
    world: LifecycleWorld,
) -> None:
    """EI7-SI2: READABLE is not an integrity certification."""
    damage_page(world.database, "equity_recommendation_issuances")
    before = file_state(world.database)
    assert _probe(world.database) == _READABLE
    with pytest.raises(EquityReadStorageIntegrityError):  # a query reading that page detects it
        readers(world.database)["sessions"].recorded_session_issuances(NSE, DAY, limit=50)
    assert file_state(world.database) == before


@pytest.mark.parametrize(
    ("code", "condition"),
    [
        (sqlite3.SQLITE_CORRUPT, _C.CORRUPT),
        (sqlite3.SQLITE_CORRUPT_INDEX, _C.CORRUPT),
        (sqlite3.SQLITE_CORRUPT_SEQUENCE, _C.CORRUPT),
        (sqlite3.SQLITE_NOTADB, _C.UNUSABLE),
    ],
)
def test_k04_injected_permanent_codes_keep_the_si_b_contract_and_close(
    empty_schema: Path, monkeypatch: pytest.MonkeyPatch, code: int, condition: _C
) -> None:
    before = file_state(empty_schema)
    opened = _track(monkeypatch, code)
    error = _permanent(empty_schema, condition)
    assert error.__cause__.sqlite_errorcode == code  # type: ignore[union-attr]
    assert len(opened) == 1 and opened[0].closed
    assert file_state(empty_schema) == before


# ======================================================================
# 14.10 Sensitive diagnostics never reach a public string
# ======================================================================


@pytest.mark.parametrize(
    "code", [sqlite3.SQLITE_BUSY, sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB]
)
def test_d01_engine_diagnostics_stay_in_the_private_cause(
    empty_schema: Path, monkeypatch: pytest.MonkeyPatch, code: int
) -> None:
    _track(monkeypatch, code)
    with pytest.raises(
        (EquityReadDependencyUnavailableError, EquityReadStorageIntegrityError)
    ) as e:
        _probe(empty_schema)
    for fragment in _SENSITIVE:
        assert not any(fragment in text for text in _public(e.value)), fragment
        assert fragment in str(e.value.__cause__)  # kept for internal diagnosis only


# ======================================================================
# 15. Fresh processes and independent instances
# ======================================================================

_FRESH_PROCESS = """
import json, sys
from northstar_infrastructure.persistence import SQLiteReadOnlyEquityReadDependencyProbe
first = SQLiteReadOnlyEquityReadDependencyProbe(sys.argv[1]).probe()
second = SQLiteReadOnlyEquityReadDependencyProbe(sys.argv[1]).probe()
print(json.dumps([first.status.value, second.status.value]))
"""


def _fresh_process(database: Path) -> Any:
    completed = subprocess.run(  # the test's own interpreter, running fixed code only
        [sys.executable, "-c", _FRESH_PROCESS, str(database)],
        cwd=_INFRA_ROOT,
        env=dict(os.environ),
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout.strip()


def test_x01_a_fresh_process_probes_from_the_path_alone_and_changes_nothing(
    world: LifecycleWorld,
) -> None:
    assert _probe(world.database) == _READABLE
    before = file_state(world.database)
    assert _fresh_process(world.database) == '["READABLE", "READABLE"]'
    assert _fresh_process(world.database) == '["READABLE", "READABLE"]'
    assert file_state(world.database) == before and sidecars(world.database) == []


def test_x02_instances_share_no_connection_state(
    empty_schema: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened = _track(monkeypatch)
    first = SQLiteReadOnlyEquityReadDependencyProbe(empty_schema)
    second = SQLiteReadOnlyEquityReadDependencyProbe(empty_schema)
    assert [first.probe(), second.probe(), first.probe()] == [_READABLE] * 3
    assert len(opened) == 3 and all(c.closed for c in opened)  # one connection per probe
    assert vars(first) == vars(second) == {"_database_path": empty_schema}


# ======================================================================
# 16. Compatibility: SI-B classification and the EI-7D readers are unchanged
# ======================================================================


@pytest.mark.parametrize(
    ("code", "condition"),
    [
        (sqlite3.SQLITE_CORRUPT, _C.CORRUPT),
        (sqlite3.SQLITE_NOTADB, _C.UNUSABLE),
        (sqlite3.SQLITE_BUSY, None),
        (sqlite3.SQLITE_LOCKED, None),
        (sqlite3.SQLITE_CANTOPEN, None),
        (sqlite3.SQLITE_READONLY_ROLLBACK, None),
    ],
)
def test_o01_the_si_b_classifier_is_unchanged(code: int, condition: _C | None) -> None:
    sentinel = RuntimeError("family unavailability")
    result = connection_module.classify_read_failure(_coded(code), lambda exc: sentinel)
    if condition is None:
        assert result is sentinel
    else:
        assert isinstance(result, EquityReadStorageIntegrityError)
        assert result.condition is condition


def test_o02_the_shared_transaction_and_the_six_reader_surfaces_are_unchanged() -> None:
    assert list(inspect.signature(connection_module.read_only_transaction).parameters) == [
        "database_path",
        "work",
        "unavailable",
    ]
    expected = {
        persistence.SQLiteReadOnlyEquityRecommendationIssuanceReader: {
            "load_issuance",
            "load_session_issuance",
            "session_view",
            "session_view_at",
            "recorded_session_issuances",
        },
        persistence.SQLiteReadOnlyEquityRecommendationLifecycleReader: {"load_lifecycle"},
        persistence.SQLiteReadOnlyEquityRecommendationGenerationReader: {
            "load_disposition",
            "load_attempt",
        },
        persistence.SQLiteReadOnlyEquityIntradayResearchTimelineReader: {"load"},
        persistence.SQLiteReadOnlyEquityCandleEvidenceSnapshotReader: {"get_snapshot"},
    }
    for reader, methods in expected.items():
        public = {n for n, v in vars(reader).items() if callable(v) and not n.startswith("_")}
        assert public == methods, reader


# ======================================================================
# 17. Architecture
# ======================================================================


def _tree() -> ast.Module:
    return ast.parse(_MODULE.read_text(encoding="utf-8"))


def _docstring_ids(tree: ast.Module) -> set[int]:
    nodes = [tree, *(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef | ast.ClassDef))]
    found = set()
    for node in nodes:
        body = getattr(node, "body", [])
        if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
            found.add(id(body[0].value))
    # The bare string documenting EQUITY_READ_REQUIRED_TABLES is documentation too.
    for node in tree.body:
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            found.add(id(node.value))
    return found


def _code_strings() -> list[str]:
    tree = _tree()
    skip = _docstring_ids(tree)
    return [
        n.value
        for n in ast.walk(tree)
        if isinstance(n, ast.Constant) and isinstance(n.value, str) and id(n) not in skip
    ]


def _calls() -> list[str]:
    found = []
    for node in ast.walk(_tree()):
        if isinstance(node, ast.Call):
            target, parts = node.func, []
            while isinstance(target, ast.Attribute):
                parts.append(target.attr)
                target = target.value
            if isinstance(target, ast.Name):
                parts.append(target.id)
            found.append(".".join(reversed(parts)))
    return found


def test_a01_it_imports_p1_from_the_public_ports_and_only_the_shared_transaction() -> None:
    imports: dict[str, set[str]] = {}
    for node in ast.walk(_tree()):
        if isinstance(node, ast.ImportFrom):
            imports.setdefault(node.module or "", set()).update(a.name for a in node.names)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                imports.setdefault(alias.name, set())
    assert imports == {
        "__future__": {"annotations"},
        "sqlite3": set(),
        "pathlib": {"Path"},
        "northstar_application.ports": {
            "EquityReadDependencyProbe",
            "EquityReadDependencyProbeOutcome",
            "EquityReadDependencyProbeResult",
            "EquityReadDependencyUnavailableError",
        },
        "northstar_infrastructure.persistence.sqlite_equity_read_only": {"read_only_transaction"},
    }


def test_a02_the_one_connection_path_is_the_shared_read_only_transaction() -> None:
    calls = _calls()
    assert calls.count("read_only_transaction") == 1
    assert not [c for c in calls if c.split(".")[-1] in ("connect", "connect_read_only")]


def test_a03_the_only_sql_is_one_bounded_read_of_the_schema_catalog() -> None:
    sql = [s for s in _code_strings() if s.lstrip().upper().startswith(("SELECT", "PRAGMA"))]
    catalog = "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ("
    assert sql == [catalog]  # the one statement written in the module
    statement = probe_module._PRESENT_TABLES  # noqa: SLF001
    assert statement.startswith(catalog) and statement.count("?") == len(_REQUIRED)
    words = set(statement.upper().replace("(", " ").replace(",", " ").split())
    for mutating in ("INSERT", "UPDATE", "DELETE", "REPLACE", "CREATE", "DROP", "ALTER",
                     "ATTACH", "VACUUM", "REINDEX", "COMMIT", "PRAGMA"):  # fmt: skip
        assert mutating not in words, mutating
    joined = "\n".join(_code_strings())
    for forbidden in ("integrity_check", "journal_mode", "mode=", "immutable", "checkpoint"):
        assert forbidden not in joined, forbidden


def test_a04_no_handler_can_hide_a_permanent_failure() -> None:
    tree = _tree()
    assert not [n for n in ast.walk(tree) if isinstance(n, ast.Try | ast.ExceptHandler)]
    names = {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    names |= {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    assert not names & {"sqlite_errorcode", "sqlite_errorname", "EquityReadStorageIntegrityError"}


def test_a05_no_writer_initializer_clock_environment_or_web_dependency() -> None:
    tree = _tree()
    names = {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    names |= {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    names |= {a.name for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) for a in n.names}
    for word in ("Writer", "Recorder", "Store", "Authority", "initialize", "migrate", "monitor",
                 "schedule", "environ", "getenv", "now", "time", "datetime", "fastapi",
                 "broker", "repair", "recover"):  # fmt: skip
        assert not [n for n in names if word in n], word


def test_a06_the_required_set_is_an_explicit_literal() -> None:
    for node in _tree().body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == "EQUITY_READ_REQUIRED_TABLES" for t in node.targets
        ):
            call = node.value
            assert isinstance(call, ast.Call) and getattr(call.func, "id", None) == "frozenset"
            literal = call.args[0]
            assert isinstance(literal, ast.Set)
            assert all(isinstance(e, ast.Constant) for e in literal.elts)
            return
    raise AssertionError("EQUITY_READ_REQUIRED_TABLES is not assigned at module level")


def test_a07_infrastructure_defines_no_second_p1_or_si_a_contract() -> None:
    defined = []
    for path in sorted(_SRC.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.ClassDef) and (
                "StorageIntegrity" in node.name or node.name.startswith("EquityReadDependency")
            ):
                defined.append((path.name, node.name))
    assert defined == []


def test_a08_the_probe_module_is_infrastructure_persistence() -> None:
    assert probe_module.__name__ == (
        "northstar_infrastructure.persistence.sqlite_equity_read_dependency_probe"
    )
