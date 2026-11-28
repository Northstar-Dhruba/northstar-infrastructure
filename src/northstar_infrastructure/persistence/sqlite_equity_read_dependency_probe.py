"""Read-only SQLite dependency probe of the EI-7 Equity read path (EI-7E P2, EI7E-D02).

``SQLiteReadOnlyEquityReadDependencyProbe`` implements the Application port
``EquityReadDependencyProbe`` (EI-7E P1) behind the future
``GET /equity/health`` (EI-7 Decision Register, section 15.3; design, section
25.5). It answers one narrow question: can the configured Equity SQLite file
be read through the EI-7D strictly read-only path, and does it hold every
table the approved Equity read queries read?

The probe
---------
One call of the shared EI-7D ``read_only_transaction``: the WAL header check
before SQLite opens the file, ``mode=ro``, confirmed ``PRAGMA query_only``,
one ``BEGIN`` ... ``ROLLBACK`` read transaction and a guaranteed close. Inside
it, one bounded schema-catalog query returns which of the required names are
physical tables (``type = 'table'``: a view, an index or a trigger never
counts; names match exactly). No data row is read, nothing is counted or
enumerated, no ledger is walked, and no ``PRAGMA integrity_check`` runs.

Required tables
---------------
``EQUITY_READ_REQUIRED_TABLES`` is the explicit set of tables the EI-7D
readers read for the four Equity read families (declared and recorded
session lists, the verified detail, research), traced from the merged reader
SQL and the reused verified decodings:

- ``equity_recommendation_issuance_ledger``,
  ``equity_recommendation_issuances``,
  ``equity_recommendation_issuance_declarations``: the EI-6A whole-ledger
  check, issuance and declaration reads (``recorded_session_issuances``,
  ``load_session_issuance``, ``load_lifecycle``);
- ``equity_recommendation_generation_dispositions``: issuance re-derivation
  and ``load_disposition``;
- ``equity_recommendation_lifecycle_events``: ``load_lifecycle``;
- ``equity_intraday_research_timelines``,
  ``equity_intraday_research_timeline_entries``: the research ``load``;
- ``equity_candle_evidence_snapshots``,
  ``equity_candle_evidence_snapshot_entries``, ``equity_candle_journal``:
  ``get_snapshot`` and its journal-window verification.

Not required: ``equity_recommendation_generation_attempts`` (read only by
``load_attempt``, which no approved Equity query calls; generation attempts
are not discoverable in EI-7C, EI7-FC2) and the synthetic policy catalog
tables (no catalog read in any EI-7 read path, EI7-P3).

Outcomes
--------
- Every required table present: ``EquityReadDependencyProbeResult`` with
  ``READABLE`` -- the narrow probe succeeded, nothing more. It does not
  certify columns, schema objects, stored data, verifiable history, the
  absence of corruption on pages the probe never read, or operational
  approval (EI7-SI2).
- A required table missing: ``EquityReadDependencyUnavailableError``,
  retryable, as EI7-SI1 classifies missing tables. Which tables are missing
  is kept only in the private chained cause, never in the public message.
- A SQLite or pre-open failure: the shared SI-B classification, unchanged --
  ``SQLITE_CORRUPT`` (any extended code) is ``EquityReadStorageIntegrityError``
  (CORRUPT), ``SQLITE_NOTADB`` is UNUSABLE; everything else (a missing file,
  a lock, a hot journal, a refused WAL file, an unresolvable path) is
  ``EquityReadDependencyUnavailableError``, chained to the engine error.

Construction holds only the path: it opens, creates and reads nothing.
Nothing here writes, initializes, migrates, recovers, repairs, reads a clock
or the environment, or calls out.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from northstar_application.ports import (
    EquityReadDependencyProbe,
    EquityReadDependencyProbeOutcome,
    EquityReadDependencyProbeResult,
    EquityReadDependencyUnavailableError,
)

from northstar_infrastructure.persistence.sqlite_equity_read_only import read_only_transaction

EQUITY_READ_REQUIRED_TABLES = frozenset(
    {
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
    }
)
"""Every table the EI-7D readers of the four Equity read families read; see the module."""

_ORDERED = tuple(sorted(EQUITY_READ_REQUIRED_TABLES))
_PRESENT_TABLES = (
    "SELECT name FROM sqlite_master WHERE type = 'table' "
    f"AND name IN ({', '.join('?' for _ in _ORDERED)})"
)


class _MissingEquityReadTablesError(LookupError):
    """Private diagnostic cause: which required tables are absent. Never a public message."""


def _unavailable(_exc: sqlite3.Error) -> EquityReadDependencyUnavailableError:
    """The P1 error takes no text; ``read_only_transaction`` chains the engine error to it."""
    return EquityReadDependencyUnavailableError()


def _require_tables(connection: sqlite3.Connection) -> None:
    present = {row[0] for row in connection.execute(_PRESENT_TABLES, _ORDERED)}
    missing = sorted(EQUITY_READ_REQUIRED_TABLES - present)
    if missing:
        raise EquityReadDependencyUnavailableError() from _MissingEquityReadTablesError(
            "Missing required tables: " + ", ".join(missing)
        )


class SQLiteReadOnlyEquityReadDependencyProbe(EquityReadDependencyProbe):
    """The EI7E-D02 probe over the EI-7D strictly read-only connection; holds only a path."""

    def __init__(self, database_path: str | Path) -> None:
        if not isinstance(database_path, str | Path):
            raise TypeError("database_path must be a str or Path.")
        self._database_path = Path(database_path)

    def probe(self) -> EquityReadDependencyProbeResult:
        """Return READABLE, or raise as the module docstring states; never write or repair."""
        read_only_transaction(self._database_path, _require_tables, _unavailable)
        return EquityReadDependencyProbeResult(EquityReadDependencyProbeOutcome.READABLE)
