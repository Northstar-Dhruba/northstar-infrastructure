"""EI7E-D05 D05-T2: read-only filesystem reliability of the EI-7D read path (finding V-8).

The E1 read path -- the EI-7D read-only readers, the EI7E-D02 dependency probe
and the EI-7C use cases over them -- is exercised against two filesystem
conditions no earlier test covered:

- **T2-A, an unreadable database file:** every reader family refuses with its
  typed, retryable unavailability (never an empty answer, never the permanent
  storage-integrity error), the probe is unavailable, the use cases refuse
  with DEPENDENCY_UNAVAILABLE, and nothing is created or changed;
- **T2-B, a database in a non-writable directory:** a valid rollback-journal
  database is served exactly as from a writable directory, and nothing is
  created; a hot journal there is still refused and left untouched.

How each condition is made real, and proven before it is relied on:

- **POSIX:** ``chmod`` of the disposable file or directory. The identity must
  actually be refused: if it is not (for example root, which bypasses file
  permissions), the test is **skipped**, never passed.
- **Windows:** ``chmod`` does not model either condition (it only toggles the
  read-only attribute), so a **deny access-control entry for the current user**
  is added to the disposable file or directory with ``icacls``. This is a real
  Windows permission refusal, not a POSIX permission; it is removed again by
  ``icacls /remove:d``.

Before any assertion relies on a restriction, the test proves it by attempting
the forbidden operation itself: reading the file, or creating a file in the
directory. Every restriction is removed in a ``finally`` block. A cleanup
failure never hides the test's own failure: it is attached to it as a note,
and raised on its own when the test body succeeded.

**What is not claimed.** A non-writable directory and a read-only or
unreadable file are not a read-only bind mount, a read-only root filesystem or
an operating-system read-only mount. Those, the deployment uid 10001 and the
real host filesystem remain DEPLOYMENT-ONLY evidence (D05-X, V1).

Every database is a disposable copy of the accepted EI-7D fixture world in a
pytest temporary directory. No production code, database or network is used.
"""

from __future__ import annotations

import shutil
import socket
import sqlite3
import stat
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any

import pytest
from northstar_application.application_services import (
    EquityLifecycleSummaryStatus,
    EquityReadQueryRefusal,
    EquityReadQueryRefusedError,
    GetEquityLifecycleSummaryUseCase,
    GetEquityRecommendationDetailUseCase,
    GetEquityResearchTimelineUseCase,
    ListEquityDeclaredSessionRecommendationsUseCase,
    ListEquityRecordedSessionIssuancesUseCase,
)
from northstar_application.ports import (
    EquityCandleEvidenceUnavailableError,
    EquityIntradayResearchTimelineUnavailableError,
    EquityReadDependencyProbeOutcome,
    EquityReadDependencyProbeResult,
    EquityReadDependencyUnavailableError,
    EquityReadStorageIntegrityError,
    EquityRecommendationGenerationStoreUnavailableError,
    EquityRecommendationIssuanceUnavailableError,
    EquityRecommendationLifecycleStoreUnavailableError,
)

from northstar_infrastructure.persistence import SQLiteReadOnlyEquityReadDependencyProbe
from northstar_infrastructure.persistence import sqlite_equity_read_only as connection_module
from tests.equity_lifecycle_monitoring_fixtures import copy_world
from tests.equity_read_only_fixtures import (
    base_world,
    crash_image,
    file_state,
    readers,
    research_snapshot_ids,
    schema_state,
    sidecars,
)
from tests.equity_recommendation_acceptance_fixtures import CONFIG, DAY, NSE, TCS, raw
from tests.equity_recommendation_lifecycle_fixtures import LifecycleWorld

_WINDOWS = sys.platform == "win32"
_UNAVAILABLE = {
    "issuances": EquityRecommendationIssuanceUnavailableError,
    "sessions": EquityRecommendationIssuanceUnavailableError,
    "lifecycles": EquityRecommendationLifecycleStoreUnavailableError,
    "generations": EquityRecommendationGenerationStoreUnavailableError,
    "timelines": EquityIntradayResearchTimelineUnavailableError,
    "snapshots": EquityCandleEvidenceUnavailableError,
}
_UNKNOWN_ISSUANCE = "eiris1-sha256:" + "0" * 64
_ICACLS_TIMEOUT = 60
_READABLE = EquityReadDependencyProbeResult(EquityReadDependencyProbeOutcome.READABLE)


@pytest.fixture(autouse=True)
def _refuse_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("D05-T2 tests must not open network connections.")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket, "create_connection", refuse)


@pytest.fixture(scope="module")
def template(tmp_path_factory: pytest.TempPathFactory) -> LifecycleWorld:
    return base_world(tmp_path_factory.mktemp("d05t2") / "template.sqlite3")


@pytest.fixture
def world(template: LifecycleWorld, tmp_path: Path) -> LifecycleWorld:
    """A disposable copy, alone in its own directory, finalized in rollback-journal mode."""
    directory = tmp_path / "sealed"
    directory.mkdir()
    copied = copy_world(template, directory / "equity.sqlite3")
    with closing(raw(copied.database)) as connection:  # the accepted rollback-journal state
        assert connection.execute("PRAGMA journal_mode").fetchone() == ("delete",)
    assert copied.database.read_bytes()[18:20] == b"\x01\x01"
    assert sidecars(copied.database) == []
    return copied


# ----------------------------------------------------------------------
# Restrictions: applied, proven real, and always removed
# ----------------------------------------------------------------------


@contextmanager
def _restricted(
    apply: Callable[[], None], prove: Callable[[], None], restore: Callable[[], None]
) -> Iterator[None]:
    """Apply a restriction, prove it is real, yield, and always restore it.

    A restore failure is raised on its own when the body succeeded, and is
    attached as a note to the body's failure otherwise: it is never hidden and
    never replaces the primary failure.
    """
    apply()
    primary: BaseException | None = None
    try:
        prove()
        yield
    except BaseException as exc:
        primary = exc
        raise
    finally:
        try:
            restore()
        except Exception as cleanup:
            if primary is None:
                raise
            primary.add_note(f"D05-T2 cleanup also failed and was not hidden: {cleanup!r}")


def _icacls(*arguments: str) -> None:
    executable = shutil.which("icacls")
    if executable is None:
        pytest.skip("icacls is not available, so no Windows deny entry can be set")
    completed = subprocess.run(  # noqa: S603 -- the system tool, fixed arguments, a disposable path
        [executable, *arguments],
        capture_output=True,
        text=True,
        timeout=_ICACLS_TIMEOUT,
        check=False,
    )
    if completed.returncode != 0:
        raise OSError(f"icacls {arguments[1:]} failed: {completed.stdout} {completed.stderr}")


def _current_user_sid() -> str:
    completed = subprocess.run(  # noqa: S603, S607 -- the system tool, fixed arguments
        ["whoami", "/user", "/fo", "csv", "/nh"],
        capture_output=True,
        text=True,
        timeout=_ICACLS_TIMEOUT,
        check=True,
    )
    return completed.stdout.strip().split(",")[1].strip('"')


def _unreadable(path: Path) -> Any:
    """``path`` cannot be read by this identity for the duration; proven by reading it."""

    def prove() -> None:
        try:
            with path.open("rb") as handle:
                handle.read(1)
        except PermissionError:
            return
        pytest.skip(
            "file read permission is not enforced for this identity (for example root), "
            "so an unreadable database cannot be established here"
        )

    if _WINDOWS:
        sid = _current_user_sid()
        return _restricted(
            lambda: _icacls(str(path), "/deny", f"*{sid}:(RD)"),
            prove,
            lambda: _icacls(str(path), "/remove:d", f"*{sid}"),
        )
    mode = stat.S_IMODE(path.stat().st_mode)
    return _restricted(lambda: path.chmod(stat.S_IWUSR), prove, lambda: path.chmod(mode))


def _not_writable(directory: Path) -> Any:
    """No file can be created in ``directory`` for the duration; it stays listable and traversable.

    Proven by attempting to create a file there.
    """

    def prove() -> None:
        probe = directory / "d05-t2-write-probe"
        try:
            probe.write_bytes(b"")
        except PermissionError:
            assert not probe.exists()
            return
        probe.unlink()
        pytest.skip(
            "directory write permission is not enforced for this identity (for example root), "
            "so a non-writable directory cannot be established here"
        )

    if _WINDOWS:
        sid = _current_user_sid()
        return _restricted(
            lambda: _icacls(str(directory), "/deny", f"*{sid}:(WD,AD)"),
            prove,
            lambda: _icacls(str(directory), "/remove:d", f"*{sid}"),
        )
    mode = stat.S_IMODE(directory.stat().st_mode)
    return _restricted(
        lambda: directory.chmod(stat.S_IRUSR | stat.S_IXUSR), prove, lambda: directory.chmod(mode)
    )


# ----------------------------------------------------------------------
# Reads, refusals and observations
# ----------------------------------------------------------------------


def _listing(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.iterdir())


def _every_read(world: LifecycleWorld) -> dict[str, Callable[[], Any]]:
    """One call of every reader method of every family over ``world``'s file."""
    r = readers(world.database)
    issuance = r["issuances"].load_issuance(world.issuance_id)
    assert issuance is not None
    generation_key = issuance.recommendation.generation_key
    snapshot_id = research_snapshot_ids(world.database)[1]
    return {
        "issuance": lambda: r["issuances"].load_issuance(world.issuance_id),
        "session_issuance": lambda: r["issuances"].load_session_issuance(CONFIG.strategy, TCS, DAY),
        "session_view": lambda: r["issuances"].session_view(NSE, DAY),
        "session_view_at": lambda: r["issuances"].session_view_at(NSE, DAY, 1),
        "sessions": lambda: r["sessions"].recorded_session_issuances(NSE, DAY, limit=50),
        "lifecycle": lambda: r["lifecycles"].load_lifecycle(world.issuance_id),
        "disposition": lambda: r["generations"].load_disposition(generation_key),
        "attempt": lambda: r["generations"].load_attempt("unknown-attempt"),
        "timeline": lambda: r["timelines"].load(CONFIG.strategy, TCS, DAY),
        "snapshot": lambda: r["snapshots"].get_snapshot(snapshot_id),
    }


def _family_calls(database: Path, issuance_id: str) -> dict[str, Callable[[], Any]]:
    """One call per reader family over ``database``; each must open the file to answer."""
    r = readers(database)
    return {
        "issuances": lambda: r["issuances"].load_issuance(issuance_id),
        "sessions": lambda: r["sessions"].recorded_session_issuances(NSE, DAY, limit=50),
        "lifecycles": lambda: r["lifecycles"].load_lifecycle(issuance_id),
        "generations": lambda: r["generations"].load_disposition("eirk1-sha256:" + "0" * 64),
        "timelines": lambda: r["timelines"].load(CONFIG.strategy, TCS, DAY),
        "snapshots": lambda: r["snapshots"].get_snapshot("ecs1-sha256:" + "0" * 64),
    }


def _queries(database: Path) -> dict[str, Callable[[], Any]]:
    """The EI-7C use cases E1 serves, each composed over the EI-7D readers of ``database``."""
    r = readers(database)
    recorded = ListEquityRecordedSessionIssuancesUseCase(r["sessions"])
    declared = ListEquityDeclaredSessionRecommendationsUseCase(r["sessions"])
    detail = GetEquityRecommendationDetailUseCase(r["lifecycles"], r["generations"], r["snapshots"])
    research = GetEquityResearchTimelineUseCase(
        r["timelines"], r["snapshots"], r["issuances"], r["generations"]
    )
    return {
        "recorded": lambda: recorded.execute(NSE, DAY),
        "declared": lambda: declared.execute(NSE, DAY),
        "detail": lambda: detail.execute(_UNKNOWN_ISSUANCE),
        "research": lambda: research.execute(CONFIG.strategy, TCS, DAY),
    }


def _assert_unavailable_before_open(family: str, call: Callable[[], Any], database: Path) -> None:
    """The family's typed retryable outage, from the pre-open read refusal; no path exposed."""
    with pytest.raises(_UNAVAILABLE[family]) as raised:
        call()
    error = raised.value
    assert not isinstance(error, EquityReadStorageIntegrityError), family  # never permanent
    assert isinstance(error.__cause__, connection_module.ReadOnlyDatabaseRefusedError), family
    assert isinstance(error.__cause__.__cause__, PermissionError), family  # the real refusal
    assert str(database.parent) not in str(error), family


class _ConnectionTracker:
    """TEST-ONLY: records every read-only connection the readers open, to prove each closed."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.opened: list[sqlite3.Connection] = []
        real = connection_module.connect_read_only

        def connect(database_path: Path) -> sqlite3.Connection:
            connection = real(database_path)
            self.opened.append(connection)
            return connection

        monkeypatch.setattr(connection_module, "connect_read_only", connect)

    def all_closed(self) -> bool:
        for connection in self.opened:
            try:
                connection.execute("SELECT 1")
            except sqlite3.ProgrammingError:
                continue  # closed
            return False
        return True


# ----------------------------------------------------------------------
# T2-A: an unreadable database file fails closed
# ----------------------------------------------------------------------


def test_a01_every_reader_family_refuses_an_unreadable_file_and_nothing_changes(
    world: LifecycleWorld,
) -> None:
    calls = _family_calls(world.database, world.issuance_id)
    baseline = {family: call() for family, call in calls.items()}  # the file is valid
    assert baseline["issuances"] is not None and baseline["sessions"].issuances
    assert baseline["lifecycles"] is not None and baseline["timelines"] is not None
    directory = world.database.parent
    before, schema = file_state(world.database), schema_state(world.database)
    with _unreadable(world.database):
        listing = _listing(directory)
        for family, call in calls.items():
            _assert_unavailable_before_open(family, call, world.database)
        assert _listing(directory) == listing  # nothing created: no file, journal, -wal, -shm
    assert file_state(world.database) == before and schema_state(world.database) == schema
    assert _listing(directory) == listing == [world.database.name]
    assert {family: call() for family, call in calls.items()} == baseline  # readable again


def test_a02_the_dependency_probe_is_unavailable_for_an_unreadable_file(
    world: LifecycleWorld,
) -> None:
    probe = SQLiteReadOnlyEquityReadDependencyProbe(world.database)
    assert probe.probe() == _READABLE
    before = file_state(world.database)
    with _unreadable(world.database):
        with pytest.raises(EquityReadDependencyUnavailableError) as raised:
            probe.probe()
        assert raised.value.retryable is True  # an outage, never READABLE, never permanent
        assert not isinstance(raised.value, EquityReadStorageIntegrityError)
        assert isinstance(raised.value.__cause__, connection_module.ReadOnlyDatabaseRefusedError)
        assert _listing(world.database.parent) == [world.database.name]
    assert file_state(world.database) == before
    assert probe.probe() == _READABLE


def test_a03_the_e1_use_cases_refuse_an_unreadable_file_as_dependency_unavailable(
    world: LifecycleWorld,
) -> None:
    """What E1 serves: a retryable DEPENDENCY_UNAVAILABLE refusal, never an empty session."""
    queries = _queries(world.database)
    assert queries["recorded"]().items  # readable: the session holds an issuance
    summary = GetEquityLifecycleSummaryUseCase(readers(world.database)["lifecycles"])
    before = file_state(world.database)
    with _unreadable(world.database):
        for name, call in queries.items():
            with pytest.raises(EquityReadQueryRefusedError) as raised:
                call()
            assert raised.value.reason is EquityReadQueryRefusal.DEPENDENCY_UNAVAILABLE, name
            assert raised.value.retryable is True, name
        status = summary.execute(world.issuance_id).status
        assert status is EquityLifecycleSummaryStatus.UNAVAILABLE
    assert file_state(world.database) == before
    assert _listing(world.database.parent) == [world.database.name]


def test_a04_sqlite_itself_also_refuses_an_unreadable_file_and_creates_nothing(
    world: LifecycleWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Defence in depth: with the pre-open header read bypassed, SQLite refuses on its own."""
    monkeypatch.setattr(connection_module, "_require_rollback_journal", lambda _path: None)
    before = file_state(world.database)
    with _unreadable(world.database):
        with pytest.raises(EquityRecommendationIssuanceUnavailableError) as raised:
            readers(world.database)["issuances"].load_issuance(world.issuance_id)
        cause = raised.value.__cause__
        assert isinstance(cause, sqlite3.Error)
        assert not isinstance(cause, connection_module.ReadOnlyDatabaseRefusedError)
        assert getattr(cause, "sqlite_errorcode", 0) & 0xFF == sqlite3.SQLITE_CANTOPEN
        assert _listing(world.database.parent) == [world.database.name]
    assert file_state(world.database) == before


# ----------------------------------------------------------------------
# T2-B: a valid database in a non-writable directory is served unchanged
# ----------------------------------------------------------------------


@pytest.mark.parametrize("read_only_file", [False, True], ids=["file-rw", "file-ro"])
def test_b01_every_reader_serves_a_database_in_a_non_writable_directory_unchanged(
    world: LifecycleWorld, monkeypatch: pytest.MonkeyPatch, read_only_file: bool
) -> None:
    """The sealed layout: a non-writable directory, and also a read-only file (``file-ro``)."""
    calls = _every_read(world)
    baseline = {name: call() for name, call in calls.items()}
    directory = world.database.parent
    before, schema = file_state(world.database), schema_state(world.database)
    mode = stat.S_IMODE(world.database.stat().st_mode)
    if read_only_file:
        world.database.chmod(stat.S_IREAD)
    try:
        with _not_writable(directory):
            listing = _listing(directory)
            with monkeypatch.context() as patch:
                tracker = _ConnectionTracker(patch)
                answers = {name: call() for name, call in calls.items()}
            assert answers == baseline  # the same answers as from a writable directory
            assert tracker.opened and tracker.all_closed()  # every connection was closed
            assert _listing(directory) == listing  # no journal, -wal, -shm or temporary file
            assert sidecars(world.database) == []
            # Control: an ordinary read-write connection cannot write here, so the reads
            # above succeeded although nothing at all could have been created.
            with closing(sqlite3.connect(world.database, isolation_level=None)) as writer:
                with pytest.raises(sqlite3.OperationalError):
                    writer.execute("CREATE TABLE d05_t2_control (x INTEGER)")
            assert _listing(directory) == listing
    finally:
        world.database.chmod(mode)
    assert file_state(world.database) == before and schema_state(world.database) == schema
    assert _listing(directory) == [world.database.name]


def test_b02_the_dependency_probe_is_readable_in_a_non_writable_directory(
    world: LifecycleWorld,
) -> None:
    before = file_state(world.database)
    with _not_writable(world.database.parent):
        result = SQLiteReadOnlyEquityReadDependencyProbe(world.database).probe()
        assert result == _READABLE
        assert _listing(world.database.parent) == [world.database.name]
    assert file_state(world.database) == before


def test_b03_the_e1_use_cases_answer_identically_from_a_non_writable_directory(
    world: LifecycleWorld,
) -> None:
    queries = _queries(world.database)
    answers: dict[str, Any] = {}
    for name, call in queries.items():
        try:
            answers[name] = ("answer", call())
        except EquityReadQueryRefusedError as exc:  # an unknown issuance is a typed NOT_FOUND
            answers[name] = ("refused", exc.reason)
    assert answers["recorded"][0] == "answer" and answers["recorded"][1].items
    before = file_state(world.database)
    with _not_writable(world.database.parent):
        for name, call in queries.items():
            try:
                observed = ("answer", call())
            except EquityReadQueryRefusedError as exc:
                observed = ("refused", exc.reason)
            assert observed == answers[name], name
            assert observed[1] is not EquityReadQueryRefusal.DEPENDENCY_UNAVAILABLE, name
        assert _listing(world.database.parent) == [world.database.name]
    assert file_state(world.database) == before


def test_b04_a_hot_journal_in_a_non_writable_directory_is_refused_and_untouched(
    world: LifecycleWorld, tmp_path: Path
) -> None:
    """A crash image in a sealed-like directory: no reader recovers or deletes the journal."""
    crashed = tmp_path / "crashed"
    crashed.mkdir()
    image = crashed / "equity.sqlite3"
    journal = crash_image(world.database, image)
    before = file_state(image)  # the database and the journal bytes
    assert sidecars(image) == [journal.name]
    with _not_writable(crashed):
        for family, call in _family_calls(image, world.issuance_id).items():
            with pytest.raises(_UNAVAILABLE[family]) as raised:
                call()
            assert not isinstance(raised.value, EquityReadStorageIntegrityError), family
            code = getattr(raised.value.__cause__, "sqlite_errorcode", None)
            assert code == sqlite3.SQLITE_READONLY_ROLLBACK, (family, code)
        with pytest.raises(EquityReadDependencyUnavailableError):
            SQLiteReadOnlyEquityReadDependencyProbe(image).probe()
        assert _listing(crashed) == sorted([image.name, journal.name])
    assert file_state(image) == before  # never recovered, deleted or repaired


# ----------------------------------------------------------------------
# Cleanup: restrictions are always removed, and cleanup never hides a failure
# ----------------------------------------------------------------------


def test_c01_a_failing_body_still_restores_the_restriction(world: LifecycleWorld) -> None:
    with pytest.raises(AssertionError, match="body failed"):
        with _unreadable(world.database):
            raise AssertionError("body failed")
    assert world.database.read_bytes()[:16] == b"SQLite format 3\x00"  # readable again
    with pytest.raises(AssertionError, match="body failed"):
        with _not_writable(world.database.parent):
            raise AssertionError("body failed")
    probe = world.database.parent / "writable-again"
    probe.write_bytes(b"")  # writable again
    probe.unlink()


def test_c02_a_cleanup_failure_is_reported_but_never_replaces_the_primary_failure() -> None:
    def failing_restore() -> None:
        raise OSError("restore failed")

    with pytest.raises(AssertionError, match="primary") as raised:
        with _restricted(lambda: None, lambda: None, failing_restore):
            raise AssertionError("primary")
    notes = getattr(raised.value, "__notes__", [])
    assert any("cleanup also failed" in note and "restore failed" in note for note in notes)

    with pytest.raises(OSError, match="restore failed"):  # alone, it is raised, never hidden
        with _restricted(lambda: None, lambda: None, failing_restore):
            pass


def test_c03_a_restriction_that_cannot_be_proven_restores_and_skips() -> None:
    restored: list[bool] = []
    outcome = None
    try:
        with _restricted(
            lambda: None,
            lambda: pytest.skip("not enforced"),
            lambda: restored.append(True),
        ):
            outcome = "body ran"  # pragma: no cover -- must not run
    except pytest.skip.Exception:
        outcome = "skipped"
    assert (outcome, restored) == ("skipped", [True])


def test_c04_no_restriction_outlives_the_module(tmp_path: Path) -> None:
    """The helpers leave a disposable tree fully removable (pytest also removes it)."""
    target = tmp_path / "tree"
    target.mkdir()
    database = target / "x.sqlite3"
    database.write_bytes(b"SQLite format 3\x00" + b"\x00" * 84)
    for restriction in (_unreadable(database), _not_writable(target)):
        try:
            with restriction:
                pass
        except pytest.skip.Exception:
            pass
    shutil.rmtree(target)
    assert not target.exists()
