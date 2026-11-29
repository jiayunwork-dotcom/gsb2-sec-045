"""A small, durable release gate for roster statistics.

All state lives in one SQLite database.  A database contains exactly one
imported roster, a fixed minimum group size, and the history of published
batches.  Every write is one SQLite transaction, so concurrent writers are
serialised and readers only ever observe committed batches.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Sequence

DEFAULT_MINIMUM = 5
MINIMUM_FLOOR = 2

_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS settings (
        key   TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS people (
        person_id  TEXT PRIMARY KEY,
        department TEXT NOT NULL,
        region     TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS people_department ON people(department)",
    "CREATE INDEX IF NOT EXISTS people_region ON people(region)",
    """
    CREATE TABLE IF NOT EXISTS batches (
        seq          INTEGER PRIMARY KEY AUTOINCREMENT,
        batch_id     TEXT NOT NULL UNIQUE,
        request_hash TEXT NOT NULL,
        status       TEXT NOT NULL CHECK (status IN ('published', 'retracted')),
        receipt_json TEXT NOT NULL,
        published_at TEXT NOT NULL,
        retracted_at TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS batch_queries (
        batch_id   TEXT NOT NULL REFERENCES batches(batch_id),
        seq        INTEGER NOT NULL,
        department TEXT,
        region     TEXT,
        count      INTEGER NOT NULL CHECK (count >= 0),
        PRIMARY KEY (batch_id, seq)
    )
    """,
    "CREATE INDEX IF NOT EXISTS batch_queries_batch ON batch_queries(batch_id, seq)",
)


# ---------------------------------------------------------------------------
# Public records and errors
# ---------------------------------------------------------------------------


class RosterReleaseError(Exception):
    """Base class for all errors raised by this package."""


class InvalidInputError(RosterReleaseError, ValueError):
    """The caller supplied malformed input."""


class NotImportedError(RosterReleaseError):
    """The store has no roster yet."""


class AlreadyImportedError(RosterReleaseError):
    """The store already has a fixed roster and minimum."""


class BatchIdConflictError(RosterReleaseError):
    """A batch id was already used for a different query sequence."""


class BatchNotFoundError(RosterReleaseError):
    """The requested batch id does not exist."""


class SuppressionError(RosterReleaseError):
    """Publishing the batch would create a non-empty group below the minimum."""

    def __init__(self, minimum: int, small_group_sizes: Sequence[int]):
        self.minimum = minimum
        self.small_group_sizes = tuple(sorted(small_group_sizes))
        sizes = ", ".join(str(size) for size in self.small_group_sizes)
        super().__init__(
            f"batch rejected: {len(self.small_group_sizes)} non-empty group(s) "
            f"have fewer than the minimum of {minimum} person(s) "
            f"(group sizes: {sizes})"
        )


@dataclass(frozen=True)
class Person:
    """One roster row.  Values are non-empty strings."""

    person_id: str
    department: str
    region: str


@dataclass(frozen=True)
class Query:
    """A published statistic.  ``None`` means "do not restrict this field"."""

    department: str | None = None
    region: str | None = None


@dataclass(frozen=True)
class PublishedQuery:
    department: str | None
    region: str | None
    count: int


@dataclass(frozen=True)
class PublishedBatch:
    batch_id: str
    minimum: int
    queries: tuple[PublishedQuery, ...]
    published_at: str


@dataclass(frozen=True)
class ImportReceipt:
    person_count: int
    minimum: int


@dataclass(frozen=True)
class RetractReceipt:
    batch_id: str
    retracted_at: str


# ---------------------------------------------------------------------------
# Input normalisation
# ---------------------------------------------------------------------------


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _require_text(value: Any, field: str) -> str:
    if not isinstance(value, str) or value == "":
        raise InvalidInputError(f"{field} must be a non-empty string")
    return value


def _optional_text(value: Any, field: str) -> str | None:
    if value is None:
        return None
    return _require_text(value, field)


def _as_mapping(item: Any, fields: tuple[str, ...], kind: str) -> Mapping[str, Any]:
    if not isinstance(item, Mapping):
        raise InvalidInputError(f"{kind} mapping must be a mapping")
    unknown = set(item) - set(fields)
    if unknown:
        raise InvalidInputError(f"{kind} has unknown field(s): {sorted(unknown)}")
    return item


def _coerce_person(item: Any) -> Person:
    if isinstance(item, Person):
        person_id = _require_text(item.person_id, "person_id")
        department = _require_text(item.department, "department")
        region = _require_text(item.region, "region")
        return Person(person_id, department, region)

    if isinstance(item, Mapping):
        _as_mapping(item, ("person_id", "department", "region"), "person")
        try:
            person_id = item["person_id"]
            department = item["department"]
            region = item["region"]
        except KeyError as exc:
            raise InvalidInputError(f"person is missing field {exc.args[0]!r}") from None
        return Person(
            _require_text(person_id, "person_id"),
            _require_text(department, "department"),
            _require_text(region, "region"),
        )

    if isinstance(item, (tuple, list)) and len(item) == 3:
        return Person(
            _require_text(item[0], "person_id"),
            _require_text(item[1], "department"),
            _require_text(item[2], "region"),
        )

    raise InvalidInputError(
        "each person must be a Person, a mapping with person_id/department/region, "
        "or a 3-tuple"
    )


def _coerce_people(people: Iterable[Any]) -> list[Person]:
    if isinstance(people, (str, bytes, Mapping, Person)):
        raise InvalidInputError("people must be an iterable of roster rows")
    try:
        items = list(people)
    except TypeError as exc:
        raise InvalidInputError("people must be iterable") from exc

    result: list[Person] = []
    seen: set[str] = set()
    for item in items:
        person = _coerce_person(item)
        if person.person_id in seen:
            raise InvalidInputError(f"duplicate person_id: {person.person_id!r}")
        seen.add(person.person_id)
        result.append(person)
    return result


def _coerce_query(item: Any) -> Query:
    if isinstance(item, Query):
        return Query(
            _optional_text(item.department, "department"),
            _optional_text(item.region, "region"),
        )

    if isinstance(item, Mapping):
        _as_mapping(item, ("department", "region"), "query")
        return Query(
            _optional_text(item.get("department"), "department"),
            _optional_text(item.get("region"), "region"),
        )

    if isinstance(item, (tuple, list)) and len(item) == 2:
        return Query(
            _optional_text(item[0], "department"),
            _optional_text(item[1], "region"),
        )

    raise InvalidInputError(
        "each query must be a Query, a mapping with optional department/region, "
        "or a 2-tuple"
    )


def _coerce_queries(queries: Iterable[Any]) -> tuple[Query, ...]:
    if isinstance(queries, (str, bytes, Mapping, Query)):
        raise InvalidInputError("queries must be an iterable of query objects")
    try:
        items = list(queries)
    except TypeError as exc:
        raise InvalidInputError("queries must be iterable") from exc
    return tuple(_coerce_query(item) for item in items)


def _validate_minimum(minimum: Any) -> int:
    if isinstance(minimum, bool) or not isinstance(minimum, int):
        raise InvalidInputError("minimum must be an integer")
    if minimum < MINIMUM_FLOOR:
        raise InvalidInputError(f"minimum must be at least {MINIMUM_FLOOR}")
    return minimum


def _validate_batch_id(batch_id: Any) -> str:
    return _require_text(batch_id, "batch_id")


def _request_hash(queries: Sequence[Query]) -> str:
    canonical = json.dumps(
        [[query.department, query.region] for query in queries],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _receipt_json(receipt: PublishedBatch) -> str:
    return json.dumps(
        {
            "batch_id": receipt.batch_id,
            "minimum": receipt.minimum,
            "queries": [
                {
                    "department": query.department,
                    "region": query.region,
                    "count": query.count,
                }
                for query in receipt.queries
            ],
            "published_at": receipt.published_at,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )


def _receipt_from_json(text: str) -> PublishedBatch:
    data = json.loads(text)
    return PublishedBatch(
        batch_id=data["batch_id"],
        minimum=data["minimum"],
        queries=tuple(
            PublishedQuery(
                department=query["department"],
                region=query["region"],
                count=query["count"],
            )
            for query in data["queries"]
        ),
        published_at=data["published_at"],
    )


# ---------------------------------------------------------------------------
# Store
# ---------------------------------------------------------------------------


class ReleaseStore:
    """A durable, single-roster release gate backed by one SQLite file.

    The store holds no long-lived connection.  Each operation opens its own
    connection, which makes instances safe to share between processes and
    makes a process crash between operations harmless.
    """

    def __init__(self, path: str | os.PathLike[str]):
        if not isinstance(path, (str, os.PathLike)):
            raise InvalidInputError("path must be a string or path-like object")
        path = os.fspath(path)
        if not isinstance(path, str) or path == "":
            raise InvalidInputError("path must be a non-empty string")
        if path == ":memory:":
            raise InvalidInputError(
                "use a file path; an in-memory database cannot be shared by processes"
            )
        self.path = path
        self._initialise()

    # -- connection / schema -------------------------------------------------

    def _connect(self, *, write: bool) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path,
            timeout=30.0,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 30000")
        conn.execute("PRAGMA foreign_keys = ON")
        if write:
            conn.execute("PRAGMA synchronous = FULL")
        return conn

    def _initialise(self) -> None:
        conn = self._connect(write=True)
        try:
            self._set_wal(conn)
            if self._schema_ready(conn):
                # Concurrency: opening a store while another process is
                # publishing must not need a write lock (and therefore must
                # not fail with "database is locked").
                return
            conn.execute("BEGIN IMMEDIATE")
            for statement in _SCHEMA_STATEMENTS:
                conn.execute(statement)
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    @staticmethod
    def _schema_ready(conn: sqlite3.Connection) -> bool:
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' "
            "AND name IN ('settings', 'people', 'batches', 'batch_queries')"
        ).fetchall()
        return len(rows) == 4

    @staticmethod
    def _set_wal(conn: sqlite3.Connection) -> None:
        # A concurrent first-time initialisation can briefly hold a lock on
        # the journal mode.  Retry this tuning pragma instead of failing the
        # constructor.
        for attempt in range(50):
            try:
                mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
                if str(mode).lower() != "wal":
                    conn.execute("PRAGMA journal_mode = WAL")
                return
            except sqlite3.OperationalError as exc:
                message = str(exc).lower()
                if "locked" not in message and "busy" not in message:
                    raise
                if attempt == 49:
                    raise
                time.sleep(0.02 * (attempt + 1))

    def _read_minimum(self, conn: sqlite3.Connection) -> int:
        row = conn.execute(
            "SELECT value FROM settings WHERE key = 'minimum'"
        ).fetchone()
        if row is None:
            raise NotImportedError("no roster has been imported into this store")
        return int(row["value"])

    # -- import --------------------------------------------------------------

    def import_roster(
        self,
        people: Iterable[Person | Mapping[str, Any] | tuple[str, str, str]],
        minimum: int = DEFAULT_MINIMUM,
    ) -> ImportReceipt:
        """Import the roster exactly once and fix the minimum group size.

        The import is atomic.  It fails without changing the store if the
        roster is empty, has duplicate person ids, is smaller than ``minimum``,
        or if a roster was already imported.
        """

        minimum = _validate_minimum(minimum)
        roster = _coerce_people(people)
        if len(roster) < minimum:
            raise InvalidInputError(
                f"roster has {len(roster)} person(s), fewer than the minimum "
                f"of {minimum}"
            )

        conn = self._connect(write=True)
        try:
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute(
                "SELECT 1 FROM settings WHERE key = 'minimum'"
            ).fetchone() is not None:
                raise AlreadyImportedError(
                    "a roster and minimum have already been fixed in this store"
                )
            conn.executemany(
                "INSERT INTO people (person_id, department, region) VALUES (?, ?, ?)",
                [(p.person_id, p.department, p.region) for p in roster],
            )
            conn.executemany(
                "INSERT INTO settings (key, value) VALUES (?, ?)",
                (
                    ("minimum", str(minimum)),
                    ("person_count", str(len(roster))),
                    ("imported_at", _now()),
                ),
            )
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()
        return ImportReceipt(person_count=len(roster), minimum=minimum)

    # -- publish -------------------------------------------------------------

    def publish(
        self,
        batch_id: str,
        queries: Iterable[Query | Mapping[str, Any] | tuple[str | None, str | None]],
    ) -> PublishedBatch:
        """Publish a batch, or return the original receipt on an exact retry.

        A batch is accepted only if every non-empty group induced by all
        previously published queries (including retracted ones) plus this
        batch has at least the store's minimum number of people.

        The whole check, idempotency lookup and write happen in one
        ``BEGIN IMMEDIATE`` transaction.  If the process dies before the
        caller sees the result, a retry either sees the fully committed
        batch and gets the same receipt, or sees no batch at all.
        """

        batch_id = _validate_batch_id(batch_id)
        normalized = _coerce_queries(queries)
        request_hash = _request_hash(normalized)

        conn = self._connect(write=True)
        try:
            conn.execute("BEGIN IMMEDIATE")

            existing = conn.execute(
                "SELECT request_hash, receipt_json FROM batches WHERE batch_id = ?",
                (batch_id,),
            ).fetchone()
            if existing is not None:
                if existing["request_hash"] != request_hash:
                    raise BatchIdConflictError(
                        f"batch id {batch_id!r} was already used for a different "
                        "query sequence"
                    )
                conn.execute("COMMIT")
                # Works for retracted batches too: the original receipt is
                # returned, but the batch stays retracted.
                return _receipt_from_json(existing["receipt_json"])

            minimum = self._read_minimum(conn)
            cell_rows = conn.execute(
                "SELECT department, region, COUNT(*) AS n "
                "FROM people GROUP BY department, region"
            ).fetchall()
            if not cell_rows:
                raise NotImportedError("no roster has been imported into this store")

            history = conn.execute(
                "SELECT q.department, q.region "
                "FROM batch_queries q JOIN batches b ON b.batch_id = q.batch_id "
                "ORDER BY b.seq, q.seq"
            ).fetchall()
            history_queries = tuple(
                Query(row["department"], row["region"]) for row in history
            )

            # A repeated identical condition is a repeated identical column:
            # it cannot split any group further, so dedupe for the check.
            conditions = tuple(
                dict.fromkeys(history_queries + normalized)
            )
            small_groups = self._check_suppression(
                cell_rows, conditions, minimum
            )
            if small_groups:
                raise SuppressionError(minimum, small_groups)

            counts = [
                sum(
                    row["n"]
                    for row in cell_rows
                    if (query.department is None or query.department == row["department"])
                    and (query.region is None or query.region == row["region"])
                )
                for query in normalized
            ]

            published_at = _now()
            receipt = PublishedBatch(
                batch_id=batch_id,
                minimum=minimum,
                queries=tuple(
                    PublishedQuery(query.department, query.region, count)
                    for query, count in zip(normalized, counts)
                ),
                published_at=published_at,
            )
            conn.execute(
                "INSERT INTO batches "
                "(batch_id, request_hash, status, receipt_json, published_at) "
                "VALUES (?, ?, 'published', ?, ?)",
                (
                    batch_id,
                    request_hash,
                    _receipt_json(receipt),
                    published_at,
                ),
            )
            conn.executemany(
                "INSERT INTO batch_queries "
                "(batch_id, seq, department, region, count) "
                "VALUES (?, ?, ?, ?, ?)",
                [
                    (batch_id, seq, query.department, query.region, count)
                    for seq, (query, count) in enumerate(zip(normalized, counts))
                ],
            )
            conn.execute("COMMIT")
            return receipt
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    @staticmethod
    def _check_suppression(
        cell_rows: Sequence[sqlite3.Row],
        conditions: Sequence[Query],
        minimum: int,
    ) -> tuple[int, ...]:
        # People in the same (department, region) cell have an identical hit
        # vector for every possible query, so they can be counted together.
        group_counts: dict[int, int] = {}
        for row in cell_rows:
            mask = 0
            for index, query in enumerate(conditions):
                if (query.department is None or query.department == row["department"]) and (
                    query.region is None or query.region == row["region"]
                ):
                    mask |= 1 << index
            group_counts[mask] = group_counts.get(mask, 0) + row["n"]

        # The all-zero mask is the "matched by no query" group and is checked
        # just like every other group.
        return tuple(
            count
            for count in group_counts.values()
            if 0 < count < minimum
        )

    # -- retract -------------------------------------------------------------

    def retract(self, batch_id: str) -> RetractReceipt:
        """Close a batch's public read.  Retracting twice is idempotent.

        The batch's queries remain in the history used to review future
        batches.
        """

        batch_id = _validate_batch_id(batch_id)
        conn = self._connect(write=True)
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT status, retracted_at FROM batches WHERE batch_id = ?",
                (batch_id,),
            ).fetchone()
            if row is None:
                raise BatchNotFoundError(f"no such batch: {batch_id!r}")

            if row["status"] == "retracted":
                retracted_at = row["retracted_at"]
            else:
                retracted_at = _now()
                conn.execute(
                    "UPDATE batches SET status = 'retracted', retracted_at = ? "
                    "WHERE batch_id = ?",
                    (retracted_at, batch_id),
                )
            conn.execute("COMMIT")
            return RetractReceipt(batch_id=batch_id, retracted_at=retracted_at)
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    # -- public read ---------------------------------------------------------

    def read_batch(self, batch_id: str) -> PublishedBatch | None:
        """Return a published batch, or ``None`` if unknown or retracted."""

        batch_id = _validate_batch_id(batch_id)
        conn = self._connect(write=False)
        try:
            # One read transaction gives batch and queries the same snapshot.
            conn.execute("BEGIN")
            row = conn.execute(
                "SELECT batch_id, receipt_json "
                "FROM batches WHERE batch_id = ? AND status = 'published'",
                (batch_id,),
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return None
            receipt = _receipt_from_json(row["receipt_json"])
            conn.execute("COMMIT")
            return receipt
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()


__all__ = [
    "DEFAULT_MINIMUM",
    "MINIMUM_FLOOR",
    "RosterReleaseError",
    "InvalidInputError",
    "NotImportedError",
    "AlreadyImportedError",
    "BatchIdConflictError",
    "BatchNotFoundError",
    "SuppressionError",
    "Person",
    "Query",
    "PublishedQuery",
    "PublishedBatch",
    "ImportReceipt",
    "RetractReceipt",
    "ReleaseStore",
]
