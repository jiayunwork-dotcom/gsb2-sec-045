"""Roster release gate.

Example
-------
>>> from roster_release import ReleaseStore, Person, Query
>>> store = ReleaseStore("/tmp/roster.sqlite3")
>>> store.import_roster(
...     [Person("p1", "Eng", "North"), Person("p2", "Eng", "South")],
...     minimum=2,
... )
ImportReceipt(person_count=2, minimum=2)
>>> receipt = store.publish("2024-11", [Query(department="Eng")])
>>> receipt.queries[0].count
2
>>> store.read_batch("2024-11") is not None
True
"""

from .gate import (
    DEFAULT_MINIMUM,
    MINIMUM_FLOOR,
    AlreadyImportedError,
    BatchIdConflictError,
    BatchNotFoundError,
    ImportReceipt,
    InvalidInputError,
    NotImportedError,
    Person,
    PublishedBatch,
    PublishedQuery,
    Query,
    ReleaseStore,
    RetractReceipt,
    RosterReleaseError,
    SuppressionError,
)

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
