# Roster Release

A local (single-machine) publication gate for roster statistics, implemented
with the Python standard library only.

The gate protects against *differencing*: several counts that are each large
enough on their own can still isolate a few people when compared.  Before a
batch of queries becomes public, it is reviewed together with every query
published before it: people who were hit in exactly the same way by all of
those queries form a group, and every non-empty group must have at least the
fixed minimum number of people.

All state lives in one SQLite database file.  Writers are serialised by
`BEGIN IMMEDIATE`, and each batch is written in a single transaction, so
readers never see half a batch and concurrent publishes have a real serial
order.

## API

```python
from roster_release import (
    ReleaseStore, Person, Query,
    InvalidInputError, NotImportedError, AlreadyImportedError,
    BatchIdConflictError, BatchNotFoundError, SuppressionError,
)
```

### Import (once)

```python
store = ReleaseStore("roster.sqlite3")          # creates/opens the DB
receipt = store.import_roster(people, minimum=5)
# ImportReceipt(person_count=..., minimum=...)
```

* `people` is an iterable of `Person(person_id, department, region)`, dicts
  with those three keys, or 3-tuples.  Person ids must be unique and all
  values non-empty strings.
* `minimum` defaults to `5` and must be an integer `>= 2`.
* The roster must contain at least `minimum` people.
* Import is atomic, and a store can only ever be imported once; a second call
  raises `AlreadyImportedError`.  After a successful import the roster and the
  minimum are fixed (they are persisted in the database, so restarting or
  opening the file from another process does not change that).
* `NotImportedError` is raised by `publish()` before any import.

### Publish (idempotent, guarded)

```python
batch = store.publish(
    "2026-11",
    [
        Query(department="Engineering"),
        Query(region="North"),
        Query(department="Engineering", region="North"),
        Query(),                                 # everyone
    ],
)
# PublishedBatch(batch_id, minimum, queries=(PublishedQuery(department, region, count), ...), published_at)
```

* A `Query` restricts on `department`, `region`, or both; `None` (or a
  missing key / `None` in a 2-tuple) means "unrestricted".  The published
  value is an exact head count.
* The batch is checked against all queries ever published (retracted ones
  included) plus its own queries.  For every person, the vector of hit/miss
  over all those queries defines a group; every non-empty group, including
  the group hit by no query at all, must reach `minimum`, otherwise
  `SuppressionError` is raised and nothing is written.
  `SuppressionError.minimum` and `.small_group_sizes` report the problem.
* The batch id is chosen by the operator.  Re-sending the same id with the
  same query sequence returns the original `PublishedBatch` and writes
  nothing, including for a retracted batch (which stays retracted).  The same
  id with a different sequence raises `BatchIdConflictError`.
* A failed attempt (suppressed or invalid) leaves no trace, so its id is
  still free.
* Check, idempotency lookup and write happen in one transaction.  If the
  process dies before the commit nothing is visible and a retry publishes
  once; if it dies after the commit but before replying, a retry finds the
  committed batch and returns the same receipt.

### Retract

```python
store.retract("2026-11")   # RetractReceipt(batch_id, retracted_at)
```

Retraction only closes public reading.  The batch's queries stay in the review
history for all future publishes.  Retracting twice is idempotent.
Retracting an unknown batch raises `BatchNotFoundError`.

### Public read

```python
batch = store.read_batch("2026-11")   # PublishedBatch | None
```

Returns the query conditions and counts of a published batch.  Unknown and
retracted ids return `None` (they are not readable).

## Terminal demo

```sh
python3 examples/demo_batches.py
```

The 18-person roster is 5/4/4/5 across two departments and two regions.
Department `A` alone has 9 people and region `North` alone has 9 people, so
either batch publishes on its own.  Once one is published, the other would
expose groups of 4 and is rejected — even after the first batch is retracted.

## Tests

```sh
python3 -m unittest discover -s tests
```

The tests build rosters in-process, cover the import/retract/idempotency
rules, race real publishing processes, and kill a publishing process both
inside its transaction and just after commit to prove no half batches and no
double publishes.
