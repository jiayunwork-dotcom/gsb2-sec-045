"""Terminal demo: two individually publishable batches conflict.

Run from the project root:

    python3 examples/demo_batches.py

The roster is created in-process in a temporary SQLite database, so nothing
in the project tree is modified.
"""

from __future__ import annotations

import os
import sys
import tempfile

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from roster_release import Person, Query, ReleaseStore, SuppressionError

# 5 + 4 + 4 + 5 people.  Department A alone has 9, region North alone has 9,
# but asking both brackets two groups of 4 people.
CELLS = {
    ("A", "North"): 5,
    ("A", "South"): 4,
    ("B", "North"): 4,
    ("B", "South"): 5,
}
MINIMUM = 5


def make_roster():
    people = []
    number = 0
    for (department, region), count in CELLS.items():
        for _ in range(count):
            number += 1
            people.append(Person(f"p{number:04d}", department, region))
    return people


def fresh_store():
    directory = tempfile.TemporaryDirectory()
    store = ReleaseStore(os.path.join(directory.name, "roster.sqlite3"))
    receipt = store.import_roster(make_roster(), minimum=MINIMUM)
    print(
        f"imported {receipt.person_count} people, minimum={receipt.minimum}, "
        f"db={store.path}"
    )
    return directory, store


def show(label, action):
    try:
        receipt = action()
    except SuppressionError as exc:
        print(f"  {label}: REJECTED -> {exc}")
        return None
    print(
        f"  {label}: published -> "
        + ", ".join(
            f"{query.department or '*'}/{query.region or '*'} = {query.count}"
            for query in receipt.queries
        )
    )
    return receipt


def scenario(name, first_id, first_query, second_id, second_query):
    print(f"\n== {name} ==")
    directory, store = fresh_store()
    try:
        show(f"publish {first_id!r}", lambda: store.publish(first_id, first_query))
        show(f"publish {second_id!r}", lambda: store.publish(second_id, second_query))

        print(f"  public read {first_id!r}: {store.read_batch(first_id) is not None}")
        store.retract(first_id)
        print(f"  after retract {first_id!r}: {store.read_batch(first_id) is not None}")

        # Retrying the retracted batch returns the original receipt but does
        # not make it public again.
        retry = store.publish(first_id, first_query)
        print(
            f"  retry {first_id!r}: same receipt={retry.queries[0].count}, "
            f"public={store.read_batch(first_id) is not None}"
        )
        show(
            f"retry {second_id!r} after retraction",
            lambda: store.publish(second_id, second_query),
        )
    finally:
        directory.cleanup()


def main():
    dept_batch = [Query(department="A")]
    region_batch = [Query(region="North")]

    scenario(
        "publish department batch first",
        "dept-A",
        dept_batch,
        "region-North",
        region_batch,
    )
    scenario(
        "publish region batch first",
        "region-North",
        region_batch,
        "dept-A",
        dept_batch,
    )

    print(
        "\nEach batch passes on its own, but publishing either one makes the "
        "other expose groups of 4 and it is rejected.\n"
        "Even after the first batch is retracted, its queries remain in the "
        "review history, so the second batch stays rejected."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
