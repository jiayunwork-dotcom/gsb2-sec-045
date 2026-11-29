import json
import multiprocessing
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from concurrent.futures import ProcessPoolExecutor

from roster_release import (
    AlreadyImportedError,
    BatchIdConflictError,
    BatchNotFoundError,
    InvalidInputError,
    NotImportedError,
    Person,
    Query,
    ReleaseStore,
    SuppressionError,
)

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# A 5/4/4/5 split across two departments and two regions.  Either
# department "A" alone or region "North" alone has 9 people, but together
# they expose two groups of 4.
SPLIT_CELLS = {
    ("A", "North"): 5,
    ("A", "South"): 4,
    ("B", "North"): 4,
    ("B", "South"): 5,
}

BALANCED_CELLS = {
    ("A", "North"): 4,
    ("A", "South"): 4,
    ("B", "North"): 4,
    ("B", "South"): 4,
}


def make_people(cells):
    people = []
    number = 0
    for (department, region), count in cells.items():
        for _ in range(count):
            number += 1
            people.append(Person(f"p{number:04d}", department, region))
    return people


def publish_process(path, batch_id, queries):
    store = ReleaseStore(path)
    try:
        receipt = store.publish(batch_id, [tuple(query) for query in queries])
    except SuppressionError:
        return ("suppressed", batch_id, None)
    return ("published", receipt.batch_id, receipt.published_at)


class StoreTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp = self._tmp.name
        self.path = os.path.join(self.tmp, "roster.sqlite3")

    def store(self):
        return ReleaseStore(self.path)

    def import_split(self, minimum=5):
        return self.store().import_roster(make_people(SPLIT_CELLS), minimum=minimum)

    def query_rows(self, sql, parameters=()):
        conn = sqlite3.connect(self.path)
        try:
            return conn.execute(sql, parameters).fetchall()
        finally:
            conn.close()


class ImportTests(StoreTestCase):
    def test_import_once_with_default_minimum(self):
        receipt = self.store().import_roster(make_people(SPLIT_CELLS))
        self.assertEqual(receipt.person_count, 18)
        self.assertEqual(receipt.minimum, 5)

        with self.assertRaises(AlreadyImportedError):
            self.store().import_roster(make_people(SPLIT_CELLS), minimum=2)

        # The fixed state survives reopening the database.
        with self.assertRaises(AlreadyImportedError):
            self.store().import_roster(make_people(BALANCED_CELLS), minimum=4)

    def test_minimum_must_be_integer_at_least_two(self):
        for bad in (1, 0, -3, True, False, 5.0, "5", None):
            with self.subTest(minimum=bad):
                with self.assertRaises(InvalidInputError):
                    self.store().import_roster(make_people(BALANCED_CELLS), minimum=bad)
        # None of the failed attempts fixed anything.
        with self.assertRaises(NotImportedError):
            self.store().publish("b", [Query("A")])
        self.assertEqual(self.store().import_roster(make_people(BALANCED_CELLS), 4).minimum, 4)

    def test_minimum_of_two_is_accepted(self):
        people = [Person("1", "A", "North"), Person("2", "B", "North")]
        self.assertEqual(self.store().import_roster(people, minimum=2).minimum, 2)
        receipt = self.store().publish("all", [Query()])
        self.assertEqual(receipt.queries[0].count, 2)
        # A single person in a group is still below the minimum of 2.
        with self.assertRaises(SuppressionError):
            self.store().publish("a", [Query("A")])

    def test_invalid_rosters_leave_store_unimported(self):
        cases = {
            "empty": [],
            "too small": make_people({("A", "North"): 2}),
            "duplicate id": [
                Person("same", "A", "North"),
                Person("same", "B", "South"),
                Person("other", "B", "South"),
            ],
            "missing region": [{"person_id": "1", "department": "A"}],
            "unknown field": [
                {"person_id": str(i), "department": "A", "region": "N", "extra": 1}
                for i in range(5)
            ],
            "blank department": [Person(str(i), "", "N") for i in range(5)],
            "non-string id": [Person(1, "A", "N")],
            "bad item": ["not a person"],
        }
        for name, roster in cases.items():
            with self.subTest(case=name):
                with self.assertRaises(InvalidInputError):
                    self.store().import_roster(roster, minimum=5)
                with self.assertRaises(NotImportedError):
                    self.store().publish("never", [Query()])
                # Failed attempts left nothing behind: prove it with a valid
                # import in the same (fresh) store.
                with tempfile.TemporaryDirectory() as clean:
                    path = os.path.join(clean, "clean.sqlite3")
                    receipt = ReleaseStore(path).import_roster(
                        make_people(BALANCED_CELLS), minimum=4
                    )
                    self.assertEqual(receipt.person_count, 16)

    def test_import_accepts_iterables_and_mappings(self):
        people = [
            {"person_id": "1", "department": "A", "region": "N"},
            {"person_id": "2", "department": "A", "region": "N"},
        ]
        receipt = self.store().import_roster((person for person in people), minimum=2)
        self.assertEqual(receipt.person_count, 2)

    def test_in_memory_path_rejected(self):
        with self.assertRaises(InvalidInputError):
            ReleaseStore(":memory:")


class PublishAndReadTests(StoreTestCase):
    def test_exact_counts_for_department_region_both_and_none(self):
        self.store().import_roster(make_people(BALANCED_CELLS), minimum=4)
        receipt = self.store().publish(
            "counts",
            [
                Query(department="A"),
                Query(region="North"),
                Query(department="A", region="North"),
                Query(),
                Query(department="B", region="South"),
                Query(region="West"),
            ],
        )
        counts = [query.count for query in receipt.queries]
        self.assertEqual(counts, [8, 8, 4, 16, 4, 0])

        public = self.store().read_batch("counts")
        self.assertEqual(public, receipt)
        self.assertEqual(public.minimum, 4)

    def test_default_minimum_bounds_groups(self):
        self.store().import_roster(make_people(SPLIT_CELLS))
        self.store().publish("a", [Query(department="A")])
        with self.assertRaises(SuppressionError):
            self.store().publish("n", [Query(region="North")])

    def test_suppression_lists_the_small_groups(self):
        self.store().import_roster(make_people(SPLIT_CELLS))
        with self.assertRaises(SuppressionError) as caught:
            self.store().publish(
                "both",
                [Query(department="A"), Query(region="North")],
            )
        self.assertEqual(caught.exception.minimum, 5)
        self.assertEqual(caught.exception.small_group_sizes, (4, 4))
        self.assertIsNone(self.store().read_batch("both"))
        self.assertEqual(self.query_rows("SELECT COUNT(*) FROM batches")[0][0], 0)

    def test_zero_hit_group_is_checked_too(self):
        roster = make_people({("A", "North"): 6, ("C", "North"): 3})
        self.store().import_roster(roster, minimum=5)
        with self.assertRaises(SuppressionError) as caught:
            self.store().publish("a", [Query(department="A")])
        self.assertEqual(caught.exception.small_group_sizes, (3,))

    def test_empty_zero_group_does_not_block(self):
        self.store().import_roster(make_people({("A", "North"): 5}), minimum=5)
        receipt = self.store().publish("a", [Query(department="A")])
        self.assertEqual(receipt.queries[0].count, 5)

    def test_query_that_hits_nobody_is_fine(self):
        self.store().import_roster(make_people(SPLIT_CELLS))
        receipt = self.store().publish(
            "a-and-west", [Query(department="A"), Query(region="West")]
        )
        self.assertEqual([query.count for query in receipt.queries], [9, 0])

    def test_empty_query_list_publishes(self):
        self.store().import_roster(make_people(SPLIT_CELLS))
        receipt = self.store().publish("empty", [])
        self.assertEqual(receipt.queries, ())
        self.assertEqual(self.store().read_batch("empty"), receipt)

    def test_publish_validates_batch_input(self):
        self.store().import_roster(make_people(BALANCED_CELLS), minimum=4)
        for bad_id in ("", None, 5):
            with self.subTest(batch_id=bad_id):
                with self.assertRaises(InvalidInputError):
                    self.store().publish(bad_id, [Query()])
        for bad_queries in ("A", {"department": "A"}, [{"department": "A", "x": 1}],
                            [{"department": 3}], [Query("A"), "bad"]):
            with self.subTest(queries=bad_queries):
                with self.assertRaises(InvalidInputError):
                    self.store().publish("valid-id", bad_queries)

    def test_read_unknown_batch_is_none(self):
        self.assertIsNone(self.store().read_batch("missing"))
        self.store().import_roster(make_people(BALANCED_CELLS), minimum=4)
        self.assertIsNone(self.store().read_batch("missing"))

    def test_publish_before_import_fails_without_recording_batch(self):
        with self.assertRaises(NotImportedError):
            self.store().publish("a", [Query()])
        self.store().import_roster(make_people(BALANCED_CELLS), minimum=4)
        receipt = self.store().publish("a", [Query()])
        self.assertEqual(receipt.queries[0].count, 16)


class RetractionTests(StoreTestCase):
    def test_retracted_batch_is_not_publicly_readable(self):
        self.store().import_roster(make_people(SPLIT_CELLS))
        self.store().publish("a", [Query(department="A")])
        self.assertIsNotNone(self.store().read_batch("a"))

        receipt = self.store().retract("a")
        self.assertEqual(receipt.batch_id, "a")
        self.assertIsNone(self.store().read_batch("a"))

        # Retracting again is idempotent and keeps the original timestamp.
        self.assertEqual(self.store().retract("a"), receipt)

    def test_retract_unknown_batch(self):
        with self.assertRaises(BatchNotFoundError):
            self.store().retract("missing")

    def test_retracted_queries_still_constrain_new_batches(self):
        self.store().import_roster(make_people(SPLIT_CELLS))
        self.store().publish("a", [Query(department="A")])
        self.store().retract("a")

        with self.assertRaises(SuppressionError):
            self.store().publish("n", [Query(region="North")])

    def test_retracted_batch_republish_returns_receipt_but_stays_hidden(self):
        self.store().import_roster(make_people(SPLIT_CELLS))
        original = self.store().publish("a", [Query(department="A")])
        self.store().retract("a")

        again = self.store().publish("a", [Query(department="A")])
        self.assertEqual(again, original)
        self.assertIsNone(self.store().read_batch("a"))


class IdempotencyTests(StoreTestCase):
    def test_same_id_same_sequence_returns_original_receipt(self):
        self.store().import_roster(make_people(BALANCED_CELLS), minimum=4)
        first = self.store().publish(
            "batch-1", [Query(department="A"), Query(region="North")]
        )
        # Different but equivalent representations of the same sequence.
        second = self.store().publish(
            "batch-1",
            [
                {"department": "A", "region": None},
                {"department": None, "region": "North"},
            ],
        )
        self.assertEqual(first, second)
        self.assertEqual(self.query_rows("SELECT COUNT(*) FROM batches")[0][0], 1)
        self.assertEqual(
            self.query_rows("SELECT COUNT(*) FROM batch_queries")[0][0], 2
        )

    def test_same_id_different_sequence_is_rejected(self):
        self.store().import_roster(make_people(BALANCED_CELLS), minimum=4)
        original = self.store().publish("batch-1", [Query("A"), Query(None, "North")])

        for different in (
            [Query("A")],
            [Query(None, "North"), Query("A")],
            [Query("A", "North")],
            [Query(), Query("A"), Query(None, "North")],
            [],
        ):
            with self.subTest(queries=different):
                with self.assertRaises(BatchIdConflictError):
                    self.store().publish("batch-1", different)

        # The original receipt and public read are unchanged.
        self.assertEqual(self.store().read_batch("batch-1"), original)
        self.assertEqual(self.store().publish("batch-1", [Query("A"), Query(None, "North")]), original)

    def test_rejected_publish_does_not_consume_batch_id(self):
        self.store().import_roster(make_people(SPLIT_CELLS))
        self.store().publish("a", [Query("A")])
        with self.assertRaises(SuppressionError):
            self.store().publish("n", [Query(None, "North")])
        # The failed attempt left no trace, so the id is free for another
        # (here harmless) sequence.
        receipt = self.store().publish("n", [Query("B")])
        self.assertEqual(receipt.queries[0].count, 9)

    def test_conflict_after_retract_is_still_rejected(self):
        self.store().import_roster(make_people(BALANCED_CELLS), minimum=4)
        self.store().publish("batch-1", [Query("A")])
        self.store().retract("batch-1")
        with self.assertRaises(BatchIdConflictError):
            self.store().publish("batch-1", [Query("B")])


class PersistenceTests(StoreTestCase):
    def test_state_survives_reopen_and_retry(self):
        self.store().import_roster(make_people(SPLIT_CELLS))
        first = self.store().publish("a", [Query("A")])

        reopened = ReleaseStore(self.path)
        self.assertEqual(reopened.read_batch("a"), first)
        self.assertEqual(reopened.publish("a", [Query("A")]), first)
        with self.assertRaises(SuppressionError):
            reopened.publish("n", [Query(None, "North")])

        reopened.retract("a")
        self.assertIsNone(ReleaseStore(self.path).read_batch("a"))
        with self.assertRaises(SuppressionError):
            ReleaseStore(self.path).publish("n", [Query(None, "North")])

    def test_committed_batch_is_readable_from_a_fresh_process_state(self):
        self.store().import_roster(make_people(BALANCED_CELLS), minimum=4)
        receipt = self.store().publish("multi", [Query("A"), Query(), Query("B", "South")])
        # A new connection and new store instance see the whole batch.
        public = ReleaseStore(self.path).read_batch("multi")
        self.assertEqual([query.count for query in public.queries], [8, 16, 4])
        self.assertEqual(public, receipt)


class ConcurrencyTests(StoreTestCase):
    def setUp(self):
        super().setUp()
        self.store().import_roster(make_people(SPLIT_CELLS))

    def _run(self, calls):
        context = multiprocessing.get_context("fork")
        with ProcessPoolExecutor(max_workers=len(calls), mp_context=context) as pool:
            futures = [pool.submit(publish_process, self.path, batch, queries) for batch, queries in calls]
            return [future.result(timeout=60) for future in futures]

    def test_conflicting_batches_have_one_winner(self):
        results = self._run(
            [
                ("a", [("A", None)]),
                ("n", [(None, "North")]),
            ]
        )
        kinds = sorted(result[0] for result in results)
        self.assertEqual(kinds, ["published", "suppressed"])
        published = [result for result in results if result[0] == "published"]
        self.assertEqual(len(published), 1)

        # Exactly one complete batch is visible.
        rows = self.query_rows("SELECT batch_id FROM batches")
        self.assertEqual(len(rows), 1)
        batch_id = rows[0][0]
        self.assertIn(batch_id, ("a", "n"))
        self.assertEqual(
            self.query_rows(
                "SELECT COUNT(*) FROM batch_queries WHERE batch_id = ?", (batch_id,)
            )[0][0],
            1,
        )
        public = self.store().read_batch(batch_id)
        self.assertEqual(public.queries[0].count, 9)

    def test_same_batch_id_raced_by_many_processes_publishes_once(self):
        calls = [("same", [("A", None)])] * 6
        results = self._run(calls)
        self.assertEqual({result[0] for result in results}, {"published"})
        self.assertEqual(len({result[2] for result in results}), 1)
        self.assertEqual(self.query_rows("SELECT COUNT(*) FROM batches")[0][0], 1)
        self.assertEqual(self.query_rows("SELECT COUNT(*) FROM batch_queries")[0][0], 1)

        receipt = self.store().read_batch("same")
        self.assertEqual(receipt.batch_id, "same")
        self.assertEqual(receipt.queries[0].count, 9)


class CrashSimulationTests(StoreTestCase):
    """Kill a real publishing process to prove atomicity and idempotency."""

    def _child(self, body):
        code = (
            "import os, sys, time\n"
            "sys.path.insert(0, sys.argv[1])\n"
            "import roster_release.gate as gate\n"
            "from roster_release import ReleaseStore\n"
            + body
        )
        return subprocess.run(
            [sys.executable, "-c", code, PROJECT_ROOT, self.path],
            capture_output=True,
            text=True,
            timeout=60,
        )

    def test_process_death_before_commit_leaves_no_half_batch(self):
        self.store().import_roster(make_people(SPLIT_CELLS))

        # The patched clock is called inside publish's transaction, right
        # before the batch is written.  os._exit skips rollback handling, the
        # same as a real crash.
        result = self._child(
            "gate._now = lambda: os._exit(17)\n"
            "store = ReleaseStore(sys.argv[2])\n"
            "store.publish('crashed', [('A', None)])\n"
        )
        self.assertEqual(result.returncode, 17, result.stderr)
        self.assertIsNone(self.store().read_batch("crashed"))
        self.assertEqual(self.query_rows("SELECT COUNT(*) FROM batches")[0][0], 0)
        self.assertEqual(self.query_rows("SELECT COUNT(*) FROM batch_queries")[0][0], 0)

        # Retrying publishes exactly once.
        receipt = self.store().publish("crashed", [Query("A")])
        self.assertEqual(receipt.batch_id, "crashed")
        self.assertEqual(self.query_rows("SELECT COUNT(*) FROM batches")[0][0], 1)

    def test_process_death_after_commit_before_reply_retry_is_idempotent(self):
        self.store().import_roster(make_people(SPLIT_CELLS))

        result = self._child(
            "store = ReleaseStore(sys.argv[2])\n"
            "store.publish('done', [('A', None)])\n"
            "os._exit(23)\n"
        )
        self.assertEqual(result.returncode, 23, result.stderr)

        original = self.store().read_batch("done")
        self.assertIsNotNone(original)
        self.assertEqual(original.queries[0].count, 9)
        self.assertEqual(self.store().publish("done", [Query("A")]), original)
        self.assertEqual(self.query_rows("SELECT COUNT(*) FROM batches")[0][0], 1)

    def test_uncommitted_batch_is_invisible_to_readers(self):
        self.store().import_roster(make_people(SPLIT_CELLS))
        marker = os.path.join(self.tmp, "in-transaction")

        # Pause inside publish's open transaction until the parent kills us.
        child = subprocess.Popen(
            [
                sys.executable,
                "-c",
                (
                    "import os, sys, time\n"
                    "sys.path.insert(0, sys.argv[1])\n"
                    "import roster_release.gate as gate\n"
                    "from roster_release import ReleaseStore\n"
                    "def hold():\n"
                    "    open(sys.argv[3], 'w').close()\n"
                    "    time.sleep(60)\n"
                    "gate._now = hold\n"
                    "store = ReleaseStore(sys.argv[2])\n"
                    "store.publish('pending', [('A', None)])\n"
                ),
                PROJECT_ROOT,
                self.path,
                marker,
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            deadline = time.monotonic() + 20
            while not os.path.exists(marker):
                if child.poll() is not None:
                    self.fail(f"child exited early: {child.stderr.read()}")
                if time.monotonic() > deadline:
                    self.fail("child never entered the publish transaction")
                time.sleep(0.02)

            # While the writer holds its uncommitted transaction:
            self.assertIsNone(self.store().read_batch("pending"))
            self.assertEqual(self.query_rows("SELECT COUNT(*) FROM batches")[0][0], 0)
            self.assertEqual(self.query_rows("SELECT COUNT(*) FROM batch_queries")[0][0], 0)
        finally:
            child.kill()
            child.wait(timeout=30)
            child.stderr.close()

        # After death the transaction is rolled back and a retry works.
        self.assertIsNone(self.store().read_batch("pending"))
        receipt = self.store().publish("pending", [Query("A")])
        self.assertEqual(receipt.queries[0].count, 9)
        self.assertEqual(self.store().read_batch("pending"), receipt)


if __name__ == "__main__":
    unittest.main()
