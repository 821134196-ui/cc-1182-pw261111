"""End-to-end scenario combining every requirement in the brief.

Flow for each strategy:
  1. A multipart upload promotes some parts across two zones, then stalls.
  2. One zone is lost while some of its parts were already promoted.
  3. A NEW upload under the same object key completes and is published.
  4. The stalled, unfinished session is reclaimed by GC.
  5. Reads always return the complete current object; accounts reconcile to
     zero dangling bytes after GC.
  6. Reopening the store (crash recovery) leaves the same invariants intact.
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from objstore import ObjectStore  # noqa: E402
from objstore.errors import CommitFailed  # noqa: E402

from helpers import TempRoot, reopen  # noqa: E402

PARTS_A = [b"alpha-1111", b"alpha-2222", b"alpha-3333", b"alpha-4444"]
PARTS_B = [b"beta-AAAA", b"beta-BBBB", b"beta-CCCC"]
KEY = "reports/2026/q4"


class ScenarioCase(unittest.TestCase):
    strategy = "copy"

    def setUp(self):
        self.tmp = TempRoot()
        self.store = ObjectStore.open(self.tmp.root, strategy=self.strategy)

    def tearDown(self):
        self.tmp.cleanup()

    def test_full_scenario(self):
        store = self.store

        # 1) First upload: parts 1..3 promoted across zones, part 4 never sent.
        stalled = store.create_upload(KEY)
        store.upload_part(stalled, 1, PARTS_A[0], zone="zone-A")
        store.upload_part(stalled, 2, PARTS_A[1], zone="zone-B")
        store.upload_part(stalled, 3, PARTS_A[2], zone="zone-A")
        self.assertEqual(store.missing_parts(stalled, expected=4), [4])

        # 2) Lose zone-B: a promoted part (part 2) becomes unreachable.
        store.lose_zone("zone-B")
        with self.assertRaises(CommitFailed):
            store.complete(stalled, expected_parts=4)
        # Rollback preserved the session and the surviving parts.
        self.assertEqual(store.sessions[stalled].state, "OPEN")

        # 3) Same-name NEW upload completes using only the surviving zone.
        fresh = store.create_upload(KEY)
        for i, data in enumerate(PARTS_B, start=1):
            store.upload_part(fresh, i, data, zone="zone-A")
        store.complete(fresh, expected_parts=len(PARTS_B))

        # Reads see the complete new object, never a torn mix of versions.
        self.assertEqual(store.get_object(KEY), b"".join(PARTS_B))
        head = store.head_object(KEY)
        self.assertEqual(head["upload_id"], fresh)

        # 4) Reclaim the unfinished session (its zone-B bytes are on a lost
        #    disk; the reachable zone-A leftovers must be deleted).
        result = store.gc(ttl_seconds=0)
        self.assertGreaterEqual(result["reclaimed_sessions"], 1)
        self.assertEqual(store.sessions[stalled].state, "GCED")

        # 5) Reopen: recovery leaves the published object readable.
        store2 = reopen(store)
        self.assertEqual(store2.get_object(KEY), b"".join(PARTS_B))
        metrics = store2.metrics()
        # Nothing reachable dangles; zone-B's stranded bytes are tracked
        # separately while that zone is gone.
        self.assertEqual(metrics["dangling_bytes"], 0)
        self.assertEqual(metrics["inaccessible_bytes"], len(PARTS_A[1]))
        self.assertEqual(metrics["live_object_bytes"], len(b"".join(PARTS_B)))

        # 6) Zone-B comes back: stranded bytes are still tombstoned until the
        #    next GC run, which兑现s them against the now-visible blobs.
        store2.restore_zone("zone-B")
        before = store2.metrics()
        self.assertEqual(before["inaccessible_bytes"], len(PARTS_A[1]))
        self.assertGreaterEqual(before["dangling_bytes"], len(PARTS_A[1]))
        again = store2.gc(ttl_seconds=0)
        self.assertGreater(again["reclaimed_bytes"], 0)
        after = store2.metrics()
        self.assertEqual(after["dangling_bytes"], 0)
        self.assertEqual(after["inaccessible_bytes"], 0)
        # The live object remains intact throughout.
        self.assertEqual(store2.get_object(KEY), b"".join(PARTS_B))


class StagedScenario(ScenarioCase):
    strategy = "staged"


if __name__ == "__main__":
    unittest.main(verbosity=2)
