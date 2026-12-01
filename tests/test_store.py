"""Behavioural tests run against BOTH commit strategies."""

import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from objstore import ObjectStore  # noqa: E402
from objstore.errors import (
    ChecksumMismatch,
    CommitFailed,
    ObjectNotFound,
    PartMissing,
    SessionClosed,
    ZoneLostError,
)

from helpers import TempRoot, expect_crash, reopen, upload_object

PARTS = [b"zero" * 8, b"one-part" * 4, b"two" * 16, b"three!" * 2]
WHOLE = b"".join(PARTS)


class StrategyCase(unittest.TestCase):
    strategy = "copy"

    def setUp(self):
        self.tmp = TempRoot()
        self.store = ObjectStore.open(self.tmp.root, strategy=self.strategy)

    def tearDown(self):
        self.tmp.cleanup()

    #-- 1. happy path: cross-zone parts, complete object on read ----------

    def test_cross_zone_upload_and_read(self):
        zones = ["zone-A", "zone-B", "zone-A", "zone-B"]
        uid = upload_object(self.store, "docs/a", PARTS, zones=zones)
        # Parts really are spread over both local zones.
        located = {p["part_no"]: p["zone"] for p in self.store.list_parts(uid)}
        self.assertEqual(set(located.values()), {"zone-A", "zone-B"})
        self.assertEqual(self.store.get_object("docs/a"), WHOLE)
        head = self.store.head_object("docs/a")
        self.assertEqual(head["size"], len(WHOLE))

    def test_round_robin_default_spreads_parts(self):
        uid = self.store.create_upload("k")
        for i, data in enumerate(PARTS, start=1):
            self.store.upload_part(uid, i, data)
        zones = {p["zone"] for p in self.store.list_parts(uid)}
        self.assertEqual(zones, {"zone-A", "zone-B"})
        self.store.complete(uid, expected_parts=len(PARTS))
        self.assertEqual(self.store.get_object("k"), WHOLE)

    #-- 2. breakpoint resume: gap analysis + filling the gaps -------------

    def test_breakpoint_resume_after_restart(self):
        uid = self.store.create_upload("resume")
        self.store.upload_part(uid, 1, PARTS[0], zone="zone-A")
        self.store.upload_part(uid, 3, PARTS[2], zone="zone-B")
        # Gap analysis before completion.
        self.assertEqual(self.store.missing_parts(uid, expected=4), [2, 4])

        # Process restarts; ledger must still know the promoted parts.
        store2 = reopen(self.store)
        self.assertEqual(store2.missing_parts(uid, expected=4), [2, 4])
        store2.upload_part(uid, 2, PARTS[1], zone="zone-A")
        store2.upload_part(uid, 4, PARTS[3], zone="zone-B")
        store2.complete(uid, expected_parts=4)
        self.assertEqual(store2.get_object("resume"), WHOLE)

    def test_reupload_part_replaces_record(self):
        uid = self.store.create_upload("redo")
        self.store.upload_part(uid, 1, b"old-bytes")
        self.store.upload_part(uid, 1, PARTS[0])  # same number, new bytes
        self.store.upload_part(uid, 2, PARTS[1])
        self.store.complete(uid, expected_parts=2)
        self.assertEqual(self.store.get_object("redo"), PARTS[0] + PARTS[1])

    def test_complete_with_gap_fails_and_keeps_session_open(self):
        uid = self.store.create_upload("gap")
        self.store.upload_part(uid, 1, PARTS[0])
        self.store.upload_part(uid, 3, PARTS[2])
        with self.assertRaises(CommitFailed):
            self.store.complete(uid, expected_parts=4)
        # Rollback returns the session to OPEN, parts preserved.
        session = self.store.sessions[uid]
        self.assertEqual(session.state, "OPEN")
        self.assertEqual(self.store.missing_parts(uid, expected=4), [2, 4])
        #补齐断点 then retry succeeds.
        self.store.upload_part(uid, 2, PARTS[1])
        self.store.upload_part(uid, 4, PARTS[3])
        self.store.complete(uid, expected_parts=4)
        self.assertEqual(self.store.get_object("gap"), WHOLE)

    #-- 3. zone loss -------------------------------------------------------

    def test_zone_loss_before_commit_blocks_until_resumed_elsewhere(self):
        uid = self.store.create_upload("zl")
        self.store.upload_part(uid, 1, PARTS[0], zone="zone-A")
        self.store.upload_part(uid, 2, PARTS[1], zone="zone-B")
        self.store.lose_zone("zone-B")
        # Part 2's bytes are unreachable; commit cannot assemble the object.
        with self.assertRaises(CommitFailed):
            self.store.complete(uid, expected_parts=3)
        # Re-upload the lost part into the surviving zone and finish.
        self.store.upload_part(uid, 2, PARTS[1], zone="zone-A")
        self.store.upload_part(uid, 3, PARTS[2], zone="zone-A")
        self.store.complete(uid, expected_parts=3)
        self.assertEqual(self.store.get_object("zl"), PARTS[0] + PARTS[1] + PARTS[2])

    def test_part_checksum_verified_on_upload_and_read(self):
        uid = self.store.create_upload("cs")
        with self.assertRaises(ChecksumMismatch):
            self.store.upload_part(uid, 1, PARTS[0], expected_checksum="deadbeef")

    #-- 4. same-name new upload + superseded version GC --------------------

    def test_same_name_new_upload_replaces_version_atomically(self):
        upload_object(self.store, "key", [PARTS[0]])
        self.assertEqual(self.store.get_object("key"), PARTS[0])
        upload_object(self.store, "key", [PARTS[1], PARTS[2]])
        # Old bytes still physically present until GC, but reads see v2.
        self.assertEqual(self.store.get_object("key"), PARTS[1] + PARTS[2])
        result = self.store.gc(ttl_seconds=0)
        self.assertGreaterEqual(result["reclaimed_manifests"], 1)
        self.assertEqual(self.store.get_object("key"), PARTS[1] + PARTS[2])

    def test_get_missing_object(self):
        with self.assertRaises(ObjectNotFound):
            self.store.get_object("nope")

    #-- 5. abort + unfinished session reclamation -------------------------

    def test_abort_reclaims_parts_and_gc_marks_session(self):
        uid = self.store.create_upload("abort")
        self.store.upload_part(uid, 1, PARTS[0])
        self.store.upload_part(uid, 2, PARTS[1])
        before = self.store.metrics()["physical_bytes"]
        self.assertGreater(before, 0)
        self.store.abort(uid)
        after = self.store.metrics()["physical_bytes"]
        self.assertEqual(after, 0)
        with self.assertRaises(SessionClosed):
            self.store.upload_part(uid, 3, PARTS[2])
        # Journal retains the history, now GCED.
        self.assertEqual(self.store.sessions[uid].state, "GCED")

    def test_gc_reclaims_expired_open_session(self):
        uid = self.store.create_upload("stale")
        self.store.upload_part(uid, 1, PARTS[0])
        result = self.store.gc(ttl_seconds=3600, now=self.store.clock.time() + 3601)
        self.assertEqual(result["reclaimed_sessions"], 1)
        self.assertGreater(result["reclaimed_bytes"], 0)
        self.assertEqual(self.store.sessions[uid].state, "GCED")
        self.assertEqual(self.store.metrics()["dangling_bytes"], 0)

    #-- 6. crash recovery across every commit fault point ------------------

    def test_crash_at_each_commit_stage_is_recoverable(self):
        points = {
            "copy": ["copy:assemble", "copy:replicate", "copy:manifest",
                     "commit:publish", "commit:journal"],
            "staged": ["staged:verify", "staged:manifest",
                       "commit:publish", "commit:journal"],
        }[self.strategy]
        for point in points:
            with self.subTest(point=point):
                self._crash_and_recover(point)

    def _crash_and_recover(self, point: str):
        uid = self.store.create_upload(f"crash-{point}")
        for i, data in enumerate(PARTS, start=1):
            self.store.upload_part(uid, i, data)
        self.store.crash.arm(point)
        expect_crash(self.store.complete, uid, expected_parts=len(PARTS))

        # Reopen: recovery must finish or roll back deterministically.
        store2 = reopen(self.store)
        session = store2.sessions[uid]
        if session.state == "OPEN":
            # Crash happened before the manifest existed: safe retry.
            store2.complete(uid, expected_parts=len(PARTS))
        self.assertEqual(session.state, "COMMITTED")
        self.assertEqual(store2.get_object(f"crash-{point}"), WHOLE)

    def test_crash_right_after_create_registry_is_harmless(self):
        # Registry entry is durable, but the CREATED journal event never
        # landed: recovery skips the dangling registry row cleanly.
        self.store.crash.arm("create:journal")
        expect_crash(self.store.create_upload, "ghost")
        store2 = reopen(self.store)
        self.assertNotIn("ghost", [s.key for s in store2.sessions.values()])

    def test_crash_at_commit_begin_rolls_back_and_resumes(self):
        upload_id = self.store.create_upload("early-crash")
        for i, data in enumerate(PARTS, start=1):
            self.store.upload_part(upload_id, i, data)
        self.store.crash.arm("commit:begin")
        expect_crash(self.store.complete, upload_id, expected_parts=len(PARTS))
        store2 = reopen(self.store)
        session = store2.sessions[upload_id]
        self.assertEqual(session.state, "OPEN")
        store2.complete(upload_id, expected_parts=len(PARTS))
        self.assertEqual(store2.get_object("early-crash"), WHOLE)

    def test_crash_after_part_bytes_before_journal_part_is_not_promoted(self):
        uid = self.store.create_upload("promote")
        self.store.upload_part(uid, 1, PARTS[0])
        self.store.crash.arm("part:journal")
        expect_crash(self.store.upload_part, uid, 2, PARTS[1])
        store2 = reopen(self.store)
        # Part 2's blob exists physically but was never ledgered: it is
        # dangling, and the gap report only knows about part 1.
        self.assertEqual(store2.missing_parts(uid, expected=3), [2, 3])
        metrics = store2.metrics()
        self.assertGreaterEqual(metrics["dangling_bytes"], len(PARTS[1]))
        store2.upload_part(uid, 2, PARTS[1])
        store2.upload_part(uid, 3, PARTS[2])
        store2.complete(uid, expected_parts=3)
        self.assertEqual(store2.get_object("promote"),
                         PARTS[0] + PARTS[1] + PARTS[2])


class StagedCase(StrategyCase):
    strategy = "staged"


class CopySpecifics(unittest.TestCase):
    def setUp(self):
        self.tmp = TempRoot()
        self.store = ObjectStore.open(self.tmp.root, strategy="copy")

    def tearDown(self):
        self.tmp.cleanup()

    def test_single_zone_loss_after_commit_still_reads_full_object(self):
        upload_object(self.store, "durable", PARTS,
                      zones=["zone-A", "zone-B", "zone-A", "zone-B"])
        self.store.lose_zone("zone-A")
        self.assertEqual(self.store.get_object("durable"), WHOLE)
        self.store.restore_zone("zone-A")
        self.store.lose_zone("zone-B")
        self.assertEqual(self.store.get_object("durable"), WHOLE)

    def test_all_zones_lost_raises(self):
        upload_object(self.store, "durable", PARTS)
        self.store.lose_zone("zone-A")
        self.store.lose_zone("zone-B")
        with self.assertRaises(PartMissing):
            self.store.get_object("durable")


class StagedSpecifics(unittest.TestCase):
    def setUp(self):
        self.tmp = TempRoot()
        self.store = ObjectStore.open(self.tmp.root, strategy="staged")

    def tearDown(self):
        self.tmp.cleanup()

    def test_zone_loss_after_commit_loses_object_parts(self):
        uid = upload_object(self.store, "fragile", PARTS,
                            zones=["zone-A", "zone-B", "zone-A", "zone-B"])
        self.store.lose_zone("zone-B")
        with self.assertRaises(PartMissing):
            self.store.get_object("fragile")
        # Restore and the same manifest reads correctly again.
        self.store.restore_zone("zone-B")
        self.assertEqual(self.store.get_object("fragile"), WHOLE)

    def test_upload_to_lost_zone_fails_fast(self):
        self.store.lose_zone("zone-A")
        uid = self.store.create_upload("x")
        with self.assertRaises(ZoneLostError):
            self.store.upload_part(uid, 1, b"x", zone="zone-A")


if __name__ == "__main__":
    unittest.main(verbosity=2)
