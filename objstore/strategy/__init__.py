"""Commit strategies and object reads.

Two strategies implement the same :class:`CommitStrategy` interface so the
store can run identical scenarios against each and compare them on object
bytes, dangling parts and commit latency.

StagedCommit (分阶段公开)
    Parts are written to their final location while uploading; commit only
    writes a manifest describing where each part lives and publishes the key.
    Reads concatenate the parts across zones on demand.  Cheap commit, but the
    object is spread across zones and disappears if a needed part's zone is
    lost.

CopyThenPublish (先复制齐再公开)
    At commit, every part is read and assembled into a full object copy in
    *every* available zone.  The key is published only after the copies and
    manifest are durable.  Reads stream one contiguous copy; loss of any single
    zone leaves the object fully readable.  The cost is one extra full-object
    write per zone at commit time and a latency proportional to object size.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Optional

from ..durable import checksum
from ..errors import CommitFailed, IntegrityError, PartMissing, ZoneLostError

if TYPE_CHECKING:
    from ..session import PartRecord, Session
    from ..zone import Zone


class CommitStrategy:
    name = "base"

    def __init__(self, store):
        self.store = store

    # -- helpers shared by both strategies --------------------------------

    def _ordered_parts(self, session: "Session") -> list["PartRecord"]:
        nums = session.part_numbers()
        expected = self.store._expected_part_count(session)
        missing = session.missing_parts(expected)
        if missing:
            raise PartMissing(
                f"upload {session.upload_id} missing parts {missing[:10]}"
                + (" ..." if len(missing) > 10 else "")
            )
        return [session.parts[n] for n in nums]

    def _assemble(self, session: "Session") -> tuple[bytes, list[dict]]:
        """Read all parts in order, verifying each checksum.

        Returns the full object bytes and a part layout describing the
        authoritative location of each part.
        """
        buf = bytearray()
        layout: list[dict] = []
        for rec in self._ordered_parts(session):
            zone = self.store.zones_by_name.get(rec.zone)
            if zone is None or zone.lost:
                raise PartMissing(
                    f"part {rec.part_no} lives in lost/unavailable zone {rec.zone}"
                )
            data = zone.read_part(session.upload_id, rec.part_no, verify=rec.checksum)
            buf.extend(data)
            layout.append(
                {
                    "part_no": rec.part_no,
                    "zone": rec.zone,
                    "size": rec.size,
                    "checksum": rec.checksum,
                }
            )
        return bytes(buf), layout

    # -- interface ---------------------------------------------------------

    def materialize(self, session: "Session") -> dict:
        """Produce a durable manifest for a fully uploaded session.

        Implementations must NOT publish the key pointer themselves: the
        store wraps manifest creation + pointer flip + COMMITTED ledger event
        as one recoverable sequence.
        """
        raise NotImplementedError

    def recover(self, session: "Session") -> None:
        """Finish or roll back a session found in COMMITTING on reopen."""
        raise NotImplementedError

    def read(self, manifest: dict) -> bytes:
        raise NotImplementedError

    def cleanup_committed(self, session: "Session", manifest: dict) -> None:
        """Free strategy-owned bytes when a version is garbage collected."""
        raise NotImplementedError


class StagedCommit(CommitStrategy):
    """分阶段公开: manifest over the original parts, assembled on read."""

    name = "staged"

    def materialize(self, session: "Session") -> dict:
        meta = self.store.meta
        # 1) Verify the whole object by reading every part once; the assembled
        #    buffer's checksum is the object checksum.  This single read pass
        #    is the only byte movement the staged strategy performs at commit.
        meta.crash_at("staged:verify")
        full, layout = self._assemble(session)
        total_size = len(full)
        digest = checksum(full)

        # 2) Manifest is durable before the key is ever published.
        meta.crash_at("staged:manifest")
        manifest_id = meta.new_manifest_id()
        manifest = {
            "manifest_id": manifest_id,
            "key": session.key,
            "upload_id": session.upload_id,
            "strategy": self.name,
            "size": total_size,
            "checksum": digest,
            "parts": layout,
            "created_at": time.time(),
        }
        meta.write_manifest(manifest_id, manifest)
        return manifest

    def recover(self, session: "Session") -> None:
        # No partially materialised state exists: either the manifest + pointer
        # were written (re-publish is idempotent) or nothing visible changed.
        if session.manifest_id is None:
            return  # crashed before COMMITTED event: rollback to OPEN happens
        manifest = self.store.meta.read_manifest(session.manifest_id)
        if manifest is not None:
            pointer = self.store.meta.current_pointer(session.key)
            if pointer is None or pointer.get("manifest_id") != session.manifest_id:
                self.store.meta.publish_pointer(
                    session.key, session.manifest_id, session.upload_id, time.time()
                )

    def read(self, manifest: dict) -> bytes:
        buf = bytearray()
        for item in manifest["parts"]:
            zone = self.store.zones_by_name.get(item["zone"])
            if zone is None or zone.lost:
                raise PartMissing(
                    f"part {item['part_no']} zone {item['zone']} unavailable"
                )
            buf.extend(
                zone.read_part(
                    manifest["upload_id"], item["part_no"], verify=item["checksum"]
                )
            )
        data = bytes(buf)
        if len(data) != manifest["size"] or checksum(data) != manifest["checksum"]:
            raise IntegrityError(
                f"object {manifest['key']} assembled bytes failed verification"
            )
        return data

    def cleanup_committed(self, session: "Session", manifest: dict) -> None:
        # The parts ARE the object layout; deleting the version deletes them.
        for zone in self.store.zones:
            if not zone.lost:
                zone.delete_session_parts(session.upload_id)


class CopyThenPublish(CommitStrategy):
    """先复制齐再公开: full assembled copies in every surviving zone."""

    name = "copy"

    def _available_zones(self) -> list["Zone"]:
        zones = [z for z in self.store.zones if not z.lost]
        if not zones:
            raise CommitFailed("no storage zone available")
        return zones

    def materialize(self, session: "Session") -> dict:
        meta = self.store.meta

        # 1) Assemble and verify the complete object from the parts.
        meta.crash_at("copy:assemble")
        full, layout = self._assemble(session)
        total_size = len(full)
        digest = checksum(full)

        # 2) Place a full copy in EVERY available zone.  Publishing waits for
        #    all copies + manifest to be durable, so any single later zone loss
        #    leaves a complete readable object.
        meta.crash_at("copy:replicate")
        copies = []
        for zone in self._available_zones():
            zone.write_obj_copy(session.upload_id, full)
            # Re-read to prove the durable copy is correct.
            zone.read_obj_copy(session.upload_id, verify=digest)
            copies.append(zone.name)

        # 3) Manifest records every copy location; the store flips the pointer
        #    only after this manifest is durable.
        meta.crash_at("copy:manifest")
        manifest_id = meta.new_manifest_id()
        manifest = {
            "manifest_id": manifest_id,
            "key": session.key,
            "upload_id": session.upload_id,
            "strategy": self.name,
            "size": total_size,
            "checksum": digest,
            "copies": copies,
            "parts": layout,
            "created_at": time.time(),
        }
        meta.write_manifest(manifest_id, manifest)

        # 4) Copies are now the durable object; the original part blobs are
        #    redundant and get reclaimed immediately.  A crash here is
        #    harmless: recovery rebuilds visibility from manifest + copies and
        #    the orphan sweep in GC removes anything left behind.
        for zone in self._available_zones():
            zone.delete_session_parts(session.upload_id)
        return manifest

    def recover(self, session: "Session") -> None:
        if session.manifest_id is None:
            return
        manifest = self.store.meta.read_manifest(session.manifest_id)
        if manifest is None:
            return
        pointer = self.store.meta.current_pointer(session.key)
        if pointer is None or pointer.get("manifest_id") != session.manifest_id:
            self.store.meta.publish_pointer(
                session.key, session.manifest_id, session.upload_id, time.time()
            )

    def read(self, manifest: dict) -> bytes:
        last_error: Optional[Exception] = None
        # Prefer a copy the manifest knows about; fall back across all zones.
        candidates = list(manifest.get("copies", []))
        for zone in self.store.zones:
            if zone.name not in candidates:
                candidates.append(zone.name)
        for name in candidates:
            zone = self.store.zones_by_name.get(name)
            if zone is None or zone.lost or not zone.has_obj_copy(manifest["upload_id"]):
                continue
            try:
                data = zone.read_obj_copy(manifest["upload_id"], verify=manifest["checksum"])
                if len(data) == manifest["size"]:
                    return data
            except (ZoneLostError, IntegrityError, FileNotFoundError) as exc:
                last_error = exc
                continue
        raise PartMissing(
            f"no readable copy of {manifest['key']} (last error: {last_error})"
        )

    def cleanup_committed(self, session: "Session", manifest: dict) -> None:
        for zone in self.store.zones:
            if not zone.lost:
                zone.delete_obj(session.upload_id)
                # Original part blobs are normally already reclaimed at commit;
                # this covers a crash between replication and that reclamation.
                zone.delete_session_parts(session.upload_id)
