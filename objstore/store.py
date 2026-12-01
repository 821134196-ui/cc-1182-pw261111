"""ObjectStore: orchestrates zones, ledger, sessions, strategies and GC."""

from __future__ import annotations

import os
import time
import uuid
from typing import Any, Optional

from .durable import checksum, ensure_dir
from .errors import (
    CommitFailed,
    CrashInjected,
    ObjectNotFound,
    PartMissing,
    SessionClosed,
    SessionNotFound,
    ZoneLostError,
)
from .meta import CrashPlan, MetaStore
from .session import (
    ABORTED,
    COMMITTED,
    COMMITTING,
    GCED,
    OPEN,
    PartRecord,
    Session,
)
from .strategy import CopyThenPublish, StagedCommit
from .zone import Zone

STRATEGIES = {"staged": StagedCommit, "copy": CopyThenPublish}


class ObjectStore:
    """Cross-two-zone multipart object store with crash recovery."""

    def __init__(
        self,
        root: str,
        zone_names: tuple[str, ...] = ("zone-A", "zone-B"),
        strategy: str = "copy",
        clock: Any = time,
    ):
        if strategy not in STRATEGIES:
            raise ValueError(f"unknown strategy {strategy!r}; choose from {sorted(STRATEGIES)}")
        self.root = os.path.abspath(root)
        ensure_dir(self.root)
        self.meta_dir = os.path.join(self.root, "meta")
        self.zones_dir = os.path.join(self.root, "zones")
        ensure_dir(self.zones_dir)
        self.crash = CrashPlan()
        self.meta = MetaStore(self.meta_dir, crash=self.crash)
        self.zones = [
            Zone(os.path.join(self.zones_dir, name), name) for name in zone_names
        ]
        self.zones_by_name = {z.name: z for z in self.zones}
        # Zone loss is a physical fact that survives a process restart: apply
        # the persisted status before recovery touches any data.
        for name, lost in self.meta.read_zone_states().items():
            if lost and name in self.zones_by_name:
                self.zones_by_name[name].lost = True
        self.strategy_name = strategy
        self.strategy = STRATEGIES[strategy](self)
        self.clock = clock
        self._rr = 0
        # upload_id -> expected total part count (client hint for gap checks)
        self._expected_parts: dict[str, int] = {}
        # commit latency samples, keyed by upload id, for the comparison.
        self.last_commit_seconds: dict[str, float] = {}
        self.sessions: dict[str, Session] = {}
        self._recover()

    # -- open / construct --------------------------------------------------

    @classmethod
    def open(cls, root: str, zones: tuple[str, ...] = ("zone-A", "zone-B"),
             strategy: str = "copy", clock: Any = time) -> "ObjectStore":
        return cls(root, zone_names=zones, strategy=strategy, clock=clock)

    # -- zone helpers ------------------------------------------------------

    def _pick_zone(self, preferred: Optional[str]) -> Zone:
        if preferred is not None:
            zone = self.zones_by_name.get(preferred)
            if zone is None or zone.lost:
                raise ZoneLostError(f"requested zone {preferred!r} unavailable")
            return zone
        alive = [z for z in self.zones if not z.lost]
        if not alive:
            raise ZoneLostError("all storage zones are unavailable")
        # Round-robin so a healthy upload spreads parts across both zones.
        zone = alive[self._rr % len(alive)]
        self._rr += 1
        return zone

    def _get_session(self, upload_id: str) -> Session:
        session = self.sessions.get(upload_id)
        if session is None:
            raise SessionNotFound(upload_id)
        return session

    def _expected_part_count(self, session: Session) -> Optional[int]:
        return self._expected_parts.get(session.upload_id)

    #-- lifecycle: create / upload / complete ------------------------------

    def create_upload(self, key: str) -> str:
        upload_id = "up-" + uuid.uuid4().hex
        journal_path = self.meta.journal_path_for(upload_id)
        # The registry entry and the CREATED event together make the session
        # discoverable after a crash even before any part is promoted.
        self.meta.register_session(upload_id, key, journal_path)
        self.meta.crash_at("create:journal")
        session = Session.create(journal_path, upload_id, key, self.clock.time())
        self.sessions[upload_id] = session
        return upload_id

    def upload_part(
        self,
        upload_id: str,
        part_no: int,
        data: bytes,
        zone: Optional[str] = None,
        expected_checksum: Optional[str] = None,
    ) -> dict:
        session = self._get_session(upload_id)
        if not session.is_open:
            raise SessionClosed(f"upload {upload_id} is {session.state}")
        if part_no < 1:
            raise ValueError("part numbers start at 1")

        target = self._pick_zone(zone)
        # Promotion (转正): bytes land durably in the zone first ...
        digest = target.write_part(upload_id, part_no, data, expected_checksum)
        # ... then the ledger event naming the part's location is fsynced.
        self.meta.crash_at("part:journal")
        rec = PartRecord(
            part_no=part_no,
            zone=target.name,
            size=len(data),
            checksum=digest,
            etag=digest[:12],
            uploaded_at=self.clock.time(),
        )
        session.record_part(rec)
        return {"part_no": part_no, "etag": rec.etag, "checksum": digest, "zone": target.name}

    def list_parts(self, upload_id: str) -> list[dict]:
        session = self._get_session(upload_id)
        return [
            {"part_no": rec.part_no, "zone": rec.zone, "size": rec.size,
             "checksum": rec.checksum, "etag": rec.etag}
            for rec in sorted(session.parts.values(), key=lambda r: r.part_no)
        ]

    def missing_parts(self, upload_id: str, expected: Optional[int] = None) -> list[int]:
        session = self._get_session(upload_id)
        return session.missing_parts(expected if expected is not None
                                     else self._expected_part_count(session))

    def complete(
        self, upload_id: str, expected_parts: Optional[int] = None
    ) -> dict:
        session = self._get_session(upload_id)
        if session.state in (COMMITTED,):
            # Idempotent retry of an already finished commit.
            return self._commit_result(session)
        if session.state in (ABORTED, GCED):
            raise SessionClosed(f"upload {upload_id} is {session.state}")
        if expected_parts is not None:
            self._expected_parts[upload_id] = expected_parts
        elif session.upload_id not in self._expected_parts:
            # Without an explicit count, the contiguous uploaded range defines
            # completeness (no gaps up to the highest part number).
            self._expected_parts[upload_id] = max(session.parts, default=0)

        started = self.clock.time()
        seq = session.commit_seq + 1
        session.begin_commit(self.strategy_name, seq)
        self.meta.crash_at("commit:begin")
        try:
            # Strategy-specific durable materialisation (manifest, and full
            # copies for CopyThenPublish). No key is visible yet.
            manifest = self.strategy.materialize(session)

            # Atomic pointer flip: the only moment the object becomes public.
            self.meta.crash_at("commit:publish")
            self.meta.publish_pointer(
                session.key, manifest["manifest_id"], upload_id, self.clock.time()
            )

            # Commit the ledger state; a crash after the pointer but before
            # this event is healed during recovery by re-publishing.
            self.meta.crash_at("commit:journal")
            session.mark_committed(manifest["manifest_id"], manifest["size"])
        except CrashInjected:
            raise
        except (PartMissing, ZoneLostError, CommitFailed) as exc:
            # Deterministic rollback: keep the parts, return to OPEN so the
            # client can补齐断点 and retry the commit.
            session.rollback_commit(f"commit failed: {exc}")
            raise CommitFailed(str(exc)) from exc

        self.last_commit_seconds[upload_id] = self.clock.time() - started
        return self._commit_result(session)

    def _commit_result(self, session: Session) -> dict:
        manifest = self.meta.read_manifest(session.manifest_id) if session.manifest_id else None
        return {
            "upload_id": session.upload_id,
            "key": session.key,
            "manifest_id": session.manifest_id,
            "size": session.size,
            "checksum": manifest["checksum"] if manifest else None,
            "state": session.state,
        }

    #-- reads ---------------------------------------------------------------

    def get_object(self, key: str) -> bytes:
        pointer = self.meta.current_pointer(key)
        if pointer is None:
            raise ObjectNotFound(key)
        manifest = self.meta.read_manifest(pointer["manifest_id"])
        if manifest is None:
            raise ObjectNotFound(f"{key}: manifest {pointer['manifest_id']} missing")
        return self.strategy.read(manifest)

    def head_object(self, key: str) -> dict:
        pointer = self.meta.current_pointer(key)
        if pointer is None:
            raise ObjectNotFound(key)
        manifest = self.meta.read_manifest(pointer["manifest_id"])
        if manifest is None:
            raise ObjectNotFound(key)
        return {
            "key": key,
            "size": manifest["size"],
            "checksum": manifest["checksum"],
            "strategy": manifest["strategy"],
            "manifest_id": manifest["manifest_id"],
            "upload_id": manifest["upload_id"],
        }

    #-- abort ---------------------------------------------------------------

    def abort(self, upload_id: str, reason: str = "client abort") -> None:
        session = self._get_session(upload_id)
        if session.state == COMMITTED:
            raise SessionClosed("cannot abort a committed upload")
        if session.state in (ABORTED, GCED):
            return
        session.mark_aborted(reason)
        # Best-effort immediate reclamation; ledger keeps the ABORTED record
        # and advances to GCED once the bytes are gone.
        self._delete_session_data(session)
        session.mark_gced()

    #-- recovery ------------------------------------------------------------

    def _recover(self) -> None:
        """Replay every journal and heal sessions interrupted by a crash."""
        for upload_id, _key, journal_path in self.meta.all_sessions():
            try:
                session = Session.load(journal_path)
            except (ValueError, FileNotFoundError):
                continue
            self.sessions[upload_id] = session
            if session.state == COMMITTING:
                self._heal_committing(session)
            elif session.state == COMMITTED:
                # Pointer may have been lost between flip and COMMITTED event.
                self.strategy.recover(session)

    def _heal_committing(self, session: Session) -> None:
        """A crash left the session between begin_commit and mark_committed.

        Two deterministic outcomes only:
          * the manifest exists (crash after materialisation) -> finish the
            publish + COMMITTED event;
          * no manifest -> roll back to OPEN, parts preserved for resume.
        Leftover partial copies are reclaimed lazily by GC.
        """
        manifest = None
        # The manifest id is only known once the COMMITTED event exists, so a
        # COMMITTING session by definition has no committed manifest id. Scan
        # for this upload's manifest instead.
        for candidate in self.meta.all_manifests():
            if candidate.get("upload_id") == session.upload_id:
                manifest = candidate
                break
        if manifest is not None:
            self.meta.publish_pointer(
                session.key, manifest["manifest_id"], session.upload_id,
                self.clock.time(),
            )
            session.mark_committed(manifest["manifest_id"], manifest["size"])
        else:
            session.rollback_commit("recovered incomplete commit")

    #-- garbage collection --------------------------------------------------

    def gc(self, ttl_seconds: float = 3600.0, now: Optional[float] = None) -> dict:
        """Reclaim unfinished sessions and superseded object versions.

        Three passes:
          1. OPEN sessions older than *ttl_seconds* with no recent activity ->
             abort + delete their (dangling) parts.
          2. Already ABORTED sessions whose blobs survived -> delete blobs,
             mark GCED.
          3. Committed manifests no longer referenced by any key pointer ->
             delete strategy bytes, manifest, mark the session GCED.
        """
        now = self.clock.time() if now is None else now
        reclaimed_sessions = 0
        reclaimed_bytes = 0
        reclaimed_manifests = 0

        live_pointers = self._live_manifest_ids()

        for session in list(self.sessions.values()):
            # Pass 1+2: unfinished / aborted sessions.
            if session.state in (OPEN,):
                last_activity = max(
                    [session.created_at]
                    + [r.uploaded_at for r in session.parts.values()]
                )
                if now - last_activity < ttl_seconds:
                    continue
                if session.state != ABORTED:
                    session.mark_aborted("ttl expiry of unfinished session")
            if session.state == ABORTED:
                reclaimed_bytes += self._delete_session_data(session)
                session.mark_gced()
                reclaimed_sessions += 1
                continue

            # Pass 3: superseded committed versions.
            if session.state == COMMITTED and session.manifest_id:
                if session.manifest_id not in live_pointers:
                    manifest = self.meta.read_manifest(session.manifest_id)
                    if manifest is not None:
                        reclaimed_bytes += self._delete_version(session, manifest)
                        self.meta.delete_manifest(session.manifest_id)
                        reclaimed_manifests += 1
                    session.mark_gced()
                    reclaimed_sessions += 1

        # Pass 4: orphan sweep.  Blobs belonging to sessions that are already
        # ABORTED/GCED can reappear when a lost zone is restored; sweep them by
        # scanning the zones rather than relying on in-memory session state.
        reclaimed_bytes += self._sweep_orphans()

        return {
            "reclaimed_sessions": reclaimed_sessions,
            "reclaimed_manifests": reclaimed_manifests,
            "reclaimed_bytes": reclaimed_bytes,
        }

    def _sweep_orphans(self) -> int:
        """Delete every blob whose owning session is no longer live.

        Also reconciles stranded tombstones: when a previously lost zone is
        reachable again, its tombstones are兑现 (the physical blobs deleted)
        and the records removed.
        """
        live_uploads = {
            s.upload_id
            for s in self.sessions.values()
            if s.state in (OPEN, COMMITTING, COMMITTED)
        }
        freed = 0
        for zone in self.zones:
            if zone.lost:
                continue
            # Stray part blobs.
            for name in list(os.listdir(zone.parts_dir)):
                if not name.startswith("up-"):
                    continue
                uid = name.split("__p", 1)[0]
                if uid not in live_uploads:
                    path = os.path.join(zone.parts_dir, name)
                    freed += os.path.getsize(path)
                    os.unlink(path)
            # Stray object-copy directories.
            if os.path.isdir(zone.objs_dir):
                for uid in list(os.listdir(zone.objs_dir)):
                    if uid not in live_uploads:
                        base = os.path.join(zone.objs_dir, uid)
                        for dirpath, _d, files in os.walk(base):
                            for name in files:
                                freed += os.path.getsize(
                                    os.path.join(dirpath, name)
                                )
                        zone.delete_obj(uid)

        # Reconcile tombstones for zones that are reachable again.
        stranded = self.meta.read_stranded()
        changed = False
        for zone_name in list(stranded):
            zone = self.zones_by_name.get(zone_name)
            if zone is not None and not zone.lost:
                for rec in stranded.pop(zone_name):
                    freed += rec["size"]
                    if rec["kind"] == "part":
                        zone.delete_part(rec["upload_id"], rec["part_no"])
                    else:
                        zone.delete_obj(rec["upload_id"])
                changed = True
        if changed:
            self.meta.write_stranded(stranded)
        return freed

    def _pointer_files(self) -> list[str]:
        d = self.meta.pointers_dir
        if not os.path.isdir(d):
            return []
        return [fn for fn in os.listdir(d) if fn.endswith(".json")]

    def _live_manifest_ids(self) -> set[str]:
        import json
        live: set[str] = set()
        for fn in self._pointer_files():
            with open(os.path.join(self.meta.pointers_dir, fn), "rb") as fh:
                live.add(json.loads(fh.read().decode())["manifest_id"])
        return live

    def _key_of_pointer(self, filename: str) -> str:
        path = os.path.join(self.meta.pointers_dir, filename)
        import json
        with open(path, "rb") as fh:
            return json.loads(fh.read().decode())["key"]

    def _delete_session_data(self, session: Session) -> int:
        """Delete all reachable blobs (parts + obj copies) of one session.

        Bytes on a lost zone cannot be deleted now; each is recorded in a
        durable stranded tombstone so the amount is accounted for and the
        orphan sweep reclaims it when the zone returns.
        """
        stranded = self.meta.read_stranded()
        freed = 0
        for zone in self.zones:
            if zone.lost:
                for rec in session.parts.values():
                    if rec.zone == zone.name:
                        stranded.setdefault(zone.name, []).append(
                            {"upload_id": session.upload_id, "kind": "part",
                             "part_no": rec.part_no, "size": rec.size}
                        )
                # Object copies the manifest placed on this zone.
                if session.manifest_id:
                    manifest = self.meta.read_manifest(session.manifest_id)
                    if manifest and zone.name in manifest.get("copies", []):
                        stranded.setdefault(zone.name, []).append(
                            {"upload_id": session.upload_id, "kind": "copy",
                             "size": manifest["size"]}
                        )
                continue
            freed += zone.session_part_size(session.upload_id)
            obj_path = zone.obj_dir(session.upload_id)
            if os.path.isdir(obj_path):
                for dirpath, _dirs, files in os.walk(obj_path):
                    for name in files:
                        freed += os.path.getsize(os.path.join(dirpath, name))
            zone.delete_obj(session.upload_id)
            zone.delete_session_parts(session.upload_id)
        self.meta.write_stranded(stranded)
        return freed

    def _stranded_bytes(self) -> int:
        return sum(
            rec["size"]
            for records in self.meta.read_stranded().values()
            for rec in records
        )

    def _delete_version(self, session: Session, manifest: dict) -> int:
        """Reclaim a superseded object version through its strategy."""
        before = sum(z.used_bytes() for z in self.zones if not z.lost)
        self.strategy.cleanup_committed(session, manifest)
        after = sum(z.used_bytes() for z in self.zones if not z.lost)
        return max(0, before - after)

    #-- metrics -------------------------------------------------------------

    def metrics(self) -> dict[str, Any]:
        """Account for object bytes, dangling bytes and physical overhead."""
        zone_stats = {
            z.name: {
                "physical_bytes": z.used_bytes(),
                "lost": z.lost,
                "cumulative_written": z.bytes_written,
                "cumulative_read": z.bytes_read,
            }
            for z in self.zones
        }

        # Authoritative live object bytes = sizes of manifests currently named
        # by key pointers.
        live_bytes = 0
        live_manifests = set()
        for mid in self._live_manifest_ids():
            manifest = self.meta.read_manifest(mid)
            if manifest:
                live_bytes += manifest["size"]
                live_manifests.add(mid)

        # Referenced physical set: blobs that belong to a live version.
        referenced_parts: set[tuple[str, str, int]] = set()
        referenced_copies: set[tuple[str, str]] = set()
        for mid in live_manifests:
            manifest = self.meta.read_manifest(mid)
            if not manifest:
                continue
            uid = manifest["upload_id"]
            for item in manifest.get("parts", []):
                referenced_parts.add((item["zone"], uid, item["part_no"]))
            for zone_name in manifest.get("copies", []):
                referenced_copies.add((zone_name, uid))

        # Dangling = physical bytes not referenced by any live object and not
        # recorded as a promoted part of an in-flight (open) session.  The
        # ledger is the authority: a blob whose part event never fsynced is
        # dangling even though its session is still OPEN.
        ledgered_open_parts: set[tuple[str, str, int]] = set()
        open_sessions = {s.upload_id for s in self.sessions.values() if s.state == OPEN}
        for session in self.sessions.values():
            if session.state == OPEN:
                for rec in session.parts.values():
                    ledgered_open_parts.add(
                        (rec.zone, session.upload_id, rec.part_no)
                    )
        dangling_bytes = 0
        inflight_bytes = 0
        for zone in self.zones:
            if zone.lost:
                continue
            # Parts
            for name in os.listdir(zone.parts_dir):
                if not name.startswith("up-"):
                    continue
                uid, part_token = name.split("__p", 1)
                part_no = int(part_token)
                size = os.path.getsize(os.path.join(zone.parts_dir, name))
                if (zone.name, uid, part_no) in referenced_parts:
                    continue
                if (zone.name, uid, part_no) in ledgered_open_parts:
                    inflight_bytes += size
                else:
                    # Unledgered blob (crash before the PART_UPLOADED event),
                    # a superseded re-upload, or a dead session's leftover.
                    dangling_bytes += size
            # Object copies
            if os.path.isdir(zone.objs_dir):
                for uid in os.listdir(zone.objs_dir):
                    if (zone.name, uid) in referenced_copies:
                        continue
                    if uid in open_sessions:
                        continue
                    base = os.path.join(zone.objs_dir, uid)
                    for dirpath, _d, files in os.walk(base):
                        for name in files:
                            dangling_bytes += os.path.getsize(
                                os.path.join(dirpath, name)
                            )

        physical = sum(s["physical_bytes"] for s in zone_stats.values())
        # Bytes stranded on lost zones with durable tombstones: not readable
        # and not sweepable until the zone returns.  On restore they resurface
        # as physical bytes and the next GC orphan-sweep deletes them.
        inaccessible_bytes = self._stranded_bytes()
        return {
            "strategy": self.strategy_name,
            "zones": zone_stats,
            "physical_bytes": physical,
            "live_object_bytes": live_bytes,
            "inflight_bytes": inflight_bytes,
            "dangling_bytes": dangling_bytes,
            "inaccessible_bytes": inaccessible_bytes,
            "open_sessions": len(open_sessions),
            "commit_latency_seconds": dict(self.last_commit_seconds),
        }

    #-- convenience for demos / tests --------------------------------------

    def lose_zone(self, name: str) -> None:
        self.zones_by_name[name].simulate_loss()
        self._persist_zone_states()

    def restore_zone(self, name: str) -> None:
        self.zones_by_name[name].recover()
        self._persist_zone_states()

    def _persist_zone_states(self) -> None:
        self.meta.write_zone_states({z.name: z.lost for z in self.zones})
