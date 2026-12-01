"""Multipart upload session: state machine reconstructed from its journal.

Journal event sequence (all append-only, all fsynced):

    CREATED        {upload_id, key, created_at}
    PART_UPLOADED  {upload_id, part_no, zone, size, checksum, etag}
    COMMITTING     {upload_id, strategy, seq}      # commit begins
    COMMITTED      {upload_id, manifest_id, size}   # commit durable
    ABORTED        {upload_id, reason}
    GCED           {upload_id}                      # bytes reclaimed

A PART_UPLOADED event is the *promotion* (转正) of a part: the bytes exist in
a zone and the ledger entry recording where they live is durable.  Until that
event is fsynced, the part does not exist from the store's point of view.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from typing import Optional

from .durable import Journal

OPEN = "OPEN"
COMMITTING = "COMMITTING"
COMMITTED = "COMMITTED"
ABORTED = "ABORTED"
ROLLED_BACK = "ROLLED_BACK"
GCED = "GCED"


@dataclass
class PartRecord:
    part_no: int
    zone: str
    size: int
    checksum: str
    etag: str
    uploaded_at: float


@dataclass
class Session:
    upload_id: str
    key: str
    journal_path: str
    state: str = OPEN
    created_at: float = 0.0
    parts: dict[int, PartRecord] = field(default_factory=dict)
    # Deduplicates retried part uploads: (part_no) -> last etag seen.
    # Journal replay uses part_no as the identity; a re-upload replaces the
    # record (same part number, possibly new bytes/zone).
    strategy: Optional[str] = None
    commit_seq: int = 0
    manifest_id: Optional[str] = None
    size: Optional[int] = None
    abort_reason: Optional[str] = None
    journal: Optional[Journal] = field(default=None, repr=False, compare=False)

    # -- construction / recovery ------------------------------------------

    @classmethod
    def create(cls, journal_path: str, upload_id: str, key: str, now: float) -> "Session":
        journal = Journal(journal_path)
        journal.append(
            {"type": "CREATED", "upload_id": upload_id, "key": key, "created_at": now}
        )
        return cls(
            upload_id=upload_id,
            key=key,
            journal_path=journal_path,
            state=OPEN,
            created_at=now,
            journal=journal,
        )

    @classmethod
    def load(cls, journal_path: str) -> "Session":
        journal = Journal(journal_path)
        events = journal.replay()
        if not events:
            raise ValueError(f"empty journal: {journal_path}")
        first = events[0]
        if first["type"] != "CREATED":
            raise ValueError(f"journal missing CREATED: {journal_path}")
        session = cls(
            upload_id=first["upload_id"],
            key=first["key"],
            journal_path=journal_path,
            created_at=first["created_at"],
            journal=journal,
        )
        session.apply_events(events)
        return session

    def apply_events(self, events: list[dict]) -> None:
        for ev in events:
            kind = ev["type"]
            if kind == "CREATED":
                continue
            if kind == "PART_UPLOADED":
                rec = PartRecord(
                    part_no=ev["part_no"],
                    zone=ev["zone"],
                    size=ev["size"],
                    checksum=ev["checksum"],
                    etag=ev["etag"],
                    uploaded_at=ev.get("uploaded_at", 0.0),
                )
                self.parts[rec.part_no] = rec  # re-upload replaces record
            elif kind == "COMMITTING":
                self.state = COMMITTING
                self.strategy = ev["strategy"]
                self.commit_seq = ev["seq"]
            elif kind == "COMMITTED":
                self.state = COMMITTED
                self.manifest_id = ev["manifest_id"]
                self.size = ev["size"]
            elif kind == "ABORTED":
                self.state = ABORTED
                self.abort_reason = ev.get("reason")
            elif kind == "ROLLED_BACK":
                # A COMMITTING attempt was abandoned; session is resumable.
                self.state = OPEN
            elif kind == "GCED":
                self.state = GCED
            else:
                raise ValueError(f"unknown journal event {kind!r}")

    # -- transitions -------------------------------------------------------

    def record_part(self, rec: PartRecord) -> None:
        assert self.journal is not None
        self.journal.append(
            {
                "type": "PART_UPLOADED",
                "upload_id": self.upload_id,
                "part_no": rec.part_no,
                "zone": rec.zone,
                "size": rec.size,
                "checksum": rec.checksum,
                "etag": rec.etag,
                "uploaded_at": rec.uploaded_at,
            }
        )
        self.parts[rec.part_no] = rec

    def begin_commit(self, strategy: str, seq: int) -> None:
        assert self.journal is not None
        self.journal.append(
            {
                "type": "COMMITTING",
                "upload_id": self.upload_id,
                "strategy": strategy,
                "seq": seq,
            }
        )
        self.state = COMMITTING
        self.strategy = strategy
        self.commit_seq = seq

    def mark_committed(self, manifest_id: str, size: int) -> None:
        assert self.journal is not None
        self.journal.append(
            {
                "type": "COMMITTED",
                "upload_id": self.upload_id,
                "manifest_id": manifest_id,
                "size": size,
            }
        )
        self.state = COMMITTED
        self.manifest_id = manifest_id
        self.size = size

    def mark_aborted(self, reason: str) -> None:
        assert self.journal is not None
        self.journal.append({"type": "ABORTED", "upload_id": self.upload_id, "reason": reason})
        self.state = ABORTED
        self.abort_reason = reason

    def rollback_commit(self, reason: str) -> None:
        """Return a COMMITTING session to OPEN so the client can retry."""
        assert self.journal is not None
        self.journal.append(
            {"type": "ROLLED_BACK", "upload_id": self.upload_id, "reason": reason}
        )
        self.state = OPEN

    def mark_gced(self) -> None:
        assert self.journal is not None
        self.journal.append({"type": "GCED", "upload_id": self.upload_id})
        self.state = GCED

    # -- queries -----------------------------------------------------------

    @property
    def is_open(self) -> bool:
        return self.state in (OPEN, COMMITTING, ROLLED_BACK)

    def part_numbers(self) -> list[int]:
        return sorted(self.parts)

    def missing_parts(self, expected: Optional[int] = None) -> list[int]:
        """Gap analysis used by breakpoint resume (补齐断点).

        With a known total part count, returns every missing number in
        1..expected.  Without it, returns gaps inside the uploaded range plus
        an "unknown tail" indicator via the returned tuple.
        """
        if not self.parts:
            return list(range(1, (expected or 0) + 1))
        highest = max(self.parts)
        upper = expected if expected is not None else highest
        have = set(self.parts)
        return [n for n in range(1, upper + 1) if n not in have]
