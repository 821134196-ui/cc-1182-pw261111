"""Cross-zone multipart object store (standard-library only).

Public surface:

    ObjectStore.open(root, zones=("zone-A", "zone-B"), strategy=...)
    store.create_upload(key) -> upload_id
    store.upload_part(upload_id, part_no, data, zone=None)
    store.complete(upload_id, expected_parts=None) -> dict
    store.get_object(key) -> bytes
    store.abort(upload_id)
    store.gc(ttl_seconds=..., now=...) -> dict
    store.metrics() -> dict

Durability model
----------------
Each local storage zone is an independent directory with write-to-temp +
fsync + atomic rename semantics.  Metadata (per-session append-only journal,
object manifests, key pointers) lives in a separate meta directory and is
treated as the durable authority.  A zone can be lost (its files become
inaccessible) without corrupting the ledger.
"""

from .errors import (
    ChecksumMismatch,
    CommitFailed,
    IntegrityError,
    ObjectNotFound,
    ObjStoreError,
    PartMissing,
    SessionClosed,
    SessionNotFound,
    ZoneLostError,
)
from .store import ObjectStore

__all__ = [
    "ObjectStore",
    "ObjStoreError",
    "ChecksumMismatch",
    "CommitFailed",
    "IntegrityError",
    "ObjectNotFound",
    "PartMissing",
    "SessionClosed",
    "SessionNotFound",
    "ZoneLostError",
]
