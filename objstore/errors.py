"""Exception hierarchy for the object store."""


class ObjStoreError(Exception):
    """Base class for all object-store errors."""


class SessionNotFound(ObjStoreError):
    """No multipart upload session exists for the given upload id."""


class ObjectNotFound(ObjStoreError):
    """No committed object is published under the given key."""


class SessionClosed(ObjStoreError):
    """Operation requires an OPEN session but the session has finished."""


class PartMissing(ObjStoreError):
    """A part required to complete the object is absent or unreachable."""


class ZoneLostError(ObjStoreError):
    """Raised when a storage zone is unavailable (zone loss simulation)."""


class IntegrityError(ObjStoreError):
    """Stored bytes fail verification."""


class ChecksumMismatch(IntegrityError):
    """Re-read bytes do not match the recorded checksum."""


class CommitFailed(ObjStoreError):
    """Commit could not finish; the session was rolled back to OPEN."""


class CrashInjected(ObjStoreError):
    """Test fault injection: simulates a process crash at a named point."""

    def __init__(self, point: str):
        super().__init__(f"injected crash at: {point}")
        self.point = point
