"""Durable file primitives: temp-file writes, fsync, atomic rename, journals.

Every write goes through :func:`atomic_write` so a simulated crash can never
leave a half-written file in its final location, and every append through
:class:`Journal` is followed by fsync so the ledger is the durable authority.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from typing import Any, Iterator


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def fsync_dir(path: str) -> None:
    """Fsync a directory so renames/deletes inside it are durable."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write(path: str, data: bytes, *, fsync: bool = True) -> None:
    """Write *data* to *path* atomically: temp file -> fsync -> rename.

    A crash at any point leaves either the old file or the complete new one,
    never a truncated mix.
    """
    directory = os.path.dirname(path)
    ensure_dir(directory)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            if fsync:
                os.fsync(fh.fileno())
        os.replace(tmp, path)
        fsync_dir(directory)
    except BaseException:
        # Crash / failure: remove the temp file, never leave partial state
        # visible under the target name.
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


def checksum(data: bytes) -> str:
    """Content checksum used for both parts and whole objects."""
    return hashlib.blake2b(data, digest_size=16).hexdigest()


def safe_name(name: str) -> str:
    """Map an object key / upload id to a filesystem-safe component."""
    digest = hashlib.blake2b(name.encode("utf-8"), digest_size=16).hexdigest()
    prefix = "".join(c if (c.isalnum() or c in ".-_") else "_" for c in name[:48])
    return f"{prefix}-{digest}"


class Journal:
    """Append-only JSON-line ledger with an fsync per event.

    The journal is the source of truth for a session's state machine.  Every
    state transition is one JSON object appended and fsynced; recovery replays
    the events in order.  Events use client-generated ids so a retry that
    re-appends the same transition stays idempotent.
    """

    def __init__(self, path: str):
        self.path = path
        ensure_dir(os.path.dirname(path))
        # Create the file up front so opening a session is itself durable.
        if not os.path.exists(path):
            open(path, "ab").close()
            fsync_dir(os.path.dirname(path))

    def append(self, event: dict[str, Any]) -> None:
        line = (json.dumps(event, sort_keys=True) + "\n").encode("utf-8")
        with open(self.path, "ab") as fh:
            fh.write(line)
            fh.flush()
            os.fsync(fh.fileno())
            fsync_dir(os.path.dirname(self.path))

    def replay(self) -> list[dict[str, Any]]:
        if not os.path.exists(self.path):
            return []
        events: list[dict[str, Any]] = []
        with open(self.path, "rb") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    events.append(json.loads(line.decode("utf-8")))
        return events

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return iter(self.replay())
