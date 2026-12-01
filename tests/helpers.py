"""Shared test helpers."""

import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from objstore import ObjectStore  # noqa: E402
from objstore.errors import CrashInjected  # noqa: E402


class TempRoot:
    def __init__(self):
        self.root = tempfile.mkdtemp(prefix="objstore-test-")

    def cleanup(self):
        shutil.rmtree(self.root, ignore_errors=True)


def reopen(store: ObjectStore, strategy: str | None = None) -> ObjectStore:
    """Simulate a process restart: new instance over the same directories."""
    return ObjectStore.open(
        store.root,
        zones=tuple(z.name for z in store.zones),
        strategy=strategy or store.strategy_name,
        clock=store.clock,
    )


def upload_object(store: ObjectStore, key: str, parts: list[bytes],
                  zones: list[str | None] | None = None,
                  expected: int | None = None) -> str:
    uid = store.create_upload(key)
    for i, data in enumerate(parts, start=1):
        zone = zones[i - 1] if zones else None
        store.upload_part(uid, i, data, zone=zone)
    store.complete(uid, expected_parts=expected or len(parts))
    return uid


def expect_crash(fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except CrashInjected:
        return
    raise AssertionError("expected CrashInjected but call succeeded")
