"""Meta layer: manifests, key pointers, session registry, crash injection.

The meta directory is the durable authority separate from the data zones::

    meta/
      journals/<safe-upload-id>.jsonl   # one append-only ledger per session
      manifests/<manifest-id>.json      # one per committed object version
      pointers/<safe-key>.json          # current version for an object key
      uploads.json                      # upload_id -> {key, journal} registry

Pointers and manifests are written atomically (temp + fsync + rename), so a
key always names either the old complete version or the new complete version.
"""

from __future__ import annotations

import json
import os
import uuid
from typing import Any, Optional

from .durable import Journal, atomic_write, ensure_dir, safe_name
from .errors import CrashInjected


class CrashPlan:
    """One-shot named fault points.

    A fault point fires once: the in-memory store then raises exactly as a
    process crash would, leaving only what was fsynced on disk.  Reopening the
    store runs recovery against that durable state.
    """

    def __init__(self) -> None:
        self._pending: dict[str, int] = {}
        self.fired: list[str] = []

    def arm(self, point: str, times: int = 1) -> None:
        self._pending[point] = self._pending.get(point, 0) + times

    def trigger(self, point: str) -> None:
        remaining = self._pending.get(point, 0)
        if remaining > 0:
            self._pending[point] = remaining - 1
            self.fired.append(point)
            raise CrashInjected(point)

    def disarm_all(self) -> None:
        self._pending.clear()

    @property
    def armed(self) -> list[str]:
        return [p for p, n in self._pending.items() if n > 0]


class MetaStore:
    def __init__(self, root: str, crash: Optional[CrashPlan] = None):
        self.root = root
        self.journals_dir = os.path.join(root, "journals")
        self.manifests_dir = os.path.join(root, "manifests")
        self.pointers_dir = os.path.join(root, "pointers")
        ensure_dir(self.journals_dir)
        ensure_dir(self.manifests_dir)
        ensure_dir(self.pointers_dir)
        self.registry_path = os.path.join(root, "uploads.json")
        self.zone_state_path = os.path.join(root, "zones-state.json")
        self.stranded_path = os.path.join(root, "stranded.json")
        self.crash = crash or CrashPlan()

    # -- crash helper ------------------------------------------------------

    def crash_at(self, point: str) -> None:
        self.crash.trigger(point)

    #-- session registry ---------------------------------------------------

    def _read_registry(self) -> dict[str, dict[str, str]]:
        if not os.path.exists(self.registry_path):
            return {}
        with open(self.registry_path, "rb") as fh:
            return json.loads(fh.read().decode("utf-8"))

    def _write_registry(self, registry: dict[str, dict[str, str]]) -> None:
        atomic_write(
            self.registry_path,
            (json.dumps(registry, sort_keys=True, indent=2) + "\n").encode(),
        )

    def register_session(self, upload_id: str, key: str, journal_path: str) -> None:
        registry = self._read_registry()
        registry[upload_id] = {"key": key, "journal": journal_path}
        self._write_registry(registry)

    def all_sessions(self) -> list[tuple[str, str, str]]:
        """:returns: (upload_id, key, journal_path) tuples."""
        return [
            (uid, info["key"], info["journal"])
            for uid, info in sorted(self._read_registry().items())
        ]

    def journal_path_for(self, upload_id: str) -> str:
        return os.path.join(self.journals_dir, f"{safe_name(upload_id)}.jsonl")

    def open_journal(self, upload_id: str) -> Journal:
        return Journal(self.journal_path_for(upload_id))

    #-- manifests -----------------------------------------------------------

    def new_manifest_id(self) -> str:
        return "mf-" + uuid.uuid4().hex

    def write_manifest(self, manifest_id: str, manifest: dict[str, Any]) -> str:
        path = os.path.join(self.manifests_dir, f"{manifest_id}.json")
        atomic_write(path, (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode())
        return path

    def read_manifest(self, manifest_id: str) -> Optional[dict[str, Any]]:
        path = os.path.join(self.manifests_dir, f"{manifest_id}.json")
        if not os.path.exists(path):
            return None
        with open(path, "rb") as fh:
            return json.loads(fh.read().decode("utf-8"))

    def delete_manifest(self, manifest_id: str) -> None:
        path = os.path.join(self.manifests_dir, f"{manifest_id}.json")
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass

    def all_manifests(self) -> list[dict[str, Any]]:
        out = []
        if not os.path.isdir(self.manifests_dir):
            return out
        for name in sorted(os.listdir(self.manifests_dir)):
            if name.endswith(".json"):
                with open(os.path.join(self.manifests_dir, name), "rb") as fh:
                    out.append(json.loads(fh.read().decode("utf-8")))
        return out

    #-- key pointers --------------------------------------------------------

    def pointer_path(self, key: str) -> str:
        return os.path.join(self.pointers_dir, f"{safe_name(key)}.json")

    def publish_pointer(self, key: str, manifest_id: str, upload_id: str, now: float) -> None:
        """Atomically point *key* at the new object version."""
        pointer = {
            "key": key,
            "manifest_id": manifest_id,
            "upload_id": upload_id,
            "published_at": now,
        }
        atomic_write(
            self.pointer_path(key),
            (json.dumps(pointer, sort_keys=True, indent=2) + "\n").encode(),
        )

    def current_pointer(self, key: str) -> Optional[dict[str, Any]]:
        path = self.pointer_path(key)
        if not os.path.exists(path):
            return None
        with open(path, "rb") as fh:
            return json.loads(fh.read().decode("utf-8"))

    #-- durable zone status -------------------------------------------------

    def read_zone_states(self) -> dict[str, bool]:
        """:returns: zone name -> lost flag (absent means healthy)."""
        if not os.path.exists(self.zone_state_path):
            return {}
        with open(self.zone_state_path, "rb") as fh:
            return json.loads(fh.read().decode("utf-8"))

    def write_zone_states(self, states: dict[str, bool]) -> None:
        atomic_write(
            self.zone_state_path,
            (json.dumps(states, sort_keys=True, indent=2) + "\n").encode(),
        )

    #-- stranded-bytes tombstones ------------------------------------------

    def read_stranded(self) -> dict[str, list[dict[str, Any]]]:
        """zone name -> list of {upload_id, kind, part_no?, size} records."""
        if not os.path.exists(self.stranded_path):
            return {}
        with open(self.stranded_path, "rb") as fh:
            return json.loads(fh.read().decode("utf-8"))

    def write_stranded(self, stranded: dict[str, list[dict[str, Any]]]) -> None:
        atomic_write(
            self.stranded_path,
            (json.dumps(stranded, sort_keys=True, indent=2) + "\n").encode(),
        )
