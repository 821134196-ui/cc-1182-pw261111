"""Local storage zones with loss simulation and byte accounting."""

from __future__ import annotations

import os
import shutil

from .durable import atomic_write, checksum, ensure_dir
from .errors import ChecksumMismatch, ZoneLostError


class Zone:
    """One independent local storage area.

    A zone stores opaque blobs under ``<root>/parts`` and strategy-owned
    materialised data under ``<root>/objs``.  Loss is simulated by flipping
    :attr:`lost`; every subsequent data access raises :class:`ZoneLostError`,
    mirroring a disk that has become unreachable.  Recovering the zone
    (re-attaching a healthy disk) flips it back and the files reappear.
    """

    def __init__(self, root: str, name: str):
        self.name = name
        self.root = root
        self.parts_dir = os.path.join(root, "parts")
        self.objs_dir = os.path.join(root, "objs")
        ensure_dir(self.parts_dir)
        ensure_dir(self.objs_dir)
        self.lost = False
        # Per-zone counters for the strategy comparison (write amplification,
        # read fan-out).  Counters survive a simulated zone loss — a real disk
        # loses its counters, but metrics here belong to the node.
        self.bytes_written = 0
        self.bytes_read = 0

    # -- fault injection ---------------------------------------------------

    def simulate_loss(self) -> None:
        """Pretend the zone's disk was removed: flag it and hide the files."""
        self.lost = True

    def recover(self) -> None:
        """Re-attach the zone. Files on disk are still there in the sim."""
        self.lost = False

    def _guard(self) -> None:
        if self.lost:
            raise ZoneLostError(f"zone {self.name} is unavailable")

    # -- generic blob paths ------------------------------------------------

    def part_path(self, upload_id: str, part_no: int) -> str:
        return os.path.join(self.parts_dir, f"{upload_id}__p{part_no:08d}")

    def obj_dir(self, upload_id: str) -> str:
        return os.path.join(self.objs_dir, upload_id)

    def obj_copy_path(self, upload_id: str) -> str:
        return os.path.join(self.obj_dir(upload_id), "copy.bin")

    # -- part blob operations ---------------------------------------------

    def has_part(self, upload_id: str, part_no: int) -> bool:
        if self.lost:
            return False
        return os.path.exists(self.part_path(upload_id, part_no))

    def write_part(
        self,
        upload_id: str,
        part_no: int,
        data: bytes,
        expected_checksum: str | None = None,
    ) -> str:
        self._guard()
        path = self.part_path(upload_id, part_no)
        atomic_write(path, data)
        self.bytes_written += len(data)
        digest = checksum(data)
        if expected_checksum is not None and digest != expected_checksum:
            raise ChecksumMismatch(
                f"part {part_no} checksum {digest} != {expected_checksum}"
            )
        return digest

    def read_part(self, upload_id: str, part_no: int, verify: str | None = None) -> bytes:
        self._guard()
        with open(self.part_path(upload_id, part_no), "rb") as fh:
            data = fh.read()
        self.bytes_read += len(data)
        if verify is not None and checksum(data) != verify:
            raise ChecksumMismatch(f"part {part_no} failed checksum on read")
        return data

    def delete_part(self, upload_id: str, part_no: int) -> bool:
        self._guard()
        path = self.part_path(upload_id, part_no)
        try:
            os.unlink(path)
            return True
        except FileNotFoundError:
            return False

    def session_part_size(self, upload_id: str) -> int:
        """Total bytes currently held for one session's parts in this zone."""
        if self.lost:
            return 0
        total = 0
        prefix = f"{upload_id}__p"
        for name in os.listdir(self.parts_dir):
            if name.startswith(prefix):
                total += os.path.getsize(os.path.join(self.parts_dir, name))
        return total

    def delete_session_parts(self, upload_id: str) -> int:
        self._guard()
        prefix = f"{upload_id}__p"
        removed = 0
        for name in list(os.listdir(self.parts_dir)):
            if name.startswith(prefix):
                os.unlink(os.path.join(self.parts_dir, name))
                removed += 1
        return removed

    # -- object materialisation operations --------------------------------

    def write_obj_copy(self, upload_id: str, data: bytes) -> None:
        self._guard()
        atomic_write(self.obj_copy_path(upload_id), data)
        self.bytes_written += len(data)

    def read_obj_copy(self, upload_id: str, verify: str | None = None) -> bytes:
        self._guard()
        with open(self.obj_copy_path(upload_id), "rb") as fh:
            data = fh.read()
        self.bytes_read += len(data)
        if verify is not None and checksum(data) != verify:
            raise ChecksumMismatch("object copy failed checksum on read")
        return data

    def has_obj_copy(self, upload_id: str) -> bool:
        if self.lost:
            return False
        return os.path.exists(self.obj_copy_path(upload_id))

    def delete_obj(self, upload_id: str) -> None:
        self._guard()
        path = self.obj_dir(upload_id)
        if os.path.isdir(path):
            shutil.rmtree(path)

    # -- accounting --------------------------------------------------------

    def used_bytes(self) -> int:
        """Physical bytes this zone currently holds (parts + objs)."""
        if self.lost:
            return 0
        total = 0
        for base in (self.parts_dir, self.objs_dir):
            for dirpath, _dirs, files in os.walk(base):
                for name in files:
                    if name.startswith(".tmp-"):
                        continue
                    total += os.path.getsize(os.path.join(dirpath, name))
        return total
