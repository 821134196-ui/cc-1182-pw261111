"""Compare 先复制齐再公开 (copy) vs 分阶段公开 (staged).

Runs an identical workload against both strategies and reconciles three
accounts at every stage: object bytes, dangling part bytes, commit latency.

Run:  python3 -I demo/compare_strategies.py
"""

import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from objstore import ObjectStore  # noqa: E402
from objstore.errors import CommitFailed, PartMissing  # noqa: E402

PART_SIZE = 512 * 1024          # 512 KiB per part
PART_COUNT = 8
KEY = "datasets/2026/orders.bin"


def build_parts():
    return [bytes((i * 7 + j) & 0xFF for j in range(PART_SIZE))
            for i in range(PART_COUNT)]


def run(strategy: str, root: str, parts: list[bytes]) -> dict:
    store = ObjectStore.open(root, strategy=strategy)
    log: list[str] = []

    def snap(label):
        m = store.metrics()
        log.append(
            f"  {label:<34} live={m['live_object_bytes']:>9}  "
            f"dangling={m['dangling_bytes']:>9}  "
            f"inaccessible={m['inaccessible_bytes']:>9}  "
            f"physical={m['physical_bytes']:>9}"
        )
        return m

    # 1) Upload spread across two zones; one part deliberately left out first.
    uid = store.create_upload(KEY)
    zones = ["zone-A", "zone-B"]
    for i in range(PART_COUNT - 1):
        store.upload_part(uid, i + 1, parts[i], zone=zones[i % 2])
    snap("7/8 parts promoted (in flight)")

    # 2) Attempting an incomplete commit fails deterministically and rolls back.
    try:
        store.complete(uid, expected_parts=PART_COUNT)
    except CommitFailed:
        pass
    snap("commit attempt with a gap")

    # 2b) A second, fully cross-zone object used purely for the zone-loss
    #     probe: its parts alternate across both zones, so losing zone-B
    #     removes bytes every read must touch under the staged strategy.
    probe_key = "probe/cross-zone.bin"
    probe = store.create_upload(probe_key)
    for i, data in enumerate(parts, start=1):
        store.upload_part(probe, i, data, zone=zones[(i - 1) % 2])
    store.complete(probe, expected_parts=PART_COUNT)
    assert store.get_object(probe_key) == b"".join(parts)

    # 3)补齐断点: upload the final part, then commit.
    store.upload_part(uid, PART_COUNT, parts[-1], zone="zone-A")
    result = store.complete(uid, expected_parts=PART_COUNT)
    m = snap("commit published")
    latency = store.last_commit_seconds[uid]

    # Sanity: the public object is byte-complete.
    assert store.get_object(KEY) == b"".join(parts), "object bytes mismatch"

    # 4) Same-name new upload, smaller object -> superseded version.
    uid2 = store.create_upload(KEY)
    store.upload_part(uid2, 1, parts[0], zone="zone-A")
    store.complete(uid2, expected_parts=1)
    snap("same-name v2 published")
    assert store.get_object(KEY) == parts[0]

    # 5) GC reclaims the superseded version and any dangling bytes.
    gc = store.gc(ttl_seconds=0)
    m2 = snap("after GC")
    assert m2["dangling_bytes"] == 0
    assert store.get_object(KEY) == parts[0]

    # 6) Lose one zone and read the cross-zone probe object.
    store.lose_zone("zone-B")
    readable_after_loss = True
    try:
        data = store.get_object(probe_key)
        readable_after_loss = data == b"".join(parts)
    except PartMissing:
        readable_after_loss = False
    snap("zone-B lost")
    store.restore_zone("zone-B")

    # Write amplification: cumulative bytes written vs logical object size.
    written = sum(z["cumulative_written"] for z in m2["zones"].values())
    return {
        "strategy": strategy,
        "log": log,
        "commit_latency_s": latency,
        "write_amplification": written / result["size"],
        "readable_after_single_zone_loss": readable_after_loss,
        "gc": gc,
        "final": m2,
    }


def main():
    parts = build_parts()
    object_size = sum(len(p) for p in parts)
    print(f"object size: {object_size} bytes across {PART_COUNT} parts, two zones\n")
    results = []
    base = tempfile.mkdtemp(prefix="objstore-demo-")
    try:
        for strategy in ("staged", "copy"):
            root = os.path.join(base, strategy)
            print(f"=== {strategy} ===")
            r = run(strategy, root, parts)
            results.append(r)
            for line in r["log"]:
                print(line)
            print()

        print("=== reconciliation ===")
        header = f"{'metric':<36}{'staged':>14}{'copy':>14}"
        print(header)
        rows = [
            ("commit latency (s)",
             f"{results[0]['commit_latency_s']:.4f}",
             f"{results[1]['commit_latency_s']:.4f}"),
            ("write amplification (x object)",
             f"{results[0]['write_amplification']:.2f}",
             f"{results[1]['write_amplification']:.2f}"),
            ("dangling bytes after GC",
             str(results[0]["final"]["dangling_bytes"]),
             str(results[1]["final"]["dangling_bytes"])),
            ("physical bytes after GC",
             str(results[0]["final"]["physical_bytes"]),
             str(results[1]["final"]["physical_bytes"])),
            ("readable after one zone loss",
             str(results[0]["readable_after_single_zone_loss"]),
             str(results[1]["readable_after_single_zone_loss"])),
        ]
        for label, a, b in rows:
            print(f"{label:<36}{a:>14}{b:>14}")
    finally:
        shutil.rmtree(base, ignore_errors=True)


if __name__ == "__main__":
    main()
