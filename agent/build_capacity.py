"""Live compute load of a build server, for Press's build scheduler.

CPU and disk counters only ever grow, so the average load over a window is the
difference between two readings. One reading is kept in Redis as the
baseline, so there is no background sampler and most calls do not wait.
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import asdict, dataclass

import psutil

from agent.job import connection

BASELINE_KEY = "build_capacity:baseline"
# Redis drops an older baseline; the next call then measures for MIN_WINDOW
BASELINE_EXPIRY = 120
# The baseline is replaced once this old, so the window stays about 25-55 s
REPLACE_AFTER = 25
# A shorter window is too noisy, so measure for MIN_WINDOW instead
MIN_WINDOW = 1

# Whole disks only: a partition's busy time is already part of its disk's
WHOLE_DISK = re.compile(r"^(nvme\d+n\d+|sd[a-z]+|vd[a-z]+|xvd[a-z]+)$")

# The order in which signals are checked, and named in a decline
SIGNALS = (("io_busy", "io"), ("cpu", "cpu"), ("memory", "memory"))


@dataclass
class Snapshot:
    taken_at: float
    cpu_busy: float
    cpu_total: float
    disk_busy_ms: dict


def take_snapshot() -> Snapshot:
    cpu = psutil.cpu_times()
    total = sum(cpu)
    disks = psutil.disk_io_counters(perdisk=True) or {}
    return Snapshot(
        taken_at=time.time(),
        cpu_busy=total - cpu.idle,
        cpu_total=total,
        disk_busy_ms={name: d.busy_time for name, d in disks.items() if WHOLE_DISK.match(name)},
    )


def compute_stats(old: Snapshot, new: Snapshot) -> dict:
    window = new.taken_at - old.taken_at
    assert window > 0, f"Clock went back: window is {window:.3f} s"

    # A disk missing from the older reading has no delta, only its lifetime total
    busy_ms = [new.disk_busy_ms[d] - old.disk_busy_ms[d] for d in new.disk_busy_ms if d in old.disk_busy_ms]
    assert all(b >= 0 for b in busy_ms), f"Disk busy time went back: {busy_ms}"
    io_busy = min(1.0, max(busy_ms) / (window * 1000)) if busy_ms else 0.0

    cpu_total = new.cpu_total - old.cpu_total
    assert cpu_total > 0, f"CPU time went back or stood still: {cpu_total:.3f} s"
    cpu = (new.cpu_busy - old.cpu_busy) / cpu_total
    assert 0 <= cpu <= 1, f"CPU load out of range: {cpu:.3f}"

    return {"io_busy": io_busy, "cpu": cpu, "window_seconds": window}


def get_build_capacity(thresholds: dict) -> dict:
    redis = connection()
    raw = redis.get(BASELINE_KEY)
    stored = Snapshot(**json.loads(raw)) if raw else None

    new = take_snapshot()
    age = new.taken_at - stored.taken_at if stored else None

    # Keep one reading about 30 s back, so calls a few seconds apart share it.
    # A reading from the future (the clock went back) is replaced, not kept until it expires
    if age is None or age < 0 or age >= REPLACE_AFTER:
        redis.set(BASELINE_KEY, json.dumps(asdict(new)), ex=BASELINE_EXPIRY)

    # Too short a gap is noise: measure this call's own 1 s window instead
    if age is None or age < MIN_WINDOW:
        baseline = new
        time.sleep(MIN_WINDOW)
        new = take_snapshot()
    else:
        baseline = stored

    memory = psutil.virtual_memory()
    stats = compute_stats(baseline, new)
    stats["memory"] = 1 - memory.available / memory.total

    reason = None
    for signal, threshold_key in SIGNALS:
        threshold = thresholds[threshold_key]
        if stats[signal] >= threshold:
            reason = f"{signal} {stats[signal]:.2f} >= {threshold:.2f}"
            break

    return {
        "io_busy": stats["io_busy"],
        "cpu": stats["cpu"],
        "memory": stats["memory"],
        "window_seconds": stats["window_seconds"],
        "accept": reason is None,
        "reason": reason,
    }
