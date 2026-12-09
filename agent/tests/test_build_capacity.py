from __future__ import annotations

import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from agent.build_capacity import (
    BASELINE_KEY,
    Snapshot,
    compute_stats,
    get_build_capacity,
)

THRESHOLDS = {"io": 0.80, "cpu": 0.85, "memory": 0.85}


class FakeRedis:
    def __init__(self):
        self.values = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value, ex=None):
        self.values[key] = value


class TestComputeStats(unittest.TestCase):
    def test_io_busy_is_the_busiest_whole_disk(self):
        old = Snapshot(0, 0, 0, {"nvme0n1": 0, "nvme1n1": 0})
        new = Snapshot(10, 5, 10, {"nvme0n1": 2000, "nvme1n1": 8000})
        self.assertAlmostEqual(compute_stats(old, new)["io_busy"], 0.8)

    def test_io_busy_is_capped_at_one(self):
        old = Snapshot(0, 0, 0, {"sda": 0})
        new = Snapshot(10, 5, 10, {"sda": 15000})
        self.assertEqual(compute_stats(old, new)["io_busy"], 1.0)

    def test_io_busy_is_zero_without_disks(self):
        self.assertEqual(compute_stats(Snapshot(0, 0, 0, {}), Snapshot(10, 5, 10, {}))["io_busy"], 0.0)

    def test_disk_missing_from_the_older_reading_is_ignored(self):
        # A newly attached disk carries its lifetime busy time; it must not read as 100% busy
        old = Snapshot(0, 0, 0, {"nvme0n1": 0})
        new = Snapshot(10, 5, 10, {"nvme0n1": 1000, "nvme1n1": 900000})
        self.assertAlmostEqual(compute_stats(old, new)["io_busy"], 0.1)

    def test_cpu_is_busy_share_of_total(self):
        self.assertAlmostEqual(compute_stats(Snapshot(0, 0, 0, {}), Snapshot(10, 30, 40, {}))["cpu"], 0.75)

    def test_window_is_the_time_between_snapshots(self):
        self.assertEqual(
            compute_stats(Snapshot(70, 0, 0, {}), Snapshot(100, 5, 10, {}))["window_seconds"], 30
        )

    def test_clock_going_back_is_an_error(self):
        with self.assertRaisesRegex(AssertionError, "Clock went back"):
            compute_stats(Snapshot(100, 0, 0, {}), Snapshot(90, 5, 10, {}))

    def test_same_instant_is_an_error(self):
        with self.assertRaisesRegex(AssertionError, "Clock went back"):
            compute_stats(Snapshot(100, 0, 0, {}), Snapshot(100, 5, 10, {}))

    def test_disk_busy_time_going_back_is_an_error(self):
        # A disk detached and attached again under the same name restarts its counter
        with self.assertRaisesRegex(AssertionError, "Disk busy time went back"):
            compute_stats(Snapshot(0, 0, 0, {"sda": 5000}), Snapshot(10, 5, 10, {"sda": 100}))

    def test_cpu_time_standing_still_is_an_error(self):
        with self.assertRaisesRegex(AssertionError, "CPU time went back"):
            compute_stats(Snapshot(0, 0, 10, {}), Snapshot(10, 0, 10, {}))

    def test_cpu_load_out_of_range_is_an_error(self):
        with self.assertRaisesRegex(AssertionError, "CPU load out of range"):
            compute_stats(Snapshot(0, 0, 0, {}), Snapshot(10, 20, 10, {}))


class TestGetBuildCapacity(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()
        patches = [
            patch("agent.build_capacity.connection", return_value=self.redis),
            patch("agent.build_capacity.time.time", return_value=100),
            patch("agent.build_capacity.time.sleep"),
            patch(
                "agent.build_capacity.psutil.virtual_memory",
                return_value=SimpleNamespace(total=100, available=50),
            ),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def store(self, snapshot):
        self.redis.set(BASELINE_KEY, json.dumps(snapshot.__dict__))

    def stored_at(self):
        return json.loads(self.redis.get(BASELINE_KEY))["taken_at"]

    def capacity_with(self, io_busy_ms, cpu_busy):
        # Baseline 30 s old, all counters at zero; the new snapshot sets the load
        self.store(Snapshot(70, 0, 0, {"nvme0n1": 0}))
        new = Snapshot(100, cpu_busy, 100, {"nvme0n1": io_busy_ms})
        with patch("agent.build_capacity.take_snapshot", return_value=new):
            return get_build_capacity(THRESHOLDS)

    def test_accepts_when_every_signal_is_under_its_threshold(self):
        result = self.capacity_with(io_busy_ms=15000, cpu_busy=50)
        self.assertEqual(
            result,
            {
                "io_busy": 0.5,
                "cpu": 0.5,
                "memory": 0.5,
                "window_seconds": 30,
                "accept": True,
                "reason": None,
            },
        )

    def test_declines_and_names_the_first_signal_over_its_threshold(self):
        result = self.capacity_with(io_busy_ms=27300, cpu_busy=90)
        self.assertFalse(result["accept"])
        self.assertEqual(result["reason"], "io_busy 0.91 >= 0.80")

    def test_signal_at_its_threshold_is_over(self):
        result = self.capacity_with(io_busy_ms=24000, cpu_busy=50)
        self.assertFalse(result["accept"])
        self.assertEqual(result["reason"], "io_busy 0.80 >= 0.80")

    def test_measures_for_one_second_when_nothing_is_stored(self):
        first = Snapshot(100, 0, 0, {"nvme0n1": 0})
        second = Snapshot(101, 50, 100, {"nvme0n1": 500})
        with patch("agent.build_capacity.take_snapshot", side_effect=[first, second]):
            result = get_build_capacity(THRESHOLDS)
        self.assertEqual((result["io_busy"], result["cpu"], result["window_seconds"]), (0.5, 0.5, 1))

    def test_measures_for_one_second_when_stored_reading_is_under_a_second_old(self):
        self.store(Snapshot(99.5, 0, 0, {}))
        first = Snapshot(100, 0, 0, {"nvme0n1": 0})
        second = Snapshot(101, 50, 100, {"nvme0n1": 500})
        with patch("agent.build_capacity.take_snapshot", side_effect=[first, second]):
            self.assertEqual(get_build_capacity(THRESHOLDS)["window_seconds"], 1)

    def test_stores_a_reading_when_nothing_is_stored(self):
        first = Snapshot(100, 0, 1, {})
        second = Snapshot(101, 1, 2, {})
        with patch("agent.build_capacity.take_snapshot", side_effect=[first, second]):
            get_build_capacity(THRESHOLDS)
        self.assertEqual(self.stored_at(), 100)

    def test_replaces_stored_reading_from_the_future(self):
        # The clock went back: keeping this reading would force 1 s windows until it expires
        self.store(Snapshot(150, 0, 0, {}))
        first = Snapshot(100, 0, 1, {})
        second = Snapshot(101, 1, 2, {})
        with patch("agent.build_capacity.take_snapshot", side_effect=[first, second]):
            self.assertEqual(get_build_capacity(THRESHOLDS)["window_seconds"], 1)
        self.assertEqual(self.stored_at(), 100)

    def test_replaces_stored_reading_once_it_is_25_seconds_old(self):
        self.store(Snapshot(75, 0, 0, {}))
        with patch("agent.build_capacity.take_snapshot", return_value=Snapshot(100, 0, 1, {})):
            get_build_capacity(THRESHOLDS)
        self.assertEqual(self.stored_at(), 100)

    def test_keeps_a_younger_stored_reading_for_the_next_call(self):
        # The accept call follows the ranking call within seconds; both should see a long window
        self.store(Snapshot(90, 0, 0, {}))
        with patch("agent.build_capacity.take_snapshot", return_value=Snapshot(100, 0, 1, {})):
            get_build_capacity(THRESHOLDS)
        self.assertEqual(self.stored_at(), 90)


class TestCapacityRoute(unittest.TestCase):
    def test_route_passes_thresholds_and_returns_capacity(self):
        from agent.web import application

        body = {
            "io_busy": 0.1,
            "cpu": 0.2,
            "memory": 0.3,
            "window_seconds": 30,
            "accept": True,
            "reason": None,
        }
        # debug skips the access token check; it is a property, so patch.object cannot restore it
        debug = application.debug
        application.debug = True
        self.addCleanup(setattr, application, "debug", debug)
        with patch("agent.web.get_build_capacity", return_value=body) as capacity:
            response = application.test_client().post("/builder/capacity", json=THRESHOLDS)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json(), body)
        capacity.assert_called_once_with(THRESHOLDS)
